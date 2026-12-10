package workmgr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/common/kvstore"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/registry"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/common/scheduler"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// remoteCheckTimeout bounds the capability check UpdateConfig makes against the remote it is given.
const remoteCheckTimeout = 10 * time.Second

// requiredRemoteFeatures are the remote features this node can't run without. UpdateConfig refuses
// a remote that lacks any of them. Remote checks this node's features the same way when it
// connects, so a mismatch is refused from both sides.
var requiredRemoteFeatures = []string{registry.FeatureRemoteLockRelease, registry.FeatureReserveBeforeLock}

var (
	attrState    = attribute.Key("state")
	attrPriority = attribute.Key("priority")

	// priorityIdMap maps each priority level to its string representation. Valid priorities range
	// from 1–5. Priority 0 is included only for backward compatibility with work requests from
	// earlier versions, which may still exist in the work journal. These legacy requests already
	// have submissionIds assigned to the highest priority.
	priorityIdMap = map[int32]string{0: "1", 1: "1", 2: "2", 3: "3", 4: "4", 5: "5"}

	workJournalRetryTime = 5 * time.Second
)

// managerMetrics holds the OTel instruments used to report work manager metrics.
type managerMetrics struct {
	workRequests metric.Int64Counter
}

// normalizedPriority returns the OTel priority attribute value for a work request priority.
// Priority 0 is a legacy value that maps to the highest priority (1) for backward compatibility,
// matching the behavior of priorityIdMap which maps both 0 and 1 to "1".
func normalizedPriority(p int32) int {
	if p <= 0 {
		return 1
	}
	return int(p)
}

type Config struct {
	WorkJournalPath string `mapstructure:"journal-db"`
	JobStorePath    string `mapstructure:"job-db"`
	// ActiveWorkQueueSize is the number of active work requests stored in the active work queue
	// (channel) and corresponding active work map. We don't just pull everything into these data
	// structures to ensure we can handles bursts of potentially millions of requests without
	// running out of memory. Because it is more efficient to update active work, it is beneficial
	// set this as high as possible, ideally so all work requests assigned to the node can fit
	// inside the ActiveWorkQueueSize.
	ActiveWorkQueueSize int `mapstructure:"active-work-queue-size"`
	NumWorkers          int `mapstructure:"num-workers"`
}

type Manager struct {
	ready   bool
	readyMu sync.RWMutex
	// rpcMu admits the calls the gRPC server makes on behalf of Remote (SubmitWorkRequest and
	// UpdateWork) and keeps the job store and work journal open until they return. Each call holds a
	// read lock for its whole duration, see admitRPC. Stop() takes the write lock once the workers
	// have exited, which waits for every admitted call to finish, then sets stopping before anything
	// is closed. The gRPC server keeps serving while the manager stops, so without this a call could
	// pass its checks and then write to a store that is closing underneath it.
	rpcMu sync.RWMutex
	// stopping is set by Stop() under rpcMu once no admitted call remains, and is never cleared.
	// It is separate from ready because a draining node is still ready to record work, and separate
	// from the worker context because workers are cancelled well before the journal closes.
	stopping bool
	log      *logger.Logger
	// When shutting down workers must be shutdown first so the manager can handle their results and
	// store them in the database.
	workerCtx    context.Context
	workerCancel context.CancelFunc
	workerWG     *sync.WaitGroup
	// When shutting down the manager context should be cancelled last once it is safe to cleanup
	// all resources including closing DBs and connections.
	mgrCtx               context.Context
	mgrCancel            context.CancelFunc
	mgrWG                *sync.WaitGroup
	config               Config
	remoteStorageTargets *rst.ClientStore
	beeRemoteClient      *beeremote.Client
	// warnDefaultStateRoot logs once that Remote sent no state root. UpdateConfig runs on every
	// reconnect, so warning each time would repeat for as long as that Remote stays in service.
	warnDefaultStateRoot sync.Once
	// The workJournal has a work entry for each work request and its result. It uses an
	// automatically incremented submission ID as the key for each entry, allowing it to be used as
	// a journal to recreate the work queue(s) after a restart. This ensures requests are always
	// processed in stable chronological order (FIFO) based on when they were submitted, regardless
	// if the order we receive job IDs is not sequential or clocks change. Submission IDs are base36
	// encoded strings padded to a fixed width of 13 characters ensuring we can encode the max value
	// of an int64 in base36. Each entry stores one work request and its response. There may be
	// multiple entries for the same job if this worker node was assigned multiple work requests for
	// the same job.
	//
	// IMPORTANT: A workEntry will be locked the entire time a worker is handling the associated
	// work request. This prevents execution of the same request by multiple workers. As parts of
	// the request are completed, the worker will periodically update BadgerDB with the results
	// (without releasing the lock). If callers simply wish to query the progress of the request use
	// the read only GetEntry or GetEntries methods. If a caller wishes to cancel a request early,
	// first lock the activeWork map, check if the associated workEntry is already active and cancel
	// its context if so. If the workEntry is not yet active, only while the activeWork map is still
	// locked should the caller attempt to lock the journal entry. This ensures the workEntry
	// doesn't become active before the caller has a chance to remove it from the journal.
	//
	// Note we don't just set a flag in the work entry to coordinate access (which would allow us to
	// release the lock), because if the application crashes this would still be set when the
	// applications restarts which would cause problems. We also don't want to copy and release the
	// entry while its being processed because it would be better to block another goroutine than
	// risk two goroutines acting on the same entry concurrently. This should only ever happen if
	// there is a bug.
	workJournal *kvstore.MapStore[*workEntry]
	// The jobStore keeps a mapping of job IDs to submission IDs in the journal for each of their
	// work requests. The inner map is a map of work request IDs to their submission ID in the
	// workJournal. This allows the worker node to handle multiple work request for a single job.
	// The jobID + request ID + submissionID make up the workIdentifier in the activeWork Map used
	// to coordinate access to the workJournal entries.
	//
	// IMPORTANT: Entries in the jobStore should not be locked for an extended period of time. The
	// intent is to allow external callers to quickly lookup the associated work entry in the
	// journal for a particular workIdentifier.
	jobStore *kvstore.MapStore[map[string]string]
	// When the manage loop sends work to workers via the activeWorkQueue, it also adds it to the
	// activeWork map with the workIdentifier as the key, allowing the state of in progress work to
	// be updated (i.e., cancelled) by cancelling the associated workContext. Lock activeWorkMu
	// before accessing the map.
	activeWork map[workIdentifier]workContext
	// Used to coordinate shared access to the activeWork map. DO NOT obtain a lock on a journal
	// entry then attempt to lock the activeWorkMu, this can cause deadlock. The correct approach is
	// to first lock the activeWorkMu then the journal entry. Only worker goroutines should lock
	// journal entries without first locking activeWorkMu.
	activeWorkMu sync.RWMutex
	// The manage loop picks up work from the workJournal and sends it to the worker goroutines
	// using the activeWorkQueue while simultaneously adding it to the activeWork map.
	activeWorkQueue chan workAssignment
	// The scheduler manages how many work requests can be add at any given time. Its objective is
	// to keep the workers busy without overloading the activeWorkQueue channel. This allows
	// activeWorkQueue to drain quickly enough to minimize priority inversion (long delays for
	// high-priority work caused by a backlog of lower-priority tasks).
	scheduler *scheduler.Scheduler
	metrics   managerMetrics
}

func NewAndStart(log *logger.Logger, config Config, beeRemoteClient *beeremote.Client, mountPoint filesystem.Provider) (*Manager, error) {

	log = log.With(zap.String("component", path.Base(reflect.TypeFor[Manager]().PkgPath())))
	meter := log.Meter("workmgr")
	workerCtx, workerCancel := context.WithCancel(context.Background())
	mgrCtx, mgrCancel := context.WithCancel(context.Background())

	m := &Manager{
		log:                  log,
		workerCtx:            workerCtx,
		workerCancel:         workerCancel,
		workerWG:             &sync.WaitGroup{},
		mgrCtx:               mgrCtx,
		mgrCancel:            mgrCancel,
		mgrWG:                &sync.WaitGroup{},
		config:               config,
		remoteStorageTargets: rst.NewClientStore(mountPoint),
		beeRemoteClient:      beeRemoteClient,
		activeWork:           make(map[workIdentifier]workContext),
		activeWorkMu:         sync.RWMutex{},
		activeWorkQueue:      make(chan workAssignment, config.ActiveWorkQueueSize),
	}

	workRequests, err := meter.Int64Counter("sync.work.requests",
		metric.WithDescription("Work request lifecycle transitions"),
		metric.WithUnit("{work}"),
	)
	if err != nil {
		m.log.Warn("failed to create work requests counter, metrics will be no-ops", zap.Error(err))
	}
	m.metrics = managerMetrics{workRequests: workRequests}

	// If anything goes wrong we want to execute all deferred functions
	// immediately to cleanup anything that did get initialized correctly. If we
	// startup normally then we'll handoff the deferred functions for manage to
	// call when shutting down.
	executeDefersImmediately := true
	deferredFuncs := []func() error{}
	defer func() {
		if executeDefersImmediately {
			// Deferred function calls should happen LIFO.
			for i := len(deferredFuncs) - 1; i >= 0; i-- {
				if err := deferredFuncs[i](); err != nil {
					m.log.Error("encountered an error aborting WorkMgr startup", zap.Error(err))
				}
			}
		}
	}()

	// Setup work journal:
	workJournalOpts := badger.DefaultOptions(m.config.WorkJournalPath)
	workJournalOpts = workJournalOpts.WithLogger(logger.NewBadgerLoggerBridge("workJournal", m.log.Logger))
	workJournal, closeWorkJournal, err := kvstore.NewMapStore[*workEntry](workJournalOpts)
	if err != nil {
		return nil, fmt.Errorf("unable to setup work journal: %w", err)
	}
	deferredFuncs = append(deferredFuncs, closeWorkJournal)
	m.workJournal = workJournal

	// Setup job store:
	jobStoreOpts := badger.DefaultOptions(m.config.JobStorePath)
	jobStoreOpts = jobStoreOpts.WithLogger(logger.NewBadgerLoggerBridge("jobStore", m.log.Logger))
	jobStore, closeJobStore, err := kvstore.NewMapStore[map[string]string](jobStoreOpts)
	if err != nil {
		return nil, fmt.Errorf("unable to setup job store: %w", err)
	}
	deferredFuncs = append(deferredFuncs, closeJobStore)
	m.jobStore = jobStore

	// Setup and initialize scheduler:
	workScheduler, closeWorkScheduler := scheduler.NewScheduler(m.mgrCtx, log.Logger, m.activeWorkQueue, scheduler.WithNodeName("beesync"), scheduler.WithMeter(meter))
	deferredFuncs = append(deferredFuncs, closeWorkScheduler)
	m.scheduler = workScheduler

	start := time.Now()
	allEntriesFound := 0
	for priority := range m.scheduler.GetPriorityLevels() {
		start, stop := m.scheduler.GetPriorityRange(priority)
		entriesFound, err := m.initScheduler(priority, start, stop)
		if err != nil {
			m.log.Error("failed to initialize scheduler", zap.Error(err))
			break
		}
		allEntriesFound += entriesFound
	}
	if allEntriesFound > 0 {
		m.log.Info("total recovered work requests from previous run", zap.Int("requests", allEntriesFound), zap.Float64("seconds", time.Since(start).Seconds()))
	}

	// We successfully completed initialization so lets handoff the deferred
	// functions to the manage loop.
	executeDefersImmediately = false

	m.mgrWG.Add(1)
	go m.manage(deferredFuncs)
	return m, nil
}

// NumWorkers returns how many work requests this node processes concurrently. Remote reports it
// when sizing jobs so a transfer is not split into more segments than the cluster can run at once.
func (m *Manager) NumWorkers() int {
	return m.config.NumWorkers
}

func (m *Manager) IsReady() bool {
	m.readyMu.RLock()
	defer m.readyMu.RUnlock()
	return m.ready
}

// UpdateConfig() applies some new configuration to the manager. This is the standard method to
// apply any configuration that needs to be set after the manager is initialized, notably the RST
// and BeeRemote client configuration are set automatically by BeeRemote through the gRPC server. It
// will check if the current configuration can be updated to the proposed configuration, and return
// an error if the configuration update is invalid/not allowed.
//
// IMPORTANT: Currently once the initial RST config is set, it cannot be dynamically updated without
// first restarting BeeSync. The same is true of stateRoot, which is where bulk operations persist
// the state a builder job needs to resume.
//
// Before it changes anything, it checks that the remote beeRemoteConfig names supports every feature
// in requiredRemoteFeatures. A remote that lacks one is refused, the previous configuration is
// kept, and the node stays not ready. An error wrapping beeremote.ErrUnavailable means the remote
// could not be reached to check, which is expected while remote starts.
//
// TODO: https://github.com/ThinkParQ/bee-remote/issues/29
// Allow RST configuration to be updated dynamically.
func (m *Manager) UpdateConfig(ctx context.Context, rstConfigs []*flex.RemoteStorageTarget, beeRemoteConfig *flex.BeeRemoteNode, nodeID string, stateRoot string) error {
	checkCtx, cancel := context.WithTimeout(ctx, remoteCheckTimeout)
	defer cancel()
	if err := m.beeRemoteClient.RequireFeatures(checkCtx, beeRemoteConfig, requiredRemoteFeatures...); err != nil {
		return err
	}

	// A Remote predating the setting sends nothing, so fall back to the same default it would have
	// used. Revalidating what Remote already validated costs nothing and keeps a malformed value
	// from reaching the paths built from it.
	if stateRoot == "" {
		m.warnDefaultStateRoot.Do(func() {
			m.log.Warn("remote did not provide a state root for bulk operations, assuming the default", zap.String("stateRoot", rst.DefaultStateRoot))
		})
	}
	stateRoot, err := rst.ValidateStateRoot(stateRoot)
	if err != nil {
		return fmt.Errorf("remote provided an invalid state root: %w", err)
	}

	err = m.remoteStorageTargets.UpdateConfig(m.mgrCtx, rstConfigs, stateRoot)
	if err != nil {
		return err
	}

	// If there are existing RSTs, verify the configuration did not change:
	err = m.beeRemoteClient.UpdateConfig(beeRemoteConfig, nodeID)
	if err != nil {
		return err
	}

	m.readyMu.Lock()
	defer m.readyMu.Unlock()
	m.ready = true
	return nil
}

// admitRPC runs at the start of every call made on behalf of Remote. It decides whether the call may
// touch the job store and work journal which stay open until the returned release function is
// called. Calls are admitted for as long as the journal is open.
//
// Admission puts no cap on how many requests are journaled, including while the node drains. A cap
// is not needed for two reasons:
//   - Remote sends a draining node new work only after every online node in its pool has declined.
//   - The journal is on disk and is built to hold millions of requests so only ActiveWorkQueueSize
//     of them are ever held in memory.
func (m *Manager) admitRPC() (release func(), err error) {
	m.rpcMu.RLock()
	if m.stopping {
		m.rpcMu.RUnlock()
		return nil, ErrStopping
	}
	return m.rpcMu.RUnlock, nil
}

// Once manage is started it will not exit until the context is cancelled. If an error happens it
// will continue to retry the operation indefinitely.
func (m *Manager) manage(deferredFuncs []func() error) {
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			if err := deferredFuncs[i](); err != nil {
				m.log.Error("encountered an error aborting WorkMgr startup", zap.Error(err))
			}
		}
		m.mgrWG.Done()
	}()

	workerSaturation := m.startUpdateWorkerSaturation(time.Second, 60*time.Second)

	// completedWork is how workers signal when they are no longer working on a request. It may have
	// been completed successfully or cancelled, but either way it should be removed from the active
	// work map and new request(s) can be pulled to the active work queue and map.
	completedWork := make(chan workIdentifier, m.config.ActiveWorkQueueSize+1)
	for i := 1; i <= m.config.NumWorkers; i++ {
		workerLog := m.log.With(zap.String("goroutine", strconv.Itoa(i)))

		w := &worker{
			log:                  workerLog.Logger,
			workQueue:            m.activeWorkQueue,
			completedWork:        completedWork,
			remoteStorageTargets: m.remoteStorageTargets,
			workJournal:          m.workJournal,
			jobStore:             m.jobStore,
			beeRemoteClient:      m.beeRemoteClient,
			rescheduleWork:       m.scheduler.AddRescheduleWorkToken,
			workerSaturation:     workerSaturation,
			metrics:              m.metrics,
		}
		m.workerWG.Go(func() {
			w.run(m.workerCtx)
		})
	}
	m.log.Info("finished startup")

	// Wait for manager to ready. If it's not ready then recover jobs will fail with 'work request
	// specifies an unknown RST' errors.
	for !m.IsReady() {
		select {
		case <-m.mgrCtx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}

	nextPriorityTokensChan := m.scheduler.GetNextPriorityTokenChan()
	for m.mgrCtx.Err() == nil {
		select {
		case <-m.mgrCtx.Done():
			return
		case priorityTokens := <-nextPriorityTokensChan:
			for _, priorityToken := range priorityTokens {
				priority := priorityToken.Priority
				tokens := &priorityToken.Tokens
				if *tokens == 0 {
					continue
				}

				start, stop := m.scheduler.GetPriorityRange(priority)
				nextSubmissionId := m.scheduler.GetNextSubmissionId(priority)

				// Add rescheduled work to the activeWork map.
				if m.scheduler.IsNextRescheduledTimeExpired(priority) {
					nextRescheduledTime, err := m.pullInRescheduledWork(start, nextSubmissionId, tokens)
					if err != nil {
						m.log.Error("failed to pull in rescheduled work", zap.Error(err))
					}
					m.scheduler.SetNextRescheduledTime(nextRescheduledTime, priority)
				}

				// Add new work to the activeWork map
				nextSubmissionId, err := m.pullInWork(nextSubmissionId, stop, tokens)
				if err != nil {
					m.log.Error("failed to pull in new work", zap.Error(err))
					break
				}
				m.scheduler.SetNextSubmissionId(nextSubmissionId, priority)
			}
		case completion := <-completedWork:
			// Select statements do not enforce fairness rather each case picked pseudo-randomly
			// which will enforce fairness in the log run but it is possible for completedWork to be
			// starved which could result in a temporary backup. The following is a very quick
			// operation and should be able delete entries in the order of millions per second or
			// thousands per millisecond.

			m.activeWorkMu.Lock()
			delete(m.activeWork, completion)
			// Locking is expensive, complete/delete as many items as possible while holding the lock.
			// we hold the lock. While unless there are a large number of workers, it is unlikely
			// completedWork will constantly have items to complete. To be safe set an arbitrary max
			// number of items to delete in one go, to avoid holding on to the lock for too long
			// which in the extreme would cause workers to become idle if we can't pull in work.
		completeWork:
			for range len(completedWork) {
				select {
				case completion := <-completedWork:
					delete(m.activeWork, completion)
				default:
					break completeWork
				}
			}
			m.activeWorkMu.Unlock()
		}
	}
}

// startUpdateWorkerSaturation starts a go routine that every second recomputes decayed worker
// saturation averages for the given windows (e.g. 1s, 60s) from the activeWork map's occupancy
// relative to NumWorkers, so workers can read current saturation through the returned pointers
// without needing direct access to the manager. Saturation is expressed as a percentage of
// NumWorkers: 100 means as many work items are in flight as there are workers (roughly "every
// worker has work"), and it is intentionally allowed to exceed 100 when a backlog builds up beyond
// worker capacity. Note activeWorkQueue's occupancy is not used here: workers pull off it almost
// immediately, so its length stays near zero regardless of how busy the workers actually are,
// against a capacity (ActiveWorkQueueSize) sized in the tens of thousands. activeWork instead
// counts every work item that is queued or actively being processed, which is a meaningful
// fraction of NumWorkers. Only one goroutine may ever drive a given set of returned pointers this
// way.

// startUpdateWorkerSaturation returns a list of getter functions for worker saturation over each
// window duration. The worker saturation is the moving average of active-work per workers expressed
// as a percentage. where samples are updated every second. 100% means there is a job for every
// worker.
func (m *Manager) startUpdateWorkerSaturation(windows ...time.Duration) []func() float64 {
	tick := time.Second
	tickSeconds := tick.Seconds()
	decay := make([]float64, len(windows))
	for i, window := range windows {
		decay[i] = math.Exp(-tickSeconds / window.Seconds())
	}

	saturation := make([]atomic.Uint64, len(windows))
	statFns := make([]func() float64, len(windows))
	for i := range saturation {
		statFns[i] = func() float64 {
			return math.Float64frombits(saturation[i].Load())
		}
	}

	m.mgrWG.Go(func() {
		ticker := time.NewTicker(tick)
		defer ticker.Stop()

		for {
			select {
			case <-m.mgrCtx.Done():
				return
			case <-ticker.C:
				numWorkers := m.config.NumWorkers
				if numWorkers <= 0 {
					for i := range windows {
						saturation[i].Store(0)
					}
					continue
				}

				current := float64(m.activeWorkLen()) / float64(numWorkers) * 100
				for i := range windows {
					average := math.Float64frombits(saturation[i].Load())*decay[i] + current*(1-decay[i])
					saturation[i].Store(math.Float64bits(average))
				}
			}
		}
	})

	return statFns
}

// queueActiveWork hands activeWork off to the workers, blocking while the activeWorkQueue is full.
// Callers must hold activeWorkMu and have already added activeWork to the activeWork map. It returns
// true once the work is queued. If the workers shut down first it cancels the work's context,
// removes it from the activeWork map, and returns false to tell the caller to stop pulling in work.
func (m *Manager) queueActiveWork(activeWork workAssignment, cancel context.CancelFunc) bool {
	if m.workerCtx.Err() == nil {
		select {
		case m.activeWorkQueue <- activeWork:
			return true
		case <-m.workerCtx.Done():
		}
	}
	cancel()
	delete(m.activeWork, activeWork.workIdentifier)
	return false
}

// activeWorkLen returns the current number of in-flight work items (queued or being processed).
func (m *Manager) activeWorkLen() int {
	m.activeWorkMu.RLock()
	defer m.activeWorkMu.RUnlock()
	return len(m.activeWork)
}

// pullInWork moves ready work from the priority range to the activeWork map.
func (m *Manager) pullInWork(start string, stop string, availableTokens *int) (nextSubmissionId string, err error) {
	nextSubmissionId = start
	if availableTokens == nil {
		err = fmt.Errorf("availableTokens was unexpectedly nil: this is a bug")
		return
	}
	if *availableTokens <= 0 {
		return
	}

	m.activeWorkMu.Lock()
	defer m.activeWorkMu.Unlock()

	nextItem, cleanupNext, err := m.workJournal.GetEntries(
		kvstore.WithStartingKey(start),
		kvstore.WithStopKey(stop),
	)
	if err != nil {
		err = fmt.Errorf("unable to get work journal entries: %w", err)
		return
	}
	defer cleanupNext()

	item, err := nextItem()
	if err != nil {
		err = fmt.Errorf("unable to get the first work journal entry: %w", err)
		return
	}
	if item == nil {
		return
	}

	var lastSubmissionId string
	for item != nil && *availableTokens > 0 {
		submissionId := item.Key
		lastSubmissionId = submissionId
		entry := item.Entry.Value
		workId := workIdentifier{
			submissionID:  submissionId,
			jobID:         entry.WorkRequest.JobId,
			workRequestID: entry.WorkRequest.RequestId,
		}

		// Check based on the work identifier if there is already an existing workContext in the
		// activeWork map. If so skip adding it to the map or queue again as we could block a worker
		// when it tries to lock the journal entry if another worker is already handling the WR.
		if _, ok := m.activeWork[workId]; !ok {
			workCtx, workCtxCancel := context.WithCancel(m.workerCtx)
			activeWork := workAssignment{ctx: workCtx, workIdentifier: workId}
			m.activeWork[activeWork.workIdentifier] = workContext{ctx: workCtx, cancel: workCtxCancel}
			if !m.queueActiveWork(activeWork, workCtxCancel) {
				// Shutting down. The returned nextSubmissionId is moot because it is only ever kept
				// in memory and the journal is replayed from the start on the next startup.
				return lastSubmissionId, nil
			}
			*availableTokens -= 1
			m.scheduler.RemoveWorkToken(submissionId)
			m.metrics.workRequests.Add(context.Background(), 1,
				metric.WithAttributes(
					attrState.String("queued"),
					attrPriority.Int(normalizedPriority(entry.WorkRequest.GetPriority())),
				),
			)
		}

		item, err = nextItem()
		if err != nil {
			err = fmt.Errorf("unable to get next work journal entry: %w", err)
			var incrementErr error
			nextSubmissionId, _, incrementErr = scheduler.IncrementSubmissionId(lastSubmissionId)
			if incrementErr != nil {
				return lastSubmissionId, fmt.Errorf("unable to get next work journal entry after %s (increment failed: %v): %w", lastSubmissionId, incrementErr, err)
			}
			return
		}
	}

	nextSubmissionId, _, err = scheduler.IncrementSubmissionId(lastSubmissionId)
	if err != nil {
		return lastSubmissionId, fmt.Errorf("failed to increment to next submissionId after %s: %w", lastSubmissionId, err)
	}
	return nextSubmissionId, nil
}

// pullInRescheduledWork moves ready rescheduled work from the priority range to the activeWork map
// and returns the next the time more rescheduled work will be ready. Whenever there's an error,
// time.Now().Add(workJournalRetryTime) will be returned as the nextExecuteAfter time. Zero time is
// returned when it guaranteed there's no more work.
func (m *Manager) pullInRescheduledWork(start string, stop string, availableTokens *int) (nextExecuteAfter time.Time, err error) {
	if availableTokens == nil {
		return time.Now().Add(workJournalRetryTime), fmt.Errorf("availableTokens was unexpectedly nil: this is a bug")
	}

	m.activeWorkMu.Lock()
	defer m.activeWorkMu.Unlock()

	nextItem, cleanupNext, err := m.workJournal.GetEntries(
		kvstore.WithStartingKey(start),
		kvstore.WithStopKey(stop),
	)
	if err != nil {
		return time.Now().Add(workJournalRetryTime), fmt.Errorf("unable to get work journal entries: %w", err)
	}
	defer cleanupNext()

	item, err := nextItem()
	if err != nil {
		return time.Now().Add(workJournalRetryTime), fmt.Errorf("unable to get work journal entry: %w", err)
	}
	if item == nil {
		return
	}

	currentTime := time.Now()
	for item != nil {
		entry := item.Entry.Value

		if *availableTokens > 0 {
			if currentTime.After(entry.ExecuteAfter) {
				submissionId := item.Key
				workId := workIdentifier{
					submissionID:  submissionId,
					jobID:         entry.WorkRequest.JobId,
					workRequestID: entry.WorkRequest.RequestId,
				}

				// Check based on the work identifier if there is already an existing workContext in the
				// activeWork map. If so skip adding it to the map or queue again as we could block a worker
				// when it tries to lock the journal entry if another worker is already handling the WR.
				if _, ok := m.activeWork[workId]; !ok {
					workCtx, workCtxCancel := context.WithCancel(m.workerCtx)
					activeWork := workAssignment{ctx: workCtx, workIdentifier: workId}
					m.activeWork[activeWork.workIdentifier] = workContext{ctx: workCtx, cancel: workCtxCancel}
					if !m.queueActiveWork(activeWork, workCtxCancel) {
						// Shutting down, so the next reschedule time no longer matters.
						return
					}
					*availableTokens -= 1
					m.scheduler.RemoveRescheduledWorkToken(submissionId)
					m.metrics.workRequests.Add(context.Background(), 1,
						metric.WithAttributes(
							attrState.String("queued"),
							attrPriority.Int(normalizedPriority(entry.WorkRequest.GetPriority())),
						),
					)
				} else {
					nextExecuteAfter = time.Now().Add(workJournalRetryTime)
				}
			} else if nextExecuteAfter.IsZero() || entry.ExecuteAfter.Before(nextExecuteAfter) {
				nextExecuteAfter = entry.ExecuteAfter
			}
		} else if nextExecuteAfter.IsZero() || entry.ExecuteAfter.Before(nextExecuteAfter) {
			// This block ensures that the next reschedule time is set even if there are no more available
			nextExecuteAfter = entry.ExecuteAfter
		}

		item, err = nextItem()
		if err != nil {
			return time.Now().Add(workJournalRetryTime), fmt.Errorf("unable to get work journal entry: %w", err)
		}
	}

	return
}

// initScheduler adds tokens for unfinished work requests so they can be handled when the Sync node
// starts. It returns the last entry's submissionId, entries found and an error if there was one.
func (m *Manager) initScheduler(priority int, start string, stop string) (entriesFound int, err error) {
	nextItem, cleanupNext, err := m.workJournal.GetEntries(
		kvstore.WithStartingKey(start),
		kvstore.WithStopKey(stop),
	)
	if err != nil {
		err = fmt.Errorf("unable to get work journal entries: %w", err)
		return
	}
	defer cleanupNext()

	submission, err := nextItem()
	if err != nil {
		err = fmt.Errorf("unable to get work journal entry: %w", err)
		return
	}
	if submission == nil {
		return
	}

	var scheduledCount int
	var rescheduledCount int
	var replayCount int
	var unrecoverableCount int
	var submissionId string
	isNextSubmissionIdSet := false
	workRequestPriority := priorityIdMap[int32(priority+1)]
	for submission != nil {
		submissionId = submission.Key
		entry := submission.Entry.Value

		var status *flex.Work_Status
		var state flex.Work_State
		if entry.WorkResult != nil {
			if status = entry.WorkResult.GetStatus(); status != nil {
				state = status.GetState()
			}
		}

		switch state {
		case flex.Work_SCHEDULED:
			m.scheduler.AddWorkToken(submissionId)
			if !isNextSubmissionIdSet {
				m.scheduler.SetNextSubmissionId(submissionId, priority)
				isNextSubmissionIdSet = true
			}
			scheduledCount++
			m.metrics.workRequests.Add(context.Background(), 1,
				metric.WithAttributes(
					attrState.String("new"),
					attrPriority.Int(priority+1),
				),
			)
		case flex.Work_RESCHEDULED:
			m.scheduler.AddRescheduleWorkToken(submissionId, entry.ExecuteAfter)
			rescheduledCount++
			m.metrics.workRequests.Add(context.Background(), 1,
				metric.WithAttributes(
					attrState.String("rescheduled"),
					attrPriority.Int(priority+1),
				),
			)

		case flex.Work_RUNNING, flex.Work_COMPLETED:
			// Submission has already been scheduled and executed so treat it as rescheduled work
			// since this preserves the next submissionId priority scheduler boundary.
			m.scheduler.AddRescheduleWorkToken(submissionId, time.Time{})
			replayCount++
		default:
			m.log.Warn("work journal entry is in an unexpected state during scheduler init, scheduling it again",
				zap.String("submissionId", submissionId),
				zap.String("jobId", entry.WorkRequest.GetJobId()),
				zap.String("requestId", entry.WorkRequest.GetRequestId()),
				zap.String("state", state.String()),
				zap.Time("executeAfter", entry.ExecuteAfter),
				zap.Bool("hasWorkResult", entry.WorkResult != nil),
				zap.Bool("hasStatus", status != nil),
			)
			m.scheduler.AddRescheduleWorkToken(submissionId, time.Time{})
			unrecoverableCount++
		}

		entriesFound++
		submission, err = nextItem()
		if err != nil {
			err = fmt.Errorf("unable to get work journal entry: %w", err)
			return
		}
	}

	allRescheduledCount := rescheduledCount + replayCount + unrecoverableCount
	if scheduledCount == 0 && allRescheduledCount > 0 {
		// All recovered were rescheduled work request so increment the last known rescheduled
		// submissionId to get the nextExpectedSubmissionId.
		nextExpectedSubmissionId, _, err := scheduler.IncrementSubmissionId(submissionId)
		if err != nil {
			m.log.Error("failed to increment submissionId", zap.Error(err), zap.String("lastSubmissionId", submissionId))
		} else {
			m.scheduler.SetNextSubmissionId(nextExpectedSubmissionId, priority)
		}
	}

	if scheduledCount > 0 || rescheduledCount > 0 || replayCount > 0 || unrecoverableCount > 0 {
		m.log.Info("  recovered work requests",
			zap.String("priority", workRequestPriority),
			zap.Int("scheduled", scheduledCount),
			zap.Int("rescheduled", rescheduledCount),
			zap.Int("replayed", replayCount),
			zap.Int("unrecoverable", unrecoverableCount),
		)
	}
	return
}

// SubmitWorkRequest records a work request Remote assigned to this node. Remote treats an error as
// proof the request was not recorded here and may assign it to another node, so an error is only
// returned when nothing will run it:
//   - ErrStopping (unwrapped) when the manager is shutting down and the stores were never touched.
//   - Any other error when the work journal entry was not committed. The work journal is what
//     workers run and what is replayed after a restart, so its commit is the point after which the
//     request exists on this node.
//
// The job entry indexes the request so UpdateWork can find it. It is written before the journal
// entry, so a committed request is always indexed. If the journal commit then fails, the index entry
// is removed again.
//
// A request this node already holds is handled by whether remote allowed it to start (see
// workEntry.StartAllowed):
//   - Allowed: it may have written, so this answers AlreadyExists and remote adopts it.
//   - Not allowed: it never wrote. It comes from an older plan of the job that remote never
//     committed, for example one replayed from the journal after both services restarted. The old
//     copy is cancelled and this request replaces it, because remote's new plan may cut the file
//     differently. Adopting the old copy would leave a request remote refuses to start, and the job
//     would never end.
//   - If the old copy cannot be removed, this answers AlreadyExists, as before.
func (m *Manager) SubmitWorkRequest(wr *flex.WorkRequest) (*flex.Work, error) {
	return m.submitWorkRequest(wr, true)
}

// submitWorkRequest is SubmitWorkRequest. mayReplace is false after one replacement, so a copy that
// could not be removed answers AlreadyExists instead of being replaced again.
func (m *Manager) submitWorkRequest(wr *flex.WorkRequest, mayReplace bool) (*flex.Work, error) {
	releaseRPC, err := m.admitRPC()
	if err != nil {
		return nil, err
	}
	defer releaseRPC()

	if !m.IsReady() {
		return nil, status.Errorf(codes.FailedPrecondition, "%s", ErrNotReady)
	}

	jobId := wr.GetJobId()
	workRequestId := wr.GetRequestId()

	// First create or get the existing entry for this job and lock it to prevent anyone else from
	// adding an entry for this WR. We also ensure there isn't an existing entry for the WR.
	_, job, commitJob, err := m.jobStore.CreateAndLockEntry(
		jobId,
		kvstore.WithAllowExisting(true),
		kvstore.WithValue(make(map[string]string)),
	)
	jobExisted := errors.Is(err, kvstore.ErrEntryAlreadyExistsInDB)
	if err != nil && !jobExisted {
		return nil, fmt.Errorf("unable to create new entry or get existing entry for job ID %s: %w", jobId, err)
	}

	// releaseJob writes the job entry back and unlocks it. A job entry this call created is deleted
	// instead when it indexes no requests, so a failed submission does not leave an empty one behind.
	releaseJob := func() {
		var err error
		if !jobExisted && len(job.Value) == 0 {
			err = commitJob(kvstore.WithDeleteEntry(true))
		} else {
			err = commitJob()
		}
		if err != nil {
			m.log.Error("unable to release job entry", zap.Error(err), zap.Any("jobID", jobId))
		}
	}

	if existingID, ok := job.Value[workRequestId]; ok {
		releaseJob()
		if !mayReplace || m.startWasAllowed(existingID) {
			return nil, status.Errorf(codes.AlreadyExists, "%s", fmt.Errorf("already handling work request ID %s for job ID %s (refusing to create duplicate entries)", workRequestId, jobId))
		}
		m.log.Info("replacing a copy of the work request that remote never allowed to start", zap.String("jobID", jobId), zap.String("requestID", workRequestId), zap.String("submissionID", existingID))
		// A cancel ends a copy that waits for remote's answer at once, see askToStart. It removes
		// the journal and job index entries, also when it answers with an error for the copy's
		// state, so the second call below sees whether the copy is gone.
		if _, err := m.UpdateWork(flex.UpdateWorkRequest_builder{JobId: jobId, RequestId: workRequestId, NewState: flex.UpdateWorkRequest_CANCELLED}.Build()); err != nil && status.Code(err) != codes.NotFound {
			m.log.Debug("cancelling the copy that is being replaced returned an error", zap.String("jobID", jobId), zap.String("requestID", workRequestId), zap.Error(err))
		}
		return m.submitWorkRequest(wr, false)
	}

	// Have the MapStore auto generate the submission ID based. This will be a base 36 encoded
	// string padded to a fixed width of 13 characters. Generally we should not need to worry about
	// manually generating IDs, except for pullInNewWork() which needs to increment the ID.
	key, err := m.workJournal.GenerateNextPK()
	if err != nil {
		releaseJob()
		return nil, fmt.Errorf("unable to generate database key for job ID %s: %w", jobId, err)
	}

	submissionId, priority := scheduler.CreateSubmissionId(key, wr.GetPriority())
	_, workEntry, commitWork, err := m.workJournal.CreateAndLockEntry(submissionId, kvstore.WithValue(&workEntry{}))
	if err != nil {
		releaseJob()
		return nil, fmt.Errorf("unable to create work journal entry for job ID %s work request ID %s: %w", jobId, workRequestId, err)
	}

	wr.SetPriority(priority)
	workEntry.Value.WorkRequest = &workRequest{WorkRequest: wr}
	workResult := newWorkFromRequest(workEntry.Value.WorkRequest)
	workEntry.Value.WorkResult = workResult

	// Index the request first and keep the job entry locked, so UpdateWork cannot act on the index
	// until the journal entry is committed or the index is rolled back. Nothing has been recorded
	// yet if this fails. Deleting the uncommitted journal entry only writes a tombstone for a key
	// that was never stored, and releases its lock.
	job.Value[workRequestId] = submissionId
	if err := commitJob(kvstore.WithUpdateOnly(true)); err != nil {
		delete(job.Value, workRequestId)
		if err := commitWork(kvstore.WithDeleteEntry(true)); err != nil {
			m.log.Error("unable to release work journal entry", zap.Error(err), zap.Any("jobID", jobId))
		}
		releaseJob()
		return nil, fmt.Errorf("unable to index work request ID %s for job ID %s: %w", workRequestId, jobId, err)
	}

	if err := commitWork(); err != nil {
		// A failed rollback leaves an index entry pointing at a journal entry that does not exist.
		// UpdateWork then fails to find the journal entry and returns an error for that request.
		delete(job.Value, workRequestId)
		releaseJob()
		return nil, fmt.Errorf("unable to record work request ID %s for job ID %s in the work journal: %w", workRequestId, jobId, err)
	}
	// The index was already written above, so a failure here only means the unchanged value could
	// not be written a second time.
	releaseJob()

	m.scheduler.AddWorkToken(submissionId)
	m.metrics.workRequests.Add(context.Background(), 1,
		metric.WithAttributes(
			attrState.String("new"),
			attrPriority.Int(normalizedPriority(priority)),
		),
	)

	return workResult.Work, nil
}

// startWasAllowed reports whether remote allowed the journal entry submissionID to start. An entry
// that cannot be read is treated as allowed, so its request is adopted rather than replaced.
//
// The read takes no lock, because the worker holds the entry while it waits for remote. The answer
// cannot change meanwhile: remote holds the job's path lock while it sends this request, and its
// answer to the worker needs that same lock.
func (m *Manager) startWasAllowed(submissionID string) bool {
	entry, err := m.workJournal.GetEntry(submissionID)
	if err != nil {
		return !errors.Is(err, kvstore.ErrEntryNotInDB)
	}
	return entry.Value.StartAllowed
}

// UpdateWork will attempt to modify the state of the specified work request if it exists on this
// node. If the request does not exist on this node (i.e., it was already cancelled or its result
// was delivered), it will return nil, and an error with the gRPC status codes.NotFound. When the node
// still holds other requests of the same job, it returns nil and no error. If the request cannot be
// updated
// (typically because it was already completed), it will return a response with the latest actual
// state and an error (note this is unlikely unless the worker was blocked from sending the response
// to BeeRemote). When UpdateWork() returns a valid work result (even if it also returns an error),
// no other response will be sent to BeeRemote so the caller must handle updating the request in
// BeeRemote as needed (i.e., ownership of the request was handed off to UpdateWork and worker
// goroutines will do nothing else with it). If it only returns an error, this generally indicates
// some transient issue (for example no disk space) and the update request should be retried later.
//
// Note this operates synchronously instead of taking an asynchronous approach. There are two big
// reasons for this: (1) if the request is in active work, it may take awhile for a worker to pickup
// the request, see it was cancelled, update it, and return a response. (2) it adds overhead for
// BeeRemote to sit and poll waiting to verify the request is updated.
//
// IMPORTANT: This is not well suited for "bulk" updates and should not (for example) be used to
// cancel all work requests on this node.
func (m *Manager) UpdateWork(update *flex.UpdateWorkRequest) (*flex.Work, error) {
	releaseRPC, err := m.admitRPC()
	if err != nil {
		// Nothing was changed. The request stays in the journal and is replayed after a restart,
		// so Remote can retry the update then.
		return nil, status.Errorf(codes.Unavailable, "%s", err)
	}
	defer releaseRPC()

	if !m.IsReady() {
		return nil, status.Errorf(codes.FailedPrecondition, "%s", ErrNotReady)
	}

	if update.GetNewState() != flex.UpdateWorkRequest_CANCELLED {
		return nil, fmt.Errorf("refusing to update work request to an unsupported state (job ID %s, request ID %s, new state: %s)", update.GetJobId(), update.GetRequestId(), update.GetNewState())
	}
	// Right now the only state change we support is cancelling the request.

	jobEntry, releaseJob, err := m.jobStore.GetAndLockEntry(update.GetJobId())
	if err != nil {
		if errors.Is(err, kvstore.ErrEntryNotInDB) {
			m.log.Debug("no work requests for the specified job ID found on this worker node", zap.Any("jobID", update.GetJobId()), zap.Any("requestID", update.GetRequestId()))
			return nil, status.Errorf(codes.NotFound, "work request %s for job ID %s was not found on this worker node", update.GetRequestId(), update.GetJobId())
		}
		return nil, status.Errorf(codes.Internal, "error looking up the specified job ID %s: %s", update.GetJobId(), err.Error())
	}

	// By default we automatically release the job using a defer. However if the update request is
	// successful we may want to bypass the defer so we can delete it instead.
	releaseJobWithDefer := true
	defer func() {
		if releaseJobWithDefer {
			err := releaseJob()
			if err != nil {
				m.log.Warn("error releasing job entry", zap.Error(err), zap.Any("jobID", update.GetJobId()))
			}
		}

	}()

	submissionID, ok := jobEntry.Value[update.GetRequestId()]
	if !ok {
		m.log.Debug("worker node has request(s) for the specified job ID, but the specific request was not found", zap.Any("jobID", update.GetJobId()), zap.Any("requestID", update.GetRequestId()))
		return nil, nil
	}

	workIdentifier := workIdentifier{
		submissionID:  submissionID,
		jobID:         update.GetJobId(),
		workRequestID: update.GetRequestId(),
	}

	m.activeWorkMu.Lock()
	activeWork, isWorkQueued := m.activeWork[workIdentifier]
	if isWorkQueued {
		// Request is already in the queue. We need to cancel it but don't delete it from the active
		// work map. If it was already picked up (or when it gets picked up) the worker goroutine
		// will tell manage() it was completed which handles removing it from the map (technically
		// nothing would break if we did it here though).
		activeWork.cancel()
		// Since the request was already active it is safe to unlock the mutex. If the request is
		// already being processed by a worker it may take some time to cancel and obtain the lock.
		m.activeWorkMu.Unlock()
	}

	// At this point we wait indefinitely to get the lock on the journal entry. If we cancelled the
	// work context we would end up with an "orphaned" entry that never has a response sent back to
	// BeeRemote because workers just stop processing requests when the context is cancelled and
	// don't send a response. Since ownership of work requests is always with either BeeRemote or
	// BeeSync, BeeRemote will never try to check on long-running requests BeeSync already accepted.
	// If for some reason the application was killed at this point after a restart this work request
	// would get picked back up, but otherwise there is no mechanism to check for orphaned requests.
	workEntry, releaseEntry, err := m.workJournal.GetAndLockEntry(submissionID)
	if !isWorkQueued {
		// Documenting the rationale for how we handle locking here:
		//
		// If the request was not yet active then we have to leave mutex locked until we are able to
		// get a lock on the entry. Otherwise the manage() loop might race with us and add it to
		// active work and a worker could pick it up before we get a chance to lock it. Workers
		// leave the journal entries locked the entire time they are being processed, so we could be
		// blocked here for a very very long time.
		//
		// Even after we lock the journal entry it may still get added to active work because
		// pullInNewWork uses the RO GetEntries. However the worker would see the journal entry no
		// longer exists and just move on. This is unlikely enough it is not worth adding extra
		// complexity to prevent it from ever happening.
		//
		// There is the risk of deadlock if something else locked the journal entry and is also
		// trying to lock active work. We don't do this anywhere today, but is something that could
		// be overlooked in the future. This risk has been clearly documented on activeWorkMu to
		// minimize the risk of this happening.
		//
		// So the only real downside is that we have to block manage() from pulling in new work
		// until a (potentially expensive) I/O operation completes. Blocking a mutex on IO is not
		// great. However realistically this should never be an issue provided a large enough
		// ActiveWorkQueueSize it is unlikely we'd ever block long enough the queue would become
		// empty and there were idle workers which is where we'd see an actual performance impact.
		m.activeWorkMu.Unlock()
	}
	if err != nil {
		if errors.Is(err, kvstore.ErrEntryAlreadyDeleted) || errors.Is(err, kvstore.ErrEntryNotInDB) {
			// A worker deletes the journal entry before it removes the job entry. So a missing journal
			// entry means a worker finished this request and already sent its final result to Remote.
			// That happens when this cancel raced the request's completion or when the worker failed
			// to remove the index entry.
			if len(jobEntry.Value) == 1 {
				releaseJobWithDefer = false
				if err := releaseJob(kvstore.WithDeleteEntry(true)); err != nil {
					m.log.Warn("error deleting job entry", zap.Error(err), zap.Any("jobID", update.GetJobId()))
				}
			} else {
				delete(jobEntry.Value, update.GetRequestId())
			}
			return nil, status.Errorf(codes.NotFound, "work request %s for job ID %s already finished on this worker node", update.GetRequestId(), update.GetJobId())
		}
		return nil, fmt.Errorf("error getting journal entry while updating work request: %w", err)
	}

	// Make a copy of the workResult because we will cleanup the DB entries before returning a
	// workResult. Don't return a workResult if there are any issues cleaning up.
	workResult := proto.Clone(workEntry.Value.WorkResult).(*flex.Work)

	var jobReleaseErr error
	// If this is the last/only work request for this job, delete its entry.
	if len(jobEntry.Value) == 1 {
		releaseJobWithDefer = false
		jobReleaseErr = releaseJob(kvstore.WithDeleteEntry(true))
	} else {
		delete(jobEntry.Value, update.GetRequestId())
	}

	var journalReleaseErr error
	if jobReleaseErr != nil {
		// If there was an error releasing the job entry, don't cleanup the journal entry. We may
		// get a chance to try again later.
		journalReleaseErr = releaseEntry()
	} else {
		journalReleaseErr = releaseEntry(kvstore.WithDeleteEntry(true))
	}

	if jobReleaseErr != nil || journalReleaseErr != nil {
		return nil, fmt.Errorf("error releasing job entry: %w, error releasing journal entry: %w", jobReleaseErr, journalReleaseErr)
	}

	// Update the response to indicate the job was cancelled. Ensure the message includes meaningful
	// details from the previous state if relevant.
	switch workResult.GetStatus().GetState() {
	case flex.Work_CREATED:
		// This shouldn't happen unless there is a bug. However we still want to allow artifacts to
		// be cleaned up if needed.
		workResult.GetStatus().SetState(flex.Work_CANCELLED)
		workResult.GetStatus().SetMessage("cancelled created work request (warning: nodes should not have work requests in an created state, likely there is a bug somewhere)")
	case flex.Work_SCHEDULED:
		workResult.GetStatus().SetState(flex.Work_CANCELLED)
		workResult.GetStatus().SetMessage("cancelled scheduled work request")
		if !isWorkQueued {
			m.scheduler.RemoveWorkToken(submissionID)
		}
	case flex.Work_RESCHEDULED:
		workResult.GetStatus().SetState(flex.Work_CANCELLED)
		workResult.GetStatus().SetMessage("cancelled rescheduled work request")
		if !isWorkQueued {
			m.scheduler.RemoveRescheduledWorkToken(submissionID)
		}
	case flex.Work_CANCELLED:
		// If a worker was already handling this work request the state should be cancelled.
	case flex.Work_FAILED:
		workResult.GetStatus().SetState(flex.Work_CANCELLED)
		workResult.GetStatus().SetMessage(workResult.GetStatus().GetMessage() + "; cancelled failed work request")
	case flex.Work_ERROR:
		workResult.GetStatus().SetState(flex.Work_CANCELLED)
		workResult.GetStatus().SetMessage(workResult.GetStatus().GetMessage() + "; cancelled work request that had an error")
	default:
		// This could happen if the request was already completed, or is in a state we don't yet
		// support. Don't change the state to force it to be added here if needed. The cancel ended
		// the request's context above, which stops the worker's own report, and the journal entry is
		// deleted above. So this answer is how Remote learns the result.
		workResult.GetStatus().SetMessage(workResult.GetStatus().GetMessage() + "; unable to cancel work request in the current state")
		return workResult, fmt.Errorf("unable to cancel work request in the current state: %s", workResult.GetStatus().GetState())
	}

	return workResult, nil
}

// shutdownProgressInterval keeps a quick shutdown quiet without letting a slow one look hung.
const shutdownProgressInterval = 2 * time.Second

// reportShutdownProgress logs what is still holding the shutdown open until the returned function is
// called. Cancelling the workers does not stop work already underway - each path in flight keeps a
// grace period, and extends it while it makes progress - so a stop can sit for a while with nothing
// to show for it. It keeps reporting after the paths drain, since a worker's own teardown can block
// too and silence there is indistinguishable from a hang.
func (m *Manager) reportShutdownProgress() func() {
	startedAt := time.Now()
	initial := rst.GetCollectiveCancellationDelayStat()
	if initial.InFlight == 0 {
		return func() {}
	}
	m.log.Info("waiting for in flight work to wind down", zap.Int("pathsInFlight", initial.InFlight))

	// Only the reporting goroutine writes drainedAt; waiting on it is what publishes it.
	var drainedAt time.Time
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(shutdownProgressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}

			stat := rst.GetCollectiveCancellationDelayStat()
			if stat.InFlight == 0 {
				// The paths are done but the stop is not, so say so rather than going quiet.
				if drainedAt.IsZero() {
					drainedAt = time.Now()
					m.log.Info("in flight work drained, waiting for workers to stop",
						zap.Int("pathsDrained", initial.InFlight),
						zap.Duration("drainTook", drainedAt.Sub(startedAt).Round(time.Millisecond)))
					continue
				}
				m.log.Info("waiting for workers to stop",
					zap.Duration("sincePathsDrained", time.Since(drainedAt).Round(time.Second)))
				continue
			}

			fields := []zap.Field{
				zap.Int("pathsDone", max(0, initial.InFlight-stat.InFlight)),
				zap.Int("pathsInFlight", stat.InFlight),
				zap.Int("pathsWindingDown", stat.InGrace),
				zap.Duration("elapsed", time.Since(startedAt).Round(time.Second)),
			}
			if stat.AverageCheckpointDuration > 0 {
				fields = append(fields, zap.Duration("pacePerStep", stat.AverageCheckpointDuration.Round(time.Millisecond)))
			}
			if stat.AverageGraceDuration > 0 {
				fields = append(fields, zap.Duration("windDownPerPath", stat.AverageGraceDuration.Round(time.Millisecond)))
			}
			if stat.AverageCompletionInterval > 0 {
				// Paths left over how fast they are actually finishing, so whatever parallelism the
				// drain achieves is already in it. This is the figure to watch: the deadline below
				// only says how long they are permitted to take.
				fields = append(fields,
					zap.Duration("perPathCompletion", stat.AverageCompletionInterval.Round(time.Millisecond)),
					zap.Duration("expectedIn", max(0, time.Until(stat.EstimatedTime)).Round(time.Second)))
			}
			if !stat.LatestDeadline.IsZero() {
				// When the paths would be let go if none made further progress. It receding says
				// steps are still finishing; it sitting still is the sign to investigate.
				fields = append(fields,
					zap.Duration("deadlineIn", max(0, time.Until(stat.LatestDeadline)).Round(time.Second)))
			}
			m.log.Info("waiting for in flight work to wind down", fields...)
		}
	})

	return func() {
		close(done)
		wg.Wait()
		fields := []zap.Field{
			zap.Int("pathsDrained", initial.InFlight),
			zap.Duration("took", time.Since(startedAt).Round(time.Millisecond)),
		}
		if !drainedAt.IsZero() {
			// Separating the two says whether the time went into letting work finish or the
			// teardown after it.
			fields = append(fields, zap.Duration("pathDrainTook", drainedAt.Sub(startedAt).Round(time.Millisecond)))
		}
		m.log.Info("workers stopped", fields...)
	}
}

func (m *Manager) Stop() {
	m.log.Info("stopping workers")
	m.workerCancel()
	// Workers are cancelled but the journal stays open until the manager itself is torn down below,
	// so requests are still accepted while in-flight work winds down. Notably this node's own
	// builders may still be submitting job requests that come back to it, and those must be
	// journaled rather than refused.
	// Cancelling the workers starts the grace periods, so reporting begins here.
	stopProgressReports := m.reportShutdownProgress()
	// Wait until all workers are stopped before shutting down the manager which will automatically
	// cleanup all shared resources (DB, RST/BeeRemote clients, etc).
	m.workerWG.Wait()
	stopProgressReports()
	m.log.Info("stopped all workers, attempting stop manager")
	// Past this point the journal and shared clients are being closed, so nothing more can be
	// accepted. Taking the write lock waits for every call already admitted by admitRPC to finish
	// with the stores. Calls that arrive later are rejected before they touch the manager, rather
	// than surfacing errors from a closing DB. No worker is left to hold a journal entry lock that
	// an admitted UpdateWork waits on, so this wait is bounded by the admitted calls themselves.
	m.rpcMu.Lock()
	m.stopping = true
	m.rpcMu.Unlock()
	m.mgrCancel()
	m.mgrWG.Wait()
	m.log.Info("stopped manager")
}
