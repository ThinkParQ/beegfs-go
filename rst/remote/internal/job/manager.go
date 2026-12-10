package job

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	stdtime "time"

	smithytime "github.com/aws/smithy-go/time"
	"github.com/dgraph-io/badger/v4"
	"github.com/google/uuid"
	"github.com/thinkparq/beegfs-go/common/beegfs"
	"github.com/thinkparq/beegfs-go/common/kvstore"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/ctl/pkg/ctl/entry"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/workermgr"
	"github.com/thinkparq/beegfs-go/watch/pkg/dispatch"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/beewatch"
	"github.com/thinkparq/protobuf/go/flex"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	attrState     = attribute.Key("state")
	attrRSTID     = attribute.Key("rst.id")
	attrEventType = attribute.Key("event.type")
	attrAction    = attribute.Key("action")
	attrReason    = attribute.Key("reason")
)

// refusedResultMessage starts the message of a work result that refuseMismatchedWorkResult recorded
// in place of a report whose parts do not match the request's segment. The result keeps it until a
// matching report for the same request replaces it, so it also marks a refusal already logged.
const refusedResultMessage = "a node reported parts that do not match this request's segment"

// eventTypeLastWriterClosed is the canonical event.type attribute value for LAST_WRITER_CLOSED
// events. The pending sync tracker has no event object of its own, so the recorder it is handed is
// pre-bound to this value (see NewManager) — keeping its labels identical to dispatchLastWriterClosed.
var eventTypeLastWriterClosed = beewatch.V2Event_LAST_WRITER_CLOSED.String()

// dispatchAction and dispatchReason are the bounded vocabularies for the "action" and "reason"
// attributes on remote.dispatch.results. Typed constants keep the label space enumerated in one
// place and prevent a stray string literal from silently creating a new metric series. event.type
// is deliberately left a plain string since its values come from beewatch.V2Event_Type.String()
// (including arbitrary unhandled types in the default dispatch branch).
type (
	dispatchAction string
	dispatchReason string
)

const (
	actionSubmitted dispatchAction = "submitted"
	actionQueued    dispatchAction = "queued"
	actionDeferred  dispatchAction = "deferred"
	actionSkipped   dispatchAction = "skipped"
	actionError     dispatchAction = "error"
)

const (
	// OPEN_BLOCKED (automatic restore) reasons.
	reasonEntryLookupFailed  dispatchReason = "entry_lookup_failed"
	reasonDataStateUnknown   dispatchReason = "data_state_unknown"
	reasonStateNotRestorable dispatchReason = "state_not_restorable"
	reasonStubUnreadable     dispatchReason = "stub_unreadable"
	// LAST_WRITER_CLOSED (automatic sync) reasons recorded when the event is first handled.
	reasonConfigUnavailable dispatchReason = "config_unavailable"
	reasonAutosyncDisabled  dispatchReason = "autosync_disabled"
	reasonNoRemoteTargets   dispatchReason = "no_remote_targets"
	// LAST_WRITER_CLOSED reasons recorded later, when the deferred upload is actually submitted.
	reasonFileInUse          dispatchReason = "file_in_use"
	reasonAlreadyHandled     dispatchReason = "already_handled"
	reasonBlockedByFailedJob dispatchReason = "blocked_by_failed_job"
	reasonBlockedByActiveJob dispatchReason = "blocked_by_active_job"
	// Shared / generic reasons. path_not_exists is recorded both when the file is already gone at
	// dispatch time (LAST_WRITER_CLOSED) and when it is deleted before the deferred upload runs.
	reasonPathNotExists dispatchReason = "path_not_exists"
	reasonSubmitFailed  dispatchReason = "submit_failed"
	reasonOK            dispatchReason = "ok"
	reasonUnhandledType dispatchReason = "unhandled_type"
)

// dispatchResultRecorder records the result of acting on a dispatched event. The pending sync
// tracker is handed one pre-bound to the LAST_WRITER_CLOSED event type so it stays free of any
// metrics/attribute knowledge and simply reports a semantic outcome.
type dispatchResultRecorder func(action dispatchAction, reason dispatchReason)

// managerMetrics holds the OTel instruments used to report job manager metrics.
type managerMetrics struct {
	jobRequests metric.Int64Counter
	jobTerminal metric.Int64Counter
	jobDuration metric.Float64Histogram
	jobActive   metric.Int64Counter
	// dispatchResults counts the result of acting on each file system event that passed the
	// dispatcher's gate, broken down by the "event.type", "action", and "reason" attributes. The
	// accept/reject decision itself is owned by the dispatch package's "*.dispatch.events" metric;
	// this records what the handler actually did (and why), with error paths first-class.
	dispatchResults metric.Int64Counter
}

// Register custom types for serialization/deserialization via Gob when the
// package is initialized.
func init() {
	gob.Register(&Job{})
	gob.Register(&Segment{})
}

type Config struct {
	PathDBPath string `mapstructure:"path-db"`
	// StateRoot is the directory, relative to the BeeGFS mount point, where bulk operations persist
	// the state a builder job needs to resume after a reschedule, crash or restart.
	StateRoot string `mapstructure:"state-root"`
	// Deprecated: no longer used. Retained so configuration files that still set it continue to
	// parse, because configuration is decoded with UnmarshalExact which rejects unknown keys.
	RequestQueueDepth   int `mapstructure:"request-queue-depth"`
	MinJobEntriesPerRST int `mapstructure:"min-job-entries-per-rst"`
	MaxJobEntriesPerRST int `mapstructure:"max-job-entries-per-rst"`
}

type Manager struct {
	log       *logger.Logger
	wg        sync.WaitGroup
	ctx       context.Context
	ctxCancel context.CancelFunc
	config    Config
	// pathStore is the store where entries for file system paths with jobs
	// are kept. This store keeps a mapping of paths to Job(s). Note the inner
	// map is a map of Job IDs to jobs (not RST IDs to jobs) so we can retain
	// a configurable number of historical jobs for each path+RST combo.
	pathStore *kvstore.MapStore[map[string]*Job]
	// A pointer to an initialized/started worker manager.
	workerManager *workermgr.Manager
	// function to release the file's access locks when no longer needed.
	releaseUnusedFileLockFn releaseUnusedFileLockFn
	readContentLock         readContentLockFn
	metrics                 managerMetrics
	// pendingSync holds files that received V2Event_LAST_WRITER_CLOSED and are waiting out their
	// per-entry cooldown before an UPLOAD job is submitted.
	pendingSync *pendingSyncTracker
	// pendingSyncGaugeReg is the registration for the remote.dispatch.pending_sync observable gauge
	// callback; it is unregistered on Stop().
	pendingSyncGaugeReg metric.Registration
	// cancelsMu guards cancelsInFlight.
	cancelsMu sync.Mutex
	// cancelsInFlight names the CANCELLING jobs whose cancel is running, see pendingCancel. A
	// CANCELLING job missing from it belongs to a cancel that stopped before it decided how the
	// job ends, for example because remote restarted. The job's last report ends it, see
	// finishOrphanedCancel, or the next cancel of the job takes it over, see joinCancel.
	cancelsInFlight map[cancelKey]struct{}
}

type managerOptConfig struct {
	releaseUnusedFileLockFn releaseUnusedFileLockFn
}
type managerOpt func(*managerOptConfig)

// Should only be used for testing.
func withIgnoreReleaseUnusedFileLockFn() managerOpt {
	return func(cfg *managerOptConfig) {
		cfg.releaseUnusedFileLockFn = func(path string, jobs map[string]*Job) (bool, error) {
			return false, nil
		}
	}
}

// NewManager initializes and returns a new Job manager. Start() must be called before the returned
// Manager can be used.
func NewManager(log *logger.Logger, config Config, workerManager *workermgr.Manager, managerOpts ...managerOpt) *Manager {
	log = log.With(zap.String("component", path.Base(reflect.TypeFor[Manager]().PkgPath())))
	meter := log.Meter("job")
	ctx, cancel := context.WithCancel(context.Background())
	cfg := &managerOptConfig{
		releaseUnusedFileLockFn: getDefaultReleaseUnusedFileLock(ctx),
	}
	for _, opt := range managerOpts {
		opt(cfg)
	}

	jobRequests, err := meter.Int64Counter("remote.job.requests",
		metric.WithDescription("Total job requests received"),
		metric.WithUnit("{job}"),
	)
	if err != nil {
		log.Warn("failed to create job requests counter, metrics will be no-ops", zap.Error(err))
	}
	jobTerminal, err := meter.Int64Counter("remote.job.terminal",
		metric.WithDescription("Jobs that reached a terminal state"),
		metric.WithUnit("{job}"),
	)
	if err != nil {
		log.Warn("failed to create job terminal counter, metrics will be no-ops", zap.Error(err))
	}
	jobDuration, err := meter.Float64Histogram("remote.job.duration",
		metric.WithDescription("Time from job creation to terminal state"),
		metric.WithUnit("s"),
	)
	if err != nil {
		log.Warn("failed to create job duration histogram, metrics will be no-ops", zap.Error(err))
	}
	jobActive, err := meter.Int64Counter("remote.job.active",
		metric.WithDescription("Number of times jobs entered each non-terminal state; use rate() for throughput or subtract remote.job.terminal from remote.job.requests for current active count"),
		metric.WithUnit("{job}"),
	)
	if err != nil {
		log.Warn("failed to create job active counter, metrics will be no-ops", zap.Error(err))
	}
	dispatchResults, err := meter.Int64Counter("remote.dispatch.results",
		metric.WithDescription("Result of acting on each file system event that passed the dispatcher gate, by event.type, action, and reason"),
		metric.WithUnit("{event}"),
	)
	if err != nil {
		log.Warn("failed to create dispatch results counter, metrics will be no-ops", zap.Error(err))
	}
	m := &Manager{
		log:                     log,
		ctx:                     ctx,
		ctxCancel:               cancel,
		config:                  config,
		workerManager:           workerManager,
		releaseUnusedFileLockFn: cfg.releaseUnusedFileLockFn,
		readContentLock:         rst.ReadContentLock,
		metrics: managerMetrics{
			jobRequests:     jobRequests,
			jobTerminal:     jobTerminal,
			jobDuration:     jobDuration,
			jobActive:       jobActive,
			dispatchResults: dispatchResults,
		},
	}

	// Deferred syncs are generated by Remote itself, so they carry no originating worker node.
	submitPendingSync := func(jr *beeremote.JobRequest) (*beeremote.JobResult, error) {
		return m.SubmitJobRequest(jr, "")
	}
	m.pendingSync = newPendingSyncTracker(log.Logger, submitPendingSync, func(action dispatchAction, reason dispatchReason) {
		m.recordDispatchResult(eventTypeLastWriterClosed, action, reason)
	})

	pendingSyncGauge, err := meter.Int64ObservableGauge("remote.dispatch.pending_sync",
		metric.WithDescription("Files awaiting their cooldown before an automatic upload is submitted"),
		metric.WithUnit("{file}"),
	)
	if err != nil {
		log.Warn("failed to create pending sync gauge, metrics will be no-ops", zap.Error(err))
	}
	// RegisterCallback only errors on a nil callback / zero instruments / cross-meter instruments,
	// none of which apply here (mirrors scheduler.go).
	m.pendingSyncGaugeReg, _ = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(pendingSyncGauge, int64(m.pendingSync.pendingCount()))
		return nil
	}, pendingSyncGauge)

	return m
}

// Start initializes the path database, then starts a goroutine running the scheduler that syncs
// files with their remote targets once their cooldown period expires. The goroutine closes the path
// database when the manager is stopped.
func (m *Manager) Start() error {
	pathDBOpts := badger.DefaultOptions(m.config.PathDBPath)
	pathDBOpts = pathDBOpts.WithLogger(logger.NewBadgerLoggerBridge("pathDB", m.log.Logger))
	pathStore, closePathDB, err := kvstore.NewMapStore[map[string]*Job](pathDBOpts)
	if err != nil {
		return fmt.Errorf("unable to setup paths DB: %w", err)
	}
	m.pathStore = pathStore

	m.log.Info("now accepting job requests and work responses")
	m.wg.Go(func() {
		// Run blocks until m.ctx is cancelled.
		m.pendingSync.Run(m.ctx)
		m.log.Info("shutting down because the app is shutting down")
		if err := closePathDB(); err != nil {
			m.log.Error("encountered an error shutting down JobMgr", zap.Error(err))
		}
	})
	return nil
}

// recordDispatchResult increments the dispatch results counter for the result of acting on a
// single event. eventType is the beewatch V2Event_Type name (e.g. "OPEN_BLOCKED"), action is what
// the handler did, and reason is the specific cause. It is the single place that builds the
// attribute set and emits the metric; the pending sync tracker routes through it via a
// dispatchResultRecorder closure.
func (m *Manager) recordDispatchResult(eventType string, action dispatchAction, reason dispatchReason) {
	m.metrics.dispatchResults.Add(context.Background(), 1, metric.WithAttributes(
		attrEventType.String(eventType),
		attrAction.String(string(action)),
		attrReason.String(string(reason)),
	))
}

func (m *Manager) GetEventDispatchFunc(ctx context.Context, log *zap.Logger) dispatch.DispatchFunc {
	log = log.With(zap.String("component", "eventDispatcher"))
	return func(event *beewatch.Event) bool {
		// The dispatcher ensures we receive V2 events.
		e := event.EventData.(*beewatch.Event_V2)
		switch e.V2.Type {
		case beewatch.V2Event_OPEN_BLOCKED:
			return m.dispatchOpenBlocked(ctx, log, e.V2)
		case beewatch.V2Event_LAST_WRITER_CLOSED:
			return m.dispatchLastWriterClosed(ctx, log, e.V2)
		default:
			log.Debug("filtered out event type (ignoring)", zap.Any("type", e.V2.GetType()), zap.Any("seq", event.SeqId))
			m.recordDispatchResult(e.V2.GetType().String(), actionSkipped, reasonUnhandledType)
			return false
		}
	}
}

func (m *Manager) dispatchOpenBlocked(ctx context.Context, log *zap.Logger, e *beewatch.V2Event) bool {
	path := e.GetPath()
	eventType := e.GetType().String()

	log.Debug("detected a blocked open event, checking if the stub file is eligible for automatic restore",
		zap.String("path", path), zap.Any("type", e.GetType()))

	entryInfo, err := entry.GetEntry(ctx, nil, entry.GetEntriesCfg{}, path)
	if err != nil {
		log.Warn("skipping automatic restore as the stub file's data state could not be determined", zap.String("path", path), zap.Error(err))
		m.recordDispatchResult(eventType, actionError, reasonEntryLookupFailed)
		return false
	}

	if entryInfo.Entry.Details == nil {
		log.Warn("skipping automatic restore as the stub file's data state could not be determined", zap.String("path", path), zap.Error(entryInfo.Entry.EntryInfoPopulated))
		m.recordDispatchResult(eventType, actionError, reasonDataStateUnknown)
		return false
	}

	if !(entryInfo.Entry.Details.FileState.GetDataState() == beegfs.DataStateAutoRestore ||
		entryInfo.Entry.Details.FileState.GetDataState() == beegfs.DataStateDelayedRestore) {
		log.Debug("stub file's data state does not allow an automatic restore",
			zap.String("path", path), zap.Any("dataState", entryInfo.Entry.Details.FileState.GetDataState()))
		m.recordDispatchResult(eventType, actionSkipped, reasonStateNotRestorable)
		return false
	}

	// If a restore is currently in progress this will fail for "stub file is malformed". If a
	// restore was already requested but not yet started, then the job submission below is
	// rejected. We could add a dedupe map here, but if we set to short a TTL duplicates will
	// slip through anyway, and too long and we might suppress legitimate retries after a failed
	// restore or scenarios where a file was offloaded/restored/offloaded (weird, but possible).
	// We already have a three layer defense against races between the data state check,
	// GetStubContents failure, and SubmitJobRequest rejecting duplicate requests, no need to
	// add extra complexity.
	id, url, err := m.GetStubContents(path)
	if err != nil {
		log.Debug("skipping automatic restore as the stub file's contents could not be retrieved", zap.String("path", path), zap.Error(err))
		m.recordDispatchResult(eventType, actionError, reasonStubUnreadable)
		return false
	}

	// Remote generated this request itself, so there is no originating worker node.
	result, err := m.SubmitJobRequest(&beeremote.JobRequest{
		Path:                path,
		Priority:            1,
		RemoteStorageTarget: id,
		Type: &beeremote.JobRequest_Sync{
			Sync: &flex.SyncJob{
				Operation:  flex.SyncJob_DOWNLOAD,
				RemotePath: url,
				// Overwrite=false is intentional to avoid a race where a file was restored or
				// otherwise overwritten prior to this job getting a chance to execute. The system
				// is already designed to safely permit downloading offloaded files.
				Overwrite: false,
			},
		},
	}, "")
	if err != nil {
		log.Debug("unable to create sync job to restore the specified stub file's contents", zap.String("path", path), zap.Error(err))
		m.recordDispatchResult(eventType, actionError, reasonSubmitFailed)
		return false
	}

	log.Debug("stub file restore triggered", zap.Any("result", result))
	m.recordDispatchResult(eventType, actionSubmitted, reasonOK)
	return true
}

// dispatchLastWriterClosed queues a deferred sync for the file. It does not submit the job
// directly — it just hands the path to the pending sync tracker, which holds it for
// CoolDownPeriod and then attempts SubmitJobRequest. If the file is still in active use when the
// cooldown elapses, the meta will reject the access-flag transition with OpsErr_INUSE and the
// tracker will retry after another cooldown.
func (m *Manager) dispatchLastWriterClosed(ctx context.Context, log *zap.Logger, e *beewatch.V2Event) bool {
	path := e.GetPath()
	eventType := e.GetType().String()

	log.Debug("detected a last writer closed event, checking if the file is eligible for automatic sync",
		zap.String("path", path), zap.Any("type", e.GetType()))

	entryInfo, err := entry.GetEntry(ctx, nil, entry.GetEntriesCfg{}, path)
	if err != nil {
		if errors.Is(err, beegfs.OpsErr_PATHNOTEXISTS) {
			m.recordDispatchResult(eventType, actionSkipped, reasonPathNotExists)
			return false
		}
		log.Warn("skipping automatic sync as the file's remote configuration could not be determined", zap.String("path", path), zap.Error(err))
		m.recordDispatchResult(eventType, actionError, reasonConfigUnavailable)
		return false
	}

	if entryInfo.Entry.Details == nil {
		log.Warn("skipping automatic sync as the file's remote configuration could not be determined", zap.String("path", path), zap.Error(entryInfo.Entry.EntryInfoPopulated))
		m.recordDispatchResult(eventType, actionError, reasonConfigUnavailable)
		return false
	}

	if entryInfo.Entry.Details.Remote.CoolDownPeriod == 0 {
		log.Debug("automatic sync not enabled for file (cooldown is zero)", zap.String("path", path))
		m.recordDispatchResult(eventType, actionSkipped, reasonAutosyncDisabled)
		return false
	}

	if len(entryInfo.Entry.Details.Remote.RSTIDs) == 0 {
		log.Debug("automatic sync not possible (no RSTs configured)", zap.String("path", path))
		m.recordDispatchResult(eventType, actionSkipped, reasonNoRemoteTargets)
		return false
	}

	cooldown := stdtime.Duration(entryInfo.Entry.Details.Remote.CoolDownPeriod) * stdtime.Second
	m.pendingSync.Mark(path, cooldown, entryInfo.Entry.Details.Remote.RSTIDs)
	m.recordDispatchResult(eventType, actionQueued, reasonOK)
	log.Debug("automatic sync queued",
		zap.String("path", path), zap.Duration("cooldown", cooldown))
	return true
}

func (m *Manager) GetJobs(ctx context.Context, request *beeremote.GetJobsRequest, responses chan<- *beeremote.GetJobsResponse) error {

	defer close(responses)

	getJobResults := func(job *Job) *beeremote.JobResult {
		workRequests := make([]*flex.WorkRequest, 0)
		workResults := make([]*beeremote.JobResult_WorkResult, 0)
		if request.GetIncludeWorkRequests() {
			workRequests = rst.RecreateWorkRequests(job.Get(), job.GetSegments())
		}

		if request.GetIncludeWorkResults() {
			for _, wr := range job.WorkResults {
				workResult := beeremote.JobResult_WorkResult_builder{
					Work:         wr.WorkResult,
					AssignedNode: wr.AssignedNode,
					AssignedPool: string(wr.AssignedPool),
				}.Build()
				workResults = append(workResults, workResult)
			}
		}
		return beeremote.JobResult_builder{
			Job:          job.Get(),
			WorkRequests: workRequests,
			WorkResults:  workResults,
		}.Build()
	}

	switch request.WhichQuery() {
	case beeremote.GetJobsRequest_ByJobIdAndPath_case:
		if request.GetByJobIdAndPath().GetJobId() == "" || request.GetByJobIdAndPath().GetPath() == "" {
			return fmt.Errorf("to query by job ID and path, both must be specified")
		}

		pathEntry, err := m.pathStore.GetEntry(request.GetByJobIdAndPath().GetPath())
		if err != nil {
			return err
		}

		job, ok := pathEntry.Value[request.GetByJobIdAndPath().GetJobId()]
		if !ok {
			return fmt.Errorf("job ID %s does not exist for path %s", request.GetByJobIdAndPath().GetJobId(), request.GetByJobIdAndPath().GetPath())
		}

		responses <- beeremote.GetJobsResponse_builder{
			Path: request.GetByJobIdAndPath().GetPath(),
			Results: []*beeremote.JobResult{
				getJobResults(job),
			},
		}.Build()
		return nil

	case beeremote.GetJobsRequest_ByExactPath_case:
		pathEntry, err := m.pathStore.GetEntry(request.GetByExactPath())
		if err != nil {
			return err
		}

		jobResults := []*beeremote.JobResult{}
		for _, job := range pathEntry.Value {
			jobResults = append(jobResults, getJobResults(job))
		}

		responses <- beeremote.GetJobsResponse_builder{
			Path:    request.GetByExactPath(),
			Results: jobResults,
		}.Build()
		return nil

	case beeremote.GetJobsRequest_ByPathPrefix_case:
		// For path prefix use iterate over each matching path and split the jobs for each path into
		// separate responses. This ensures we don't run out of memory and can efficiently stream
		// back as many jobs as the user wants (including all jobs if the prefix was "/").
		nextEntry, cleanupEntries, err := m.pathStore.GetEntries(kvstore.WithKeyPrefix(request.GetByPathPrefix()))
		if err != nil {
			return err
		}
		defer cleanupEntries()

	sendResponses:
		for {
			select {
			case <-ctx.Done():
				break sendResponses
			default:
				entry, err := nextEntry()
				if err != nil {
					return err
				}
				if entry == nil {
					break sendResponses
				}

				respForPath := beeremote.GetJobsResponse_builder{
					Path:    entry.Key,
					Results: make([]*beeremote.JobResult, 0, len(entry.Entry.Value)),
				}.Build()

				for _, job := range entry.Entry.Value {
					respForPath.SetResults(append(respForPath.GetResults(), getJobResults(job)))
				}
				responses <- respForPath
			}
		}
		return nil
	}

	return fmt.Errorf("no query parameters provided (to get all jobs use '/' with the prefix path query type)")
}

// selectJobHistory picks lastJob, lastSyncedJob and the expired jobs from terminalJobs, the
// terminal jobs for one path and RST. It sorts terminalJobs newest first, in place.
//   - lastJob is the newest job, or nil when force is set.
//   - lastSyncedJob is the newest COMPLETED or OFFLOADED job and never expires.
//   - Above maxEntries jobs, all but the newest minEntries expire.
func selectJobHistory(terminalJobs []*Job, force bool, minEntries int, maxEntries int) (lastJob *Job, lastSyncedJob *Job, expiredJobs []*Job) {
	sort.Slice(terminalJobs, func(i, j int) bool {
		return terminalJobs[i].GetCreated().GetSeconds() > terminalJobs[j].GetCreated().GetSeconds()
	})

	expire := len(terminalJobs) > maxEntries
	for i, terminalJob := range terminalJobs {
		if i == 0 && !force {
			lastJob = terminalJob
		}

		if lastSyncedJob == nil {
			if state := terminalJob.GetStatus().GetState(); state == beeremote.Job_COMPLETED || state == beeremote.Job_OFFLOADED {
				lastSyncedJob = terminalJob
				continue
			}
		}

		if expire && i >= minEntries {
			expiredJobs = append(expiredJobs, terminalJob)
		}
	}
	return lastJob, lastSyncedJob, expiredJobs
}

// Takes a single job request and attempts to create and schedule a job for it. Returns an error if
// the job could not be created or there was a scheduling error. There are two main reasons we may
// not be able to create a job:
//
// (1) The provided request is invalid. For example the job type doesn't support the specified RST
// or the RST doesn't exist.
//
// (2) Some temporary condition makes the job request currently impossible. For example there is
// already an active job for the RST/path combo or there was an internal error retrieving or saving
// DB entries.
//
// If there was a scheduling error the job is still created, but the state will be CANCELLED if all
// work requests that may have been started are definitively cancelled and it is safe to submit
// another job, FAILED if there were any problems cleaning up that require manual intervention, or
// UNKNOWN if a sync node did not confirm that it stopped the work requests it was sent.
// If the response is not nil the status of the overall job and individual work requests should be
// reviewed to troubleshoot as errors are more general to guide the user on broad recovery steps.
// originNodeID is the worker node that submitted this request, or empty when the submitter is not a
// worker node. It is passed through to the worker manager as a hint for where to place the resulting
// work requests and has no effect on the job itself.
func (m *Manager) SubmitJobRequest(jr *beeremote.JobRequest, originNodeID string) (result *beeremote.JobResult, err error) {

	job, err := New(jr)
	if err != nil {
		return nil, fmt.Errorf("unable to generate job from job request: %w", err)
	}

	// Every job is submitted here, whatever sent it, and Remote owns the state root setting. So
	// this is the one place that can keep all jobs out of the bulk operation state.
	if rst.IsInStateRoot(jr.GetPath(), m.config.StateRoot) {
		return nil, fmt.Errorf("%w: path %s is inside the RST state root %s, which holds bulk operation state", rst.ErrJobNotAllowed, jr.GetPath(), rst.NormalizePath(m.config.StateRoot))
	}

	// Initialize reference types:
	_, pathEntry, commitAndReleasePath, err := m.pathStore.CreateAndLockEntry(
		job.Request.GetPath(),
		kvstore.WithAllowExisting(true),
		kvstore.WithValue(make(map[string]*Job)),
	)
	if err != nil && !errors.Is(err, kvstore.ErrEntryAlreadyExistsInDB) {
		return nil, fmt.Errorf("unable to create new entry for path %s while creating jobID %s: %w", job.Request.GetPath(), job.GetId(), err)
	}

	path := job.Request.GetPath()
	// replayed is set when this call answers with the job an earlier submission recorded. That job
	// already holds its own answer, and a replay must not record another.
	replayed := false
	defer func() {
		recordSubmitResponseStatus(pathEntry.Value, job, err)
		if failed := m.releaseLockAfterSubmit(path, jr, pathEntry.Value, job, replayed, err); failed != nil {
			result = failed
		}

		if commitErr := commitAndReleasePath(kvstore.WithDeleteEntry(len(pathEntry.Value) == 0)); commitErr != nil {
			m.log.Error("unable to commit path entry", zap.String("path", path), zap.Error(commitErr), zap.NamedError("answer", err))
			result = nil
			err = fmt.Errorf("unable to commit the outcome for path %s (the outcome was: %v): %w", path, err, commitErr)
		}
	}()

	// jobId is the caller's ID for this request's job, or empty if the caller left it to remote.
	var jobId string
	if jr.HasJobId() {
		parsed, err := uuid.Parse(jr.GetJobId())
		if err != nil {
			return nil, fmt.Errorf("%w: invalid job ID %q: %w", rst.ErrJobNotAllowed, jr.GetJobId(), err)
		}
		jobId = fmt.Sprint(parsed)
	} else if jr.GetReservation() != beeremote.JobRequest_NO_RESERVATION {
		return nil, fmt.Errorf("%w: a %s request must name the reserved job with job_id", rst.ErrJobNotAllowed, jr.GetReservation())
	}
	reservedJobId := jobId
	if jobId != "" {
		// The job this call builds carries the caller's ID from the start. A refused request that
		// is recorded to report a lock it could not release is then recorded under the ID its
		// submitter knows. A replay looks its earlier job up by it.
		job.Job.SetId(jobId)
	}

	isClaimedReservation := jr.GetReservation() == beeremote.JobRequest_CLAIM
	if isClaimedReservation {
		reserved, ok := pathEntry.Value[reservedJobId]
		if !ok {
			// Distinct from the state check below only so the message says there is no record. Both
			// are final, because a missing ID may belong to a job that was cancelled and deleted.
			err := fmt.Errorf("%w: no job %s exists for path %s", rst.ErrReservationMissing, reservedJobId, jr.GetPath())
			// The claimer may have changed the file for this claim, and no recorded job remains to
			// undo it. So the claim's own job undoes it. It is recorded only when that fails, so
			// it keeps the content lock and a cancel can retry the abort.
			m.cancelClaimedReservation(job, err)
			if job.GetStatus().GetState() == beeremote.Job_FAILED {
				pathEntry.Value[job.GetId()] = job
				return &beeremote.JobResult{Job: job.Get()}, err
			}
			return nil, err
		} else if !reserved.InReservedState() && reserved.Request.GetReservation() == beeremote.JobRequest_CLAIM {
			// A claim replaces the job's reserve request with itself, so this job was already
			// claimed. The caller is replaying a claim whose response it never received. Only a
			// claim that was accepted answers "already exists", which the caller treats as success.
			// Any other claim gets back the answer it got the first time.
			replayed = true
			if !submitRefused(reserved) {
				return &beeremote.JobResult{Job: reserved.Get()}, fmt.Errorf("%w: job %s for path %s was already claimed", rst.ErrJobAlreadyExists, reservedJobId, jr.GetPath())
			}
			return &beeremote.JobResult{Job: reserved.Get()}, storedSubmitError(reserved)
		} else if !reserved.InReservedState() {
			// The reservation was cancelled before this claim arrived, and that cancel ran the RST
			// abort. The claimer may have changed the file after it, so the abort runs again from
			// the reservation's request. It is safe to repeat.
			m.abortCancelledReservation(reserved)
			return nil, fmt.Errorf("%w: job %s for path %s is %s", rst.ErrJobNotReserved, reservedJobId, jr.GetPath(), reserved.GetStatus().GetState())
		} else if reserved.Request.GetRemoteStorageTarget() != jr.GetRemoteStorageTarget() {
			return nil, fmt.Errorf("rejecting claim of job %s because it is reserved for RST %d but the claim is for RST %d (this is probably a bug)", reservedJobId, reserved.Request.GetRemoteStorageTarget(), jr.GetRemoteStorageTarget())
		}
		job = reserved
		job.Request = jr
		job.Segments = nil
	} else if jr.GetReservation() == beeremote.JobRequest_RESERVE {
		if existing, ok := pathEntry.Value[reservedJobId]; ok {
			// The caller is replaying a reserve, either because it never received the response or
			// because its builder job was rescheduled and walked the path again. It gets the job back
			// in whatever state it reached, so it can resume from there. A job under this ID for
			// another RST, or one that is not a reservation, is a collision and is never replaced.
			isReservation := existing.Request.GetReservation() != beeremote.JobRequest_NO_RESERVATION
			if !isReservation || existing.Request.GetRemoteStorageTarget() != jr.GetRemoteStorageTarget() {
				return nil, fmt.Errorf("%w: job %s already exists for path %s in state %s", rst.ErrJobNotAllowed, reservedJobId, jr.GetPath(), existing.GetStatus().GetState())
			}
			replayed = true
			result := &beeremote.JobResult{Job: existing.Get()}
			switch {
			case existing.InReservedState():
				// Still waiting for its claim.
				return result, nil
			case existing.Request.GetReservation() == beeremote.JobRequest_CLAIM:
				// Already claimed. The caller gets the answer the claim got, so an accepted claim
				// answers nil and the caller can tell it from a reservation by the job's request.
				return result, storedSubmitError(existing)
			default:
				// Cancelled before anyone claimed it.
				return result, fmt.Errorf("%w: job %s for path %s is %s", rst.ErrJobNotReserved, reservedJobId, jr.GetPath(), existing.GetStatus().GetState())
			}
		}
	} else if jobId != "" {
		if existing, ok := pathEntry.Value[jobId]; ok {
			// The caller is replaying a request whose response it never received. It gets back the
			// job the first request recorded and the answer that request got.
			if isReplayOf(jr, existing) {
				replayed = true
				return beeremote.JobResult_builder{
					Job:          existing.Get(),
					WorkRequests: rst.RecreateWorkRequests(existing.Get(), existing.GetSegments()),
					WorkResults:  getProtoWorkResults(existing.WorkResults),
				}.Build(), storedSubmitError(existing)
			}
			return nil, fmt.Errorf("%w: job ID %s for path %s already names a job for a different request", rst.ErrJobNotAllowed, jobId, jr.GetPath())
		}
	}

	// lastJob answers a request the RST client found already complete or offloaded when it
	// records the same outcome (see outcomeRecordedBy). It never judges the file's current state.
	var lastJob *Job
	// lastSyncedJob is only a reference for the RST client such as the key a download reuses.
	var lastSyncedJob *Job
	if len(pathEntry.Value) != 0 {
		// Collect the terminal jobs for the request's remote target for garbage collection.
		terminalJobs := []*Job{}

		var conflictingJobs []*Job
		for _, existingJob := range pathEntry.Value {
			if existingJob == job {
				// Ignore reserved jobs that are being claimed and submitted.
				continue
			}

			if existingJob.InTerminalState() {
				if existingJob.Request.GetRemoteStorageTarget() == job.GetRequest().GetRemoteStorageTarget() {
					terminalJobs = append(terminalJobs, existingJob)
				}
			} else if job.ConflictsWith(existingJob) {
				conflictingJobs = append(conflictingJobs, existingJob)
			}

			if existingJob.Job.GetId() == job.GetId() {
				// Remote generates a random UUID when the caller gives no job ID. A caller-supplied
				// ID that matches an existing job was answered above as a replay or refused. So a
				// match here means a UUID collision or an inconsistent path entry, and probably a
				// bug.
				return nil, fmt.Errorf("rejecting job request because the generated job ID (%s) is the same as a existing job ID (%s) (probably there is a bug somewhere)", job.Id, existingJob.Job.GetId())
			}
		}

		var expiredJobs []*Job
		lastJob, lastSyncedJob, expiredJobs = selectJobHistory(terminalJobs, job.GetRequest().GetForce(), m.config.MinJobEntriesPerRST, m.config.MaxJobEntriesPerRST)
		for _, expiredJob := range expiredJobs {
			delete(pathEntry.Value, expiredJob.GetId())
		}

		var conflictErr error
		conflict := job.selectConflict(conflictingJobs)
		if conflict != nil {
			if isClaimedReservation {
				// A reservation refuses every later conflicting job and any conflicting job that
				// existed first would have refused the reservation. So a claim that finds a
				// conflict means the path entry is inconsistent.
				err := fmt.Errorf("%w: claim of reserved job %s conflicts with job %s in state %s (this is probably a bug)", rst.ErrJobNotAllowed, job.GetId(), conflict.job.GetId(), conflict.job.GetStatus().GetState())
				m.cancelClaimedReservation(job, err)
				return &beeremote.JobResult{Job: job.Get()}, err
			}

			if conflict.isReserved {
				conflictErr = rst.ErrJobBlockedByActiveJob
				if conflict.rstIdsMatch {
					conflictErr = rst.ErrJobNotAllowed
					m.log.Debug("a reserved job for this RST is blocking the request, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
				} else {
					m.log.Debug("a reserved job for another RST is blocking the request, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
				}
				return &beeremote.JobResult{Job: conflict.job.Get()}, conflictErr
			}

			if conflict.jobsMatch {
				if conflict.job.InCancellingState() {
					// The equivalent job is ending, so it is not the answer to this request. The
					// request can be retried once the cancel decides how the job ends.
					m.log.Debug("an equivalent job is being cancelled, so the requested job is blocked until the cancel ends", zap.Any("conflictingJob", conflict.job))
					conflictErr = fmt.Errorf("%w: job %s for RST %d is being cancelled for %s (retry once the cancel ends)", rst.ErrJobBlockedByActiveJob, conflict.job.GetId(), conflict.job.effectiveRST(), job.GetRequest().GetPath())
				} else if conflict.isActive {
					request := job.GetRequest()
					// Force asks for a new transfer. Reporting the active job as already existing
					// would hide that no new transfer started, so refuse the request instead.
					if request.GetForce() {
						m.log.Debug("rejecting forced job request because an equivalent active job already exists", zap.Any("conflictingJob", conflict.job))
						conflictErr = fmt.Errorf("%w: a job for RST %d is already active for %s (cancel or wait for it to complete first)", rst.ErrJobNotAllowed, conflict.job.effectiveRST(), request.GetPath())
					} else {
						m.log.Debug("an equivalent active job already exists for the requested job, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
						conflictErr = rst.ErrJobAlreadyExists
					}
				} else {
					m.log.Debug("an equivalent inactive job already exists for the requested job, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
					conflictErr = rst.ErrJobNotAllowed
				}
			} else {
				conflictErr = rst.ErrJobNotAllowed
				if conflict.rstIdsMatch {
					if conflict.isActive {
						m.log.Debug("an active job for this RST is blocking the requested path, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
						conflictErr = rst.ErrJobBlockedByActiveJob
					} else {
						m.log.Debug("an inactive job for this RST is blocking the requested path, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
					}
				} else if conflict.isActive {
					m.log.Debug("an active job for another RST is blocking the requested path, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
					conflictErr = rst.ErrJobBlockedByActiveJob
				} else {
					m.log.Debug("an inactive job for another RST is blocking the requested path, returning that job instead of creating a new one", zap.Any("conflictingJob", conflict.job))
				}
			}

			return beeremote.JobResult_builder{
				Job:          conflict.job.Get(),
				WorkRequests: rst.RecreateWorkRequests(conflict.job.Get(), conflict.job.GetSegments()),
				WorkResults:  getProtoWorkResults(conflict.job.WorkResults),
			}.Build(), conflictErr
		}
	}

	if jr.GetReservation() == beeremote.JobRequest_RESERVE {
		job.Job.SetId(reservedJobId)
		job.Job.GetStatus().SetState(beeremote.Job_RESERVED)
		job.Job.GetStatus().SetMessage("reserved")
		pathEntry.Value[reservedJobId] = job
		return &beeremote.JobResult{Job: job.Get()}, nil
	}

	var rstClient rst.Provider
	var jobSubmission workermgr.JobSubmission
	if jr.HasGenerationStatus() {
		status := jr.GetGenerationStatus()
		var ok bool
		if rstClient, ok = m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]; !ok {
			// A FAILED_PRECONDITION with an unknown rstId means the builder encountered a file
			// whose RST config references an rstId that no longer exists (or never did). Treat it
			// as ErrJobFailedPrecondition so the job gets the error rather than rejected.
			if status.GetState() == beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION {
				err = fmt.Errorf("%w: %s", rst.ErrJobFailedPrecondition, status.Message)
			} else {
				err = fmt.Errorf("rejecting job because the requested RST does not exist: %d", job.Request.GetRemoteStorageTarget())
				if isClaimedReservation {
					m.cancelClaimedReservation(job, err)
					return &beeremote.JobResult{Job: job.Get()}, err
				}
				return nil, err
			}
		} else {
			switch status.GetState() {
			case beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE:
				// ParseDataTime will return the parsed mtime or a zero-mtime. Either way we should
				// mark the job as complete so ignore the err.
				mtime, _ := smithytime.ParseDateTime(status.Message)
				err = rst.GetErrJobAlreadyCompleteWithMtime(mtime)
			case beeremote.JobRequest_GenerationStatus_ALREADY_OFFLOADED:
				err = rst.ErrJobAlreadyOffloaded
			case beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION:
				err = fmt.Errorf("%w: %s", rst.ErrJobFailedPrecondition, status.Message)
			case beeremote.JobRequest_GenerationStatus_ERROR:
				err = errors.New(status.Message)
			default:
				err = fmt.Errorf("failure occurred while generating job request and the state is unknown: %s", status.Message)
			}
		}
	} else {
		var ok bool
		if rstClient, ok = m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]; !ok {
			err = fmt.Errorf("rejecting job because the requested RST does not exist: %d", job.Request.GetRemoteStorageTarget())
			if isClaimedReservation {
				m.cancelClaimedReservation(job, err)
				return &beeremote.JobResult{Job: job.Get()}, err
			}
			return nil, err
		}

		nodeType := workermgr.NodeTypeForJobRequest(job.Request)
		availableWorkers := m.workerManager.AvailableWorkers(nodeType)
		jobSubmission, err = job.GenerateSubmission(m.ctx, lastSyncedJob, rstClient, availableWorkers)
	}

	// Only remote's conflict check above answers ErrJobAlreadyExists, and it returns the active
	// equivalent job along with it. Generating work requests can't name that job. Passed on, the
	// error would make remote answer EXISTING with no such job, and a sync node counts EXISTING as
	// success for a claim. So the sentinel is dropped from the error and the request fails as a bug.
	if errors.Is(err, rst.ErrJobAlreadyExists) {
		m.log.Error("generating work requests returned ErrJobAlreadyExists, which only the conflict check may return (this is a bug)", zap.String("path", jr.GetPath()), zap.Uint32("rstId", jr.GetRemoteStorageTarget()), zap.Error(err))
		err = fmt.Errorf("generating work requests for RST %d returned an answer only the conflict check may return (this is a bug): %s", jr.GetRemoteStorageTarget(), err.Error())
	}

	if err != nil {
		if errors.Is(err, rst.ErrJobAlreadyOffloaded) {
			m.log.Debug("Offload is already complete", zap.Any("job", lastJob), zap.Any("err", err))

			if !job.outcomeRecordedBy(lastJob, beeremote.Job_OFFLOADED, stdtime.Time{}) {
				status := job.GetStatus()
				status.State = beeremote.Job_OFFLOADED
				status.Message = "job already offloaded (detailed work requests/results are not available)"
				pathEntry.Value[job.GetId()] = job
				return beeremote.JobResult_builder{
					Job:          job.Get(),
					WorkRequests: []*flex.WorkRequest{},
					WorkResults:  []*beeremote.JobResult_WorkResult{},
				}.Build(), err
			}

			return beeremote.JobResult_builder{
				Job:          lastJob.Get(),
				WorkRequests: rst.RecreateWorkRequests(lastJob.Get(), lastJob.GetSegments()),
				WorkResults:  getProtoWorkResults(lastJob.WorkResults),
			}.Build(), err
		} else if errors.Is(err, rst.ErrJobAlreadyComplete) {
			m.log.Debug("requested job is already complete", zap.Any("job", lastJob), zap.Any("err", err))

			mtimeErr, hasMtime := errors.AsType[*rst.MtimeErr](err)
			var mtime stdtime.Time
			if hasMtime {
				mtime = mtimeErr.Mtime()
			}

			if !job.outcomeRecordedBy(lastJob, beeremote.Job_COMPLETED, mtime) {
				status := job.GetStatus()
				status.State = beeremote.Job_COMPLETED
				status.Message = "completed without a data transfer because the local and remote state of this entry match (detailed work requests/results are not available)"

				if hasMtime {
					pbMtime := timestamppb.New(mtime)
					job.SetStartMtime(pbMtime)
					job.SetStopMtime(pbMtime)
				} else {
					status.Message += "; file mtime is not available! This is a bug"
				}

				pathEntry.Value[job.GetId()] = job
				return beeremote.JobResult_builder{
					Job:          job.Get(),
					WorkRequests: []*flex.WorkRequest{},
					WorkResults:  []*beeremote.JobResult_WorkResult{},
				}.Build(), err
			}

			return beeremote.JobResult_builder{
				Job:          lastJob.Get(),
				WorkRequests: rst.RecreateWorkRequests(lastJob.Get(), lastJob.GetSegments()),
				WorkResults:  getProtoWorkResults(lastJob.WorkResults),
			}.Build(), err
		} else {
			// Create a failed job submission. It is important for errors to be submitted otherwise job
			// requests walk files or objects in a directory or prefix will not have a record for the
			// failure. Failing to do this will leave user's with the previous recorded state which may
			// be complete, failed, or non-existent; each state will like result in confusion.
			status := job.GetStatus()
			status.Message = err.Error()
			beeremoteJob := job.Get()
			if isClaimedReservation {
				// The claimer's changes for this request are undone here, while the path entry is
				// held and before the release at the end of the submit.
				m.cancelClaimedReservation(job, err)
			} else if errors.Is(err, rst.ErrJobFailedPrecondition) {
				status.SetState(beeremote.Job_CANCELLED)
			} else {
				status.SetState(beeremote.Job_FAILED)
			}
			pathEntry.Value[job.GetId()] = job
			return beeremote.JobResult_builder{
				Job:          beeremoteJob,
				WorkRequests: rst.RecreateWorkRequests(beeremoteJob, job.GetSegments()),
				WorkResults:  getProtoWorkResults(job.WorkResults),
			}.Build(), err
		}
	}

	// At this point we have a properly formed job request that should be runnable barring any
	// transient issues. Details errors from this point onwards should be indicated by the job
	// status. We don't plan to allow jobs to be submitted asynchronously, so if there are any
	// errors scheduling also return an error to the caller so they know to fix whatever prevented
	// the job from being scheduled before trying again.
	pathEntry.Value[job.GetId()] = job
	jobSubmission.OriginNode = originNodeID
	job.WorkResults, job.Status, err = m.workerManager.SubmitJob(jobSubmission)

	status := job.GetStatus()
	state := status.GetState()
	message := status.GetMessage()
	switch state {
	case beeremote.Job_FAILED:
		// No work request is still running, so it is safe to abort the job. Each result says
		// whether its request may have written (see Job.workResultsForRST). A request a node
		// accepted just now has not, because remote has not let it start yet.
		if completeErr := m.completeJob(job, rstClient, true); completeErr != nil {
			job.Status.SetMessage(appendMessage(message, "error requesting the RST abort this job (cancel the job to try again): "+completeErr.Error()))
		} else {
			job.Status.SetState(beeremote.Job_CANCELLED)
			job.Status.SetMessage(appendMessage(message, "successfully aborted"))
		}
	case beeremote.Job_UNKNOWN:
		// One or more work requests could not be cancelled so a worker may still be acting on this
		// path; so don't abort the job.
	default:
		if !isTerminalState(state) {
			m.metrics.jobActive.Add(context.Background(), 1, metric.WithAttributes(attrState.String(jobStateString(state)), attrRSTID.Int(int(job.Request.GetRemoteStorageTarget()))))
		}
	}

	// A crash before the path entry is committed leaves work requests on nodes that remote has no
	// record of. They write nothing: each asks remote to start first, and remote answers NotFound
	// for a job it never committed (see refuseStart). The node then discards the request.

	m.log.Debug("created job", zap.Any("job", job))

	workRequests := rst.RecreateWorkRequests(job.Get(), job.GetSegments())
	m.metrics.jobRequests.Add(context.Background(), 1)
	return beeremote.JobResult_builder{
		Job:          job.Get(),
		WorkRequests: workRequests,
		WorkResults:  getProtoWorkResults(job.WorkResults),
	}.Build(), err
}

// UpdatePaths iterates over path entries with the specified request prefix and attempts to apply
// the requested update to each path using UpdateJobs. The result for each path is returned on the
// responses channel. Blocks and only returns once all paths have been updated, or if a fatal error
// occurs. It is the responsibility of the caller to setup a separate goroutine to asynchronously
// process responses.
func (m *Manager) UpdatePaths(ctx context.Context, request *beeremote.UpdatePathsRequest, responses chan<- *beeremote.UpdatePathsResponse) error {

	defer close(responses)

	// Similar approach as used to get the results for multiple paths.
	nextEntry, cleanupEntries, err := m.pathStore.GetEntries(kvstore.WithKeyPrefix(request.GetPathPrefix()))
	if err != nil {
		return err
	}
	defer cleanupEntries()

	for ctx.Err() == nil {
		entry, err := nextEntry()
		if err != nil {
			return err
		}
		if entry == nil {
			break
		}

		request.GetRequestedUpdate().SetPath(entry.Key)
		resp, err := m.UpdateJobs(request.GetRequestedUpdate())
		if err != nil {
			return err
		}

		if ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case responses <- &beeremote.UpdatePathsResponse{
				Path:         entry.Key,
				UpdateResult: resp}:
			}
		}
	}
	return nil
}

// UpdateJobs will attempt to update the specified job(s) and any associated work requests for a
// single path, optionally filtering jobs by remote target ID and/or job ID. UpdateJobs is
// idempotent, so it can be called multiple times to verify a job is updated, for example if there
// was an issue cancelling some of a job's work requests.
//
// An error is only returned if the specified path does not exist in the DB, or for other internal
// errors (such as a DB connection issues) occurs updating any of the specified job(s).
//
// If the state of one or more jobs could not be updated then the response will be !ok. The response
// message will indicate any jobs who's state remains unchanged because the new state was invalid,
// for example trying to delete a job that is not complete. The status message on individual jobs is
// updated if the job state was updated, but not to the desired new state, for example if a job was
// cancelled but the work requests could not be cancelled. Note in some cases the response may be ok
// but the message contains warnings, for example trying to delete a completed job when the force
// update flag is not set.
//
// The response will also be !ok when updating a single job by its job ID, if the job ID does not
// exist for this path or the job ID exists but is not for one of the specified remote targets.
//
// When force update != true, when updating jobs by path or ID, completed jobs are ignored and do
// not affect if the response is ok, but a warning will always be logged in the response message.
//
// Note if an internal error occurs updating a job, no response is returned. At this time internal
// errors are not recorded on the status of the job or saved in the database as this would likely
// lead to inconsistent behavior considering most internal errors are likely database issues that
// would cause the status not to be actually updated. As a result while the actual status of the job
// may be indeterminate, the status recorded in the database should reflect the previous state,
// ensuring UpdateJobs can be called multiple times once any internal issues are resolved. A cancel is
// the exception: it commits CANCELLING before it asks the nodes to stop. If its last step then
// fails, the database holds CANCELLING and the nodes were already asked. The next cancel takes the
// job over (see joinCancel), so retrying still works. Generally
// internal errors should just be logged or returned to the user when handling interactive requests,
// and the typical recovery path is to retry.
//
// Allowed state changes:
//
//	UNASSIGNED/SCHEDULED/RUNNING/STALLED/PAUSED/FAILED => CANCEL
//	CANCELLED => DELETE / CANCEL
//	COMPLETED => DELETE / CANCEL // only if ForceUpdate==true
//	OFFLOADED => DELETE / CANCEL // only if ForceUpdate==true
func (m *Manager) UpdateJobs(jobUpdate *beeremote.UpdateJobsRequest) (*beeremote.UpdateJobsResponse, error) {
	if jobUpdate.GetNewState() == beeremote.UpdateJobsRequest_UNSPECIFIED {
		return nil, fmt.Errorf("no new job state specified (probably this indicates a bug in the caller)")
	}

	path := jobUpdate.GetPath()
	pathEntry, releasePath, err := m.pathStore.GetAndLockEntry(path)
	if err != nil {
		return nil, fmt.Errorf("error getting jobs for path %s: %w", path, err)
	}

	// WARNING: releasePath() is not called using a defer so we can adjust how it is called below
	// depending if the path entry should be deleted. Use caution when adding additional returns.

	// If we've been asked to delete jobs, after we verify they are in a terminal state and
	// deletion is allowed, we'll mark them for deletion.
	var jobsSafeToDelete []string

	// response contains results from updates that occur in this function from this point onwards.
	response := beeremote.UpdateJobsResponse_builder{
		// If updating any job fails this should be set to false.
		Ok: true,
		// If the state of any job remains unchanged, this message will indicate why.
		Message: "",
		Results: make([]*beeremote.JobResult, 0),
	}.Build()

	// targets are the IDs of the jobs to update, in the order their results are returned.
	var targets []string
	if jobUpdate.HasJobId() {
		// Just check if a single job for this path needs to be updated:
		if job, ok := pathEntry.Value[jobUpdate.GetJobId()]; ok {
			if jobUpdate.GetRemoteTargets() == nil || jobUpdate.GetRemoteTargets()[job.GetRequest().GetRemoteStorageTarget()] {
				targets = append(targets, job.GetId())
			} else {
				response.SetOk(false)
				response.SetMessage(fmt.Sprintf("job ID %s for path %s is not for any of the specified remote targets %+v", jobUpdate.GetJobId(), path, jobUpdate.GetRemoteTargets()))
			}
		} else {
			response.SetOk(false)
			response.SetMessage(fmt.Sprintf("job ID %s does not exist for path %s", jobUpdate.GetJobId(), path))
		}
	} else {
		// Otherwise check all the jobs for this path to see if they need an update:
		for _, job := range pathEntry.Value {
			if jobUpdate.GetRemoteTargets() != nil && !jobUpdate.GetRemoteTargets()[job.GetRequest().GetRemoteStorageTarget()] {
				continue
			}
			targets = append(targets, job.GetId())
		}
	}

	// recordResult adds the outcome of one job's update to the response. Results are kept in the
	// order of targets, because a cancel that waits for the nodes records its result last.
	results := make([]*beeremote.JobResult, len(targets))
	recordResult := func(index int, job *Job, success bool, safeToDelete bool, message string) {
		// If anything goes wrong the overall response should be !ok. If the response is already !ok
		// from some other job, don't overwrite it:
		response.SetOk(success && response.GetOk())
		if message != "" {
			response.SetMessage(appendMessage(response.GetMessage(), message))
		}
		// Only if the user requested a deletion and the job is safe to delete mark it for deletion:
		if jobUpdate.GetNewState() == beeremote.UpdateJobsRequest_DELETED && safeToDelete {
			jobsSafeToDelete = append(jobsSafeToDelete, job.GetId())
		}
		// We must always return results.
		results[index] = beeremote.JobResult_builder{
			Job:          job.Get(),
			WorkRequests: rst.RecreateWorkRequests(job.Get(), job.GetSegments()),
			WorkResults:  getProtoWorkResults(job.WorkResults),
		}.Build()
	}

	var pending []*pendingCancel
	pendingIndex := make(map[string]int)
	for i, jobID := range targets {
		job := pathEntry.Value[jobID]
		success, safeToDelete, message, cancel := m.updateJobState(path, job, jobUpdate.GetNewState(), jobUpdate.GetForceUpdate(), false)
		if cancel != nil {
			pending = append(pending, cancel)
			pendingIndex[jobID] = i
			continue
		}
		recordResult(i, job, success, safeToDelete, message)
	}

	// finishUpdate runs once every target has its outcome, while the path entry is held and just
	// before it is committed. It deletes the jobs marked for deletion, and clears the content lock
	// when the update left the newest target COMPLETED or CANCELLED. Run any later, a SubmitJob for
	// the same path could record a job and take the lock in between, and the release would check a
	// map that no longer matches the entry.
	finishUpdate := func(jobs map[string]*Job) {
		response.SetResults(slices.DeleteFunc(results, func(result *beeremote.JobResult) bool { return result == nil }))

		var lastTerminalJob *Job
		for _, jobID := range targets {
			job, ok := jobs[jobID]
			if !ok {
				continue
			}
			if job.InTerminalState() && (lastTerminalJob == nil || job.Status.Updated.AsTime().Compare(lastTerminalJob.Status.Updated.AsTime()) > 0) {
				lastTerminalJob = job
			}
		}

		for _, deletedJobID := range jobsSafeToDelete {
			delete(jobs, deletedJobID)
		}

		if lastTerminalJob == nil || (lastTerminalJob.Status.State != beeremote.Job_COMPLETED && lastTerminalJob.Status.State != beeremote.Job_CANCELLED) {
			return
		}
		if job, ok := jobs[jobUpdate.GetJobId()]; ok && job.Request.HasBuilder() {
			return
		}
		if _, err := m.releaseUnusedFileLockFn(path, jobs); err != nil {
			response.SetOk(false)
			response.SetMessage(appendMessage(response.Message, "unable to clear lock: "+err.Error()))
		}
	}

	if len(pending) > 0 {
		// Commit CANCELLING before any node is asked. After a restart the jobs then stay active
		// until their cancel ends, see finishOrphanedCancel.
		if err := releasePath(); err != nil {
			m.releaseCancels(pending)
			return nil, fmt.Errorf("unable to commit and release entry for path %s (try again): %w", path, err)
		}
		err := m.finishPendingCancels(path, pending, func(jobs map[string]*Job, outcomes map[string]cancelOutcome) {
			for jobID, outcome := range outcomes {
				recordResult(pendingIndex[jobID], jobs[jobID], outcome.success, outcome.safeToDelete, outcome.message)
			}
			if len(outcomes) != len(pending) {
				response.SetOk(false)
				response.SetMessage(appendMessage(response.GetMessage(), "a job changed while its cancel waited for the worker nodes (this is a bug)"))
			}
			finishUpdate(jobs)
		})
		if err != nil {
			return nil, err
		}
		return response, nil
	}

	finishUpdate(pathEntry.Value)

	if jobUpdate.GetNewState() == beeremote.UpdateJobsRequest_DELETED && len(pathEntry.Value) == 0 {
		// Only clean up the path entry if there are no more jobs left for it.
		// We want to delete the entry before releasing the lock, otherwise its
		// possible someone else slips in a new job for this path and we would
		// loose it. This is why we use the DeleteEntry release flag here.
		err = releasePath(kvstore.WithDeleteEntry(true))
		if err != nil {
			// If an error happens here we don't want to actually return the response since we
			// don't know if the path entry was actually deleted.
			return nil, fmt.Errorf("no jobs should remain for path %s but was unable to remove the path entry (try again): %w", path, err)
		}
	} else {
		err = releasePath()
		if err != nil {
			// If an error happens here we don't want to actually return a response since we
			// don't know if the path entry was actually updated. Most likely it still reflects
			// the previous state.
			return nil, fmt.Errorf("unable to commit and release entry for path %s (try again): %w", path, err)
		}
	}

	return response, nil
}

// updateJobState takes an already locked job and and will attempt to apply newState. The job will
// be directly updated with the result of the operation. It is the callers responsibility to release
// the lock on the job. path is the key of the path entry that holds the job.
//
// A cancel that must stop the job's work on the worker nodes is not finished here. The job becomes
// CANCELLING and updateJobState returns a pendingCancel. The caller commits the path entry,
// releases its lock, and passes the pendingCancel to finishPendingCancels, which decides how the
// job ends. The other return values are then unused. Every other update returns a nil
// pendingCancel.
//
// It returns success only if the new state was definitively applied, if the update was forced, or
// if a cancel found that every work request had already completed. That last job is finished and
// ends COMPLETED or OFFLOADED, see finishJobCompletedBeforeCancel. If it returns !success, the job
// state was updated (but not to the desired state), and the job and/or work request status messages
// will be updated directly. If it returns !success but the job state was not updated (perhaps
// because the new state is invalid), it returns a message that should be included in the overall
// UpdateJobResponse to help a user understand why the new state could not be applied. For example
// if a job was deleted but hasn't yet reached a terminal state.
//
// If the update was forced it will always return success and safeToDelete to ensure the caller can
// always delete the job from the internal DB, at the risk of not fully cleaning up the job (e.g.,
// leaving orphaned work requests on worker nodes or incomplete multipart uploads). If there were
// any issues forcing the update the job status will indicate this. Generally callers should first
// try to update a job and only force the update if absolutely necessary. The exception is a forced
// cancel of a job whose cancel is already in flight. It makes the running cancel forced and returns
// !success and !safeToDelete, because the job has not ended yet (see joinCancel).
//
// By default completed jobs are not updated and always return success, !safeToDelete and a warning
// message. As a safety hatch completed jobs can be forcibly updated by specifying forceUpdate.
//
// By default cancelled jobs are not updated and always return success, safeToDelete, and a warning
// message. As a safety hatch cancelled jobs can be forcibly updated by specifying forceUpdate. This
// will always attempt to re-abort completing the job with the remote storage target, which
// may-or-may not be supported in an idempotent manner (i.e., an error may be returned).
//
// A cancel runs the RST abort, which undoes the job's changes from its request and work results and
// is safe to repeat. Some jobs are cancelled here at once, because no node has work to stop:
//   - A reserved job is cancelled only when forced, or when releaseReservation says its bulk
//     operation is ending. It has no work requests to stop, and the abort undoes whatever its
//     claimer already changed.
//   - A FAILED job, unless the cancel is forced. Its work requests are no longer scheduled.
//   - A job whose request reported that nothing was changed is cancelled without the abort. See
//     generationChangedNothing.
//
// A cancel of a CANCELLING job does not start a second cancel, see joinCancel.
//
// IMPORTANT: This should only be used when the state of a job's work requests need to be modified
// on the assigned worker nodes. Results that worker nodes report on their own are handled by
// UpdateWork().
func (m *Manager) updateJobState(path string, job *Job, newState beeremote.UpdateJobsRequest_NewState, forceUpdate bool, releaseReservation bool) (success bool, safeToDelete bool, message string, pending *pendingCancel) {
	status := job.GetStatus()
	state := status.GetState()
	initialState := state

	// Records metrics and a log when this call transitions the job from a non-terminal
	// state to a terminal state. Force-updates that move between two terminal states
	// (e.g., COMPLETED → CANCELLED) are not re-recorded.
	defer func() {
		if !isTerminalState(initialState) && isTerminalState(status.GetState()) {
			m.recordJobTerminal(job, jobStateString(status.GetState()))
		}
	}()

	if (state == beeremote.Job_COMPLETED || state == beeremote.Job_OFFLOADED) && !forceUpdate {
		return true, false, fmt.Sprintf("rejecting update for completed job ID %s (use the force update flag to attempt anyway)", job.GetId()), nil
	}

	if newState == beeremote.UpdateJobsRequest_DELETED {
		// When returning ensure the timestamp on the job state is updated.
		defer func() {
			status.SetUpdated(timestamppb.Now())
		}()
		if !job.InTerminalState() {
			return false, false, fmt.Sprintf("unable to delete job %s because it has not reached a terminal state (cancel it first)", job.GetId()), nil
		}
		status.SetMessage("job scheduled for deletion")
		return true, true, "", nil
	}

	if newState != beeremote.UpdateJobsRequest_CANCELLED {
		return false, false, fmt.Sprintf("unable to update job %s, new state %s is not supported", job.Id, newState), nil
	}

	// Originally we would always attempt to verify the work requests were cancelled on the
	// worker node, even if they were previously cancelled. However this isn't really necessary
	// since unless the update is forced, the state of a job should never be cancelled unless
	// the work requests were also cancelled. By now skipping this check unless the update is
	// forced, we can optimized for the normal scenario where someone wants to quickly verify
	// there are no active jobs running for some (possibly large) number of paths.
	//
	// That said the forceUpdate functionality is very overloaded since it forces the job state
	// to to be cancelled even if we weren't actually able to cancel some part of the job. It
	// relies on the user to careful examine the messages on the job and work requests to
	// understand if the job was in fact full cancelled. It may be helpful in the future to add
	// a way to retry cancelling already cancelled jobs, but return an error if something goes
	// wrong and fail the job, instead of just logging warnings and updating the state anyway.
	if state == beeremote.Job_CANCELLED && !forceUpdate {
		return true, true, fmt.Sprintf("ignoring update for already cancelled job ID %s (use the force update flag to attempt anyway)", job.GetId()), nil
	}
	if state == beeremote.Job_RESERVED && !forceUpdate && !releaseReservation {
		return true, false, fmt.Sprintf("rejecting cancel for reserved job ID %s (use the force update flag to attempt anyway)", job.GetId()), nil
	}
	if state == beeremote.Job_CANCELLING {
		return m.joinCancel(path, job, forceUpdate)
	}

	// When returning ensure the timestamp on the job state is updated.
	defer func() {
		status.SetUpdated(timestamppb.Now())
	}()

	if generationChangedNothing(job.GetRequest()) {
		// Such a job was never scheduled, so no node has work to stop. See
		// generationChangedNothing for why it is not aborted.
		status.SetState(beeremote.Job_CANCELLED)
		status.SetMessage(appendMessage(status.GetMessage(), "cancelled without an RST abort because the request reported that nothing was changed"))
		return true, true, "", nil
	}

	// A reserved job has no work requests. Its claimer may already have changed the file, and
	// the abort undoes that from the locked info the reservation recorded. A FAILED job has no
	// scheduled work requests, so the nodes are only asked when the update is forced.
	if state == beeremote.Job_RESERVED || (state == beeremote.Job_FAILED && !forceUpdate) {
		if state == beeremote.Job_RESERVED {
			status.SetMessage("reservation cancelled before it was claimed")
		}
		success, safeToDelete, message = m.abortCancelledJob(job, forceUpdate)
		return success, safeToDelete, message, nil
	}

	pending = m.claimCancel(path, job)
	if pending == nil {
		// Only a CANCELLING job can have a cancel in flight, and that state returned above.
		return false, false, fmt.Sprintf("a cancel is already in progress for job %s, but the job is %s (this is a bug)", job.GetId(), state), nil
	}
	job.cancel = cancelRecord{From: state, Forced: forceUpdate}
	status.SetState(beeremote.Job_CANCELLING)
	m.metrics.jobActive.Add(context.Background(), 1, metric.WithAttributes(attrState.String(jobStateString(beeremote.Job_CANCELLING)), attrRSTID.Int(int(job.Request.GetRemoteStorageTarget()))))
	status.SetMessage("cancelling: stopping the job's work requests on the worker nodes")
	return false, false, "", pending
}

// cancelKey names one job across every path entry.
type cancelKey struct {
	path  string
	jobID string
}

// pendingCancel is a cancel of a job whose work requests may be running on the worker nodes. It
// runs in three steps, so no step calls a node while it holds the path lock:
//  1. updateJobState moves the job to CANCELLING while the path lock is held, and the caller
//     commits that. A CANCELLING job is active, so no conflicting job can start on the path.
//     Reports from the nodes are still recorded, but only the cancel decides how the job ends.
//  2. cancelOnNodes asks the nodes to stop the job's work requests, without the path lock. A node
//     answering a cancel may wait for its worker, and the worker may be waiting to report to
//     remote. That report needs the path lock, so holding it here could stall both until an RPC
//     timeout.
//  3. finishCancel takes the path lock again, merges the nodes' answers with the results recorded
//     meanwhile, and decides how the job ends.
//
// A cancel is in flight from step 1 until step 3 has run, see Manager.cancelsInFlight.
type pendingCancel struct {
	key   cancelKey
	rstID uint32
	// sent is a copy of the job's results when step 1 ran. Step 2 updates it with the nodes'
	// answers. It is a copy because the job's own results may change during step 2.
	sent map[string]worker.WorkResult
	// sentParts are the parts of each result in sent, before the nodes answered. Step 3 uses them
	// to tell whether a node's answer carried parts of its own.
	sentParts map[string][]*flex.Work_Part
}

// cancelOutcome is how one pending cancel ended, as updateJobState would return it.
type cancelOutcome struct {
	success      bool
	safeToDelete bool
	message      string
}

// claimCancel marks the cancel of job as in flight and returns it as a pendingCancel, holding a
// copy of the job's results. It returns nil when a cancel of job is already in flight. The caller
// must hold the path lock of path, the key of the path entry that holds job.
func (m *Manager) claimCancel(path string, job *Job) *pendingCancel {
	key := cancelKey{path: path, jobID: job.GetId()}
	m.cancelsMu.Lock()
	defer m.cancelsMu.Unlock()
	if _, ok := m.cancelsInFlight[key]; ok {
		return nil
	}
	if m.cancelsInFlight == nil {
		m.cancelsInFlight = make(map[cancelKey]struct{})
	}
	m.cancelsInFlight[key] = struct{}{}

	pending := &pendingCancel{
		key:       key,
		rstID:     job.Request.GetRemoteStorageTarget(),
		sent:      make(map[string]worker.WorkResult, len(job.WorkResults)),
		sentParts: make(map[string][]*flex.Work_Part, len(job.WorkResults)),
	}
	for requestID, result := range job.WorkResults {
		if result.WorkResult != nil {
			result.WorkResult = proto.Clone(result.WorkResult).(*flex.Work)
			pending.sentParts[requestID] = result.WorkResult.GetParts()
		}
		pending.sent[requestID] = result
	}
	return pending
}

// releaseCancels marks the cancels in pending as no longer in flight. A job left CANCELLING is then
// taken over by its next cancel.
func (m *Manager) releaseCancels(pending []*pendingCancel) {
	m.cancelsMu.Lock()
	defer m.cancelsMu.Unlock()
	for _, p := range pending {
		delete(m.cancelsInFlight, p.key)
	}
}

// joinCancel handles a cancel of a job that is already CANCELLING. It runs under the path lock.
//   - When another cancel of the job is in flight, this cancel does not start a second one. A
//     forced cancel makes the running one forced, because the running cancel reads the job's cancel
//     record only once it has the nodes' answers. Either way it returns !success, because the job
//     has not ended yet.
//   - Otherwise the cancel that moved the job to CANCELLING stopped before it decided how the job
//     ends, for example because remote restarted. This cancel takes it over with the same cancel
//     record, forced when either cancel was, and returns it as a pendingCancel.
func (m *Manager) joinCancel(path string, job *Job, forceUpdate bool) (success bool, safeToDelete bool, message string, pending *pendingCancel) {
	pending = m.claimCancel(path, job)
	if pending == nil {
		if forceUpdate && !job.cancel.Forced {
			job.cancel.Forced = true
			return false, false, fmt.Sprintf("a cancel is already in progress for job ID %s and is now forced (check the job again once the cancel ends)", job.GetId()), nil
		}
		return false, false, fmt.Sprintf("a cancel is already in progress for job ID %s (check the job again once the cancel ends)", job.GetId()), nil
	}
	job.cancel.Forced = job.cancel.Forced || forceUpdate
	return false, false, "", pending
}

// cancelOnNodes is step 2 of a pendingCancel. It asks the nodes to stop each work request in
// pending.sent and records their answers there. It must run without the path lock.
func (m *Manager) cancelOnNodes(pending *pendingCancel) {
	pending.sent, _ = m.workerManager.UpdateJob(workermgr.JobUpdate{
		JobID:       pending.key.jobID,
		WorkResults: pending.sent,
		NewState:    flex.UpdateWorkRequest_CANCELLED,
		RSTID:       pending.rstID,
	})
}

// finishPendingCancels runs steps 2 and 3 of the cancels that updateJobState left pending on path.
// The caller must have committed the path entry and released its lock. Once every job's outcome is
// decided, it calls finish with the path entry's jobs while it holds the lock, then commits the
// entry. outcomes maps each pending job's ID to its outcome. A job that is no longer CANCELLING
// has no outcome, which only a bug can cause.
//
// It returns an error when the path entry cannot be locked or committed again. Each job then stays
// CANCELLING as last committed, and its next cancel takes it over.
func (m *Manager) finishPendingCancels(path string, pending []*pendingCancel, finish func(jobs map[string]*Job, outcomes map[string]cancelOutcome)) error {
	released := false
	release := func() {
		if !released {
			m.releaseCancels(pending)
			released = true
		}
	}
	defer release()
	for _, p := range pending {
		m.cancelOnNodes(p)
	}

	pathEntry, commitAndRelease, err := m.pathStore.GetAndLockEntry(path)
	if err != nil {
		return fmt.Errorf("unable to record the outcome of cancelling jobs for path %s, they stay CANCELLING until they are cancelled again: %w", path, err)
	}
	outcomes := make(map[string]cancelOutcome, len(pending))
	for _, p := range pending {
		job, ok := pathEntry.Value[p.key.jobID]
		if !ok || !job.InCancellingState() {
			m.log.Error("a job changed while its cancel waited for the worker nodes (this is a bug)", zap.String("path", path), zap.String("jobID", p.key.jobID))
			continue
		}
		success, safeToDelete, message := m.finishCancel(job, p)
		outcomes[p.key.jobID] = cancelOutcome{success: success, safeToDelete: safeToDelete, message: message}
	}
	finish(pathEntry.Value, outcomes)
	// The in-flight marks are cleared while the path lock is still held. A cancel that takes the
	// lock right after the commit, such as a retry of a job this cancel left UNKNOWN, must not find
	// them. joinCancel and finishOrphanedCancel read the marks only under the path lock.
	release()
	if err := commitAndRelease(); err != nil {
		return fmt.Errorf("unable to commit and release entry for path %s, its cancelled jobs may stay CANCELLING until they are cancelled again: %w", path, err)
	}
	return nil
}

// finishCancel is step 3 of a pendingCancel. It runs under the path lock, once the nodes answered.
// finishOrphanedCancel also runs it, with a nil pending, for a cancel that stopped before step 3.
// It decides how the job ends from the job's results and its cancel record:
//   - The nodes' answers, if any, are merged with the results recorded meanwhile, see
//     mergeCancelAnswers. An answer from a stale copy of a request is then recorded as stopped,
//     with the segment's parts, see stopStaleCopies.
//   - A work request that is neither CANCELLED nor COMPLETED may still be running. An unforced
//     cancel then leaves the job UNKNOWN, so the cancel can be repeated. A forced cancel goes on.
//   - A cancel can lose the race with the job's work: a node answers COMPLETED, or reports it,
//     before Remote finished the job. If every request is then COMPLETED and the job's outcome
//     was not decided before the cancel (see finishNotAttempted), the job is finished as UpdateWork
//     would finish it. A forced cancel then also aborts it and ends CANCELLED, as it would for a
//     job that already completed.
//   - Otherwise the RST abort runs, see abortCancelledJob.
func (m *Manager) finishCancel(job *Job, pending *pendingCancel) (success bool, safeToDelete bool, message string) {
	from := job.cancel.From
	defer m.recordCancelEnd(job, from)
	return m.decideCancel(job, pending)
}

// recordCancelEnd runs once a cancel decided how a job ends. from is the state the job held when
// the cancel began. Metrics count the job as ended when the cancel ends it, unless it had ended
// before. A caller that may still change the job's state, as finishOrphanedCancel does when it
// cannot release the content lock, runs this after that change.
func (m *Manager) recordCancelEnd(job *Job, from beeremote.Job_State) {
	status := job.GetStatus()
	if !isTerminalState(from) && isTerminalState(status.GetState()) {
		m.recordJobTerminal(job, jobStateString(status.GetState()))
	}
	status.SetUpdated(timestamppb.Now())
}

// decideCancel applies finishCancel's rules and clears the job's cancel record. It records no
// metrics, see recordCancelEnd.
func (m *Manager) decideCancel(job *Job, pending *pendingCancel) (success bool, safeToDelete bool, message string) {
	status := job.GetStatus()
	from := job.cancel.From
	forceUpdate := job.cancel.Forced
	job.cancel = cancelRecord{}

	if pending != nil {
		mergeCancelAnswers(job, pending)
		m.stopStaleCopies(job)
	}
	if !allWorkStopped(job) {
		if !forceUpdate {
			status.SetState(beeremote.Job_UNKNOWN)
			status.SetMessage("unable to cancel job: unable to confirm work request(s) are no longer running on worker nodes (review work results for details and try again later)")
			return false, false, ""
		}
		status.SetMessage("canceling job: unable to confirm work request(s) are no longer running on worker nodes (cancelling anyway because this is a forced update)")
	} else if finishNotAttempted(from) && allWorkCompleted(job) {
		// The cancel lost the race with the work.
		finished, safeToDelete, message := m.finishJobCompletedBeforeCancel(job)
		if !forceUpdate {
			return finished, safeToDelete, message
		}
		// Forced: end the way a forced cancel of a completed job ends. The abort below finds
		// nothing left to undo, or undoes what a failed finish left, and the job ends CANCELLED.
	} else {
		status.SetMessage("verified work requests are no longer running on any worker node")
	}
	return m.abortCancelledJob(job, forceUpdate)
}

// finishOrphanedCancel runs when UpdateWork records a report for a CANCELLING job, under the path
// lock. jobs are the path entry's jobs. It ends the job when the cancel that owns it stopped before
// it decided how the job ends, for example because remote restarted. No step of that cancel is left
// to run, so the job would otherwise stay CANCELLING. The rules:
//   - A cancel in flight owns the job, so nothing is done. Its step 3 ends the job.
//   - While a work request may still report, nothing is done. Its report runs this again.
//   - Otherwise the job ends by the rules of finishCancel. There are no answers to merge, because
//     every work request's last report is recorded. A FAILED request is neither CANCELLED nor
//     COMPLETED, so an unforced cancel leaves the job UNKNOWN. Its node deleted the request once the
//     FAILED report was delivered, so the next cancel gets NotFound, which counts as CANCELLED.
//
// A work request that will never report again leaves the job CANCELLING. Examples are one the node
// cancelled before the restart, whose answer was lost, and one on a node that does not return. The
// next cancel of the job takes it over and asks the nodes, see joinCancel.
func (m *Manager) finishOrphanedCancel(path string, job *Job, jobs map[string]*Job) {
	m.cancelsMu.Lock()
	_, inFlight := m.cancelsInFlight[cancelKey{path: path, jobID: job.GetId()}]
	m.cancelsMu.Unlock()
	if inFlight {
		return
	}
	for _, result := range job.WorkResults {
		if !result.InTerminalState() && !result.RequiresUserIntervention() {
			return
		}
	}

	// The metrics wait until the lock release below, which can still end the job FAILED.
	defer m.recordCancelEnd(job, job.cancel.From)
	m.decideCancel(job, nil)
	m.log.Info("ended a job whose cancel stopped before it decided how the job ends",
		zap.String("path", path), zap.String("jobID", job.GetId()), zap.String("state", job.GetStatus().GetState().String()))
	if job.Request.HasBuilder() {
		return
	}
	if state := job.GetStatus().GetState(); state != beeremote.Job_COMPLETED && state != beeremote.Job_CANCELLED {
		return
	}
	if _, err := m.releaseUnusedFileLockFn(path, jobs); err != nil {
		// As in UpdateWork: FAILED keeps the content lock, and a cancel retries the release. The
		// RST abort it runs again finds the job's work finished or already undone.
		job.GetStatus().SetState(beeremote.Job_FAILED)
		job.GetStatus().SetMessage(appendMessage(job.GetStatus().GetMessage(), "unable to clear lock: "+err.Error()))
	}
}

// mergeCancelAnswers puts the nodes' answers to a cancel into the job's results. The job's results
// may have changed since the cancel copied them, because UpdateWork records reports while the job
// is CANCELLING. For each work request:
//   - A result recorded COMPLETED is kept when the answer is not COMPLETED, see
//     workermgr.KeepRecordedCompleted. The node reported it after the cancel copied the results.
//   - Otherwise the answer is taken, because the node gave it after the work request stopped, or
//     the answer says that could not be confirmed.
//   - An answer without parts of its own keeps the parts recorded now. Those are the parts the
//     cancel copied, or newer ones a report brought.
//   - The answer keeps the recorded NeverAllowedToStart. Only remote changes that flag, under the
//     path lock, so the record holds its newest value. A refusal may have cleared it after the
//     cancel copied the results.
func mergeCancelAnswers(job *Job, pending *pendingCancel) {
	for requestID, answer := range pending.sent {
		recorded, ok := job.WorkResults[requestID]
		if !ok {
			job.WorkResults[requestID] = answer
			continue
		}
		if recorded.Status().GetState() == flex.Work_COMPLETED && answer.Status().GetState() != flex.Work_COMPLETED {
			workermgr.KeepRecordedCompleted(recorded, "node answered "+answer.Status().GetState().String())
			continue
		}
		if answer.WorkResult != nil && partsEqual(answer.WorkResult.GetParts(), pending.sentParts[requestID]) {
			answer.WorkResult.Parts = recorded.WorkResult.GetParts()
		}
		answer.NeverAllowedToStart = recorded.NeverAllowedToStart
		job.WorkResults[requestID] = answer
	}
}

// partsEqual reports whether a and b hold equal parts in the same order.
func partsEqual(a []*flex.Work_Part, b []*flex.Work_Part) bool {
	return slices.EqualFunc(a, b, func(x *flex.Work_Part, y *flex.Work_Part) bool { return proto.Equal(x, y) })
}

// allWorkStopped reports whether every work request of the job is known to have stopped: CANCELLED
// or COMPLETED. Any other state may still be running on a node.
func allWorkStopped(job *Job) bool {
	for _, result := range job.WorkResults {
		switch result.Status().GetState() {
		case flex.Work_CANCELLED, flex.Work_COMPLETED:
		default:
			return false
		}
	}
	return true
}

// abortCancelledJob runs the RST abort for a job a cancel ends. The abort undoes the job's changes
// from its request and work results, and is safe to repeat. A successful abort leaves the job
// CANCELLED. When the abort fails, or the job's RST no longer exists, a forced cancel still moves
// the job to CANCELLED and leaves the file as it is. Otherwise the job is FAILED, keeps the content
// lock, and the cancel can be repeated.
func (m *Manager) abortCancelledJob(job *Job, forceUpdate bool) (success bool, safeToDelete bool, message string) {
	status := job.GetStatus()
	rstClient, ok := m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]
	if !ok {
		if forceUpdate {
			status.SetState(beeremote.Job_CANCELLED)
			status.SetMessage(appendMessage(status.GetMessage(), "unable to request the RST abort this job because the specified RST no longer exists (ignoring because this is a forced update)"))
			return true, true, ""
		}
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(appendMessage(status.GetMessage(), "unable to request the RST abort this job because the specified RST no longer exists (add it back or force the update to cancel the job anyway)"))
		return false, false, ""
	}

	err := m.completeJob(job, rstClient, true)
	if err != nil {
		if forceUpdate {
			status.SetState(beeremote.Job_CANCELLED)
			status.SetMessage(appendMessage(status.GetMessage(), "error requesting the RST abort this job (ignoring because this is a forced update): "+err.Error()))
			return true, true, ""
		}
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(appendMessage(status.GetMessage(), "error requesting the RST abort this job (try again or force the update to cancel the job anyway): "+err.Error()))
		return false, false, ""
	}

	status.SetState(beeremote.Job_CANCELLED)
	status.SetMessage(appendMessage(status.GetMessage(), "successfully requested the RST abort this job"))
	m.log.Debug("successfully updated job", zap.Any("job", job))
	return true, true, ""
}

// finishNotAttempted reports whether a job in state has no decided outcome yet, so a cancel may finish
// it. That holds for SCHEDULED, RUNNING and ERROR, and for UNKNOWN after an unconfirmed cancel. Every
// other state was already finished, aborted or failed, or has no work.
func finishNotAttempted(state beeremote.Job_State) bool {
	switch state {
	case beeremote.Job_SCHEDULED, beeremote.Job_RUNNING, beeremote.Job_ERROR, beeremote.Job_UNKNOWN:
		return true
	}
	return false
}

// allWorkCompleted reports whether every request named by the job's segments has a COMPLETED result.
// A missing result counts as not completed. A job without requests reports false.
func allWorkCompleted(job *Job) bool {
	if len(job.Segments) == 0 {
		return false
	}
	for i := range job.Segments {
		requestId := strconv.Itoa(i)
		workResult, ok := job.WorkResults[requestId]
		if !ok || workResult.Status().GetState() != flex.Work_COMPLETED {
			return false
		}
	}
	return true
}

// finishJobCompletedBeforeCancel runs when a cancel finds that every work request of the job had
// already completed. The nodes finished before the cancel reached them, and Remote had not yet
// processed their final results. The job is finished the way UpdateWork finishes a completed job,
// instead of being aborted, for two reasons:
//
//   - An abort cannot undo every kind of finished work. An upload made in a single request has no
//     multipart upload to abort, so the object stays in the bucket. A download whose parts all
//     arrived is left as it is, without the size, mtime and data state that completing it sets.
//   - The job then reports what happened. The work is done, so the job is COMPLETED, or OFFLOADED
//     when the request asked for a stub.
//
// The cancel still counts as successful, because nothing is left running. When the job cannot be
// finished it is FAILED, as it would be in UpdateWork, and the cancel is not successful. A forced
// cancel goes on to abort the job either way, see updateJobState.
func (m *Manager) finishJobCompletedBeforeCancel(job *Job) (success bool, safeToDelete bool, message string) {
	status := job.GetStatus()
	rstClient, ok := m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]
	if !ok {
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(fmt.Sprintf("work requests completed before they could be cancelled, but the job cannot be completed because the RST no longer exists: %d (add it back or manually cleanup any artifacts from this job)", job.Request.GetRemoteStorageTarget()))
		return false, false, ""
	}

	if err := m.completeJob(job, rstClient, false); err != nil {
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage("work requests completed before they could be cancelled, but completing the job failed: " + err.Error())
		return false, false, ""
	}

	if status.GetState() == beeremote.Job_OFFLOADED {
		status.SetMessage("work requests completed before they could be cancelled; successfully offloaded")
	} else {
		status.SetState(beeremote.Job_COMPLETED)
		status.SetMessage("work requests completed before they could be cancelled; successfully completed job")
	}
	return true, false, fmt.Sprintf("job ID %s completed before it could be cancelled", job.GetId())
}

// UpdateWork processes work results from worker nodes for outstanding work requests and handles
// updating the job results. Once all work requests have reached a terminal state, it handles moving
// the overall job state to a terminal state, including finishing the job by completing or
// cancelling multipart uploads (or equivalent for the specified job type). It only returns an error
// if there was an internal problem updating the results or job, otherwise the result of the update
// are reflected in the Job status and message. It may update the job status and also return an
// error for some corner cases.
//
// A RUNNING report is a node asking to start a work request. The node writes nothing until this
// answers OK, so the start is committed before the answer, and a failed commit answers Unavailable
// so the node asks again. See refuseStart for the answers that make the node discard the request.
func (m *Manager) UpdateWork(workResult *flex.Work) (err error) {
	isStart := workResult.GetStatus().GetState() == flex.Work_RUNNING

	pathEntry, commitAndRelease, err := m.pathStore.GetAndLockEntry(workResult.GetPath())
	if err != nil {
		// ErrEntryAlreadyDeleted means the entry was deleted while this call waited for its lock.
		if errors.Is(err, kvstore.ErrEntryNotInDB) || errors.Is(err, kvstore.ErrEntryAlreadyDeleted) {
			return status.Errorf(codes.NotFound, "no jobs found for path %s", workResult.GetPath())
		}
		return status.Errorf(codes.Internal, "internal database error retrieving path entry (try again later): %s: %s", workResult.GetPath(), err)
	}
	defer func() {
		commitErr := commitAndRelease()
		if commitErr == nil {
			return
		}
		m.log.Warn("unable to commit a work result", zap.String("path", workResult.GetPath()), zap.String("jobID", workResult.GetJobId()),
			zap.String("requestID", workResult.GetRequestId()), zap.String("workState", workResult.GetStatus().GetState().String()), zap.Error(commitErr))
		if isStart {
			err = status.Errorf(codes.Unavailable, "unable to record the start of job %s request %s (try again): %s", workResult.GetJobId(), workResult.GetRequestId(), commitErr)
		}
	}()
	job, ok := pathEntry.Value[workResult.GetJobId()]
	if !ok {
		return status.Errorf(codes.NotFound, "path %s exists but does not have job ID %s", workResult.GetPath(), workResult.GetJobId())
	}
	if isStart {
		if refusal := m.refuseStart(workResult.GetPath(), job, pathEntry.Value, workResult); refusal != nil {
			return refusal
		}
	}

	// Guard: persist the work result for inspection but do not process it further if the job is
	// already in a terminal state. This prevents a late COMPLETED result (e.g. from Sync journal
	// replay after restart or a gRPC TOCTOU race) from triggering job completion — including file
	// truncation via stub creation — on an already-cancelled job.
	if job.InTerminalState() {
		m.log.Debug("persisting work result but skipping processing for job in terminal state",
			zap.String("jobID", workResult.GetJobId()),
			zap.String("requestID", workResult.GetRequestId()),
			zap.String("jobState", job.GetStatus().GetState().String()),
			zap.String("workState", workResult.GetStatus().GetState().String()))
		if entryToUpdate, ok := job.WorkResults[workResult.GetRequestId()]; ok {
			// A forced cancel runs the RST abort from the recorded results, so they must keep
			// matching the job's segments.
			if job.Request.HasSync() {
				if mismatch := job.checkPartsMatchSegment(workResult.GetRequestId(), workResult.GetParts()); mismatch != nil {
					m.log.Warn("not recording a work result for a finished job because its parts do not match the job's segments",
						zap.String("jobID", workResult.GetJobId()), zap.String("requestID", workResult.GetRequestId()), zap.Error(mismatch))
					return nil
				}
			}
			entryToUpdate.WorkResult = workResult
			job.WorkResults[workResult.GetRequestId()] = entryToUpdate
		}
		return nil
	}

	// Update the results entry.
	entryToUpdate, ok := job.WorkResults[workResult.GetRequestId()]
	if !ok {
		return status.Errorf(codes.NotFound, "received a work response for an unknown work request: %s", workResult)
	}
	// Only sync jobs are checked. Mock nodes in tests report no parts.
	if job.Request.HasSync() {
		if mismatch := job.checkPartsMatchSegment(workResult.GetRequestId(), workResult.GetParts()); mismatch != nil {
			m.refuseMismatchedWorkResult(job, workResult, mismatch)
			return status.Errorf(codes.FailedPrecondition, "refusing the work result for job %s request %s because it does not match the job's segments (cancel the job): %s", workResult.GetJobId(), workResult.GetRequestId(), mismatch)
		}
	}
	oldWorkState := entryToUpdate.WorkResult.GetStatus().GetState()
	entryToUpdate.WorkResult = workResult
	if isStart {
		// The node writes once this call answers OK, so from here on the request may have written.
		entryToUpdate.NeverAllowedToStart = false
	}
	job.WorkResults[workResult.GetRequestId()] = entryToUpdate

	// Record the work state transition. Prior state may be SCHEDULED, RUNNING, RESCHEDULED, or
	// any other non-terminal state the node transitions through; CREATED work is never assigned
	// and cannot send results. RecordWorkTransition handles non-terminal→terminal (WorkTerminal)
	// and non-terminal→non-terminal (WorkActive) without double-counting terminal old states.
	m.workerManager.RecordWorkTransition(oldWorkState, workResult.GetStatus().GetState(), job.Request.GetRemoteStorageTarget())

	// A cancel owns a CANCELLING job and decides how it ends, see pendingCancel. The result is
	// recorded so the cancel can use it. Only a cancel that stopped before it decided may end the
	// job here, see finishOrphanedCancel.
	if job.InCancellingState() {
		m.finishOrphanedCancel(workResult.GetPath(), job, pathEntry.Value)
		return nil
	}

	allSameState := true
	for _, workResult := range job.WorkResults {
		if !workResult.InTerminalState() && !workResult.RequiresUserIntervention() {

			if entryToUpdate.Status().GetState() == flex.Work_RUNNING {
				status := job.GetStatus()
				status.SetState(beeremote.Job_RUNNING)
				status.SetUpdated(timestamppb.Now())

				switch job.Request.WhichType() {
				case beeremote.JobRequest_Builder_case:
					status.SetMessage(entryToUpdate.WorkResult.GetStatus().GetMessage())
				default:
					// Don't do anything else if all work requests haven't reached a terminal state
					// or aren't failed. Reflect active execution once any worker reports progress,
					// but don't finalize job state until all work requests have finished or need
					// intervention.
					status.SetMessage("one or more work requests are in progress")
				}
			}

			return nil
		}
		// Verify all work requests have reached the same terminal state.
		// We'll compare against the work response we just received.
		if entryToUpdate.Status().GetState() != workResult.Status().GetState() {
			allSameState = false
		}
	}
	status := job.GetStatus()
	initialState := status.GetState()

	// Records metrics and a log only when this call transitions the job from a non-terminal state
	// to a terminal state. Increment the counter when a job enters a non-terminal state.
	defer func() {
		finalState := status.GetState()

		if !isTerminalState(initialState) && isTerminalState(finalState) {
			m.recordJobTerminal(job, jobStateString(finalState))
		}

		if finalState != initialState && !isTerminalState(finalState) {
			m.metrics.jobActive.Add(context.Background(), 1, metric.WithAttributes(attrState.String(jobStateString(finalState)), attrRSTID.Int(int(job.Request.GetRemoteStorageTarget()))))
		}
	}()

	// From here on out we'll modify the job state, ensure the timestamp is also updated.
	attemptToClearLock := false
	defer func() {
		status.SetUpdated(timestamppb.Now())
		if !attemptToClearLock || job.Request.HasBuilder() {
			return
		}

		if !job.InActiveState() {
			if _, err := m.releaseUnusedFileLockFn(workResult.GetPath(), pathEntry.Value); err != nil {
				// FAILED keeps the job holding the content lock, and the cancel that retries the
				// release runs the RST abort again. The abort finds the job's work finished or
				// already undone, so it changes nothing.
				status.SetState(beeremote.Job_FAILED)
				status.SetMessage(appendMessage(status.Message, "unable to clear lock: "+err.Error()))
			}
		}
	}()

	rst, ok := m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]
	if !ok {
		// We shouldn't return an error here. The caller (a worker node) can't do anything about
		// this. Most likely a user updated the configuration and removed the RST so there is
		// nothing we can do unless they were to add it back.
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(fmt.Sprintf("unable to complete job because the RST no longer exists: %d (add it back or manually cleanup any artifacts from this job)", job.Request.GetRemoteStorageTarget()))
		return nil
	}

	// This might happen if WRs could complete on some nodes, but not on other nodes. This could be
	// due to some worker nodes having an issue uploading their segments to the RST, or a user
	// cancelling the job partway through while some WRs are complete and others are still running.
	if !allSameState {
		if err := m.completeJob(job, rst, false); err != nil {
			status.SetState(beeremote.Job_UNKNOWN)
			status.SetMessage("all work requests have reached a terminal state, but not all work requests are in the same state (inspect individual work requests to determine possible next steps)")
		} else {
			status.SetState(beeremote.Job_CANCELLED)
			status.SetMessage("job failed but has been cancelled by client (see work results for details)")
			attemptToClearLock = true
		}
		return nil
	}

	// If everything has the same state, the state of the entry we just updated will match every other request.
	switch entryToUpdate.Status().GetState() {
	case flex.Work_CANCELLED:
		if err := m.completeJob(job, rst, true); err != nil {
			status.SetState(beeremote.Job_FAILED)
			status.SetMessage("error cancelling job: " + err.Error())
		} else if job.Request.HasBuilder() {
			// Builder job was cancelled. Update status message with more info...
			status.SetState(beeremote.Job_CANCELLED)
			if len(job.WorkResults) == 1 {
				builderStatus := job.WorkResults[entryToUpdate.WorkResult.GetRequestId()].WorkResult.GetStatus()
				status.SetMessage("successfully cancelled job: " + builderStatus.Message)
			} else {
				status.SetMessage("successfully cancelled job: failed to acquire builder-job status! This is a bug")
			}
		} else {
			status.SetState(beeremote.Job_CANCELLED)
			status.SetMessage("successfully cancelled job")
			attemptToClearLock = true
		}
	case flex.Work_COMPLETED:
		if err := m.completeJob(job, rst, false); err != nil {
			status.SetState(beeremote.Job_FAILED)
			status.SetMessage("error completing job: " + err.Error())
		} else if status.GetState() == beeremote.Job_OFFLOADED {
			status.SetMessage("successfully offloaded")
		} else {
			status.SetState(beeremote.Job_COMPLETED)
			status.SetMessage("successfully completed job")
			attemptToClearLock = true
		}
	case flex.Work_FAILED:
		if err := m.completeJob(job, rst, false); err != nil {
			// Something that went wrong that requires user intervention. We don't know what so don't
			// try to complete or abort the request as it may make it more difficult to recover.
			status.SetState(beeremote.Job_FAILED)
			status.SetMessage("job cannot continue without user intervention (see work results for details): " + err.Error())
		} else {
			status.SetState(beeremote.Job_CANCELLED)
			status.SetMessage("job failed but has been cancelled by client (see work results for details)")
			attemptToClearLock = true
		}
	default:
		if err := m.completeJob(job, rst, false); err != nil {
			status.SetState(beeremote.Job_UNKNOWN)
			status.SetMessage("all work requests have reached a terminal state, but the state is unknown (this is likely a bug and will cause unexpected behavior)")
			// We return an error here because this is an internal problem that shouldn't happen and
			// hopefully a test will catch it. Most likely some new terminal states were added and this
			// function needs to be updated.
			return fmt.Errorf("all work requests have reached a terminal state, but the state is unknown (this is likely a bug and will cause unexpected behavior): %s", entryToUpdate.Status().GetState())
		} else {
			status.SetState(beeremote.Job_CANCELLED)
			status.SetMessage("job failed but has been cancelled by client (see work results for details)")
			attemptToClearLock = true
		}
	}
	m.log.Debug("job result", zap.Any("job", job))
	return nil
}

// refuseStart runs when a node asks to start a work request, by reporting it RUNNING to UpdateWork.
// path and jobs are the path entry's key and jobs, and job is the report's job. It returns the
// answer that makes the node discard the request without writing, or nil when the start goes on
// through UpdateWork's other checks, such as the part check:
//   - Aborted when the job ended. Its outcome is decided, so no request of it may write again.
//   - NotFound when the job has no such request. Remote never committed the plan that holds it,
//     for example when it stopped between sending the job's requests and committing the job.
//   - Aborted when the request was recorded COMPLETED, CANCELLED or FAILED. The node runs a copy
//     from before that end, for example one replayed from its journal after a restart.
//   - FailedPrecondition when the parts of a sync request do not match its segment. The copy comes
//     from an older plan of the job, for example one a node replayed after a restart of remote. Its
//     request may reach remote after the node already replaced the copy with the current one.
//     Nothing is recorded, because the copy has not written. A report that may follow writes goes
//     to refuseMismatchedWorkResult instead, which marks the job UNKNOWN.
//   - Aborted when a cancel owns the job (CANCELLING). The node then drops the request without
//     reporting again, so the request is recorded CANCELLED here. It never wrote, and the job can
//     end once no other request may still report, see finishOrphanedCancel.
func (m *Manager) refuseStart(path string, job *Job, jobs map[string]*Job, report *flex.Work) error {
	requestID := report.GetRequestId()
	if job.InTerminalState() {
		return status.Errorf(codes.Aborted, "job %s already ended %s, so its request %s must not start", job.GetId(), job.GetStatus().GetState(), requestID)
	}
	entry, ok := job.WorkResults[requestID]
	if !ok {
		return status.Errorf(codes.NotFound, "job %s has no work request %s, so it must not start", job.GetId(), requestID)
	}
	switch recorded := entry.Status().GetState(); recorded {
	case flex.Work_COMPLETED, flex.Work_CANCELLED, flex.Work_FAILED:
		return status.Errorf(codes.Aborted, "work request %s of job %s already ended %s, so it must not start again", requestID, job.GetId(), recorded)
	}
	// Only sync jobs are checked, as in UpdateWork. Mock nodes in tests report no parts.
	if job.Request.HasSync() {
		if mismatch := job.checkPartsMatchSegment(requestID, report.GetParts()); mismatch != nil {
			m.log.Info("refusing to start a copy of a work request from an older plan of its job",
				zap.String("jobID", job.GetId()), zap.String("requestID", requestID), zap.String("path", path), zap.Error(mismatch))
			return status.Errorf(codes.FailedPrecondition, "work request %s of job %s does not match the job's segments, so it must not start: %s", requestID, job.GetId(), mismatch)
		}
	}
	if !job.InCancellingState() {
		return nil
	}

	before := entry.Status().GetState()
	recorded := &flex.Work{Path: job.Request.GetPath(), JobId: job.GetId(), RequestId: requestID}
	if entry.WorkResult != nil {
		recorded = proto.Clone(entry.WorkResult).(*flex.Work)
	}
	recorded.Status = &flex.Work_Status{
		State:   flex.Work_CANCELLED,
		Message: "remote refused to start the work request because the job is being cancelled, so its node discarded it without writing",
	}
	entry.WorkResult = recorded
	job.WorkResults[requestID] = entry
	m.workerManager.RecordWorkTransition(before, flex.Work_CANCELLED, job.Request.GetRemoteStorageTarget())
	m.finishOrphanedCancel(path, job, jobs)
	return status.Errorf(codes.Aborted, "job %s is being cancelled, so its request %s must not start", job.GetId(), requestID)
}

// refuseMismatchedWorkResult runs when UpdateWork gets a report whose parts do not match the
// segment of its request (see checkPartsMatchSegment). That happens when a node runs a copy of the
// request built from other segments, for example one remote adopted when the node answered
// AlreadyExists. A request to start such a copy never gets here, because refuseStart refuses it
// first. The report is not recorded, so the job's results keep matching its segments. Instead:
//   - The request's recorded result becomes UNKNOWN. UpdateWork never finishes a job while one of
//     its results is UNKNOWN. So reports from the other requests can not finish the job with the
//     wrong parts.
//   - The recorded parts become the segment's parts, and the request counts as one that may have
//     written (NeverAllowedToStart is cleared). The copy may have written to the file, so an abort
//     must not restore a download's old size and mtime over the written bytes.
//   - The job becomes UNKNOWN, so the user sees why it stopped. A cancel of an UNKNOWN job stops the
//     work on the nodes before the RST abort. A cancel of a FAILED job would skip the nodes. A
//     CANCELLING job keeps its state, because its cancel already stops the work and decides how the
//     job ends.
//
// A later report from another request may set the job back to RUNNING. The UNKNOWN result still
// keeps it from finishing. UpdateWork answers with an error code that a node retries for its final
// report, which sets the job UNKNOWN again. The node keeps the copy's journal entry until a cancel
// reaches the copy, or until the job ends CANCELLED or COMPLETED and UpdateWork drops the report.
//
// A later matching report for the same request replaces the UNKNOWN result as usual.
//
// Only the first refusal on the job's path logs a warning. Later ones log at debug level, until
// every refused result was replaced.
func (m *Manager) refuseMismatchedWorkResult(job *Job, report *flex.Work, mismatch error) {
	requestID := report.GetRequestId()
	rstID := job.Request.GetRemoteStorageTarget()
	// A node resends a refused report until a cancel stops its copy, and each request of the job
	// may have its own copy. So only the first refusal on the job's path is a warning, and the
	// ones after it are logged for debugging. The job's own state is no guide here, because a
	// report from another request can set it back to RUNNING.
	logRefusal := m.log.Warn
	for _, result := range job.WorkResults {
		if result.Status().GetState() == flex.Work_UNKNOWN && strings.HasPrefix(result.Status().GetMessage(), refusedResultMessage) {
			logRefusal = m.log.Debug
			break
		}
	}
	logRefusal("refusing a work result whose parts do not match the job's segments",
		zap.String("jobID", job.GetId()), zap.String("requestID", requestID), zap.String("path", job.Request.GetPath()), zap.Error(mismatch))

	entry := job.WorkResults[requestID]
	before := entry.WorkResult.GetStatus().GetState()
	recorded := &flex.Work{Path: job.Request.GetPath(), JobId: job.GetId(), RequestId: requestID}
	if entry.WorkResult != nil {
		recorded = proto.Clone(entry.WorkResult).(*flex.Work)
	}
	segments := job.GetSegments()
	if index, err := strconv.Atoi(requestID); err == nil && index >= 0 && index < len(segments) {
		recorded.Parts = rst.NewWorkParts(segments[index])
	}
	entry.NeverAllowedToStart = false
	recorded.Status = &flex.Work_Status{
		State:   flex.Work_UNKNOWN,
		Message: refusedResultMessage + ", so it may run a copy of the request from before a remote restart: " + mismatch.Error(),
	}
	entry.WorkResult = recorded
	job.WorkResults[requestID] = entry
	if before != flex.Work_UNKNOWN {
		m.workerManager.RecordWorkTransition(before, flex.Work_UNKNOWN, rstID)
	}
	if job.InCancellingState() {
		return
	}

	status := job.GetStatus()
	initialState := status.GetState()
	status.SetState(beeremote.Job_UNKNOWN)
	status.SetMessage(fmt.Sprintf("job cannot finish because a node reported work for request %s that does not match the job's segments (cancel the job to stop its work and abort it): %s", requestID, mismatch))
	status.SetUpdated(timestamppb.Now())
	if !isTerminalState(initialState) {
		m.recordJobTerminal(job, jobStateString(beeremote.Job_UNKNOWN))
	}
}

// stopStaleCopies runs after mergeCancelAnswers merged a cancel's answers into a sync job's work
// results. It looks for answers whose parts do not match their request's segment. Such an answer
// comes from a copy of the request from an older plan of the job, the copy whose reports UpdateWork
// refuses (see refuseMismatchedWorkResult). UpdateWork never records the copy's parts, but the
// merge takes the parts from every answer, so the copy's parts arrive this way instead.
//
// The copy has stopped, because a node drops a request once it answers a cancel. But its parts
// cover other byte ranges than the request's segment, so the job must not finish from them. A
// finish would refuse them as a bug, and the cancel would end the job FAILED. For each such answer:
//   - The parts become the segment's parts, and the request counts as one that may have written,
//     as in a refusal. A download abort then writes a stub, because the copy may have written to
//     the file.
//   - A COMPLETED answer becomes CANCELLED. The job then has a request that did not complete, so
//     the cancel aborts it instead of finishing it.
//
// An answer without parts is left alone. The merge then keeps the recorded parts, and a refusal
// already recorded the segment's parts. Mock jobs are not checked, as in UpdateWork.
func (m *Manager) stopStaleCopies(job *Job) {
	if !job.Request.HasSync() {
		return
	}
	segments := job.GetSegments()
	for requestID, result := range job.WorkResults {
		parts := result.WorkResult.GetParts()
		if len(parts) == 0 {
			continue
		}
		mismatch := job.checkPartsMatchSegment(requestID, parts)
		if mismatch == nil {
			continue
		}
		index, err := strconv.Atoi(requestID)
		if err != nil || index < 0 || index >= len(segments) {
			// The job's results are keyed by its own segments, so this cannot happen. Without a
			// segment there are no parts to put in, and a finish refuses the result as a bug.
			continue
		}
		m.log.Warn("a cancel's answer has parts that do not match the job's segments, so the job is aborted instead of finished",
			zap.String("jobID", job.GetId()), zap.String("requestID", requestID), zap.String("path", job.Request.GetPath()), zap.Error(mismatch))
		result.WorkResult.Parts = rst.NewWorkParts(segments[index])
		result.NeverAllowedToStart = false
		if result.Status().GetState() == flex.Work_COMPLETED {
			result.Status().SetState(flex.Work_CANCELLED)
			m.workerManager.RecordWorkTransition(flex.Work_COMPLETED, flex.Work_CANCELLED, job.Request.GetRemoteStorageTarget())
		}
		result.Status().SetMessage(result.Status().GetMessage() + "; the answer's parts do not match this request's segment, so it came from a copy of the request from an older plan of the job: " + mismatch.Error())
		job.WorkResults[requestID] = result
	}
}

func (m *Manager) completeJob(job *Job, client rst.Provider, abort bool) error {
	if job.GetRequest().HasBuilder() {
		return job.CompleteBuilder(m.ctx, client, abort, m.cancelReservedRequest)
	}
	return job.Complete(m.ctx, client, abort, m.readContentLock)
}

// recordSubmitResponseStatus stores the response status of the submission that recorded job, so a
// request replayed with the same job_id gets the same answer. A job's state alone doesn't say what
// it was answered, because different answers can leave a job in the same state. Nothing is stored
// when the call recorded no job of its own, so a replay keeps the earlier answer.
func recordSubmitResponseStatus(jobs map[string]*Job, job *Job, answer error) {
	if recorded, ok := jobs[job.GetId()]; ok && recorded == job {
		status, _ := SubmitResponseStatus(answer)
		job.SetSubmitStatus(status)
	}
}

// releaseLockAfterSubmit releases the content lock on path unless a job on the path still needs it.
//
// If the lock is not needed but the release fails then a job will be left behind so it can
// be cancelled later to release the lock.
func (m *Manager) releaseLockAfterSubmit(path string, request *beeremote.JobRequest, jobs map[string]*Job, job *Job, replayed bool, answer error) *beeremote.JobResult {
	if request.HasBuilder() {
		return nil
	}
	_, releaseErr := m.releaseUnusedFileLockFn(path, jobs)
	if releaseErr == nil {
		return nil
	}
	m.log.Warn("unable to release the content lock after the request ended", zap.String("path", path), zap.Error(releaseErr))

	// The lock was no longer needed but was failed to be released. In order to avoid having an
	// orphaned lock, add a job to cancel so the lock can be released later.
	failed, ok := jobs[job.GetId()]
	if !ok || (failed != job && !replayed) {
		if ok {
			job.Job.SetId(uuid.NewString())
		}
		failed = job
		jobs[failed.GetId()] = failed
		submitStatus, _ := SubmitResponseStatus(answer)
		failed.SetSubmitStatus(submitStatus)
	}
	status := failed.GetStatus()
	status.SetState(beeremote.Job_FAILED)
	status.SetMessage(appendMessage(status.GetMessage(), "unable to release the content lock, cancel this job to try again: "+releaseErr.Error()))
	status.SetUpdated(timestamppb.Now())
	return &beeremote.JobResult{
		Job:          failed.Get(),
		WorkRequests: rst.RecreateWorkRequests(failed.Get(), failed.GetSegments()),
		WorkResults:  getProtoWorkResults(failed.WorkResults),
	}
}

// cancelClaimedReservation ends a claimed reservation that SubmitJobRequest refused. It runs before
// the job is scheduled, while the path entry is held and before the content lock release at the end
// of the submit. job is the reserved job the claim selected. It already carries the claim's request
// and is in the path entry, so the change is committed with that entry. reason is the refusal
// SubmitJobRequest returns.
//
// The claimer may have changed the file for its request before it claimed. Remote undoes those
// changes here with the RST abort, which reads the locked info the claimer's plan recorded in the
// claim's request. The reservation kept the file locked until the claim, so that locked info still
// describes the file. The rules:
//   - A request whose generation status says nothing was changed is CANCELLED without an abort.
//     See generationChangedNothing.
//   - A successful abort leaves the job CANCELLED. A CANCELLED job does not need the content lock,
//     so the release at the end of the submit clears it unless another job still needs it.
//   - A failed abort, or an RST that remote does not know, leaves the job FAILED. A FAILED job keeps
//     the content lock, and a cancel retries the abort.
func (m *Manager) cancelClaimedReservation(job *Job, reason error) {
	status := job.GetStatus()
	status.SetMessage(reason.Error())
	if generationChangedNothing(job.GetRequest()) {
		status.SetState(beeremote.Job_CANCELLED)
		return
	}

	rstClient, ok := m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]
	if !ok {
		// Remote pushes its RST map to every sync node, and a builder turns an RST missing from that
		// map into FAILED_PRECONDITION. So this RST was removed after the request was built.
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(appendMessage(status.GetMessage(), "unable to undo the changes made for this request because the RST no longer exists (add it back and cancel the job, or force the cancel to leave the file as it is)"))
		return
	}
	if err := m.completeJob(job, rstClient, true); err != nil {
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(appendMessage(status.GetMessage(), "unable to undo the changes made for this request (cancel the job to try again, or force the cancel to leave the file as it is): "+err.Error()))
		return
	}
	status.SetState(beeremote.Job_CANCELLED)
}

// abortCancelledReservation runs the RST abort again for job, a reservation that was cancelled
// before anything claimed it. SubmitJobRequest calls it when a claim for that reservation arrives,
// while the path entry is held. The claimer may have changed the file after the cancel's abort ran,
// because it applies its plan before it claims. Only a CANCELLED reservation is aborted. A FAILED
// one already keeps the content lock, and its own cancel retries the abort.
//
// A failed abort leaves the job FAILED, so it keeps the content lock and a cancel can retry it.
func (m *Manager) abortCancelledReservation(job *Job) {
	status := job.GetStatus()
	if status.GetState() != beeremote.Job_CANCELLED {
		return
	}
	rstClient, ok := m.workerManager.RemoteStorageTargets[job.Request.GetRemoteStorageTarget()]
	if !ok {
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(appendMessage(status.GetMessage(), "a claim arrived after the reservation was cancelled, and its changes could not be undone because the RST no longer exists (add it back and cancel the job, or force the cancel to leave the file as it is)"))
		status.SetUpdated(timestamppb.Now())
		return
	}
	if err := m.completeJob(job, rstClient, true); err != nil {
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage(appendMessage(status.GetMessage(), "a claim arrived after the reservation was cancelled, and its changes could not be undone (cancel the job to try again, or force the cancel to leave the file as it is): "+err.Error()))
		status.SetUpdated(timestamppb.Now())
	}
}

// generationChangedNothing reports whether request's generation status says its submitter made no
// change to the file that a job owns, so the RST abort has nothing to undo. The submitter sets the
// status when it found the outcome before any job was needed:
//   - ALREADY_COMPLETE and ALREADY_OFFLOADED: any change the submitter made is that outcome, such as
//     the stub of an offloaded file. An abort would undo a correct result.
//   - FAILED_PRECONDITION: the submitter stopped before it changed the file, or undid its own
//     changes. A builder also uses it to cancel a reservation for a file that changed before it was
//     locked. An abort would then act on a file the request never described.
//
// ERROR and requests without a status are aborted, because their submitter may have left changes.
func generationChangedNothing(request *beeremote.JobRequest) bool {
	if !request.HasGenerationStatus() {
		return false
	}
	switch request.GetGenerationStatus().GetState() {
	case beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE,
		beeremote.JobRequest_GenerationStatus_ALREADY_OFFLOADED,
		beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION:
		return true
	}
	return false
}

// cancelReservedRequest cancels the job a bulk operation reserved for one path. It is the
// CancelRequestFn that completeJob hands the provider, and the provider calls it once per entry of
// a cancelled operation's walk. path and jobId identify that entry.
//
// The job it finds is usually not still reserved. A bulk operation keeps its request open until the
// job submitted for that path reaches a terminal state, so at teardown the job is typically
// SCHEDULED or RUNNING with work requests already dispatched to sync nodes. Cancelling it means
// stopping that work on the nodes, not relabelling the job, so the decision is left to
// updateJobState(). That succeeds only once every node confirms the work is no longer running. The
// job then ends CANCELLED, or COMPLETED or OFFLOADED when every work request finished before the
// cancel reached it. An unconfirmed stop leaves the job UNKNOWN and is returned as an error here.
//
// It takes the path lock itself, so no caller may hold it. A builder's own path is never absorbed
// into a bulk operation, so a builder job cannot reach its own path entry through this. A job whose
// work requests must be stopped on the nodes is cancelled in steps, see pendingCancel. A job that
// another cancel already owns is not cancelled again, and that is returned as an error.
func (m *Manager) cancelReservedRequest(path string, jobId string) (err error) {
	// A provider's walk may report a path without the leading slash. cleanJobPath turns it into the
	// key its job was recorded under.
	path = cleanJobPath(path)
	pathEntry, commitAndReleasePath, pathEntryErr := m.pathStore.GetAndLockEntry(path)
	if pathEntryErr != nil {
		if errors.Is(pathEntryErr, kvstore.ErrEntryNotInDB) || errors.Is(pathEntryErr, kvstore.ErrEntryAlreadyDeleted) {
			// Path entry no longer exists so there's nothing left to cancel. ErrEntryAlreadyDeleted
			// means it was deleted while this call waited for its lock.
			return nil
		}
		return pathEntryErr
	}

	job, ok := pathEntry.Value[jobId]
	if !ok {
		// Job reached a terminal state and was deleted so there is nothing to cancel.
		return commitAndReleasePath()
	}

	// Not forced: a cancel that cannot be confirmed must fail loudly here rather than stamp the job
	// CANCELLED while a node may still be writing the file.
	success, _, message, pending := m.updateJobState(path, job, beeremote.UpdateJobsRequest_CANCELLED, false, true)
	if pending == nil {
		err = m.finishReservedRequestCancel(path, pathEntry.Value, jobId, success, message)
		if commitErr := commitAndReleasePath(); commitErr != nil {
			err = errors.Join(err, commitErr)
		}
		return err
	}

	// Commit CANCELLING before any node is asked. After a restart the job then stays active until
	// its cancel ends, see finishOrphanedCancel.
	if commitErr := commitAndReleasePath(); commitErr != nil {
		m.releaseCancels([]*pendingCancel{pending})
		return fmt.Errorf("unable to cancel reserved job %s for path %s: %w", jobId, path, commitErr)
	}
	var outcomeErr error
	err = m.finishPendingCancels(path, []*pendingCancel{pending}, func(jobs map[string]*Job, outcomes map[string]cancelOutcome) {
		outcome, ok := outcomes[jobId]
		if !ok {
			outcomeErr = fmt.Errorf("unable to cancel reserved job %s for path %s: the job changed while its cancel waited for the worker nodes (this is a bug)", jobId, path)
			return
		}
		outcomeErr = m.finishReservedRequestCancel(path, jobs, jobId, outcome.success, outcome.message)
	})
	return errors.Join(outcomeErr, err)
}

// finishReservedRequestCancel ends cancelReservedRequest once the job's cancel has its outcome. It
// runs under the path lock. jobs are the path entry's jobs. It returns an error when the cancel was
// not successful, and otherwise clears the content lock unless another job still needs it.
func (m *Manager) finishReservedRequestCancel(path string, jobs map[string]*Job, jobId string, success bool, message string) error {
	if !success {
		if message == "" {
			// The failure paths report through the job status rather than the return value.
			message = jobs[jobId].GetStatus().GetMessage()
		}
		return fmt.Errorf("unable to cancel reserved job %s for path %s: %s", jobId, path, message)
	}

	// Release only once the cancel is confirmed. A job left UNKNOWN may still have a node writing
	// the file, so it keeps the lock until it is cancelled.
	if _, releaseLockErr := m.releaseUnusedFileLockFn(path, jobs); releaseLockErr != nil {
		return fmt.Errorf("unable to clear lock: %w", releaseLockErr)
	}
	return nil
}

// recordJobTerminal records metrics and emits a structured log when a job
// reaches a terminal state.
func (m *Manager) recordJobTerminal(job *Job, terminalState string) {
	logFields := []zap.Field{
		zap.String("state", terminalState),
		zap.Int("rst_id", int(job.Request.GetRemoteStorageTarget())),
		zap.String("job_id", job.GetId()),
		zap.String("path", job.Request.GetPath()),
		zap.String("message", job.GetStatus().GetMessage()),
	}
	switch terminalState {
	case "failed", "unknown":
		m.log.Warn("job reached terminal state", logFields...)
	case "cancelled":
		m.log.Info("job reached terminal state", logFields...)
	default: // "completed", "offloaded"
		m.log.Debug("job reached terminal state", logFields...)
	}

	attrs := metric.WithAttributes(
		attrState.String(terminalState),
		attrRSTID.Int(int(job.Request.GetRemoteStorageTarget())),
	)
	m.metrics.jobTerminal.Add(context.Background(), 1, attrs)
	if created := job.GetCreated(); created != nil && created.IsValid() {
		duration := stdtime.Since(created.AsTime()).Seconds()
		m.metrics.jobDuration.Record(context.Background(), duration, attrs)
	}
}

// isTerminalState reports whether state is a terminal job state for metrics and logging purposes.
// This is broader than Job.InTerminalState(), which covers only COMPLETED, OFFLOADED, and CANCELLED
// — the "clean" states where a job can be deleted without orphaned requests. FAILED and UNKNOWN are
// terminal here because no further work is running, but they require user intervention before
// deletion.
//
// RESERVED is also counted because it has not been in an active state yet and has not been counted
// as a job.
func isTerminalState(state beeremote.Job_State) bool {
	switch state {
	case beeremote.Job_COMPLETED,
		beeremote.Job_CANCELLED,
		beeremote.Job_FAILED,
		beeremote.Job_OFFLOADED,
		beeremote.Job_RESERVED,
		beeremote.Job_UNKNOWN:
		return true
	}
	return false
}

// jobStateString returns the metric attribute string for any job state.
// Unrecognized numeric values fall through to "unrecognized"
func jobStateString(state beeremote.Job_State) string {
	if name, ok := beeremote.Job_State_name[int32(state)]; ok {
		return strings.ToLower(name)
	}
	return "unrecognized"
}

// jobNeedsFileLock reports whether one job still relies on the content lock of its path. A job
// needs the lock until it reaches a terminal state:
//   - SCHEDULED, RUNNING and ERROR jobs have work requests on the sync nodes that read or write
//     the file. ERROR work requests are still being retried.
//   - CANCELLING jobs may still have work requests running until their cancel decides how they end.
//   - RESERVED jobs are locked by the builder right after remote records the reservation. The
//     builder or bulk operation that claims the job expects the file to be unchanged since then.
//     A reservation keeps the lock even before the builder sets it, so nothing on the path can
//     clear a lock the builder is about to rely on.
//   - UNASSIGNED jobs were locked by the submitter and are about to be scheduled.
//   - FAILED jobs keep their external IDs, such as a multipart upload, and only release the lock
//     once the user cancels them.
//   - UNKNOWN jobs may still have work on a node that did not confirm it stopped.
//   - UNSPECIFIED only happens through a bug, so the lock is kept to be safe.
//   - COMPLETED, CANCELLED and OFFLOADED jobs are history. An offloaded file keeps its lock through
//     the data state check in getDefaultReleaseUnusedFileLock, not through its job. Counting
//     OFFLOADED would leave a restored file locked forever.
//
// Builder jobs follow a narrower rule. A builder locks a file only after reserving a job for it,
// and hands the lock to that job when it claims or cancels the reservation. It clears the lock
// itself only when it just set it for a request that writes the file, and the file had changed. So
// a builder counts only while it is SCHEDULED, RUNNING or CANCELLING, because its pass may be
// holding the lock at that moment. A builder that stopped must not count, because a job it spawned
// may run on the builder's own path. That job would then never release its lock.
func jobNeedsFileLock(job *Job) bool {
	if job.Request.HasBuilder() {
		return job.InActiveState()
	}

	return !job.InTerminalState()
}

// anyJobNeedsFileLock runs before remote clears the content lock on a path. It reports whether any
// job recorded for the path still relies on that lock, in which case the lock must be kept. The
// lock is one flag on the file, not one per job. Read-only uploads of one file to different RSTs
// can run side by side and share it, so the job that finishes last must not clear it while another
// job still needs it. See jobNeedsFileLock for the rule applied to each job.
func anyJobNeedsFileLock(pathEntryJobs map[string]*Job) bool {
	for _, pathEntryJob := range pathEntryJobs {
		if jobNeedsFileLock(pathEntryJob) {
			return true
		}
	}
	return false
}

// releaseUnusedFileLockFn clears the content lock on path when no job in jobs still needs it and
// the file is not offloaded. jobs must be the path entry's jobs, read while the entry is held.
// released is true when the lock is clear afterwards, including when it was already clear.
//
// The content lock is one flag on the file, not one per job. Read-only uploads of one file to
// different RSTs can run at the same time and share it. So only remote decides whether it is
// released because only remote sees every job on the path and only while it holds the path
// entry. The last job to finish releases it.
type releaseUnusedFileLockFn func(path string, jobs map[string]*Job) (released bool, err error)

func getDefaultReleaseUnusedFileLock(ctx context.Context) releaseUnusedFileLockFn {
	return func(path string, pathEntryJobs map[string]*Job) (bool, error) {
		if anyJobNeedsFileLock(pathEntryJobs) {
			return false, nil
		}

		if dataState, err := entry.GetFileDataState(ctx, path); err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
				return false, nil
			}
			return false, err
		} else if beegfs.IsDataStateOffloaded(dataState) {
			return false, nil
		}

		err := entry.ClearAccessFlags(ctx, path, beegfs.LockedContentAccessFlags)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return false, nil
		}
		if err != nil && !errors.Is(err, entry.ErrAccessFlagsUnchanged) {
			return false, fmt.Errorf("unable to write lock: %w", err)
		}
		return true, nil
	}
}

func (m *Manager) GetRSTConfig() ([]*flex.RemoteStorageTarget, error) {
	rstConfigs := []*flex.RemoteStorageTarget{}
	for _, client := range m.workerManager.RemoteStorageTargets {
		rstConfigs = append(rstConfigs, client.GetConfig())
	}
	return rstConfigs, nil
}

func (m *Manager) GetStubContents(path string) (uint32, string, error) {
	return m.workerManager.GetStubContents(m.ctx, path)
}

func (m *Manager) Stop() {
	m.ctxCancel()
	m.wg.Wait()
	if m.pendingSyncGaugeReg != nil {
		_ = m.pendingSyncGaugeReg.Unregister()
	}
	m.log.Info("stopped manager")
}
