package workermgr

import (
	"context"
	"errors"
	"fmt"
	"path"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/internal/connauth"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// nodeWaitInterval is how often WaitForNodes checks whether the nodes it waits for connected.
const nodeWaitInterval = 100 * time.Millisecond

var (
	attrState = attribute.Key("state")
	attrRSTID = attribute.Key("rst.id")
)

// Configuration that should apply to all nodes.
type Config struct {
}

// The WorkerManager handles mapping WorkRequests to the appropriate node type.
type Manager struct {
	log *logger.Logger
	// The wait group is incremented for each node that is being managed.
	// This is how we ensure all nodes are disconnected before shutting down.
	nodeWG *sync.WaitGroup
	// nodePools allows us to define a different pool for each type of worker
	// node. Currently we only support one Pool per NodeType, however in the
	// future nodePools could be modified to support multiple Pools for each
	// NodeType and the Pool struct extended to include additional selection
	// criteria.
	nodePools map[worker.Type]*Pool
	config    Config
	// WorkerManager maintains the list of RSTs because it is responsible for
	// keeping the configuration on all worker nodes in sync. This is exported
	// so other components like JobMgr can also reference it as needed.
	// TODO: https://github.com/ThinkParQ/bee-remote/issues/29
	// Allow RST configuration to be dynamically updated. This is complicated
	// because we'll have to add locking and figure out how to handle when there
	// are existing jobs for a changed/removed RST.
	RemoteStorageTargets map[uint32]rst.Provider
	mountPoint           filesystem.Provider
	requiredFeatures     map[string]*flex.Feature
	// WorkActive counts entries into non-terminal work states.
	// Exported so job.Manager can record transitions in UpdateWork.
	WorkActive metric.Int64Counter
	// WorkTerminal counts work requests that reached a terminal state.
	// Exported so job.Manager can record transitions in UpdateWork.
	WorkTerminal metric.Int64Counter
}

// JobSubmission is used to submit a Job and its associated work requests to be
// executed on one or more workers. There are a few reasons we don't submit work
// requests directly: (1) we only have to do a single database update when
// tracking what workers are handling each request in a particular job, and (2)
// we can ensure requests in a particular job can be assigned out at once,
// potentially allowing smaller jobs (as determined by number of requests) to be
// ordered ahead of larger jobs.
type JobSubmission struct {
	JobID        string
	WorkRequests []*flex.WorkRequest
	// OriginNode is the ID of the worker node that submitted this job, or empty when it came from
	// somewhere that is not a worker node (such as the CLI). It is only a hint used to break ties
	// when the request has to go to a draining node, see Pool.assignmentCandidates.
	OriginNode string
}

type JobUpdate struct {
	JobID       string
	WorkResults map[string]worker.WorkResult
	// The job update contains the new state for all work request(s) associated with the job. This
	// forces the caller to map the new job state to the new worker request state.
	NewState flex.UpdateWorkRequest_NewState
	// RSTID is the remote storage target ID for all work requests in this update, used for metrics.
	RSTID uint32
}

// NewManager() is also responsible for setting up RST clients. As this can involve network
// operations it accepts a context that can be cancelled if it should stop trying to configure the
// manager. It does not (nor should it) use this context for anything else, and Stop() must be
// called to shutdown worker nodes. authState comes from connauth.FromMount. Every worker node sends
// the hash of its secret on each call, or nothing when connection authentication is off.
func NewManager(
	ctx context.Context,
	log *logger.Logger,
	managerConfig Config,
	workerConfigs []worker.Config,
	authState connauth.State,
	rstConfigs []*flex.RemoteStorageTarget,
	beeRmtConfig *flex.BeeRemoteNode,
	mountPoint filesystem.Provider,
	requiredFeatures map[string]*flex.Feature,
	stateRoot string,
) (*Manager, error) {
	log = log.With(zap.String("component", path.Base(reflect.TypeFor[Manager]().PkgPath())))

	// The config loader already validated stateRoot. It is checked again here because every bulk
	// state path is joined onto the mount from it, so a value that escaped the mount would put root
	// owned writes somewhere else. The on-disk checks happen when state is opened. See openStateRoot
	// in common/rst.
	stateRoot, err := rst.ValidateStateRoot(stateRoot)
	if err != nil {
		return nil, fmt.Errorf("invalid state root for bulk operations: %w", err)
	}

	rstMap := make(map[uint32]rst.Provider)
	for _, config := range rstConfigs {
		configId := config.GetId()
		if configId == rst.JobBuilderRstId {
			return nil, fmt.Errorf("invalid remote storage target Id: %d", configId)
		}
		// We could provide a real context here it it ever became necessary, however `NewManager()`
		// is not expected to be run in a separate goroutine so we shouldn't become blocked if the
		// user tries to shutdown via Ctrl+C.
		rst, err := rst.New(ctx, config, mountPoint, stateRoot)
		if err != nil {
			return nil, fmt.Errorf("encountered an error setting up remote storage target: %w", err)
		}
		if _, ok := rstMap[configId]; ok {
			return nil, fmt.Errorf("found multiple remote storage targets with the same ID: %d", configId)
		}
		rstMap[configId] = rst
	}

	rstMap[rst.JobBuilderRstId] = rst.NewJobBuilderClient(ctx, rstMap, mountPoint, stateRoot)

	nodePools := make(map[worker.Type]*Pool, 0)
	nodes, err := worker.NewWorkerNodesFromConfig(log.Logger, workerConfigs, authState.Secret)
	if err != nil {
		log.Warn("encountered one or more errors configuring workers", zap.Error(err))
	}

	for _, n := range nodes {
		if _, ok := nodePools[n.GetNodeType()]; !ok {
			nodePools[n.GetNodeType()] = &Pool{
				nodeType: n.GetNodeType(),
				nodes:    make([]worker.Worker, 0),
				nodeMap:  map[string]worker.Worker{},
				next:     0,
				mu:       new(sync.Mutex),
				// TODO: https://github.com/ThinkParQ/bee-remote/issues/29
				// If/when we allow dynamic configuration this won't work. We would need to
				// pass a reference to the actual RST clients and provide methods to get their
				// configuration. The ClientStore will likely make this easy to update.
				workerConfig: flex.UpdateConfigRequest_builder{Rsts: rstConfigs, BeeRemote: beeRmtConfig, StateRoot: stateRoot}.Build(),
			}
		}
		nodePools[n.GetNodeType()].nodeMap[n.GetID()] = n
		nodePools[n.GetNodeType()].nodes = append(nodePools[n.GetNodeType()].nodes, n)
	}

	meter := log.Meter("workermgr")
	workActive, err := meter.Int64Counter("remote.work.active",
		metric.WithDescription("Number of times work requests entered each non-terminal state. "+
			"Use rate() for throughput. To compute current occupancy of state S: "+
			"increase(work.active{state=S}) minus the sum of increase(work.active{state=T}) "+
			"for all states T directly reachable from S, minus increase(remote.work.terminal) "+
			"for WRs whose last non-terminal state was S."),
		metric.WithUnit("{work}"),
	)
	if err != nil {
		log.Warn("failed to create work active counter, metrics will be no-ops", zap.Error(err))
	}
	workTerminal, err := meter.Int64Counter("remote.work.terminal",
		metric.WithDescription("Work requests that reached a terminal state"),
		metric.WithUnit("{work}"),
	)
	if err != nil {
		log.Warn("failed to create work terminal counter, metrics will be no-ops", zap.Error(err))
	}

	workerManager := &Manager{
		log:                  log,
		nodeWG:               new(sync.WaitGroup),
		nodePools:            nodePools,
		config:               managerConfig,
		RemoteStorageTargets: rstMap,
		mountPoint:           mountPoint,
		requiredFeatures:     requiredFeatures,
		WorkActive:           workActive,
		WorkTerminal:         workTerminal,
	}

	return workerManager, nil
}

func (m *Manager) Start() error {
	// TODO: https://github.com/ThinkParQ/bee-remote/issues/29
	// Remove once we allow dynamic configuration updates since it is okay
	// if we startup with bad configuration (it can be fixed later).
	if len(m.nodePools) == 0 {
		return fmt.Errorf("no valid workers could be configured")
	}
	// Bring all node pools online:
	for _, pool := range m.nodePools {
		pool.HandleAll(m.nodeWG, m.requiredFeatures)
	}
	return nil
}

// SubmitJob schedules the work requests for a job across one or more worker nodes. It returns an
// error if anything goes wrong during scheduling even if the issue is potentially transient,
// because there is no mechanism for BeeRemote to automatically retry jobs with errors later (such
// as if all nodes in a pool are offline). This error should be returned to the user immediately to
// let them know to retry. If no WR is still running the job status is failed, and if there was an
// issue cancelling any WRs the job status is unknown. A WR that completed before its cancel counts
// as no longer running. Either way the caller must review the issue
// and clean up before the job can be submitted again.
//
// Note SubmitJob never reports the job as cancelled even when every WR was cancelled. Cancelling a
// job also requires walking back any local file state the RST client applied while generating the
// work requests, and only the caller can do that. Callers own promoting a failed job to cancelled
// once they have successfully aborted it with the RST.
//
// It returns a map of individual work results and and the overall status of the job submission. If
// all requests have the same state, that is the overall status. Otherwise the overall status is
// unknown if one or more requests cannot be cancelled after an initial failure. If an error occurs
// the map and status should be checked to ensure they are not nil, otherwise they can be used to
// further diagnose the issue without requiring additional requests to get the status of the job.
// AvailableWorkers returns how many work requests the pool for nodeType can run concurrently right
// now. It is used to size jobs so a transfer is not split into far more segments than the cluster
// can ever run at once. Zero means there is no pool for the type or no node in it is currently
// eligible for work.
func (m *Manager) AvailableWorkers(nodeType worker.Type) int {
	pool, ok := m.nodePools[nodeType]
	if !ok {
		return 0
	}
	return pool.AvailableWorkers()
}

func (m *Manager) SubmitJob(js JobSubmission) (map[string]worker.WorkResult, *beeremote.Job_Status, error) {

	workResults := make(map[string]worker.WorkResult)
	// If we're unable to schedule any of the work requests this is set to false
	// so we know to cancel any WRs that were scheduled.
	allScheduled := true

	// Iterate over the work requests in the job submission and attempt to schedule them while
	// simultaneously adding them to the work results. Assignment stops at the first failure.
	// Continuing would only hand more requests to workers that immediately start work we are about
	// to cancel, and every extra assignment is another cancellation that could fail and leave the
	// job in an unknown state.
	for i, workRequest := range js.WorkRequests {
		// WorkerID will be empty if an error happens.
		workerID := ""

		var result worker.WorkResult
		// If an error occurs return it as the message in the work response status.
		var err error

		nodeType := NodeTypeForWorkRequest(workRequest)

		pool, ok := m.nodePools[nodeType]
		if !ok {
			err = fmt.Errorf("%s: %w", nodeType, ErrNoPoolsForNodeType)
			result.WorkResult = newMinimalWorkResult(workRequest, flex.Work_FAILED, err.Error())
			allScheduled = false
		} else {
			var work *flex.Work
			workerID, work, err = pool.assignToLeastBusyWorker(workRequest, js.OriginNode)
			if err != nil {
				// If there was a failure assemble a minimal work result. An error from
				// assignToLeastBusyWorker() means the request was not assigned to any nodes, so it
				// is automatically cancelled when we cancel the requests that were assigned.
				allScheduled = false
				result.WorkResult = newMinimalWorkResult(workRequest, flex.Work_CREATED, "error communicating to node: "+err.Error())
			} else if work.GetStatus() == nil {
				// Nothing here can track or later update a result with no status, and recording one
				// would hand a nil status to UpdateJob below. Treat it as a node that failed to
				// accept the request, which it effectively did.
				allScheduled = false
				workerID = ""
				result.WorkResult = newMinimalWorkResult(workRequest, flex.Work_CREATED, "node did not return a usable work result for the request")
			} else {
				if work.GetStatus().GetState() != flex.Work_SCHEDULED {
					allScheduled = false
				}
				result.WorkResult = work
			}
		}

		result.AssignedNode = workerID
		result.AssignedPool = nodeType
		workResults[workRequest.GetRequestId()] = result
		m.recordInitialWork(result.WorkResult.GetStatus().GetState(), workRequest.GetRemoteStorageTarget())

		if !allScheduled {
			// Record the requests we never attempted so the results stay one-to-one with the work
			// requests. They were never sent to a node so there is nothing to cancel, and leaving
			// the assigned node and pool unset reflects that.
			for _, unattempted := range js.WorkRequests[i+1:] {
				workResults[unattempted.GetRequestId()] = worker.WorkResult{
					WorkResult: newMinimalWorkResult(unattempted, flex.Work_CANCELLED,
						"never scheduled because an earlier work request in this job could not be scheduled"),
				}
				m.recordInitialWork(flex.Work_CANCELLED, unattempted.GetRemoteStorageTarget())
			}
			break
		}
	}

	var status beeremote.Job_Status
	var err error

	if !allScheduled {
		status.SetState(beeremote.Job_FAILED)
		status.SetMessage("work requests were cancelled because one or more of them could not be scheduled")
		err = fmt.Errorf("work requests were automatically cancelled because there was an error scheduling one or more of them (inspect the job for details then submit a new job)")

		jobUpdate := JobUpdate{
			JobID:       js.JobID,
			WorkResults: workResults,
			NewState:    flex.UpdateWorkRequest_CANCELLED,
			RSTID:       js.WorkRequests[0].GetRemoteStorageTarget(),
		}
		var allCancelled bool
		workResults, allCancelled = m.UpdateJob(jobUpdate)
		if !allCancelled {
			status.SetState(beeremote.Job_UNKNOWN)
			status.SetMessage("job status is unknown because one or more work requests could not be cancelled after initial scheduling failure (inspect individual results for details then cancel the job before submitting a new one)")
			err = fmt.Errorf("attempted to cancel the job after an error scheduling one or more work requests, but there was an error cancelling the work requests (inspect the job for details then cancel the job before submitting a new one)")
		}
	} else {
		status.SetState(beeremote.Job_SCHEDULED)
		status.SetMessage("finished scheduling work requests")
	}
	status.SetUpdated(timestamppb.Now())
	return workResults, &status, err
}

// newMinimalWorkResult assembles the minimum viable work result for a request that never got a
// response from a worker node, either because it could not be assigned to one or because it was
// never attempted.
func newMinimalWorkResult(wr *flex.WorkRequest, state flex.Work_State, message string) *flex.Work {
	return flex.Work_builder{
		Path:      wr.GetPath(),
		JobId:     wr.GetJobId(),
		RequestId: wr.GetRequestId(),
		Status: flex.Work_Status_builder{
			State:   state,
			Message: message,
		}.Build(),
	}.Build()
}

// UpdateJob takes a jobUpdate containing work results for outstanding work
// requests and a new state. It attempts to communicate with the worker node
// running the work requests to set the new state and returns the updated
// WorkResults and a bool indicating if all work requests were updated to the
// requested state (true) or false if any updates failed or resulted in a
// different state than what was requested.
//
// A cancel answered COMPLETED counts as updated, because that work is no longer running. So does a
// request remote already recorded COMPLETED, see KeepRecordedCompleted.
//
// The parts in a node's answer replace the recorded ones. A node reports progress only when a
// request starts, reschedules or finishes, so remote's copy is often stale. Callers need current
// parts to finish an upload or to tell whether an aborted download wrote to the file.
//
// Historical messages for each
// work result will be retained separated by a semicolon for troubleshooting.
// For example if initially a scheduling failure occurred but then the job
// was cancelled, the message from the initial failure and result of the
// cancellation request may be required to understand what happened.
//
// TODO: https://github.com/ThinkParQ/bee-remote/issues/16
// AND https://github.com/ThinkParQ/bee-remote/issues/27
// Support job updates besides just cancellations.
func (m *Manager) UpdateJob(jobUpdate JobUpdate) (map[string]worker.WorkResult, bool) {

	newResults := make(map[string]worker.WorkResult)

	// If we're unable to definitively update the state if the work request on
	// any node to the requested state, allUpdated is set to false.
	allUpdated := true

	for reqID, workResult := range jobUpdate.WorkResults {
		// Every branch below updates the status in place, so a result without one has to be given a
		// minimal stand-in first. Results are also decoded from the database, so this cannot be ruled
		// out by how they are built during submission alone.
		if workResult.Status() == nil {
			workResult.WorkResult = flex.Work_builder{
				JobId:     jobUpdate.JobID,
				RequestId: reqID,
				Status: flex.Work_Status_builder{
					State:   flex.Work_UNKNOWN,
					Message: "no work result was recorded for this request",
				}.Build(),
			}.Build()
		}
		oldState := workResult.Status().GetState()

		// A WR that was never assigned to a node cannot be running anywhere, so it is always safe to
		// cancel it regardless of the state it was left in (for example FAILED when there is no
		// pool for its node type). Note the pool is recorded even when assignment failed, so only
		// the node determines this.
		if workResult.AssignedNode == "" {
			if oldState != flex.Work_CANCELLED {
				workResult.Status().SetState(flex.Work_CANCELLED)
				workResult.Status().SetMessage(workResult.Status().GetMessage() + "; cancelling because the request is not assigned to a node")
			}
			newResults[reqID] = workResult
			m.RecordWorkTransition(oldState, flex.Work_CANCELLED, jobUpdate.RSTID)
			continue
		}

		var resp *flex.Work
		var err error
		pool, ok := m.nodePools[workResult.AssignedPool]
		if ok {
			resp, err = pool.updateWorkRequestOnNode(jobUpdate.JobID, workResult, jobUpdate.NewState)
		} else {
			err = ErrNoPoolsForNodeType
		}

		// Every answer other than COMPLETED, including an error or a missing pool, leaves a recorded
		// COMPLETED alone. See KeepRecordedCompleted.
		if jobUpdate.NewState == flex.UpdateWorkRequest_CANCELLED && oldState == flex.Work_COMPLETED &&
			(err != nil || resp.GetStatus().GetState() != flex.Work_COMPLETED) {
			answer := fmt.Sprintf("node answered %s: %s", resp.GetStatus().GetState(), resp.GetStatus().GetMessage())
			if err != nil {
				answer = err.Error()
			}
			KeepRecordedCompleted(workResult, answer)
			newResults[reqID] = workResult
			continue
		}

		if !ok {
			workResult.Status().SetState(flex.Work_UNKNOWN)
			workResult.Status().SetMessage(workResult.Status().GetMessage() + "; " + ErrNoPoolsForNodeType.Error())
			newResults[reqID] = workResult
			allUpdated = false
			m.RecordWorkTransition(oldState, flex.Work_UNKNOWN, jobUpdate.RSTID)
			continue
		}

		if err != nil {
			if errors.Is(err, worker.ErrWorkRequestNotFound) {
				workResult.Status().SetState(flex.Work_CANCELLED)
				workResult.Status().SetMessage(workResult.Status().GetMessage() + "; " + err.Error())
			} else {
				workResult.Status().SetState(flex.Work_UNKNOWN)
				workResult.Status().SetMessage("error communicating to node: " + err.Error())
				allUpdated = false
			}
			newResults[reqID] = workResult
			m.RecordWorkTransition(oldState, workResult.Status().GetState(), jobUpdate.RSTID)
			continue
		}

		workResult.Status().SetState(resp.GetStatus().GetState())
		workResult.Status().SetMessage(workResult.Status().GetMessage() + "; " + resp.GetStatus().GetMessage())
		if len(resp.GetParts()) > 0 {
			// The answer comes from the node's journal, which is never behind remote's copy.
			workResult.WorkResult.Parts = resp.GetParts()
		}

		if jobUpdate.NewState == flex.UpdateWorkRequest_CANCELLED {
			switch workResult.Status().GetState() {
			case flex.Work_CANCELLED, flex.Work_COMPLETED:
			default:
				allUpdated = false
			}
		}

		newResults[reqID] = workResult
		m.RecordWorkTransition(oldState, workResult.Status().GetState(), jobUpdate.RSTID)
	}
	return newResults, allUpdated
}

// KeepRecordedCompleted keeps a request remote recorded COMPLETED when a cancel's answer says
// otherwise, and appends answer to its message. Remote records COMPLETED only from the node, and
// sync never reruns a completed request. Once the node hands the result over it drops the request,
// so it answers NotFound, or nothing when it still holds other requests of the job. Those answers,
// an error and a missing pool carry no state. The request counts as stopped.
func KeepRecordedCompleted(workResult worker.WorkResult, answer string) {
	workResult.Status().SetMessage(workResult.Status().GetMessage() + "; already completed, so the answer to the cancel is ignored: " + answer)
}

// WaitForNodes waits until every node assigned a work request in results is reachable, ONLINE or
// DRAINING, and reports whether they all are. It gives up and returns false once timeout passed or
// ctx is done. A timeout of zero checks once. Unassigned work requests, and nodes outside every
// pool, are skipped, because UpdateJob answers for them without a node.
func (m *Manager) WaitForNodes(ctx context.Context, timeout time.Duration, results ...map[string]worker.WorkResult) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(nodeWaitInterval)
	defer ticker.Stop()
	for {
		if m.nodesReachable(results) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return false
		case <-ticker.C:
		}
	}
}

// nodesReachable reports whether every node assigned a work request in results is ONLINE or
// DRAINING. See WaitForNodes for the work requests it skips.
func (m *Manager) nodesReachable(results []map[string]worker.WorkResult) bool {
	for _, jobResults := range results {
		for _, result := range jobResults {
			if result.AssignedNode == "" {
				continue
			}
			pool, ok := m.nodePools[result.AssignedPool]
			if !ok {
				continue
			}
			node, ok := pool.nodeMap[result.AssignedNode]
			if !ok {
				continue
			}
			if state := node.GetState(); state != worker.ONLINE && state != worker.DRAINING {
				return false
			}
		}
	}
	return true
}

func (m *Manager) GetStubContents(ctx context.Context, path string) (uint32, string, error) {
	id, url, err := rst.GetOffloadedUrlPartsFromFile(m.mountPoint, path)
	if err != nil {
		return 0, "", err
	}
	return id, url, nil
}

func (m *Manager) Stop() {
	// Disconnect all nodes before we stop the Manage() loop.
	// This ensures we can finish writing work requests/results to the DB.
	for _, pool := range m.nodePools {
		pool.StopAll()
	}
}

// recordInitialWork records a work request entering the metric system for the first time.
// Terminal initial states (e.g. FAILED when no pool exists) go directly to WorkTerminal;
// all others enter WorkActive.
func (m *Manager) recordInitialWork(state flex.Work_State, rstID uint32) {
	if isTerminalWorkState(state) {
		m.WorkTerminal.Add(context.Background(), 1, metric.WithAttributes(
			attrState.String(WorkStateString(state)), attrRSTID.Int(int(rstID)),
		))
	} else {
		m.WorkActive.Add(context.Background(), 1, metric.WithAttributes(
			attrState.String(WorkStateString(state)), attrRSTID.Int(int(rstID)),
		))
	}
}

// RecordWorkTransition records metric transitions for a work request state change.
// When oldState is already terminal, no recording occurs — the WR was already counted.
// Non-terminal → terminal: increments WorkTerminal only; WorkActive is monotonic and not decremented.
// Non-terminal → non-terminal: increments WorkActive for the new state; old state entry is not decremented.
func (m *Manager) RecordWorkTransition(oldState, newState flex.Work_State, rstID uint32) {
	if oldState == newState {
		return
	}
	if isTerminalWorkState(oldState) {
		return
	}
	if isTerminalWorkState(newState) {
		m.WorkTerminal.Add(context.Background(), 1, metric.WithAttributes(
			attrState.String(WorkStateString(newState)), attrRSTID.Int(int(rstID)),
		))
	} else {
		m.WorkActive.Add(context.Background(), 1, metric.WithAttributes(
			attrState.String(WorkStateString(newState)), attrRSTID.Int(int(rstID)),
		))
	}
}

// isTerminalWorkState reports whether a work state is terminal for metric purposes.
// COMPLETED and CANCELLED are clean terminal states. FAILED and UNKNOWN require user
// intervention before a job can proceed, so from a metric perspective they are also
// terminal — recording them in WorkActive would permanently inflate the active count
// since no automatic transition out of these states occurs within workermgr.
func isTerminalWorkState(state flex.Work_State) bool {
	switch state {
	case flex.Work_COMPLETED, flex.Work_CANCELLED, flex.Work_FAILED, flex.Work_UNKNOWN:
		return true
	}
	return false
}

// WorkStateString returns the metric attribute string for a work state.
// Unrecognized numeric values fall through to "unrecognized".
func WorkStateString(state flex.Work_State) string {
	if name, ok := flex.Work_State_name[int32(state)]; ok {
		return strings.ToLower(name)
	}
	return "unrecognized"
}
