package workmgr

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/thinkparq/beegfs-go/common/kvstore"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/common/scheduler"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/beeremote"
	pbr "github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// UpdateWorkRequestTimeout bounds a single attempt to update a work request to remote.
	UpdateWorkRequestTimeout               = 30 * time.Second
	workDelayMinimum         time.Duration = time.Second
	// startRetryMinDelay and startRetryMaxDelay bound the wait between attempts to ask remote to
	// start a work request, see askToStart. The wait doubles after each failed attempt.
	startRetryMinDelay = time.Second
	startRetryMaxDelay = 30 * time.Second
)

// startAnswer is how askToStart ended.
type startAnswer int

const (
	// startAllowed means remote recorded the start, so the request may write.
	startAllowed startAnswer = iota
	// startRefused means remote told the node to discard the request without writing. Remote does
	// not know the request, the job ended or is being cancelled, or the request is from an older
	// plan of the job.
	startRefused
	// startCancelled means a cancel of the request arrived while the node waited for remote. The
	// cancel takes the journal entry once the worker releases it.
	startCancelled
	// startShutDown means the node is stopping. The journal entry stays, and the replay after the
	// restart asks again.
	startShutDown
)

// sendOutcome is what sendWorkResult learned about the work result.
type sendOutcome int

const (
	// sendDelivered means remote accepted the work result.
	sendDelivered sendOutcome = iota
	// sendDiscarded means remote no longer knows the work request, for example after a force delete
	// while sync was unreachable. There is nothing left to update and nothing left to resume.
	sendDiscarded
	// sendJobCancelled means the user cancelled the work request before the result reached
	// remote. The journal entry must stay because the cancel path waits for it and cleans it up.
	sendJobCancelled
	// sendFailedSyncShutDown means the node is shutting down and the one allowed attempt failed. The
	// journal entry must stay so the replay after the restart sends the result again.
	sendFailedSyncShutDown
)

// settled reports whether remote either has the work result or no longer wants it. A settled
// result leaves nothing for the journal entry to do, so a request in a final state can delete it.
func (o sendOutcome) settled() bool {
	return o == sendDelivered || o == sendDiscarded
}

// Register custom types for serialization/deserialization via Gob when the
// package is initialized.
func init() {
	gob.Register(&workRequest{})
	gob.Register(&work{})
}

// workEntry is what is actually stored in BadgerDB for each workJournal entry, and associates a
// single work request with its result. Note the workRequest should always represent the latest
// state of the work request from BeeRemote and should not be updated internally by BeeSync. Instead
// the state of the request is tracked internally using the latest work response. In other words the
// work request state and work response state are intentionally not kept in sync. If BeeRemote wants
// to request a change that is reflected in the work request, and internally BeeSync attempts to
// bring the actual state of the request to the desired state, with the actual state of the work
// entry reflected in the latest work response. We can compare the work request and work response to
// understand the desired versus actual state of the work entry.
type workEntry struct {
	WorkRequest *workRequest
	// WorkResult represents the result of the work being carried out by this worker node including the
	// latest status and details about what parts have/haven't been completed from the work request.
	WorkResult   *work
	ExecuteAfter time.Time
	// StartAllowed records that remote answered OK when this node asked to start the request, see
	// askToStart. Only then may the request write. An entry without it never wrote, so a new copy of
	// the same request from remote replaces it, see SubmitWorkRequest. An entry from a build without
	// this field decodes as false, which is safe, because that request asks again before it writes.
	StartAllowed bool
}

// workRequest is a wrapper around the protobuf defined WorkRequest type to
// allow encoding/decoding to work properly through encoding/gob.
type workRequest struct {
	*flex.WorkRequest
}

func (w *workRequest) GobEncode() ([]byte, error) {
	data, err := proto.Marshal(w.WorkRequest)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (w *workRequest) GobDecode(data []byte) error {
	if w.WorkRequest == nil {
		w.WorkRequest = &flex.WorkRequest{}
	}
	err := proto.Unmarshal(data, w.WorkRequest)
	return err
}

// work is a wrapper around the protobuf defined work type to allow encoding/decoding to work
// properly through encoding/gob.
type work struct {
	*flex.Work
}

func (w *work) GobEncode() ([]byte, error) {
	data, err := proto.Marshal(w.Work)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (w *work) GobDecode(data []byte) error {
	if w.Work == nil {
		w.Work = &flex.Work{}
	}
	err := proto.Unmarshal(data, w.Work)
	return err
}

// workIdentifier is used as the key in the activeWork map. It uniquely identifies
// a work request made for a particular job at a specific point in time.
type workIdentifier struct {
	submissionID  string
	jobID         string
	workRequestID string
}

// workContext is the value of the activeWork map. It is the context used to
// cancel a particular work request before/after it has started.
type workContext struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// workAssignment is what is actually assigned to each worker. The worker uses the provided
// workIdentifier to lookup the associated entry in the work journal. As it finishes processing each
// part of the work request it will update the work result. When the request is finished it will
// update the status to completed then try indefinitely to send the result to BeeRemote. Once the
// work result is sent successfully it will remove the work entry in the journal. If it is the only
// work request for the job assigned to this worker node it will also remove the job store entry,
// otherwise it will only remove its own entry from the job store entry.
//
// If the context is cancelled before the workAssignment is assigned to a worker, the worker will
// silently ignore the workAssignment and move on. If the context is cancelled while the
// workAssignment is already being executed, the worker will attempt to gracefully terminate running
// the work, then update the work entry in the journal with the latest status but it WILL NOT
// attempt to send the work result to BeeRemote (that is the responsibility of whatever cancelled
// the context).
type workAssignment struct {
	ctx context.Context
	workIdentifier
}

type worker struct {
	log                  *zap.Logger
	workQueue            <-chan workAssignment
	completedWork        chan<- workIdentifier
	remoteStorageTargets *rst.ClientStore
	workJournal          *kvstore.MapStore[*workEntry]
	jobStore             *kvstore.MapStore[map[string]string]
	beeRemoteClient      *beeremote.Client
	rescheduleWork       scheduler.AddRescheduleWorkTokenFn
	workerSaturation     []func() float64
	metrics              managerMetrics
}

func (w *worker) run(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case work := <-w.workQueue:
			w.process(ctx, work)
		}
	}
}

// process carries out a single work assignment. The shutdownCtx is the worker pool's context and is
// the parent of every work.ctx. Both being cancelled means BeeSync is stopping and the request
// should be left resumable, whereas only work.ctx being cancelled means this particular request was
// cancelled (for example by `beegfs remote job cancel`) and must not resume.
func (w *worker) process(shutdownCtx context.Context, work workAssignment) {

	// Regardless if the work request was processed successfully, tell WorkMgr when we stop
	// processing this work item so it can pull more work into the queue.
	defer func() {
		if shutdownCtx.Err() != nil {
			return
		}
		select {
		case w.completedWork <- work.workIdentifier:
		case <-shutdownCtx.Done():
		}
	}()

	if work.ctx.Err() != nil {
		// If the work context was already cancelled there is nothing for us to do.
		// Just return and pick up more work.
		return
	}

	journalEntry, commitJournalEntry, err := w.workJournal.GetAndLockEntry(work.submissionID)
	if err != nil {
		if err == kvstore.ErrEntryAlreadyDeleted || err == kvstore.ErrEntryNotInDB {
			// If the entry was already deleted or not found, then likely it was cancelled before we
			// picked it up. There is nothing more for us to do. Just return and pick up more work.
			return
		}
		w.log.Warn("unknown error getting work result entry", zap.Error(err), zap.Any("workIdentifier", work.workIdentifier))
		// TODO: https://github.com/ThinkParQ/bee-remote/issues/57
		// This scenario is unlikely unless there is some actual issue accessing the database, for
		// example if the underlying disk died or was on a networked device that was temporarily in
		// accessible. In those scenarios if the DB could ever be restored, after the application
		// was restarted the journal would be replayed and this request picked back up. Ideally we
		// would tell BeeRemote in this scenario so it could update the job state to failed and
		// potentially alert the user there is a problem with this worker node that needs
		// investigating. But if we can't get the journal entry from the DB, we don't know enough
		// about the request to send the results to BeeRemote (we would need the path).
		return
	}
	entry := journalEntry.Value
	request := entry.WorkRequest
	result := entry.WorkResult
	status := result.GetStatus()
	log := w.log.With(zap.Any("jobID", work.jobID), zap.Any("requestID", work.workRequestID), zap.Any("submissionID", work.submissionID), zap.Any("workRequest", request))
	w.metrics.workRequests.Add(context.Background(), 1,
		metric.WithAttributes(
			attrState.String("processed"),
			attrPriority.Int(normalizedPriority(request.GetPriority())),
		),
	)

	// By default we just commit the updated journal entry to the database. However if we sent the
	// results to BeeRemote and there is nothing left to do with this work request then
	// cleanupEntries can be set to true so we'll attempt to cleanup the journal and job entries
	// when the method returns.
	cleanupEntries := false

	// We include all handling involving database updates except for UpdateOnly commits in a
	// deferred function. This ensures consistent handling of when and how we release and cleanup
	// database entries.
	defer func() {
		if cleanupEntries {
			// The journal entry is deleted and its lock released before the job entry is locked.
			// UpdateWork locks the job entry and then waits for the journal entry so waiting for
			// the job entry while still holding the journal entry deadlocks with a cancel that
			// arrives while this request is finishing. UpdateWork treats a journal entry that is
			// gone as a request that already finished and removes its job index entry itself.
			if err := commitJournalEntry(kvstore.WithDeleteEntry(true)); err != nil {
				// The lock is released either way. The entry and its job index entry are kept, so
				// the journal replay after a restart sends the result again and retries cleanup.
				log.Warn("error deleting journal work entry", zap.Error(err))
				return
			}
			w.metrics.workRequests.Add(context.Background(), 1,
				metric.WithAttributes(
					attrState.String("completed"),
					attrPriority.Int(normalizedPriority(request.GetPriority())),
				),
			)

			// From here on a failure only leaves a stale job index entry that points at a deleted
			// journal entry. UpdateWork removes it the next time the request is cancelled.
			jobEntry, commitJob, err := w.jobStore.GetAndLockEntry(work.jobID)
			if err != nil {
				// UpdateWork deletes the job entry when it removes the last index entry so the
				// entry being gone is expected after a cancel raced this request's completion.
				if !errors.Is(err, kvstore.ErrEntryNotInDB) && !errors.Is(err, kvstore.ErrEntryAlreadyDeleted) {
					log.Warn("error getting job entry while trying to complete work request", zap.Error(err))
				}
				return
			}

			if _, ok := jobEntry.Value[work.workRequestID]; !ok {
				// UpdateWork already removed the index entry after a cancel raced this request's
				// completion. Release the job entry unchanged.
				err = commitJob()
			} else if len(jobEntry.Value) == 1 {
				// If this is the last work request for this job, delete the entire
				// MapStore entry.
				err = commitJob(kvstore.WithDeleteEntry(true))
			} else {
				// Otherwise just delete the single work request.
				delete(jobEntry.Value, work.workRequestID)
				err = commitJob()
			}
			if err != nil {
				log.Warn("error cleaning up job entry while completing work request", zap.Error(err))
			}
			return
		}

		// Otherwise just commit the work entries to the database.
		if err := commitJournalEntry(); err != nil {
			log.Warn("error updating and releasing journal work entry", zap.Error(err))
		}
	}()

	// From here on out, any problems carrying out the work request should be reflected in the work

	// We usually expect the state to be scheduled, however it may be running after a crash. If we
	// were able to lock the journal entry we know we have an exclusive lock on the request anyway.
	// If the state is failed or an error we require the caller to update the state before we try
	// again. We'll return a result to BeeRemote so it can make a decision how to proceed.
	state := status.GetState()
	if state != flex.Work_SCHEDULED && state != flex.Work_RESCHEDULED && state != flex.Work_RUNNING {
		// The request might be completed if we were trying to send it to BeeRemote and were stopped
		// for some reason (for example to restart if the BeeRemote gRPC client was misconfigured).
		if state != flex.Work_COMPLETED {
			log.Debug("unable to execute work request (invalid starting state)")
			status.SetState(flex.Work_FAILED)
			status.SetMessage("unable to execute work request: invalid starting state " + state.String())
		}
		if w.sendWorkResult(shutdownCtx, work, result.Work).settled() {
			cleanupEntries = true
		}
		return
	}

	client, ok := w.remoteStorageTargets.Get(request.RemoteStorageTarget)
	if !ok {
		log.Debug("work request specifies an unknown RST")
		status.SetState(flex.Work_FAILED)
		status.SetMessage("work request specifies an unknown RST")
		if w.sendWorkResult(shutdownCtx, work, result.Work).settled() {
			cleanupEntries = true
		}
		return
	}

	// Check whether the work request is ready. If not, reschedule the work for a later time.
	isWorkReady, workDelay, err := client.IsWorkRequestReady(shutdownCtx, work.ctx, request.WorkRequest)
	if shutdownCtx.Err() != nil {
		status.SetState(flex.Work_RESCHEDULED)
		status.SetMessage("stopped before the work request started because the node is shutting down (it will resume)")
		entry.ExecuteAfter = time.Time{}
		if w.sendWorkResult(shutdownCtx, work, result.Work) == sendDiscarded {
			cleanupEntries = true
		}
		return
	} else if work.ctx.Err() != nil {
		status.SetState(flex.Work_CANCELLED)
		status.SetMessage("work request was aborted")
		return
	} else if err != nil {
		status.SetState(flex.Work_FAILED)
		status.SetMessage("failed to determine if work request is ready: " + err.Error())
		if w.sendWorkResult(shutdownCtx, work, result.Work).settled() {
			cleanupEntries = true
		}
		return
	} else if !isWorkReady {
		if workDelay <= workDelayMinimum {
			workDelay = workDelayMinimum
		}
		entry.ExecuteAfter = time.Now().Add(workDelay)
		status.SetState(flex.Work_RESCHEDULED)
		status.SetMessage("waiting for work request to be ready")
		if w.sendWorkResult(shutdownCtx, work, result.Work) == sendDiscarded {
			cleanupEntries = true
			return
		}
		w.rescheduleWork(work.submissionID, entry.ExecuteAfter)
		w.metrics.workRequests.Add(context.Background(), 1,
			metric.WithAttributes(
				attrState.String("rescheduled"),
				attrPriority.Int(normalizedPriority(request.GetPriority())),
			),
		)
		return
	}

	// Update the entry in BadgerDB so other goroutines can get read only access to the result.
	if state == flex.Work_SCHEDULED {
		// Rescheduled work status messages will carry information aggregative status information.
		// So, just set the running state information when the status state is scheduled.
		status.SetMessage("attempting to carry out the work request")
	}
	status.SetState(flex.Work_RUNNING)

	if err := commitJournalEntry(kvstore.WithUpdateOnly(true)); err != nil {
		log.Warn("error updating journal work entry to running", zap.Error(err))
	}

	// Nothing is written until remote recorded the start, see askToStart. This includes a request
	// resumed from the journal after a restart.
	switch w.askToStart(shutdownCtx, work, result.Work, log) {
	case startAllowed:
		entry.StartAllowed = true
		if err := commitJournalEntry(kvstore.WithUpdateOnly(true)); err != nil {
			log.Warn("error recording that remote allowed the work request to start", zap.Error(err))
		}
	case startRefused:
		cleanupEntries = true
		return
	case startCancelled:
		status.SetState(flex.Work_CANCELLED)
		status.SetMessage("work request was cancelled before remote allowed it to start")
		return
	case startShutDown:
		status.SetState(flex.Work_RESCHEDULED)
		status.SetMessage("stopped before remote allowed the work request to start because the node is shutting down (it will resume)")
		entry.ExecuteAfter = time.Time{}
		return
	}

	if request.HasBuilder() {
		cleanupEntries = w.processBuilder(shutdownCtx, work, client, entry, log)
	} else {
		// processWork can run for a long time without returning, so it checkpoints the entry after
		// each completed part instead of relying on the commit in the deferred function above.
		commitWorkPart := func() { commitJournalEntry(kvstore.WithUpdateOnly(true)) }
		cleanupEntries = w.processWork(shutdownCtx, work, client, entry, commitWorkPart, log)
	}
}

func (w *worker) processWork(shutdownCtx context.Context, work workAssignment, client rst.Provider, entry *workEntry, commitWorkPart func(), log *zap.Logger) (cleanupEntries bool) {
	request := entry.WorkRequest
	result := entry.WorkResult
	status := result.GetStatus()

	// Loop over the parts and for any that haven't completed upload or download them.
	// The work result and its parts were generated by SubmitWorkRequest().
	completedParts := 0
	for _, part := range result.Parts {
		if part.GetCompleted() {
			completedParts++
			continue
		}

		partResult := client.ExecuteWorkRequestPart(shutdownCtx, work.ctx, request.WorkRequest, part)
		if partResult == nil {
			partResult = &rst.SchedulingResult{}
		}

		if err := partResult.Err; err != nil {
			// TODO: https://github.com/ThinkParQ/bee-remote/issues/55. ExecuteWorkRequestPart
			// should return a boolean indicating if the specified error can be retried. Some
			// ephemeral errors will be retried by the RST, but longer lasting error states such as
			// the RST temporarily being unavailable should be retried here so the work request
			// state can be updated to reflect the error potentially prompting user intervention.
			// For now all errors from the RST fail the work request and return the result to
			// BeeRemote immediately, leaving no traces of the request on the worker node that would
			// allow it to be resumed later on. This behavior may be modified depending on the
			// outcome of: https://github.com/ThinkParQ/bee-remote/issues/27.
			log.Debug("error transferring part", zap.Error(err))
			status.SetState(flex.Work_FAILED)
			if errors.Is(err, unix.EAGAIN) {
				status.SetMessage("error transferring part: " + err.Error() +
					" (hint: check sysBypassFileAccessCheckOnMeta=true in the BeeGFS client config for this mount)")
			} else {
				status.SetMessage("error transferring part: " + err.Error())
			}
			if w.sendWorkResult(shutdownCtx, work, result.Work).settled() {
				cleanupEntries = true
			}
			return
		}

		if partResult.Reschedule {
			commitWorkPart()
			status.SetState(flex.Work_RESCHEDULED)
			if shutdownCtx.Err() != nil {
				status.SetMessage("stopped before all parts were synced because the node is shutting down (it will resume)")
				entry.ExecuteAfter = time.Time{}
				if w.sendWorkResult(shutdownCtx, work, result.Work) == sendDiscarded {
					cleanupEntries = true
				}
				return
			}
			status.SetMessage("stopped before all parts were synced")
			entry.ExecuteAfter = time.Now().Add(partResult.Delay)
			if w.sendWorkResult(shutdownCtx, work, result.Work) == sendDiscarded {
				cleanupEntries = true
				return
			}
			w.rescheduleWork(work.submissionID, entry.ExecuteAfter)
			w.metrics.workRequests.Add(context.Background(), 1,
				metric.WithAttributes(
					attrState.String("rescheduled"),
					attrPriority.Int(normalizedPriority(request.GetPriority())),
				),
			)
			return
		}

		if part.GetCompleted() {
			completedParts++
		}
		commitWorkPart()
	}

	if len(result.Parts) == completedParts {
		status.SetState(flex.Work_COMPLETED)
		status.SetMessage("all parts of this work request are completed")
	} else if shutdownCtx.Err() != nil {
		status.SetState(flex.Work_RESCHEDULED)
		status.SetMessage("stopped before all parts were synced because the node is shutting down (it will resume)")
		entry.ExecuteAfter = time.Time{}
		if w.sendWorkResult(shutdownCtx, work, result.Work) == sendDiscarded {
			cleanupEntries = true
		}
		return
	} else if work.ctx.Err() != nil {
		status.SetState(flex.Work_CANCELLED)
		status.SetMessage("the work context was cancelled before all parts can be synced")
		return
	} else {
		// This shouldn't happen so we set the state to failed to avoid making things worse and
		// ensure we don't silently retry this forever.
		status.SetState(flex.Work_FAILED)
		status.SetMessage("request completed but not all parts are completed (this should not happen and likely indicates a bug)")
	}

	if w.sendWorkResult(shutdownCtx, work, result.Work).settled() {
		cleanupEntries = true
	}
	return
}

func (w *worker) processBuilder(shutdownCtx context.Context, work workAssignment, client rst.Provider, entry *workEntry, log *zap.Logger) (cleanupEntries bool) {
	workRequest := entry.WorkRequest.WorkRequest
	builder := workRequest.GetBuilder()

	var builderMu sync.Mutex
	remote := rst.RemoteJobCalls{
		Submit: func(ctx context.Context, request *pbr.JobRequest) error {
			_, err := w.sendBuilderJobRequest(ctx, &builderMu, builder, request)
			return err
		},
		Reserve: func(ctx context.Context, request *pbr.JobRequest) (*pbr.Job, error) {
			return w.sendBuilderJobRequest(ctx, &builderMu, builder, request)
		},
		Cancel: func(ctx context.Context, request *pbr.JobRequest, reason error) error {
			return w.cancelBuilderReservation(ctx, &builderMu, builder, request, reason)
		},
	}
	result := client.ExecuteJobBuilderRequest(shutdownCtx, work.ctx, log, workRequest, remote, w.workerSaturation)

	if result == nil {
		result = &rst.SchedulingResult{Err: fmt.Errorf("job builder returned unexpected scheduling result")}
	}
	return w.updateBuilderJob(shutdownCtx, work, entry, result)
}

// askToStart runs before a work request writes anything. It reports the request RUNNING to remote
// and waits for the answer. Remote answers OK only after it committed the start, so remote knows
// about every request that writes. Without this, a node could run a request that remote sent but
// never recorded, for example when remote stopped between sending a job's requests and committing
// the job. Remote would then not know who writes to the file.
//
// Inputs: report is the request's result, already set RUNNING. work.ctx ends on a cancel of the
// request or on a shutdown, and shutdownCtx ends only on a shutdown.
//
// The rules:
//   - OK: the request may write.
//   - NotFound, Aborted or FailedPrecondition: remote does not know the request, the job ended or
//     is being cancelled, or the request's parts do not match the job's plan. The request is
//     discarded without writing.
//   - Any other error: remote is unreachable or could not commit. The node asks again, with a
//     wait that grows from startRetryMinDelay to startRetryMaxDelay.
//   - A cancel or a shutdown ends the wait, see startAnswer.
//
// The journal entry stays locked during the wait, as it does while the request runs. A cancel
// ends work.ctx first, which cuts off the attempt, so the cancel does not wait for remote.
func (w *worker) askToStart(shutdownCtx context.Context, work workAssignment, report *flex.Work, log *zap.Logger) startAnswer {
	delay := startRetryMinDelay
	for attempt := 1; ; attempt++ {
		if shutdownCtx.Err() != nil {
			return startShutDown
		}
		if work.ctx.Err() != nil {
			return startCancelled
		}
		attemptCtx, cancel := context.WithTimeout(work.ctx, UpdateWorkRequestTimeout)
		_, err := w.beeRemoteClient.UpdateWorkRequest(attemptCtx, report)
		cancel()
		if err == nil {
			return startAllowed
		}
		switch grpcstatus.Code(err) {
		case codes.NotFound, codes.Aborted:
			log.Info("remote refused to start the work request, so it is discarded without writing", zap.Error(err))
			return startRefused
		case codes.FailedPrecondition:
			log.Info("remote refused to start the work request because it does not match the job, so it is discarded without writing", zap.Error(err))
			return startRefused
		}
		if shutdownCtx.Err() != nil {
			return startShutDown
		}
		if work.ctx.Err() != nil {
			return startCancelled
		}
		// The first failure is a warning. Later ones are not, so an outage does not flood the log.
		if attempt == 1 {
			log.Warn("unable to ask remote to start the work request, retrying until remote answers", zap.Error(err))
		} else {
			log.Debug("unable to ask remote to start the work request, retrying", zap.Error(err), zap.Int("attempt", attempt))
		}
		select {
		case <-work.ctx.Done():
		case <-time.After(delay):
		}
		delay = min(2*delay, startRetryMaxDelay)
	}
}

// sendWorkResult reports a work result to remote and returns the outcome. The caller decides what
// to do with the journal entry based on the returned sendOutcome.
//
// Each attempt is limited to UpdateWorkRequestTimeout. It runs on a context from
// rst.DetachFromShutdown, so the two ways work.ctx can end are handled differently:
//   - A shutdown does not cut off an attempt. A stopping node gets one attempt to report, and that
//     attempt runs after the shutdown has already cancelled work.ctx.
//   - A user's cancel cuts off the attempt at once. Remote's cancel waits for this worker to
//     release the journal entry, and the node's answer to the cancel carries this result to remote.
//     So the attempt is not needed, and letting it run would only delay the cancel.
//
// A request already sent still runs on remote, because remote ignores the call's context. While
// the job is CANCELLING, remote records the result and leaves the outcome to the cancel. Remote
// ignores it if the cancel ended the job, or uses it to settle a job the cancel left UNKNOWN.
func (w *worker) sendWorkResult(shutdownCtx context.Context, work workAssignment, workResult *flex.Work) sendOutcome {
	log := w.log.With(zap.Any("jobID", work.jobID), zap.Any("requestID", work.workRequestID), zap.Any("submissionID", work.submissionID))

	for work.ctx.Err() == nil || shutdownCtx.Err() != nil {
		updateCtx, cancel := rst.DetachFromShutdown(work.ctx, shutdownCtx, UpdateWorkRequestTimeout)
		canRetry, err := w.beeRemoteClient.UpdateWorkRequest(updateCtx, workResult)
		cancel()

		if err == nil {
			return sendDelivered
		} else if !canRetry {
			log.Error("unable to send work result and unable to retry, discarding work result (does the work request still exist on remote?)", zap.Error(err))
			return sendDiscarded
		} else if shutdownCtx.Err() != nil {
			// Only allowed shutdown one attempt and it failed so keep the entries.
			log.Warn("error sending work result to remote", zap.Error(err))
			return sendFailedSyncShutDown
		} else if work.ctx.Err() != nil {
			// The user cancelled the work request during this attempt, which is expected when the
			// cancel races the result. It is not a failure to reach remote.
			log.Debug("stopped sending work result because the work request was cancelled", zap.Error(err))
			break
		}

		log.Warn("error sending work result to remote (retrying indefinitely)", zap.Error(err))

		// Don't block on shutdown waiting to retry if there is a problem sending the updated
		// work request to BeeRemote. This particularly causes problems when testing because the
		// test timeout can be exceeded because of all the time spent waiting here.
		select {
		case <-time.After(1 * time.Second):
			// TODO: https://github.com/ThinkParQ/bee-remote/issues/58
			// Evaluate if we should add an exponential backoff here and not log every time above.
		case <-work.ctx.Done():
		}
	}

	// The user cancelled the work request. The cancel path owns the journal entry from here.
	return sendJobCancelled
}

// callRemote makes one call to remote for the builder, retrying while remote is unavailable, and
// returns the call's final error:
//   - nil, or any error remote answered with, is returned as is. Asking again gets the same answer.
//   - An error wrapping rst.ErrRequestNotDelivered means ctx ended before remote confirmed it saw
//     the call, either while it was in flight or while remote was unreachable. Remote may or may
//     not have acted on it.
//
// path and label is an arbitrary name used for the call.
func (w *worker) callRemote(ctx context.Context, path string, label string, call func(ctx context.Context) error) error {
	const maxSendBuilderJobDelay = 60 * time.Second
	const initialDelay = 1 * time.Second
	delay := initialDelay

	for {
		err := call(ctx)
		switch {
		case errors.Is(err, context.Canceled):
			if ctx.Err() != nil {
				// The caller cancelled the call because the job was cancelled or the node is
				// shutting down. The call was cut off in flight, so remote may or may not have
				// received it.
				return fmt.Errorf("%w: %w", rst.ErrRequestNotDelivered, err)
			}
			// The caller did not cancel which means the connection to remote was closed so retry.
			fallthrough
		case errors.Is(err, beeremote.ErrUnavailable):
			// Retry with an exponential backoff until remote can be reached again. Only the first
			// retry is logged, because every path the builder walks can be retrying at once.
			if delay == initialDelay {
				w.log.Warn("unable to reach remote, retrying until the connection is restored", zap.String("call", label), zap.String("path", path), zap.Error(err))
			}
			select {
			case <-time.After(delay):
				delay *= 2
				if delay > maxSendBuilderJobDelay {
					delay = maxSendBuilderJobDelay
				}
				continue
			case <-ctx.Done():
				// Remote is still unreachable and ctx has ended, so stop retrying. A request from
				// the original walk is rebuilt when the builder job rewalks the path after a
				// restart. A request from a bulk operation keeps its record, so the next execute
				// replays it.
				return fmt.Errorf("%w: unable to %s before ctx ended: %w", rst.ErrRequestNotDelivered, label, err)
			}
		}
		return err
	}
}

// sendBuilderJobRequest submits request to remote, retrying while it's unavailable, and returns
// the job remote answered with, which may be nil for a refusal, and remote's answer, as callRemote
// does:
//   - A nil error means remote accepted the request and a job now owns everything the builder
//     prepared for it. A claim remote reports as already claimed is also accepted, because remote
//     only says that when an earlier attempt of this same claim landed and its reply was lost.
//   - An error wrapping rst.ErrRequestNotDelivered means ctx ended before remote confirmed it saw
//     the request. The builder must leave the request replayable. It is not counted, because
//     nothing is wrong with the request itself.
//   - Any other error means remote refused the request, so no job will ever run it and the builder
//     should revert its changes.
//
// builder's counters are incremented under mu because requests are submitted concurrently from
// every goroutine building a path for the same builder job. These counters are only updated when
// the journal entry is committed; so, if the sync node crashes before committing them then they
// will be incorrect.
func (w *worker) sendBuilderJobRequest(ctx context.Context, mu *sync.Mutex, builder *flex.BuilderJob, request *pbr.JobRequest) (*pbr.Job, error) {
	var job *pbr.Job
	err := w.callRemote(ctx, request.GetPath(), "submit job request", func(ctx context.Context) error {
		var submitErr error
		job, submitErr = w.beeRemoteClient.SubmitJobRequest(ctx, request)
		return submitErr
	})
	if errors.Is(err, rst.ErrRequestNotDelivered) {
		return job, err
	}

	isReserve := request.GetReservation() == pbr.JobRequest_RESERVE
	isClaim := request.GetReservation() == pbr.JobRequest_CLAIM
	if isReserve && rst.IsClaimedReplay(request, job) {
		// A replayed reservation that an earlier pass of this builder job already claimed. The
		// answer is that claim's, and the claim was counted when it was answered. A refused
		// reserve also comes back with a job, the one that blocked it, and is counted below.
		return job, err
	}
	if isClaim && errors.Is(err, rst.ErrJobAlreadyExists) {
		// Remote answers a claim this way only when the reserved job was already claimed by this
		// request. An earlier attempt landed but its reply was lost, either to a closed connection
		// that was retried above, or to a shutdown before the bulk operation replayed the claim.
		// The job is live and owns the plan, so reporting a refusal would count a running job as
		// refused and tell its bulk operation the request failed. For any request that is not a
		// claim, ErrJobAlreadyExists means an equivalent job is already active on the path, which
		// is a real refusal.
		err = nil
	}

	mu.Lock()
	// The count stops at zero. A crash loses the counters of the round that had not committed
	// yet, including its reserves, while the claims for those reserves still arrive afterwards.
	if isClaim && builder.JobsReserved > 0 {
		builder.JobsReserved--
	}
	if err == nil {
		if isReserve {
			builder.JobsReserved++
		} else {
			builder.Submitted++
		}
	} else if errors.Is(err, rst.ErrJobAlreadyComplete) {
		builder.JobsAlreadyComplete++
	} else if errors.Is(err, rst.ErrJobAlreadyOffloaded) {
		builder.JobsAlreadyOffloaded++
	} else if errors.Is(err, rst.ErrJobAlreadyExists) {
		builder.JobsAlreadyExist++
	} else if errors.Is(err, rst.ErrJobNotAllowed) {
		builder.JobsNotAllowed++
	} else if errors.Is(err, rst.ErrJobNotReserved) {
		builder.JobsNotReserved++
	} else {
		builder.Errors++
	}
	mu.Unlock()
	return job, err
}

// cancelBuilderReservation ends the reservation request made, for a file the builder will not
// change after all. It claims the reservation with a FAILED_PRECONDITION that carries reason.
// Remote records that claim as a CANCELLED job and releases the content lock, unless another job
// on the path still needs it. It retries while remote is unavailable, as callRemote does.
//
// Remote's answers mean:
//   - FAILED_PRECONDITION: the cancel landed. A replay of a cancel whose reply was lost gets the
//     same answer back, because remote stores it on the job.
//   - ErrJobNotReserved: something else already ended the reservation, for example a user. The
//     release at the end of the call still decided the lock, so the cancel is done.
//   - An error wrapping rst.ErrRequestNotDelivered: remote may not have seen the cancel. The
//     reservation then keeps the lock, and it is not counted.
//
// The reservation leaves JobsReserved. A file that changed is counted in JobsChangedDuringBuild.
// Any other reason means the builder could not lock or check the file, and is counted in Errors.
func (w *worker) cancelBuilderReservation(ctx context.Context, mu *sync.Mutex, builder *flex.BuilderJob, request *pbr.JobRequest, reason error) error {
	cancel := proto.Clone(request).(*pbr.JobRequest)
	cancel.SetReservation(pbr.JobRequest_CLAIM)
	cancel.SetGenerationStatus(&pbr.JobRequest_GenerationStatus{
		State:   pbr.JobRequest_GenerationStatus_FAILED_PRECONDITION,
		Message: reason.Error(),
	})
	err := w.callRemote(ctx, request.GetPath(), "cancel the reservation", func(ctx context.Context) error {
		_, submitErr := w.beeRemoteClient.SubmitJobRequest(ctx, cancel)
		return submitErr
	})
	if errors.Is(err, rst.ErrRequestNotDelivered) {
		return err
	}
	if errors.Is(err, rst.ErrJobFailedPrecondition) || errors.Is(err, rst.ErrJobNotReserved) {
		err = nil
	}

	mu.Lock()
	if builder.JobsReserved > 0 {
		builder.JobsReserved--
	}
	if errors.Is(reason, rst.ErrFileChangedDuringBuild) {
		builder.JobsChangedDuringBuild++
	} else {
		builder.Errors++
	}
	mu.Unlock()
	return err
}

// updateBuilderJob uses result to update the builder job's work status and state.
func (w *worker) updateBuilderJob(shutdownCtx context.Context, work workAssignment, entry *workEntry, result *rst.SchedulingResult) (cleanupEntries bool) {
	request := entry.WorkRequest
	workRequest := request.WorkRequest
	workResult := entry.WorkResult
	builder := workRequest.GetBuilder()
	status := workResult.GetStatus()

	// Every submission has returned by now, so the counters need no lock.
	builder.DirsConfigured += result.DirsConfigured
	builderMessage, builderHasErrors := getBuilderResults(builder)

	shuttingDown := shutdownCtx.Err() != nil
	defer func() {
		status.SetMessage(appendMessage(status.Message, builderMessage))
		outcome := w.sendWorkResult(shutdownCtx, work, workResult.Work)
		if outcome == sendDiscarded {
			cleanupEntries = true
		} else if shuttingDown {
			// Keep the entry so the journal replay after the restart resumes the builder job.
		} else if result.Reschedule {
			w.rescheduleWork(work.submissionID, entry.ExecuteAfter)
			w.metrics.workRequests.Add(context.Background(), 1,
				metric.WithAttributes(
					attrState.String("rescheduled"),
					attrPriority.Int(normalizedPriority(request.GetPriority())),
				),
			)
		} else if outcome.settled() {
			cleanupEntries = true
		}
	}()

	if shuttingDown {
		status.SetState(flex.Work_RESCHEDULED)
		status.SetMessage("waiting for builder job to continue because the node is shutting down (it will resume)")
		entry.ExecuteAfter = time.Time{}
	} else if result.Err != nil {
		result.Reschedule = false
		message := result.Err.Error()
		status.SetState(flex.Work_CANCELLED)
		status.SetMessage("job builder failed to complete: " + message)
	} else if result.Reschedule {
		status.SetState(flex.Work_RESCHEDULED)
		status.SetMessage("waiting for builder job to continue")
		entry.ExecuteAfter = time.Now().Add(result.Delay)
	} else if builderHasErrors {
		status.SetState(flex.Work_CANCELLED)
		status.SetMessage("completed with errors")
	} else {
		status.SetState(flex.Work_COMPLETED)
		status.SetMessage("completed successfully")
	}

	return
}

// getBuilderResults generates a status message based on the builder submission counters and
// reports whether any of those counters indicate a failure.
func getBuilderResults(builder *flex.BuilderJob) (message string, hasErrors bool) {
	cfg := builder.GetCfg()
	jobsSubmitted := builder.GetSubmitted()
	jobsErrors := builder.GetErrors()
	jobsNotAllowed := builder.GetJobsNotAllowed()
	jobsNotReserved := builder.GetJobsNotReserved()
	jobsAlreadyComplete := builder.GetJobsAlreadyComplete()
	jobsAlreadyOffloaded := builder.GetJobsAlreadyOffloaded()
	jobsAlreadyExist := builder.GetJobsAlreadyExist()
	jobsReserved := builder.GetJobsReserved()
	jobsChangedDuringBuild := builder.GetJobsChangedDuringBuild()
	dirsConfigured := builder.GetDirsConfigured()

	var parts []string
	jobsProcessed := jobsSubmitted + jobsErrors + jobsNotAllowed + jobsNotReserved + jobsAlreadyComplete + jobsAlreadyOffloaded + jobsAlreadyExist + jobsReserved + jobsChangedDuringBuild
	// A walk that only configured directories found matches. It did what --update or
	// --remote-cooldown asked, even though it submitted no job request.
	if jobsProcessed == 0 && dirsConfigured == 0 {
		hasErrors = true
		// cfg is nil for a builder request that arrived without one, so only nil-safe getters are
		// used here.
		if cfg.GetDownload() {
			if rst.WalkLocalPathInsteadOfRemote(cfg) {
				parts = append(parts, fmt.Sprintf("walked local path since --%s was not provided; No matches found in path: %s", rst.RemotePathFlag, cfg.GetPath()))
			} else {
				parts = append(parts, fmt.Sprintf("no matches found in remote path: %s", cfg.GetRemotePath()))
			}
		} else {
			parts = append(parts, fmt.Sprintf("no matches found in local path: %s", cfg.GetPath()))
		}
	}

	if dirsConfigured > 0 {
		parts = append(parts, fmt.Sprintf("%d director(ies) configured", dirsConfigured))
	}
	if jobsSubmitted > 0 {
		parts = append(parts, fmt.Sprintf("%d job request(s) submitted", jobsSubmitted))
	}
	if jobsAlreadyComplete > 0 {
		parts = append(parts, fmt.Sprintf("%d already complete", jobsAlreadyComplete))
	}
	if jobsAlreadyOffloaded > 0 {
		parts = append(parts, fmt.Sprintf("%d already offloaded", jobsAlreadyOffloaded))
	}
	if jobsAlreadyExist > 0 {
		parts = append(parts, fmt.Sprintf("%d already exist", jobsAlreadyExist))
	}
	if jobsNotAllowed > 0 {
		parts = append(parts, fmt.Sprintf("%d not allowed", jobsNotAllowed))
		hasErrors = true
	}
	if jobsNotReserved > 0 {
		parts = append(parts, fmt.Sprintf("%d not reserved", jobsNotReserved))
		hasErrors = true
	}
	if jobsErrors > 0 {
		parts = append(parts, fmt.Sprintf("%d submitted with errors", jobsErrors))
		hasErrors = true
	}
	if jobsReserved > 0 {
		parts = append(parts, fmt.Sprintf("%d reserved and not yet claimed", jobsReserved))
		hasErrors = true
	}
	if jobsChangedDuringBuild > 0 {
		// Nothing ran for these files, so the push or pull is incomplete until it is run again.
		parts = append(parts, fmt.Sprintf("%d changed while the job was being built and were skipped", jobsChangedDuringBuild))
		hasErrors = true
	}

	return strings.Join(parts, "; "), hasErrors
}
