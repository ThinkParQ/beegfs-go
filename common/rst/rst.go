// Package RST (Remote Storage Target) implements wrapper types for working with RSTs internally and
// clients for interacting with various RSTs that satisfy the Provider interface.
//
// Most RST configuration is defined using protocol buffers, however changes to this package are
// needed when adding new RSTs:
//
//   - Expand the map of SupportedRSTTypes to include the new RST.
//   - Add a new type for the RST that implements the Provider interface.
//   - Add the RST type to the New function().
//
// Note once a new RST type is added, changes to its fields largely should not require changes to
// this package (if everything is setup correctly).
package rst

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thinkparq/beegfs-go/common/beegfs"
	"github.com/thinkparq/beegfs-go/common/beemsg/msg"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
	"github.com/thinkparq/beegfs-go/ctl/pkg/ctl/entry"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// JobIdLen is the length of a job ID, which is a UUID in its canonical form: 32 hex digits and
	// 4 hyphens. BeeRemote generates every job ID with this form and never varies it, so callers
	// that store IDs in fixed width records can rely on the width.
	JobIdLen = 36
)

// SupportedRSTTypes is used with SetRSTTypeHook in the config package to allows configuring with
// multiple RST types without writing repetitive code. The map contains the all lowercase string
// identifier of the prefix key of the TOML table used to indicate the configuration options for a
// particular RST type. For each RST type a function must be returned that can be used to construct
// the actual structs that will be set to the Type field. The first return value is a new struct
// that satisfies the isRemoteStorageTarget_Type interface. The second return value is the address
// of the struct that is a named field of the first return struct and contains the actual message
// fields for that RST type. Note returning the address is important otherwise you will get an
// initialized but empty struct of the correct type.
var SupportedRSTTypes = map[string]func() (any, any){
	"s3": func() (any, any) {
		t := new(flex.RemoteStorageTarget_S3_)
		return t, &t.S3
	},
	// XtreemStore is S3-compatible and uses the existing S3 implementation.
	"xtreemstore": func() (any, any) {
		t := &flex.RemoteStorageTarget_Xtreemstore{Xtreemstore: &flex.RemoteStorageTarget_XtreemStore{}}
		return t, &t.Xtreemstore
	},
	// Azure is not currently supported, but this is how an Azure type could be added:
	// "azure": func() (any, any) { t := new(flex.RemoteStorageTarget_Azure_); return t, &t.Azure },
	// Mock could be included here if it ever made sense to allow configuration using a file.
}

type Provider interface {
	// GetJobRequest builds a provider-specific job request.
	GetJobRequest(cfg *flex.JobRequestCfg) *beeremote.JobRequest
	// GenerateWorkRequest performs any necessary operations required before the work requests are
	// executed which includes determining the current state and then doing any preliminary actions.
	//
	// lastSyncedJob is only provided for historical reference and should never be trusted for
	// current state.
	//
	// ErrJobAlreadyComplete and ErrJobAlreadyOffloaded should be returned to indicate synced and
	// offloaded states that require no further action. When relevant to the operation,
	// job.StartMtime should be set.
	//
	// ErrJobAlreadyExists must not be returned. Remote answers it only from its own conflict check,
	// together with the active job it found. Returned from here, it fails the request as a bug.
	//
	// A request that arrives without the lock must take it before making any file changes. However,
	// it must never release a lock as other jobs may need it. The remote's job manager will handle
	// releasing locks when they're no longer needed.
	//
	// availableWorkers is how many work requests the cluster can run concurrently as of this call,
	// so implementations that split a job should use it to avoid generating far more requests than
	// can ever run at once. A value of 0 or less means the count is unknown and imposes no bound.
	GenerateWorkRequests(ctx context.Context, lastSyncedJob *beeremote.Job, job *beeremote.Job, availableWorkers int) (requests []*flex.WorkRequest, err error)
	// ExecuteWorkRequestPart accepts a request and which part of the request it should carry out.
	// It blocks until the request is complete, but the caller can cancel workCtx to return early.
	// It determines and executes the requested operation (if supported) then directly updates the
	// part with the results and marks it as completed. If workCtx is cancelled, the call in flight
	// fails with the context's error, which is returned in SchedulingResult.Err. The part is not
	// marked completed, so the request can be resumed later (if supported).
	//
	// shutdownCtx is cancelled when the service itself is shutting down, allowing implementations
	// to distinguish a shutdown from a workCtx cancellation that is specific to this request.
	//
	// The returned SchedulingResult reports how the part ended. A nil or zero-valued result means
	// the part was carried out with nothing further to report:
	//
	//   - SchedulingResult.Err fails the work request.
	//   - SchedulingResult.Reschedule asks the caller to run the request again, optionally after
	//     SchedulingResult.Delay. It is mutually exclusive with Err.
	ExecuteWorkRequestPart(shutdownCtx context.Context, workCtx context.Context, request *flex.WorkRequest, part *flex.Work_Part) *SchedulingResult
	// CompleteWorkRequests is used to perform any tasks needed to complete or abort the specified
	// job on the RST.
	//
	// If the job is to be completed it requires the slice of work results that resulted from
	// executing the previously generated WorkRequests. When relevant to the operation,
	// job.StopMtime should be set.
	//
	// CompleteWorkRequests should evaluate the workResults status and update the job status.
	//
	// contentLock is the caller's reading of the content lock on the job's file. It applies only to
	// job types that lock a file, which today is sync. Other jobs get the zero value. For a job
	// that locks a file:
	//   - A finish is called only while the lock is held.
	//   - An abort changes the file only while the lock is held, and returns an error instead when
	//     contentLock.Err is set. Work at the provider, such as a multipart upload, is released
	//     either way.
	CompleteWorkRequests(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool, contentLock ContentLock) error
	// ExecuteJobBuilderRequest is for providers that need to submit additional job requests. Hand
	// any new requests to submitRequest. Set SchedulingResult.Reschedule when there's more work
	// (e.g. this round reached its own submission limit and stopped the walk, or a bulk operation
	// isn't done yet). Use SchedulingResult.Delay to back off before the next round.
	//
	// A walk started here belongs to this call for as long as it runs. The implementation decides
	// when the round is over, ends the walk through the stop function GetWalk returns, and records
	// where the next round resumes.
	//
	// Builder reporting is split across three layers:
	//
	//   - Individual job request outcomes should be reported on the generated JobRequest via
	//     GenerationStatus whenever the builder can continue generating more requests.
	//   - Builder progress should be persisted on the builder itself via any resume token stored in
	//     workRequest.ExternalId, so a later call can pick up where this one left off.
	//   - Builder termination must be reported through SchedulingResult.Err when the builder can no
	//     longer safely or usefully continue generating additional requests.
	//
	// A non-nil SchedulingResult.Err means the builder execution is over. The caller cancels the
	// builder job's work request and reports the error on it, so the message must explain what
	// stopped the builder and whether anything was left behind that needs manual attention.
	// Whatever the implementation still has to clean up or persist must be handled before
	// returning.
	//
	// log is used for per-path problems that must be reported without failing the builder job.
	//
	// A builder takes a file's content lock only after remote.Reserve recorded a job for the file.
	// It clears a lock only when it just set it for a request that writes the file, and the file
	// turned out to have changed, so the lock does not stay on a file no job owns. It ends every
	// reservation through a claim with remote.Submit, or through remote.Cancel. A builder changes a
	// file only for a claim. If remote refuses the claim, remote undoes those changes with
	// CompleteWorkRequests and abort set, before it decides the lock.
	// Remote releases the lock at the end of each call unless a job on the path still needs it.
	ExecuteJobBuilderRequest(shutdownCtx context.Context, workCtx context.Context, log *zap.Logger, workRequest *flex.WorkRequest, remote RemoteJobCalls, workerSaturation []func() float64) *SchedulingResult
	// CompleteJobBuilderRequest is the builder job counterpart to CompleteWorkRequests. It runs
	// before a builder job moves to a terminal state and releases the bulk operations the builder
	// opened through OpenBulkOperation. Providers that never run builder jobs should return
	// ErrUnsupportedOpForRST.
	//
	// Unless abort is set, every work result must be completed or cancelled. Any other state is
	// refused with an error, so the job is not finalized over unresolved work.
	//
	// When the builder job was cancelled or aborted, each bulk operation is cancelled first. Every
	// job request the operation reserved is passed to cancelRequest. If any cancellation fails, the
	// bulk operations are left in place and the error is returned. Otherwise they are destroyed.
	CompleteJobBuilderRequest(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, cancelRequest CancelRequestFn, abort bool) error
	// GetConfig returns a deep copy of the remote storage target configuration.
	GetConfig() *flex.RemoteStorageTarget
	// GetWalk returns a channel that streams *StreamPathResult entries for matching files or
	// objects. If the provided path includes a file glob pattern, only matching entries will be
	// returned. Provide resumeToken to continue a previous walk; an empty string starts fresh.
	//
	// The caller decides when the walk ends, so each result must carry a ResumeToken that restarts
	// the walk from that same result when it is handed back as resumeToken. That lets the caller
	// stop a walk at any point and schedule the job again later while workers process what was
	// already streamed.
	//
	// stopWalk ends the walk. The caller always calls it once it is done with the walk, whether it
	// is stopping early or the walk already ran to completion, so it must never block and must be
	// safe to call more than once and after the channel is closed. The caller keeps draining the
	// channel until it is closed, possibly from another goroutine, so the walk can observe the stop
	// and finish. Implementations must always close the channel, including when the walk is stopped
	// or ctx is cancelled.
	GetWalk(ctx context.Context, path string, chanSize int, resumeToken string) (walk <-chan *filesystem.StreamPathResult, stopWalk func(), err error)
	// SanitizeRemotePath normalizes the remote path format for the provider.
	SanitizeRemotePath(remotePath string) string
	// GetRemotePathInfo must return the remote file or object's size, last beegfs-mtime.
	//
	// It is important for providers to maintain beegfs-mtime which is the file's last modification
	// time of the prior upload operation. Beegfs-mtime is used in conjunction with the file's size
	// to determine whether the file is sync.
	GetRemotePathInfo(ctx context.Context, cfg *flex.JobRequestCfg) (remoteSize int64, remoteMtime time.Time, isArchived bool, isArchiveRestoreAllowed bool, err error)
	// GenerateExternalId can be used to generate an identifier for remote operations.
	GenerateExternalId(ctx context.Context, cfg *flex.JobRequestCfg) (externalId string, err error)
	// IsWorkRequestReady is used to indicate when the work request is ready and will be used to
	// start work requests that have been placed into a wait queue. This is useful for providers
	// that need the ability to wait for resources to be made available before continuing.
	//
	// shutdownCtx is cancelled when the service itself is shutting down. Determining readiness can
	// cost remote round trips and a request that is not ready has to be rescheduled regardless, so
	// implementations should stop asking and report the request as not ready once it is cancelled.
	// That reschedules the request without holding the shutdown open, and the request is picked up
	// again after the restart.
	//
	// delay is how long to wait before rechecking. A delay of 0 leaves the wait up to the caller.
	IsWorkRequestReady(shutdownCtx context.Context, workCtx context.Context, request *flex.WorkRequest) (ready bool, delay time.Duration, err error)
	// IncludeRequestInBulkOperation indicates whether the request should be included in a provider-defined
	// bulk operation. operation is an arbitrary provider-defined identifier that groups compatible
	// requests within provider bulk request.
	IncludeRequestInBulkOperation(ctx context.Context, request *beeremote.JobRequest) (include bool, operation string)
	// OpenBulkOperation opens or creates the provider-defined bulk operation identified by
	// stateMountPath, operation, and the provider itself, and returns a handle that manages that
	// operation for the current builder execution.
	//
	// The builder calls this once per tracked bulk operation, including when resuming a builder job
	// that already persisted metadata from an earlier execution. Implementations should therefore
	// recover any provider-side state needed to continue appending requests, executing, or
	// cancelling the operation.
	//
	// stateMountPath is reserved for provider state that must survive builder reschedules or
	// retries. It is already unique per builder job, remote storage target and operation, so
	// implementations must not namespace it further and can write directly beneath it. Return an
	// error only when the bulk operation cannot be opened in a usable state.
	OpenBulkOperation(ctx context.Context, stateMountPath string, operation string) (clientBulkOperation, error)
}

// SubmitRequestFn submits a fully prepared job request to remote and returns remote's answer:
//   - A nil error means remote accepted the request and a job now owns the request.
//   - An error wrapping ErrRequestNotDelivered means ctx ended before remote confirmed it saw the
//     request. Remote may never have received it, so the caller must leave the request replayable.
//   - Any other error means remote refused the request and no job will ever execute it.
//
// Implementations own retrying transient failures and must only return once the outcome is final.
//
// ctx is the builder's context for the path being submitted. It is already detached from the
// caller's own cancellation and carries a grace period instead, so an attempt in flight when the
// builder is cancelled is given time to finish rather than being interrupted with its outcome
// unknown. Implementations must therefore honour ctx to decide how long to keep retrying, and must
// not substitute a context of their own. Bounding a single attempt on top of ctx is fine and
// expected, since the grace period only begins once the builder is cancelled.
//
// Implementations must be safe to call concurrently.
type SubmitRequestFn func(ctx context.Context, request *beeremote.JobRequest) error

// ReserveRequestFn sends request, which must carry the RESERVE action and a job_id, and returns
// the job remote answers with. The error follows SubmitRequestFn. When remote already has a job
// under the ID, because the request is a replay, the job comes back in the state it reached:
//   - RESERVED with a nil error: the reservation is still waiting for its claim.
//   - Claimed, so its request carries CLAIM: the error is the answer the claim got, nil when it
//     was accepted.
//   - Cancelled before a claim: an error wrapping ErrJobNotReserved.
//
// A refusal may come back with a nil job. Implementations retry like SubmitRequestFn and must be
// safe to call concurrently.
type ReserveRequestFn func(ctx context.Context, request *beeremote.JobRequest) (*beeremote.Job, error)

// CancelReservationFn ends the reservation request made, by claiming it with a FAILED_PRECONDITION
// that carries reason. The builder calls it only before it changed the file, so remote records the
// job as CANCELLED without the RST abort. Remote then releases the content lock unless another job
// on the path needs it. reason wraps ErrFileChangedDuringBuild when the file changed
// between the builder reading it and locking it, which callers count separately from errors. A nil
// error means remote recorded the cancel. An error wrapping ErrRequestNotDelivered means remote may
// not have received it, and the reservation then keeps the lock. Implementations retry like
// SubmitRequestFn and must be safe to call concurrently.
type CancelReservationFn func(ctx context.Context, request *beeremote.JobRequest, reason error) error

// RemoteJobCalls are the calls a job builder makes to remote. Remote alone releases a file's
// content lock, because the lock is one flag shared by every job on the path and only remote sees
// them all. So the builder reserves a job before it takes a lock. It clears a lock only when it
// just set it for a request that writes the file, and the file turned out to have changed. Every
// other lock it takes ends in a claim through Submit or a Cancel, and remote decides the lock at
// the end of either.
type RemoteJobCalls struct {
	Submit  SubmitRequestFn
	Reserve ReserveRequestFn
	Cancel  CancelReservationFn
}

// CancelRequestFn cancels a reserved job and returns any errors.
//
// Implementations must be safe to call concurrently.
type CancelRequestFn func(path string, jobId string) error

// SchedulingResult reports how a builder job or a work request part ended.
type SchedulingResult struct {
	// Reschedule means nothing is wrong and the work simply has more to do. It is mutually
	// exclusive with Err: setting both is a bug.
	Reschedule bool
	// Delay is how long to wait before the rescheduled work runs again. It is only meaningful when
	// Reschedule is set.
	Delay time.Duration
	// Err means the work cannot proceed at all. For builder jobs it is reserved for systemic
	// failures: problems with an individual job request are counted on flex.BuilderJob by the
	// submission itself and surface through the work status message, never here.
	Err error
	// DirsConfigured is how many directories this round had their RST configuration updated by
	// --update or --remote-cooldown. The caller adds it to flex.BuilderJob. Unlike the submission
	// counters, it is not counted there directly, because configuring a directory submits nothing.
	DirsConfigured int32
}

// BulkExecuteResult reports how a single bulk operation's execution ended.
type BulkExecuteResult struct {
	// Reschedule means nothing is wrong and the operation simply has more to do. The controller
	// merges it into the parent builder job's SchedulingResult so the job runs again.
	Reschedule bool
	// Delay is how long to wait before the rescheduled builder job runs again. It is only
	// meaningful when Reschedule is set. When several operations reschedule, the smallest delay
	// wins.
	Delay time.Duration
	// Err fails this operation, not the builder job. The controller cancels the operation and marks
	// it permanently failed. The error message will be added to the builder job. Err wins over
	// Reschedule. Setting both is allowed here, unlike on SchedulingResult. An operation that has
	// more to do, but cannot save that fact, is done anyway.
	//
	// A cancelled or timed out context is the one case that spares the operation. It is left as it
	// was, so a later builder job can open it again and pick up where this one stopped.
	Err error
}

type BulkExecuteResultFn func() *BulkExecuteResult
type BulkExecuteFn func(ctx context.Context) (walkCh <-chan *BulkStreamPathResult, getResults BulkExecuteResultFn, err error)
type BulkCancelResultFn func() error
type BulkCancelFn func(ctx context.Context, reason error) (walkCh <-chan *BulkStreamPathResult, getResults BulkCancelResultFn, err error)

// BulkRequestState is used to notify a bulk operation of a state change.
type BulkRequestState int

const (
	// BulkRequestAccepted indicates a bulk request has been accepted by remote.
	BulkRequestAccepted BulkRequestState = iota
	// BulkRequestFailed means no job will ever run the request so the bulk operation should not
	// wait for it and instead, release any associated resources.
	BulkRequestFailed
	// BulkRequestNotDelivered means the submission ended before remote confirmed it saw the
	// request, usually because remote was unreachable until the builder was cancelled or the node
	// shut down. Any job reserved for the request may still be live. This state is not final: a
	// replay of the request reports accepted or failed later.
	BulkRequestNotDelivered
)

func (s BulkRequestState) String() string {
	switch s {
	case BulkRequestAccepted:
		return "accepted"
	case BulkRequestFailed:
		return "failed"
	case BulkRequestNotDelivered:
		return "not delivered"
	default:
		return fmt.Sprintf("unknown bulk request state (%d)", int(s))
	}
}

type clientBulkOperation interface {
	// AddRequest adds a single request to the bulk operation state. Calls are serialized by the
	// caller. The implementation owns request.BulkInfo.JobIndex: it must assign a JobIndex based on
	// its own persisted state (not on any value already set on the request) so the index stays
	// correct across builder reschedules that reopen the same bulk operation. Return an error only
	// for failures that should stop the parent builder job.
	AddRequest(ctx context.Context, request *beeremote.JobRequest) error
	// UpdateBulkRequest reports a request's outcome to the bulk operation that staged it. The
	// notification is delivered once and never repeated, so failing to record it must be treated as
	// unrecoverable. Return an error only for failures that should stop the parent builder job.
	// BulkRequestNotDelivered is the one state that is not final. The same request may report
	// accepted or failed later, so the implementation must not treat it as terminal.
	UpdateBulkRequest(ctx context.Context, request *beeremote.JobRequest, state BulkRequestState) error
	// Execute starts a bulk operation for the currently accumulated requests. The returned
	// getResults function must not return until walkCh has been closed, and it reports the
	// reschedule details and any error that ends this operation (see BulkExecuteResult). err should
	// only be returned when the builder job itself should fail. All other errors should be reported
	// on walkCh with the relevant path so the request can reflect the failure.
	//
	// Any paths that are ready may be sent to walkCh immediately so their requests can be
	// submitted.
	Execute(ctx context.Context) (walkCh <-chan *BulkStreamPathResult, getResults BulkExecuteResultFn, err error)
	// Cancel stops the bulk operation. Any unsent path whose request should still reach a job is
	// sent to walkCh carrying reason so it is submitted as a failed precondition; paths the
	// operation drops instead are simply never submitted. Any bulk operation specific errors should
	// be reported from the returned wait function, which must not return until walkCh has been
	// closed.
	//
	// When a failed builder job is cancelled, walkCh paths are discarded, which is consistent with
	// normal builder job behavior. So it is the responsibility of the provider to cancel the bulk
	// operation and handle any cleanup. If any manual cleanup is required, the user must be
	// notified.
	//
	// ctx is often already cancelled since the normal cause for a cancellation is the work staged
	// was cancelled. Run the cleanup on a WithCancellationDelay context so it still completes.
	Cancel(ctx context.Context, reason error) (walkCh <-chan *BulkStreamPathResult, wait BulkCancelResultFn, err error)
	// Close releases any resources that were opened.
	Close(ctx context.Context) error
	// Destroy permanently removes this bulk operation's on-disk state. It must only be called once the
	// operation will never be reopened again (e.g. when the builder job that owns it is being torn down
	// for good), since AddRequest, Execute, and Cancel all assume these files exist for as long as the
	// operation is live.
	Destroy(ctx context.Context) error
}

// New initializes a provider client based on the provided config. It accepts a context that can be
// used to cancel the initialization if for example initializing the specified RST type requires
// resolving/contacting some external service that may block or hang. It requires a local mount
// point to use as the source/destination for data transferred from the RST. stateRoot is where bulk
// operations keep their state, relative to the mount, and must have passed ValidateStateRoot. It
// may be empty for a provider that never runs or resolves bulk operations, such as one built for
// the CLI, in which case any bulk state access fails.
func New(ctx context.Context, config *flex.RemoteStorageTarget, mountPoint filesystem.Provider, stateRoot string) (Provider, error) {
	if config.Policies == nil {
		config.SetPolicies(&flex.RemoteStorageTarget_Policies{})
	}

	switch config.Type.(type) {
	case *flex.RemoteStorageTarget_S3_:
		return newS3(ctx, config, mountPoint)
	case *flex.RemoteStorageTarget_Xtreemstore:
		return newXtreemstore(ctx, config, mountPoint, stateRoot)
	case *flex.RemoteStorageTarget_Mock:
		// This handles setting up a Mock RST for testing from external packages like WorkerMgr. See
		// the documentation ion `MockClient` in mock.go for how to setup expectations.
		return &MockClient{}, nil
	case nil:
		return nil, fmt.Errorf("%s: %w", config, ErrConfigRSTTypeNotSet)
	default:
		// This means we got a valid RST type that was unmarshalled from a TOML file base on
		// SupportedRSTTypes or directly provided in a test, but New() doesn't know about it yet.
		return nil, fmt.Errorf("(most likely this is a bug): %T: %w", config.Type, ErrConfigRSTTypeIsUnknown)
	}
}

// RecreateRequests is used to regenerate the original work requests generated for some job and
// slice of segments previously generated by GenerateWorkRequests. Since WorkRequests duplicate a
// lot of the information contained in the Job they are not stored on-disk. Instead they are
// initially generated when GenerateWorkRequests() is called, and can be subsequently recreated as
// needed for troubleshooting. This is meant to be used with any job type. If for some reason the
// job type is not set, the request type will be nil.
//
// IMPORTANT:
//   - This accepts a pointer to a job, but will not modify the job and ensure to copy reference types
//     where needed (i.e., each WR will have a unique status not a pointer to the job status).
//   - This accepts a slice of pointers to segments. These segments are directly referenced in the
//     generated work requests, therefore a new slice of segment pointers should be generated before
//     calling RecreateWorkRequests(), and the segments not reused anywhere else. This is an
//     optimization to reduce the number of allocations needed to generate requests.
//
// The segment slice should be in the original order segments were generated to ensure consistent
// request IDs.
func RecreateWorkRequests(job *beeremote.Job, segments []*flex.WorkRequest_Segment) (requests []*flex.WorkRequest) {
	request := job.GetRequest()

	// Ensure when adding new fields that all reference types are cloned to ensure WRs are
	// initialized properly and don't share references with anything else. Otherwise this can lead
	// to weird bugs where at best we panic due to a segfault, and at worst a change to one object
	// unexpectedly updates that field on all other objects.
	workRequests := make([]*flex.WorkRequest, 0)
	if segments == nil {
		if !request.HasBuilder() {
			return workRequests
		}

		jobBuilderWorkRequest := &flex.WorkRequest{
			JobId:               job.GetId(),
			RequestId:           "0",
			ExternalId:          job.GetExternalId(),
			Path:                request.GetPath(),
			Segment:             nil,
			RemoteStorageTarget: JobBuilderRstId,
			Type:                &flex.WorkRequest_Builder{Builder: proto.Clone(request.GetBuilder()).(*flex.BuilderJob)},
			Priority:            new(request.GetPriority()),
		}
		return []*flex.WorkRequest{jobBuilderWorkRequest}
	}

	for i, s := range segments {
		wr := &flex.WorkRequest{
			JobId:      job.GetId(),
			RequestId:  strconv.Itoa(i),
			ExternalId: job.GetExternalId(),
			Path:       request.GetPath(),
			// Intentionally don't use Clone for the Segment as a performance optimization for
			// callers like BeeRemote that don't store the slice of segments directly and therefore
			// already generate new segments (i.e., job.GetSegments()) that can just be reused
			// directly when they call RecreateWorkRequests().
			Segment:             s,
			RemoteStorageTarget: request.GetRemoteStorageTarget(),
			StubLocal:           request.GetStubLocal(),
			RestorePolicy:       new(request.GetRestorePolicy()),
			CooldownSecs:        new(request.GetCooldownSecs()),
			Priority:            new(request.GetPriority()),
		}

		if request.HasBulkInfo() {
			wr.BulkInfo = proto.Clone(request.GetBulkInfo()).(*flex.BulkJobRequestInfo)
		}

		switch request.WhichType() {
		case beeremote.JobRequest_Sync_case:
			wr.Type = &flex.WorkRequest_Sync{
				Sync: proto.Clone(request.GetSync()).(*flex.SyncJob),
			}
		case beeremote.JobRequest_Mock_case:
			wr.Type = &flex.WorkRequest_Mock{
				Mock: proto.Clone(request.GetMock()).(*flex.MockJob),
			}
		}
		workRequests = append(workRequests, wr)
	}
	return workRequests
}

// generateSegments() implements a common strategy for generating segments for all RST types. Note
// OffsetStop is inclusive of the last offset, so a 1 byte file will have OffsetStart/Stop=0. If the
// file is empty then the OffsetStart will be 0 and the OffsetStop -1.
//
// segCount and partsPerSegment are each clamped to one when the file is too small to satisfy them,
// so fewer segments or parts than requested may be returned. Callers wanting the file spread across
// workers are responsible for requesting counts the file is actually large enough to satisfy.
func generateSegments(fileSize int64, segCount int64, partsPerSegment int32) []*flex.WorkRequest_Segment {
	if segCount <= 0 || fileSize < segCount {
		segCount = 1
	}

	var bytesPerSegment int64 = fileSize / segCount
	if partsPerSegment <= 0 || bytesPerSegment < int64(partsPerSegment) {
		partsPerSegment = 1
	}

	extraBytesForLastSegment := fileSize % segCount
	segments := make([]*flex.WorkRequest_Segment, 0)

	// Generate the appropriate segments. Use a int64 counter for byte ranges inside the file and a
	// int32 counter for the parts. This is probably slightly faster/cleaner than constantly
	// recasting each iteration.
	for i64, i32 := int64(0), int32(1); i64 < segCount; i64, i32 = i64+1, i32+1 {
		offsetStop := (i64+1)*bytesPerSegment - 1
		if i64 == segCount-1 {
			// If the number of bytes cannot be divided evenly into the number of segments, just add
			// the extra bytes to the last segment. This works with all supported RST types (notably
			// S3 multipart uploads allow the last part to be any size).
			offsetStop += extraBytesForLastSegment
		}
		segment := &flex.WorkRequest_Segment{
			OffsetStart: i64 * bytesPerSegment,
			OffsetStop:  offsetStop,
			PartsStart:  (i32-1)*partsPerSegment + 1,
			PartsStop:   i32 * partsPerSegment,
		}
		segments = append(segments, segment)
	}
	return segments
}

// NewWorkParts returns the parts of a request that has not run yet, none started or completed. Sync
// and remote both use it, so their parts always match. A nil segment gets one empty part, whose
// unset Started reads as unknown.
func NewWorkParts(segment *flex.WorkRequest_Segment) []*flex.Work_Part {
	if segment == nil {
		return []*flex.Work_Part{{}}
	}
	parts := make([]*flex.Work_Part, 0, segment.GetPartsStop()-segment.GetPartsStart()+1)
	genPart := generatePartsFromSegment(segment)
	for {
		partNum, offsetStart, offsetStop := genPart()
		if partNum == -1 {
			return parts
		}
		parts = append(parts, &flex.Work_Part{
			PartNumber:  partNum,
			OffsetStart: offsetStart,
			OffsetStop:  offsetStop,
			Started:     new(false),
		})
	}
}

// generatePartsFromSegment generates the part numbers and offset ranges that should be used for
// each part in a segment. It returns -1, -1, -1 once all parts have been generated.
//
// For example given the following segment:
//   - OffsetStart: 0
//   - OffsetStop: 10
//   - PartsStart: 1
//   - PartsStop: 3
//
// It would generate the following parts:
//   - Part 1: OffsetStart: 0, OffsetStop: 2 (3 bytes)
//   - Part 2: OffsetStart: 3, OffsetStop: 5 (3 bytes)
//   - Part 3: OffsetStart: 6, OffsetStop: 10 (5 bytes)
//
// Parts are expected to start at 1 or higher and offsets at zero or higher, except as a special
// case for empty files the OffsetStop may be -1 which will return exactly one part:
//   - Part 1: OffsetStart: 0, OffsetStop: -1 (0 bytes)
func generatePartsFromSegment(segment *flex.WorkRequest_Segment) func() (int32, int64, int64) {

	if segment.GetOffsetStop() == -1 {
		called := false
		return func() (int32, int64, int64) {
			if called {
				return -1, -1, -1
			}
			called = true
			return segment.GetPartsStart(), segment.GetOffsetStart(), segment.GetOffsetStop()
		}
	}

	numberOfParts := int64(segment.GetPartsStop() - segment.GetPartsStart() + 1)
	totalXferSize := segment.GetOffsetStop() - segment.GetOffsetStart() + 1
	var bytesPerPart int64 = 1
	if totalXferSize != 0 {
		bytesPerPart = totalXferSize / numberOfParts
	}
	extraBytesForLastPart := totalXferSize % numberOfParts
	i := int64(1)

	offsetStart := segment.GetOffsetStart()
	offsetStop := offsetStart + bytesPerPart - 1

	partNumber := segment.GetPartsStart()

	return func() (int32, int64, int64) {

		defer func() {
			partNumber++
			i++
			offsetStart = offsetStop + 1
			offsetStop = offsetStart + bytesPerPart - 1
		}()

		if i == numberOfParts {
			// If the number of bytes cannot be divided evenly into the number
			// of parts, just add the extra bytes to the last part. S3 multipart
			// uploads allow the last part to be any size.
			offsetStop += extraBytesForLastPart
		} else if i > numberOfParts {
			return -1, -1, -1
		}
		return partNumber, offsetStart, offsetStop
	}
}

// GetWorkResultsState returns the combined work results state. flex.Work_UNKNOWN is returned when
// an invalid state is determine which includes situations where one work result differs from
// another.
func GetWorkResultsState(workResults []*flex.Work) flex.Work_State {
	if len(workResults) == 0 {
		return flex.Work_UNKNOWN
	}
	var state flex.Work_State
	for i, r := range workResults {
		status := r.GetStatus()
		if status == nil {
			return flex.Work_UNKNOWN
		}
		if i == 0 {
			state = status.GetState()
		} else if state != status.GetState() {
			return flex.Work_UNKNOWN
		}
	}
	return state
}

// BuildJobRequestWithFailedPrecondition returns a job request with failed precondition
// GenerationStatus with the specified message.
//
// client is nil when no provider exists for cfg's rstId, either because the rstId is unknown or
// because the file has none. A plain sync request then carries the error. Remote rejects a request
// with no type, and it records a FAILED_PRECONDITION for an rstId it does not know as a job with the
// error instead of rejecting it.
func BuildJobRequestWithFailedPrecondition(client Provider, cfg *flex.JobRequestCfg, message string) *beeremote.JobRequest {
	var request *beeremote.JobRequest
	if client == nil {
		operation := flex.SyncJob_UPLOAD
		if cfg.GetDownload() {
			operation = flex.SyncJob_DOWNLOAD
		}
		request = &beeremote.JobRequest{
			Path:                cfg.GetPath(),
			RemoteStorageTarget: cfg.GetRemoteStorageTarget(),
			Priority:            cfg.GetPriority(),
			Type: &beeremote.JobRequest_Sync{
				Sync: &flex.SyncJob{
					Operation:  operation,
					RemotePath: cfg.GetRemotePath(),
					LockedInfo: cfg.GetLockedInfo(),
				},
			},
		}
	} else {
		request = client.GetJobRequest(cfg)
	}

	status := &beeremote.JobRequest_GenerationStatus{
		State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
		Message: message,
	}
	request.SetGenerationStatus(status)
	return request
}

// BuildJobRequest creates a provider-specific job request for cfg if the request is valid;
// otherwise, the request will be returned with a failed precondition status for the issue. The
// builder calls it before it takes the content lock, because it only reserves and locks a file
// once the request shows the file needs changing.
func BuildJobRequest(ctx context.Context, client Provider, cfg *flex.JobRequestCfg) *beeremote.JobRequest {
	lockedInfo := cfg.GetLockedInfo()
	cfg.SetRemotePath(client.SanitizeRemotePath(cfg.RemotePath))
	if IsFileOffloaded(lockedInfo) {
		// Use rst url from the stub file when a remote-path wasn't provided.
		if cfg.RemotePath == "" {
			cfg.SetRemotePath(client.SanitizeRemotePath(lockedInfo.StubUrlPath))
		} else if !cfg.Overwrite && cfg.RemotePath != lockedInfo.StubUrlPath {
			return BuildJobRequestWithFailedPrecondition(client, cfg, "unexpected stub file path")
		}

		if !cfg.Overwrite && cfg.RemoteStorageTarget != lockedInfo.StubUrlRstId {
			return BuildJobRequestWithFailedPrecondition(client, cfg, "unexpected stub file rst id")
		}
	}

	if cfg.Download && cfg.RemotePath == "" {
		if !FileExists(lockedInfo) {
			return BuildJobRequestWithFailedPrecondition(client, cfg, fmt.Sprintf("unable to determine remote path: %s", fs.ErrNotExist.Error()))
		}

		// Attempt to retrieve remote path from the last synced job request.
		if lastSyncedJob, err := GetLastSyncedJobFromRst(ctx, cfg.Path, cfg.RemoteStorageTarget); err != nil {
			return BuildJobRequestWithFailedPrecondition(client, cfg, fmt.Sprintf("failed to determine last synced job request to determine remote path: %s", err.Error()))
		} else if lastSyncedJob != nil {
			switch lastSyncedJob.Request.WhichType() {
			case beeremote.JobRequest_Sync_case:
				cfg.SetRemotePath(client.SanitizeRemotePath(lastSyncedJob.Request.GetSync().RemotePath))
			default:
				return BuildJobRequestWithFailedPrecondition(client, cfg, fmt.Sprintf("unable to determine remote path: %s", ErrConfigRSTTypeIsUnknown.Error()))
			}
		}
	}

	remoteSize, remoteMtime, isArchived, isArchiveRestoreAllowed, err := client.GetRemotePathInfo(ctx, cfg)
	if err != nil && (cfg.Download || !errors.Is(err, os.ErrNotExist)) {
		return BuildJobRequestWithFailedPrecondition(client, cfg, fmt.Sprintf("unable to retrieve remote path information: %s", err.Error()))
	}
	if cfg.Download && isArchived && !isArchiveRestoreAllowed {
		return BuildJobRequestWithFailedPrecondition(client, cfg, fmt.Sprintf("remote object is archived and restore is not permitted; rerun with --%s to continue", AllowRestoreFlag))
	}

	// Only update remote information when the object exists so lockedInfo.RemoteMtime is nil when
	// the remote object does not exist.
	if !errors.Is(err, os.ErrNotExist) {
		lockedInfo.SetRemoteSize(remoteSize)
		lockedInfo.SetRemoteMtime(timestamppb.New(remoteMtime))
		lockedInfo.SetIsArchived(isArchived)
	}

	return client.GetJobRequest(cfg)
}

// IsFileLocked returns whether the file has acquired a lock.
func IsFileLocked(lockedInfo *flex.JobLockedInfo) bool {
	return lockedInfo != nil && lockedInfo.ReadWriteLocked
}

// FileExists returns whether the file exists.
func FileExists(lockedInfo *flex.JobLockedInfo) bool {
	return lockedInfo != nil && lockedInfo.Exists
}

// IsFileAlreadySynced returns whether the file is already synced with remote storage target. A nil
// Mtime or RemoteMtime means that side does not exist so the file is not synced. The nil check
// matters because AsTime turns a nil timestamp into the Unix epoch which would compare equal.
func IsFileAlreadySynced(lockedInfo *flex.JobLockedInfo) bool {
	if lockedInfo == nil || lockedInfo.Mtime == nil || lockedInfo.RemoteMtime == nil {
		return false
	}
	return lockedInfo.Size == lockedInfo.RemoteSize && lockedInfo.Mtime.AsTime().Equal(lockedInfo.RemoteMtime.AsTime())
}

// IsFileOffloaded returns whether the file exists and is offloaded.
func IsFileOffloaded(lockedInfo *flex.JobLockedInfo) bool {
	return FileExists(lockedInfo) && lockedInfo.StubUrlRstId > 0
}

// IsFileOffloadedUrlCorrect returns whether the offloaded file's rst url is matches the provided
// rst id and remote path. It is the responsibility of the caller to ensure lockedInfo is already
// populated and locked.
func IsFileOffloadedUrlCorrect(rstId uint32, remotePath string, lockedInfo *flex.JobLockedInfo) bool {
	return rstId == lockedInfo.StubUrlRstId && remotePath == lockedInfo.StubUrlPath
}

// PlanFileStateForWorkRequests determines what preliminary work needs to be done for the work
// request. The caller must populate LockedInfo when the file exists.
//
//   - The returned apply function applies any necessary state changes and returns an undo
//     function in case the changes need to be rolled back. apply can return a terminal sentinel which
//     callers check with IsErrJobTerminalSentinel.
//   - workRequired indicates whether the applied changes would require a work request.
//   - failedPrecondition reports a problem preparing the plan itself such as an invalid
//     configuration or an unrecoverable precondition failure such as a download that would
//     overwrite an existing path without --overwrite.
//
// Be aware that the apply function may update pathState when the changes are applied. So, store a
// copy beforehand if needed.
func PlanFileStateForWorkRequests(mountPoint filesystem.Provider, cfg *flex.JobRequestCfg) (apply applyPlanFn, workRequired bool, failedPrecondition error) {
	addStep, apply := newApplyPlan()
	defer func() {
		if failedPrecondition != nil {
			apply = func(context.Context, *PathState) (bool, undoFn, error) {
				return false, nil, fmt.Errorf("%w: %w", failedPrecondition, ErrJobFailedPrecondition)
			}
			return
		}

		addStep(prepareUpdateFileRstPattern(cfg))
	}()

	lockedInfo := cfg.LockedInfo
	originalLockedInfo := proto.Clone(lockedInfo).(*flex.JobLockedInfo)
	alreadySynced := IsFileAlreadySynced(lockedInfo)
	if cfg.StubLocal {
		if (cfg.Download && (cfg.Overwrite || !FileExists(lockedInfo))) || alreadySynced {
			addStep(prepareStubLocalOffload(mountPoint, cfg, alreadySynced))
			return
		}

		if IsFileOffloaded(lockedInfo) {
			if !IsFileOffloadedUrlCorrect(cfg.RemoteStorageTarget, cfg.RemotePath, lockedInfo) {
				failedPrecondition = ErrOffloadFileUrlMismatch
				return
			}

			addStep(prepareAlreadyOffloaded(cfg))
			return
		}

		if cfg.Download && !cfg.Overwrite && FileExists(lockedInfo) {
			failedPrecondition = fmt.Errorf("download would overwrite existing path but the overwrite flag was not set: %w", fs.ErrExist)
			return
		}
	} else if FileExists(lockedInfo) {
		if alreadySynced {
			addStep(prepareAlreadyComplete(cfg))
			return
		}

		if cfg.Download {
			allowOverwrite := cfg.Overwrite
			if IsFileOffloaded(lockedInfo) {
				if !allowOverwrite && !IsFileOffloadedUrlCorrect(cfg.RemoteStorageTarget, cfg.RemotePath, lockedInfo) {
					failedPrecondition = ErrOffloadFileUrlMismatch
					return
				}

				addStep(prepareDownloadRestoreDataState(cfg))
				allowOverwrite = true
			}

			if !allowOverwrite {
				failedPrecondition = fmt.Errorf("download would overwrite existing path but the overwrite flag was not set: %w", fs.ErrExist)
				return
			}

			if lockedInfo.RemoteSize == 0 {
				addStep(prepareDownloadEmptyObject(mountPoint, cfg, allowOverwrite, originalLockedInfo))
				return
			}

			// Expand the file size if needed.
			if lockedInfo.Size < lockedInfo.RemoteSize {
				addStep(prepareDownloadExpandFile(mountPoint, cfg, allowOverwrite, originalLockedInfo))
			}
		} else if IsFileOffloaded(lockedInfo) {
			failedPrecondition = fmt.Errorf("unable to upload stub file: %w", ErrUnsupportedOpForRST)
			return
		}
	} else if cfg.Download {
		addStep(prepareDownloadNoFile(mountPoint, cfg))
		if lockedInfo.RemoteSize == 0 {
			addStep(prepareDownloadEmptyObject(mountPoint, cfg, cfg.Overwrite, originalLockedInfo))
			return
		}
	} else {
		failedPrecondition = fmt.Errorf("unable to upload file: %w", fs.ErrNotExist)
		return
	}

	// Every branch above that ends in a terminal sentinel or a failed precondition returns early.
	// Only an upload, or a download of a non-empty object, reaches this point.
	workRequired = true
	return
}

// planLeavesFileUnchanged runs after PlanFileStateForWorkRequests returned no failed precondition
// and no work, and before the plan is applied. It reports whether applying the plan would change
// nothing on the file. The builder takes the content lock, and reserves a job for it, only for a
// plan that changes the file, so a plan this returns true for is submitted without a lock.
//
// It mirrors two branches of PlanFileStateForWorkRequests and must agree with them:
//   - Already complete: prepareAlreadyComplete only reports the outcome.
//   - Already offloaded with no restore policy: prepareAlreadyOffloaded only reports the outcome.
//
// Every other branch writes the file or its data state.
//
// Both branches are also followed by prepareUpdateFileRstPattern. With --update or a cooldown it
// sets the file's RST pattern, which is configuration, not content. The content lock does not
// protect it: meta checks the lock only when a file is opened, so a pattern write passes it either
// way. Directories are configured the same way, without a lock or a job. So those flags do not
// make the plan change the file here. The pattern is still written when the plan is applied.
func planLeavesFileUnchanged(cfg *flex.JobRequestCfg) bool {
	lockedInfo := cfg.GetLockedInfo()
	alreadySynced := IsFileAlreadySynced(lockedInfo)
	if !cfg.StubLocal {
		return FileExists(lockedInfo) && alreadySynced
	}
	createsStub := (cfg.Download && (cfg.Overwrite || !FileExists(lockedInfo))) || alreadySynced
	return !createsStub && IsFileOffloaded(lockedInfo) && !cfg.HasRestorePolicy()
}

// createWithParentDir runs create and, when it fails only because a parent directory is missing,
// creates that directory and tries once more.
func createWithParentDir(mountPoint filesystem.Provider, path string, create func() error) error {
	err := create()
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	if dirErr := mountPoint.CreateDir(filepath.Dir(path), 0755); dirErr != nil {
		return fmt.Errorf("unable to create parent directory: %w", dirErr)
	}
	return create()
}

// undoFn reverts the changes a plan step made to a file. A nil undoFn means the step changed
// nothing, so there is nothing to undo. Callers use run, which treats nil as a successful undo, so
// they can tell "something to undo" from "nothing to undo" by checking for nil.
type undoFn func(ctx context.Context) error
type applyPlanFn func(ctx context.Context, pathState *PathState) (applied bool, undo undoFn, err error)
type applyFn func(ctx context.Context, pathState *PathState, appliedErr error) (undo undoFn, err error)

// run calls the undo, or returns nil if there is nothing to undo.
func (u undoFn) run(ctx context.Context) error {
	if u == nil {
		return nil
	}
	return u(ctx)
}

// newApplyPlan builds a plan whose steps all run with the context handed to apply, rather than one
// captured while the plan was being built. The plan is a critical section, so that context must be
// detached from the caller's own cancellation and separately bounded. Otherwise, only part of the
// plan will be applied leaving the file in an unknown state. The undoFn handed back to the caller
// should take similar precautions.
func newApplyPlan() (add func(applyFn), apply applyPlanFn) {
	applySteps := []applyFn{}

	add = func(step applyFn) {
		applySteps = append(applySteps, step)
	}

	apply = func(ctx context.Context, pathState *PathState) (bool, undoFn, error) {
		undoSteps := []undoFn{}
		undo := func(undoCtx context.Context) (undoErr error) {
			for i := len(undoSteps) - 1; i >= 0; i-- {
				undoErr = errors.Join(undoErr, undoSteps[i](undoCtx))
			}
			return
		}

		var undoStep undoFn
		var applyErr error
		for _, applyStep := range applySteps {
			undoStep, applyErr = applyStep(ctx, pathState, applyErr)
			if undoStep != nil {
				undoSteps = append(undoSteps, undoStep)
			}
		}

		if applyErr != nil && !IsErrJobTerminalSentinel(applyErr) {
			if undoErr := undo(ctx); undoErr != nil {
				return true, undo, fmt.Errorf("%w: failed to rollback changes: %w", applyErr, undoErr)
			}
			return false, nil, fmt.Errorf("%w: %w", applyErr, ErrJobFailedPrecondition)
		}
		if len(undoSteps) == 0 {
			// No step changed anything, so there is nothing for the caller to undo.
			return true, nil, applyErr
		}
		return true, undo, applyErr
	}

	return
}

func prepareAlreadyComplete(cfg *flex.JobRequestCfg) applyFn {
	lockedInfo := cfg.LockedInfo
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		return nil, GetErrJobAlreadyCompleteWithMtime(lockedInfo.Mtime.AsTime())
	}
}

func prepareAlreadyOffloaded(cfg *flex.JobRequestCfg) applyFn {
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		var undo undoFn
		if cfg.HasRestorePolicy() {
			state := restorePolicyToDataState(cfg.GetRestorePolicy())
			ownerNode := pathState.OwnerNode
			entryInfoMsg := pathState.EntryInfo.GetOrigEntryInfo()
			if entryInfoMsg == nil {
				return undo, fmt.Errorf("original entry info unavailable")
			}

			originalDataState, dataStateErr := entry.GetFileDataStateWithEntryInfo(ctx, cfg.Path, *entryInfoMsg, ownerNode)
			if dataStateErr != nil {
				return undo, fmt.Errorf("unable to determine original file data state: %w", dataStateErr)
			}

			if originalDataState != state {
				if err := entry.SetFileDataStateWithEntryInfo(ctx, cfg.Path, state, *entryInfoMsg, ownerNode); err != nil {
					return undo, fmt.Errorf("unable to set restore policy: %w", err)
				}

				undo = func(ctx context.Context) error {
					return entry.SetFileDataStateWithEntryInfo(ctx, cfg.Path, originalDataState, *entryInfoMsg, ownerNode)
				}
			}
		}
		return undo, ErrJobAlreadyOffloaded
	}
}

// prepareStubLocalOffload creates the stub file for an entry that is either already synced with
// the remote target or about to be created as a download stub, taking over the file's access lock
// if it didn't already exist. It always terminates the plan with ErrJobAlreadyOffloaded since
// nothing else needs to run after it.
func prepareStubLocalOffload(mountPoint filesystem.Provider, cfg *flex.JobRequestCfg, alreadySynced bool) applyFn {
	lockedInfo := cfg.LockedInfo
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		if appliedErr != nil {
			return nil, appliedErr
		}

		var undo undoFn
		restorePolicy := restorePolicyToDataState(cfg.GetRestorePolicy())
		rstUrl := fmt.Appendf(nil, "rst://%d:%s\n", cfg.RemoteStorageTarget, cfg.RemotePath)

		if !FileExists(lockedInfo) {
			undo = func(context.Context) error {
				if err := mountPoint.Remove(cfg.Path); err != nil {
					return fmt.Errorf("failed to remove stub file: %w", err)
				}
				return nil
			}

			err := createWithParentDir(mountPoint, cfg.Path, func() error {
				return mountPoint.CreateWriteClose(cfg.Path, rstUrl, 0644, false)
			})
			if err != nil {
				if errors.Is(err, fs.ErrExist) {
					return nil, fmt.Errorf("unable to create stub file: %w", err)
				}
				return undo, fmt.Errorf("unable to create stub file: %w", err)
			}

			if *pathState, err = GetPathState(ctx, mountPoint, cfg.Path, PathStateReadThenLock); err != nil {
				return undo, fmt.Errorf("failed to collect information for stub file: %w", err)
			}
			info := pathState.LockedInfo
			lockedInfo.SetReadWriteLocked(info.ReadWriteLocked)
			lockedInfo.SetExists(info.Exists)
			lockedInfo.SetSize(info.Size)
			lockedInfo.SetMtime(info.Mtime)
			lockedInfo.SetMode(info.Mode)

			ownerNode := pathState.OwnerNode
			entryInfoMsg := pathState.EntryInfo.GetOrigEntryInfo()
			if err := entry.SetFileDataStateWithEntryInfo(ctx, cfg.Path, restorePolicy, *entryInfoMsg, ownerNode); err != nil {
				return undo, fmt.Errorf("unable to set restore policy: %w", err)
			}
		} else {
			undo = func(context.Context) error {
				if stat, statErr := mountPoint.Stat(cfg.Path); statErr == nil {
					if stat.Size() != lockedInfo.Size || !stat.ModTime().Equal(lockedInfo.Mtime.AsTime()) {
						return fmt.Errorf("failed to restore file")
					}
				}
				return nil
			}

			overwrite := cfg.Overwrite || alreadySynced
			ownerNode := pathState.OwnerNode
			entryInfoMsg := pathState.EntryInfo.GetOrigEntryInfo()
			// Overwrites via O_TRUNC, which leaves a narrow window where a crash could zero the file. We
			// intentionally keep this over atomic-rename: a new inode drops the BeeGFS per-file metadata
			// (RST IDs, locks) and silently breaks stub-then-re-push and `--update --remote-target`. Any
			// future fix for the O_TRUNC window must reapply that metadata to the new inode.
			if err := mountPoint.CreateWriteClose(cfg.Path, rstUrl, 0644, overwrite); err != nil {
				return undo, fmt.Errorf("failed to create stub file %q: %w", cfg.Path, err)
			}

			if err := entry.SetFileDataStateWithEntryInfo(ctx, cfg.Path, restorePolicy, *entryInfoMsg, ownerNode); err != nil {
				return undo, fmt.Errorf("unable to set restore policy: %w", err)
			}
		}

		return undo, ErrJobAlreadyOffloaded
	}
}

// prepareDownloadRestoreDataState clears the offloaded data state on an existing stub file so a
// download can overwrite its contents, restoring the original data state if a later step fails.
func prepareDownloadRestoreDataState(cfg *flex.JobRequestCfg) applyFn {
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		ownerNode := pathState.OwnerNode
		entryInfoMsg := pathState.EntryInfo.GetOrigEntryInfo()
		if entryInfoMsg == nil {
			return nil, errors.New("original entry info unavailable: refusing to proceed with restoring file contents")
		}

		originalDataState, dataStateErr := entry.GetFileDataStateWithEntryInfo(ctx, cfg.Path, *entryInfoMsg, ownerNode)
		if dataStateErr != nil {
			return nil, fmt.Errorf("unable to determine original file data state: %w", dataStateErr)
		}

		if appliedErr != nil {
			return nil, appliedErr
		}

		if err := entry.SetFileDataStateWithEntryInfo(ctx, cfg.Path, beegfs.DataStateAvailable, *entryInfoMsg, ownerNode); err != nil {
			return nil, fmt.Errorf("unable to set the data state to available: %w", err)
		}

		undo := func(ctx context.Context) error {
			return entry.SetFileDataStateWithEntryInfo(ctx, cfg.Path, originalDataState, *entryInfoMsg, ownerNode)
		}
		return undo, nil
	}
}

// prepareDownloadExpandFile grows an existing file to match the remote object's size before a
// download overwrites its contents, restoring the original stub or file size if a later step
// fails.
func prepareDownloadExpandFile(mountPoint filesystem.Provider, cfg *flex.JobRequestCfg, allowOverwrite bool, originalLockedInfo *flex.JobLockedInfo) applyFn {
	lockedInfo := cfg.LockedInfo
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		if appliedErr != nil {
			return nil, appliedErr
		}

		if err := mountPoint.CreateOrResizeFile(cfg.Path, lockedInfo.RemoteSize, allowOverwrite); err != nil {
			return nil, fmt.Errorf("unable to preallocate additional space for file: %w", err)
		}

		undo := func(context.Context) error {
			if IsFileOffloaded(lockedInfo) {
				// Restore the original stub file if download preparation overwrote it.
				rstUrl := fmt.Appendf(nil, "rst://%d:%s\n", originalLockedInfo.StubUrlRstId, originalLockedInfo.StubUrlPath)
				return mountPoint.CreateWriteClose(cfg.Path, rstUrl, 0644, true)
			} else if lockedInfo.Size < lockedInfo.RemoteSize {
				// Restore the enlarged file to it's original size.
				return mountPoint.CreateOrResizeFile(cfg.Path, originalLockedInfo.Size, true)
			}
			return nil
		}
		return undo, nil
	}
}

func prepareDownloadEmptyObject(mountPoint filesystem.Provider, cfg *flex.JobRequestCfg, allowOverwrite bool, originalLockedInfo *flex.JobLockedInfo) applyFn {
	lockedInfo := cfg.LockedInfo
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		if appliedErr != nil {
			return nil, appliedErr
		}

		// Truncating discards the original contents, which only a stub file can be rebuilt from.
		// Anything else is unrecoverable, so the undo reports that rather than restoring the file
		// to its original size and leaving an empty file behind that claims to be the original.
		var truncated bool
		restoreMtime := func() error {
			mtime := originalLockedInfo.Mtime.AsTime()
			return mountPoint.Chtimes(cfg.Path, mtime, mtime)
		}
		undo := func(context.Context) error {
			if !FileExists(originalLockedInfo) {
				if removeErr := mountPoint.Remove(cfg.Path); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
					return fmt.Errorf("unable to remove empty file: %w", removeErr)
				}
				return nil
			}
			if !truncated {
				return restoreMtime()
			}
			if IsFileOffloaded(originalLockedInfo) {
				rstUrl := fmt.Appendf(nil, "rst://%d:%s\n", originalLockedInfo.StubUrlRstId, originalLockedInfo.StubUrlPath)
				if err := mountPoint.CreateWriteClose(cfg.Path, rstUrl, 0644, true); err != nil {
					return fmt.Errorf("failed to restore the original stub file: %w", err)
				}
				return restoreMtime()
			}
			return fmt.Errorf("unable to restore %q: its contents were discarded to match the empty remote object", cfg.Path)
		}

		if lockedInfo.Size != 0 {
			if err := mountPoint.CreateOrResizeFile(cfg.Path, 0, allowOverwrite); err != nil {
				return undo, fmt.Errorf("unable to resize file to match the empty remote object: %w", err)
			}
			truncated = true
		}

		// Resizing a file updates its mtime, so this must happen afterwards.
		mtime := lockedInfo.RemoteMtime.AsTime()
		if err := mountPoint.Chtimes(cfg.Path, mtime, mtime); err != nil {
			return undo, fmt.Errorf("unable to update the downloaded file's mtime: %w", err)
		}
		lockedInfo.SetSize(0)
		lockedInfo.SetMtime(timestamppb.New(mtime))

		return undo, GetErrJobAlreadyCompleteWithMtime(mtime)
	}
}

func prepareDownloadNoFile(mountPoint filesystem.Provider, cfg *flex.JobRequestCfg) applyFn {
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undoFn, error) {
		if appliedErr != nil {
			return nil, appliedErr
		}

		lockedInfo := cfg.LockedInfo
		undo := func(context.Context) error {
			if removeErr := mountPoint.Remove(cfg.Path); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
				return fmt.Errorf("unable to remove preallocated file: %w", removeErr)
			}
			return nil
		}

		// A locked path with no file means a bulk claim found the empty placeholder its reservation
		// created (see BulkStreamPathResult.Placeholder). The placeholder is empty, so growing it
		// to the object's size prepares it the same way as creating a new file.
		overwrite := cfg.Overwrite || IsFileLocked(lockedInfo)
		err := createWithParentDir(mountPoint, cfg.Path, func() error {
			return mountPoint.CreateOrResizeFile(cfg.Path, lockedInfo.RemoteSize, overwrite)
		})
		if err != nil {
			if errors.Is(err, fs.ErrExist) {
				return nil, fmt.Errorf("unable to preallocate space for file: %w", err)
			}
			return undo, fmt.Errorf("unable to preallocate space for file: %w", err)
		}

		if *pathState, err = GetPathState(ctx, mountPoint, cfg.Path, PathStateReadThenLock); err != nil {
			return undo, fmt.Errorf("failed to collect information for new file: %w", err)
		}
		info := pathState.LockedInfo
		lockedInfo.SetReadWriteLocked(info.ReadWriteLocked)
		// Leave Exists false. The path had no file when the job was planned, and an abort removes
		// a file there that holds the content lock.
		lockedInfo.SetSize(info.Size)
		lockedInfo.SetMtime(info.Mtime)
		lockedInfo.SetMode(info.Mode)

		return undo, nil
	}
}

func prepareUpdateFileRstPattern(cfg *flex.JobRequestCfg) applyFn {
	return func(ctx context.Context, pathState *PathState, appliedErr error) (undo undoFn, err error) {
		if !(appliedErr == nil || IsErrJobTerminalSentinel(appliedErr)) {
			err = appliedErr
			return
		}

		defer func() {
			if err == nil {
				err = appliedErr
			} else if IsErrJobTerminalSentinel(appliedErr) {
				// Return sentinel as a string so it's message is communicated but still report a
				// failed precondition.
				err = fmt.Errorf("%s: %w", appliedErr.Error(), err)
			}
		}()

		path := cfg.Path
		ownerNode := pathState.OwnerNode
		entryInfo := pathState.EntryInfo
		entryInfoMsg := entryInfo.GetOrigEntryInfo()
		currentRSTCfg := entryInfo.Entry.Details.Remote.RemoteStorageTarget
		if currentRSTCfg.RSTIDs == nil {
			// There are no current rstIds set for the file. Explicitly set the rstIds to an empty
			// slice so when the rstIds are changed but subsequently reverted they will be restored
			// correctly.
			currentRSTCfg.RSTIDs = []uint32{}
		}
		newRSTCfg := currentRSTCfg

		var rstIds []uint32
		var revertRstIds []uint32
		if cfg.GetUpdate() {
			if !IsValidRstId(cfg.RemoteStorageTarget) {
				err = fmt.Errorf("--%s requires a valid --%s to be specified", UpdateFlag, RemoteTargetFlag)
				return
			}
			rstIds = []uint32{cfg.RemoteStorageTarget}
			revertRstIds = currentRSTCfg.RSTIDs
			newRSTCfg.RSTIDs = rstIds
		}

		var cooldownSecs *uint16
		var revertCooldownSecs *uint16
		if cfg.HasCooldownSecs() {
			v := uint16(math.MaxUint16)
			if cfg.GetCooldownSecs() <= math.MaxUint16 {
				v = uint16(cfg.GetCooldownSecs())
			}
			cooldownSecs = &v
			revertCooldownSecs = &currentRSTCfg.CoolDownPeriod
			newRSTCfg.CoolDownPeriod = v
		}

		if setErr := entry.SetFileRstPattern(ctx, path, rstIds, cooldownSecs, currentRSTCfg, *entryInfoMsg, ownerNode); setErr != nil {
			err = fmt.Errorf("failed to apply RST configuration: %w", setErr)
			return
		}

		undo = func(ctx context.Context) (undoErr error) {
			if undoErr = entry.SetFileRstPattern(ctx, path, revertRstIds, revertCooldownSecs, newRSTCfg, *entryInfoMsg, ownerNode); undoErr != nil {
				undoErr = fmt.Errorf("failed to revert RST configuration: %w", undoErr)
			}
			return
		}
		return undo, nil
	}
}

// ContentLock is remote's reading of the content lock on a job's file, taken before it finishes or
// aborts the job. See ReadContentLock. At most one field is set.
type ContentLock struct {
	// Held is true when the file holds the lock.
	Held bool
	// Missing is true when nothing exists at the job's path, or at one of its parent directories.
	Missing bool
	// Err is set when the lock could not be read.
	Err error
}

// ReadContentLock reads the content lock of the file at path with one entry lookup. That lookup
// already fails with fs.ErrNotExist for a missing path, so Missing costs no extra call. Remote and
// its builders lock a file only for a job recorded on its path, and that job refuses every
// conflicting job there. So a locked file at a path that had no file when its job was planned was
// created for that job.
func ReadContentLock(ctx context.Context, path string) ContentLock {
	entryInfo, err := entry.GetEntry(ctx, nil, entry.GetEntriesCfg{Verbose: false}, path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ContentLock{Missing: true}
		}
		return ContentLock{Err: err}
	}
	if entryInfo.Entry.Details == nil {
		return ContentLock{Err: fmt.Errorf("entry details unavailable for %s (%s)", path, entryInfo.Entry.EntryInfoPopulated)}
	}
	return ContentLock{Held: entryInfo.Entry.Details.FileState.IsReadWriteLocked()}
}

type PathStateMode int

const (
	// PathStateNoLock reads the path and never takes the content lock.
	PathStateNoLock PathStateMode = iota
	// PathStateReadThenLock reads the path, then takes the content lock if it is not held. Values
	// read before the lock are advisory unless the lock was already held.
	PathStateReadThenLock
	// PathStateReadUnderLock is PathStateReadThenLock with every value read under the lock.
	// It costs a second read when the lock was not held at the first one.
	PathStateReadUnderLock
)

type PathState struct {
	LockedInfo   *flex.JobLockedInfo
	LockAcquired bool
	EntryInfo    *entry.GetEntryCombinedInfo
	RstCfg       msg.RemoteStorageTarget
	OwnerNode    beegfs.Node
	// Ino is the inode number Lstat reported, or zero when the file does not exist or the
	// filesystem reports none. The BeeGFS client derives it from the entry ID, so a path that names
	// another file afterwards, through a rename or a replace, reports another number on the same
	// client.
	Ino uint64
}

func (p PathState) IsDir() bool {
	return p.EntryInfo != nil && p.EntryInfo.Entry.Type == beegfs.EntryDirectory
}

func (p PathState) IsRegular() bool {
	return p.EntryInfo != nil && p.EntryInfo.Entry.Type == beegfs.EntryRegularFile
}

func (p PathState) EntryType() beegfs.EntryType {
	if p.EntryInfo == nil {
		return beegfs.EntryUnknown
	}
	return p.EntryInfo.Entry.Type
}

// GetPathState collects existing path state for inMountPath and optionally acquires the file
// access lock. It returns information derived from the current file, stub, and entry metadata for
// the path.
//
// ErrOffloadFileNotReadable is returned when the file is offloaded and the client cannot read the
// stub file. ErrGetPathStateFatal wraps entry lookup failures that likely indicate an external
// error or misconfiguration that may also affect other paths.
//
// If inMountPath references a directory, no access lock will be acquired.
func GetPathState(ctx context.Context, mountPoint filesystem.Provider, inMountPath string, mode PathStateMode) (PathState, error) {
	result := PathState{}
	result.LockedInfo = &flex.JobLockedInfo{}

	entryCfg := entry.GetEntriesCfg{Verbose: false, IncludeOrigMsg: true}
	entryInfo, err := entry.GetEntry(ctx, nil, entryCfg, inMountPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return result, nil
		}
		return result, fmt.Errorf("%w: %w", ErrGetPathStateFatal, err)
	}

	entryInfoMsg := entryInfo.GetOrigEntryInfo()
	if entryInfoMsg == nil {
		return result, fmt.Errorf("original entry info failed to be retrieved: %w", ErrGetPathStateFatal)
	}

	result.EntryInfo = entryInfo
	result.LockedInfo.Exists = true

	entryDetails := entryInfo.Entry.Details
	if entryDetails == nil {
		return result, fmt.Errorf("%w: entry details unavailable (%s)", ErrGetPathStateFatal, entryInfo.Entry.EntryInfoPopulated)
	}

	result.OwnerNode = entryInfo.Entry.MetaOwnerNode
	result.RstCfg = entryDetails.Remote.RemoteStorageTarget

	if result.IsDir() {
		return result, nil
	}

	isFileLocked := entryDetails.FileState.IsReadWriteLocked()
	if !isFileLocked && (mode == PathStateReadThenLock || mode == PathStateReadUnderLock) {
		if err = entry.SetAccessFlagsWithEntryInfo(ctx, inMountPath, beegfs.LockedContentAccessFlags, *entryInfoMsg, result.OwnerNode); err != nil {
			if !errors.Is(err, entry.ErrAccessFlagsUnchanged) {
				return result, err
			}
			isFileLocked = true
		} else {
			isFileLocked = true
			result.LockAcquired = true
		}

		if mode == PathStateReadUnderLock {
			// The lock was set after the first read, so read the path again under it.
			underLock, err := GetPathState(ctx, mountPoint, inMountPath, PathStateNoLock)
			if err == nil {
				sameEntry := underLock.EntryInfo != nil && underLock.EntryInfo.Entry.EntryID == entryInfo.Entry.EntryID
				if !sameEntry || !IsFileLocked(underLock.LockedInfo) {
					err = fmt.Errorf("%w: %s", ErrFileChangedDuringLock, inMountPath)
				}
			}
			underLock.LockAcquired = result.LockAcquired
			return underLock, err
		}
	}
	result.LockedInfo.SetReadWriteLocked(isFileLocked)

	if beegfs.IsDataStateOffloaded(entryDetails.FileState.GetDataState()) {
		stubUrlRstId, stubUrlPath, err := GetOffloadedUrlPartsFromFile(mountPoint, inMountPath)
		if err != nil {
			if errors.Is(err, syscall.EWOULDBLOCK) {
				return result, ErrOffloadFileNotReadable
			}
			return result, fmt.Errorf("unable to retrieve stub file info: %w", err)
		}
		result.LockedInfo.StubUrlRstId = stubUrlRstId
		result.LockedInfo.StubUrlPath = stubUrlPath
		// Override the configured rstIds with the rstId of the stub file rstId.
		result.RstCfg.RSTIDs = []uint32{result.LockedInfo.StubUrlRstId}
	}

	stat := entryInfo.Lstat
	if stat == nil || mode == PathStateReadUnderLock {
		if stat, err = mountPoint.Lstat(inMountPath); err != nil {
			return result, err
		}
	}
	result.LockedInfo.Size = stat.Size()
	result.LockedInfo.Mtime = timestamppb.New(stat.ModTime())
	result.LockedInfo.Mode = uint32(stat.Mode())
	result.Ino = statIno(stat)

	return result, nil
}

// statIno returns the inode number in stat, or zero when the filesystem provides none, such as an
// in-memory filesystem in tests.
func statIno(stat fs.FileInfo) uint64 {
	if sys, ok := stat.Sys().(*syscall.Stat_t); ok {
		return sys.Ino
	}
	return 0
}

// restorePolicyToDataState maps a RestorePolicy enum value to the corresponding beegfs.DataState.
// UNSPECIFIED and MANUAL both map to DataStateManualRestore as the safe default.
func restorePolicyToDataState(p flex.RestorePolicy) beegfs.DataState {
	switch p {
	case flex.RestorePolicy_RESTORE_POLICY_AUTO:
		return beegfs.DataStateAutoRestore
	case flex.RestorePolicy_RESTORE_POLICY_DELAYED:
		return beegfs.DataStateDelayedRestore
	default:
		return beegfs.DataStateManualRestore
	}
}

// CreateOffloadedDataFile generates a stub file with an rst url pointing to the remote resource.
// The dataState parameter controls which BeeGFS data state is set on the stub (e.g. ManualRestore,
// AutoRestore, or DelayedRestore).
func CreateOffloadedDataFile(ctx context.Context, mountPoint filesystem.Provider, path string, remotePath string, rstId uint32, overwrite bool, dataState beegfs.DataState) error {
	rstUrl := fmt.Appendf(nil, "rst://%d:%s\n", rstId, remotePath)
	// Overwrites via O_TRUNC, which leaves a narrow window where a crash could zero the file. We
	// intentionally keep this over atomic-rename: a new inode drops the BeeGFS per-file metadata
	// (RST IDs, locks) and silently breaks stub-then-re-push and `--update --remote-target`. Any
	// future fix for the O_TRUNC window must reapply that metadata to the new inode.
	if err := mountPoint.CreateWriteClose(path, rstUrl, 0644, overwrite); err != nil {
		return err
	}
	if err := entry.SetFileDataState(ctx, path, dataState); err != nil {
		return fmt.Errorf("unable to set offloaded data state: %w", err)
	}
	return nil
}

func GetOffloadedUrlPartsFromFile(beegfs filesystem.Provider, path string) (uint32, string, error) {
	// S3 allows object key names up to 1024 bytes. That is a byte limit, so a key with multi-byte
	// UTF-8 characters holds fewer than 1024 characters. A stub is shorter than the limit, so it is
	// read with Open rather than ReadFilePart, which fails on a file that ends before the part.
	file, err := beegfs.Open(path)
	if err != nil {
		return 0, "", fmt.Errorf("stub file was not readable: %w", err)
	}
	defer file.Close()

	rstUrl, err := io.ReadAll(io.LimitReader(file, 1025))
	if err != nil {
		return 0, "", fmt.Errorf("stub file was not readable: %w", err)
	}
	rstUrl = bytes.TrimRight(rstUrl, "\n\x00")
	urlRstId, urlKey, err := parseRstUrl(rstUrl)
	if err != nil {
		return 0, "", fmt.Errorf("stub file is malformed")
	}
	return urlRstId, urlKey, nil
}

var rstUrlRe = regexp.MustCompile(`^rst://([0-9]+):(.+)$`)

func parseRstUrl(url []byte) (uint32, string, error) {
	urlString := string(url)
	matches := rstUrlRe.FindStringSubmatch(urlString)
	if len(matches) != 3 {
		return 0, "", fmt.Errorf("input does not match expected format: rst://<number>:<s3-key>")
	}

	num, err := strconv.ParseUint(matches[1], 10, 32)
	if err != nil {
		return 0, "", fmt.Errorf("failed to parse number: %w", err)
	}
	s3Key := matches[2]

	return uint32(num), s3Key, nil
}

func IsValidRstId(rstId uint32) bool {
	return rstId != JobBuilderRstId
}

// GetDownloadRemotePathDirectory returns the directory part of remotePath before any globbing
// pattern. Any escaped characters in the directory will be unescaped.
func GetDownloadRemotePathDirectory(remotePath string) (directory string, isGlob bool) {
	normalizedRemotePath := NormalizePath(remotePath)
	directory = filesystem.StripGlobPattern(normalizedRemotePath)
	isGlob = directory != normalizedRemotePath
	if isGlob && !strings.HasSuffix(directory, "/") {
		directory = filepath.Dir(directory)
	}

	directory = filesystem.Unescape(directory)
	return
}

func GetDownloadInMountPath(path string, remotePath string, remotePathDir string, remotePathIsGlob bool, isPathDir bool, flatten bool) (inMountPath string) {
	normalizedRemotePath := NormalizePath(remotePath)
	normalizedRemotePathDir := NormalizePath(remotePathDir)
	// filepath.Rel cannot fail here because NormalizePath makes both arguments absolute and two
	// absolute paths will always have a relative form.
	relPath, _ := filepath.Rel(normalizedRemotePathDir, normalizedRemotePath)

	if relPath == "." {
		// Since the walked path and the supplied path is the same then the remotePath is a key for
		// a non-existent file. If the provided path is not a directory then we'll treat it as the
		// desired destination.
		if isPathDir {
			return filepath.Join(path, filepath.Base(normalizedRemotePath))
		}
		return path
	}

	if !remotePathIsGlob {
		// remotePath is a prefix, so its own last component is recreated under the destination.
		// Joining that component also resolves the ".." that filepath.Rel produces for a key which
		// only matches the prefix as a string. The walk returns such a key because it lists by
		// string prefix, and it has to land apart from the key that genuinely lives under the
		// prefix. For prefix /bucket/prefix downloaded into /mnt/dest:
		//
		//  /bucket/prefix/2/a -> rel "2/a"          -> /mnt/dest/prefix/2/a
		//  /bucket/prefix2/a  -> rel "../prefix2/a" -> /mnt/dest/prefix2/a
		remotePathDirName := filepath.Base(normalizedRemotePathDir)
		relPath = filepath.Join(remotePathDirName, relPath)
	}

	if flatten {
		relPath = strings.ReplaceAll(relPath, "/", "_")
	}

	return filepath.Join(path, relPath)
}

// NormalizePath simply ensures that there is a single lead forward-slash. This is expected for all
// in-mount BeeGFS paths. When mapping between local and remote paths it's important to be
// consistent.
func NormalizePath(path string) string {
	return "/" + strings.TrimLeft(path, "/")
}

// Retrieve the last synced job for the path and rstId. The returned job should only be used as
// reference and never to indicate current state.
func GetLastSyncedJobFromRst(ctx context.Context, inMountPath string, rstId uint32) (*beeremote.Job, error) {
	beeRemote, err := config.BeeRemoteClient()
	if err != nil {
		return nil, err
	}

	request := &beeremote.GetJobsRequest{Query: &beeremote.GetJobsRequest_ByExactPath{ByExactPath: inMountPath}}
	stream, err := beeRemote.GetJobs(ctx, request)
	if err != nil {
		return nil, err
	}

	resp, err := stream.Recv()
	if err != nil {
		if rpcStatus, ok := status.FromError(err); ok {
			if rpcStatus.Code() == codes.NotFound {
				return nil, ErrEntryNotFound
			}
		}
		return nil, err
	}

	var lastJob *beeremote.Job
	for _, result := range resp.Results {
		job := result.GetJob()
		if job.GetRequest().GetRemoteStorageTarget() != rstId {
			continue
		}

		state := job.GetStatus().GetState()
		if state == beeremote.Job_COMPLETED || state == beeremote.Job_OFFLOADED {
			if job.GetCreated().GetSeconds() > lastJob.GetCreated().GetSeconds() {
				lastJob = job
			}
		}
	}

	return lastJob, nil
}

func GetRstMap(ctx context.Context, mountPoint filesystem.Provider, rstConfigMap map[uint32]*flex.RemoteStorageTarget) (map[uint32]Provider, error) {
	rstMap := make(map[uint32]Provider)
	for rstId, rstConfig := range rstConfigMap {
		if !IsValidRstId(rstId) {
			continue
		}
		// Providers built here only inspect or submit jobs. They never touch bulk operation state, so
		// they get no state root.
		rst, err := New(ctx, rstConfig, mountPoint, "")
		if err != nil {
			return nil, fmt.Errorf("encountered an error setting up remote storage target: %w", err)
		}
		rstMap[rstId] = rst
	}
	return rstMap, nil
}

const (
	// stateDirPerm is the mode for every directory created in the state tree. Only the owner needs
	// access, and the check on the state root relies on nobody else being able to write.
	stateDirPerm = 0o700
	// stateFilePerm is the mode for every file created in the state tree.
	stateFilePerm = 0o600
	// stateLayoutDir is the directory under the state root that holds the state this build reads
	// and writes. Its name is the version of the on-disk layout below it. See openStateLayout.
	//
	// Change the name whenever a change to the directories or files below it would be misread by a
	// build that expects the old shape. The new build must then handle operations left in the old
	// directory, because no other build will:
	//   - By default it keeps a reader for the old layout, so those operations finish. New
	//     operations go to the new directory, and the old one only drains. Draining before an
	//     upgrade is not a substitute, because some operations, such as tape retrieves, run for
	//     days. Cancelling one to upgrade discards its retrieve session and any data already staged.
	//   - The old reader can be removed once no supported upgrade path can still leave old
	//     operations behind, at least one release after the new layout ships. From then on, an
	//     operation found in the old directory must be reported as failed, not ignored.
	stateLayoutDir = "v1"
)

// openStateRoot opens the state root under mountPath and checks it is safe to keep state in. It
// runs every time state is read or written, so the check sees the directory as it is now.
//
// Bulk operations keep durable state in a tree under the state root, which is the directory
// configured as job.state-root, relative to the mount. Remote and Sync run as root and read, write,
// truncate and delete files in that tree. The tree sits in a namespace other users share, and two
// facts about the mount shape how it is opened:
//
//   - The BeeGFS root directory is created world writable without the sticky bit. Any user can
//     create the state root before Remote does. Any user can also rename a state root Remote
//     created and put something else in its place.
//   - A symlink on a BeeGFS mount resolves on the host that follows it. A symlink planted in the
//     tree can therefore point at a file on the node's own root file system, such as /etc/shadow.
//
// So the state root is never trusted by name. This function opens it once and then checks the
// directory it actually opened:
//
//   - The path from the mount to the state root contains no symlinks.
//   - The state root is owned by the user this process runs as.
//   - The state root grants no write access to group or other.
//
// Every state file is then reached through the returned os.Root, not by path. An os.Root holds the
// directory open and resolves names relative to it, so renaming the state root away after the
// check does not redirect later operations. It also refuses any name that would resolve outside
// the directory, whether through ".." or a symlink. Nobody but the owner can create entries in a
// state root that passed the check, so nothing below it needs to be checked again.
//
// mountPath is the BeeGFS mount point from the node's configuration and is trusted. stateRoot comes
// from configuration and must already have passed ValidateStateRoot. When create is true, a missing
// state root and any missing parent are created owner-only. When it is false, a missing state root
// returns an error matching os.ErrNotExist so callers can tell "no state" from "unsafe state".
//
// An existing state root that fails a check is never repaired. It may have been created by another
// user, so adopting it would hand that user control of files root later writes. The error names the
// problem so an administrator can remove or fix the directory.
func openStateRoot(mountPath string, stateRoot string, create bool) (*os.Root, error) {
	if stateRoot == "" {
		return nil, errors.New("no state root is configured for bulk operation state")
	}
	if cleaned, err := ValidateStateRoot(stateRoot); err != nil {
		return nil, err
	} else if cleaned != stateRoot {
		return nil, fmt.Errorf("state root %q is not in canonical form %q (this is probably a bug)", stateRoot, cleaned)
	}

	mount, err := os.OpenRoot(mountPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open mount point %s: %w", mountPath, err)
	}
	defer mount.Close()

	// Lstat each component so a symlink anywhere on the way is refused rather than followed. os.Root
	// would follow a symlink that stays inside the mount, which could land the state root in some
	// other directory the check below happens to accept.
	var walked string
	var lastInfo fs.FileInfo
	for component := range strings.SplitSeq(stateRoot, "/") {
		walked = path.Join(walked, component)
		info, err := mount.Lstat(walked)
		if errors.Is(err, fs.ErrNotExist) && create {
			if err = mount.Mkdir(walked, stateDirPerm); err != nil && !errors.Is(err, fs.ErrExist) {
				return nil, fmt.Errorf("failed to create state directory %s: %w", path.Join(mountPath, walked), err)
			}
			info, err = mount.Lstat(walked)
		}
		if err != nil {
			return nil, fmt.Errorf("failed to inspect state directory %s: %w", path.Join(mountPath, walked), err)
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			return nil, fmt.Errorf("state directory %s is a symlink, which is not allowed on the path to the state root", path.Join(mountPath, walked))
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("state directory %s is not a directory", path.Join(mountPath, walked))
		}
		lastInfo = info
	}

	root, err := mount.OpenRoot(stateRoot)
	if err != nil {
		return nil, fmt.Errorf("failed to open state root %s: %w", path.Join(mountPath, stateRoot), err)
	}

	if err := checkStateRoot(root, lastInfo, path.Join(mountPath, stateRoot)); err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

// checkStateRoot applies the ownership and mode rules to the directory root holds open. walkedInfo
// is the Lstat result for the same path from the walk in openStateRoot. The two must name the same
// directory, otherwise it was swapped between the walk and the open and the walk proved nothing.
func checkStateRoot(root *os.Root, walkedInfo fs.FileInfo, displayPath string) error {
	info, err := root.Stat(".")
	if err != nil {
		return fmt.Errorf("failed to inspect state root %s: %w", displayPath, err)
	}
	if !os.SameFile(info, walkedInfo) {
		return fmt.Errorf("state root %s was replaced while it was being opened", displayPath)
	}

	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("unable to determine the owner of state root %s", displayPath)
	}
	if euid := os.Geteuid(); int(stat.Uid) != euid {
		return fmt.Errorf("state root %s is owned by uid %d, not uid %d this service runs as, so it was not created by this service (remove it, or chown it to uid %d if it is known to be safe)", displayPath, stat.Uid, euid, euid)
	}
	if perm := info.Mode().Perm(); perm&0o022 != 0 {
		return fmt.Errorf("state root %s has mode %#o, which lets other users write to it (remove group and other write access)", displayPath, perm)
	}
	return nil
}

// openStateLayout opens the directory, under a checked state root, that holds the state this build
// reads and writes. It is the entry point for every read or write of bulk state. mountPath,
// stateRoot and create mean what they do for openStateRoot.
//
// Each layout of the state tree lives in its own directory under the state root, named for its
// version (stateLayoutDir). That is what keeps builds with different layouts from corrupting each
// other's state:
//   - A build only opens paths under its own layout directory. It never reads, writes or deletes
//     another version's directory, so after an upgrade or a downgrade the other build's operations
//     are left exactly as it wrote them.
//   - Every state mount path names its layout directory, and stateLayoutRelPath refuses one that
//     names another. During a rolling upgrade a request carrying the other version's state is
//     refused rather than resolved against the wrong layout.
//
// Nothing below the layout directory needs checking of its own. Only the owner of a checked state
// root can create entries in it. When create is false, a missing layout directory returns an error
// matching os.ErrNotExist, which callers treat as no state.
func openStateLayout(mountPath string, stateRoot string, create bool) (*os.Root, error) {
	root, err := openStateRoot(mountPath, stateRoot, create)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	if create {
		if err := root.Mkdir(stateLayoutDir, stateDirPerm); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("failed to create state directory %s: %w", path.Join(mountPath, stateLayoutMountPath(stateRoot)), err)
		}
	}

	layout, err := root.OpenRoot(stateLayoutDir)
	if err != nil {
		return nil, fmt.Errorf("failed to open state directory %s: %w", path.Join(mountPath, stateLayoutMountPath(stateRoot)), err)
	}
	return layout, nil
}

// stateLayoutMountPath is the mount relative path of this build's layout directory under
// stateRoot. Every state mount path this build hands out starts with it.
func stateLayoutMountPath(stateRoot string) string {
	return path.Join(stateRoot, stateLayoutDir)
}

// stateLayoutRelPath turns a state mount path into a path relative to this build's layout
// directory. A state mount path built by this build always starts with that directory, so any
// other path is refused instead of being resolved somewhere else:
//   - A path under the state root but in another layout directory was written by a build with a
//     different layout. It is refused so the two layouts are never mixed.
//   - A path outside the state root came from a different configuration, or was supplied by
//     something other than the builder.
func stateLayoutRelPath(stateRoot string, stateMountPath string) (string, error) {
	cleaned := path.Clean(stateMountPath)
	if rel, ok := strings.CutPrefix(cleaned, stateLayoutMountPath(stateRoot)+"/"); ok && rel != "" {
		return rel, nil
	}
	if cleaned == stateLayoutMountPath(stateRoot) {
		return "", fmt.Errorf("bulk state path %q names the layout directory itself, not the state of an operation", stateMountPath)
	}
	if underRoot, ok := strings.CutPrefix(cleaned, stateRoot+"/"); ok && underRoot != ".." && !strings.HasPrefix(underRoot, "../") {
		return "", fmt.Errorf("bulk state path %q is under the state root but not in layout directory %q, so it was written by a build with a different on-disk layout", stateMountPath, stateLayoutDir)
	}
	return "", fmt.Errorf("bulk state path %q is not under the state root %q", stateMountPath, stateRoot)
}

// openStateDir opens the directory a state mount path names, through this build's layout directory
// under a checked state root. The returned os.Root confines every later operation to that
// directory. When create is true, missing
// directories are created owner-only. When it is false, a missing directory returns an error
// matching os.ErrNotExist, which callers treat as state that was destroyed.
func openStateDir(mountPath string, stateRoot string, stateMountPath string, create bool) (*os.Root, error) {
	rel, err := stateLayoutRelPath(stateRoot, stateMountPath)
	if err != nil {
		return nil, err
	}

	root, err := openStateLayout(mountPath, stateRoot, create)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	if create {
		if err := root.MkdirAll(rel, stateDirPerm); err != nil {
			return nil, fmt.Errorf("failed to create state directory %s: %w", path.Join(mountPath, stateMountPath), err)
		}
	}

	dir, err := root.OpenRoot(rel)
	if err != nil {
		return nil, fmt.Errorf("failed to open state directory %s: %w", path.Join(mountPath, stateMountPath), err)
	}
	return dir, nil
}
