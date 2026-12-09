package job

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/workermgr"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Job represents a task that can be managed by BeeRemote.
type Job struct {
	// By directly storing the protobuf defined Job we can quickly return
	// responses to users about the current status of their jobs.
	*beeremote.Job
	// Segments aren't populated until GetSegments() is called.
	Segments []*Segment
	// Mapping of request IDs to their results. We intentionally don't store individual work
	// requests on-disk as they contain a lot of duplicate information that can be regenerated as
	// needed from the job request and segments.
	WorkResults map[string]worker.WorkResult
	// cancel describes the cancel that owns the job while it is CANCELLING. It is zero otherwise.
	cancel cancelRecord
	// IMPORTANT: When adding fields update the gob serialization and deserialization methods.
}

// cancelRecord is what a cancel records when it moves a job to CANCELLING. The cancel decides how
// the job ends from the job's results and these fields, after the nodes answered. It is persisted,
// so a cancel interrupted by a restart is finished with the same rules, see finishOrphanedCancel
// and joinCancel.
type cancelRecord struct {
	// From is the state the job held when the cancel began. A job whose outcome was already
	// decided before the cancel is never finished by it, see finishNotAttempted.
	From beeremote.Job_State
	// Forced is set when any cancel of the job asked to force it, including one that arrived while
	// the job was already CANCELLING.
	Forced bool
}

// Get() returns the protocol buffer defined message representing a single Job.
//
// IMPORTANT: This method returns a reference to a Job instance. Modifying the returned object
// directly affects the original Job. This approach should not be used when you need a deep copy of
// the Job for modifications or initializations of individual fields on a new instance, such as
// status of a derived work request. For those cases, use proto.Clone() to create a deep copy of the
// Job or particular field (like status), ensuring that changes do not impact the original instance.
func (j *Job) Get() *beeremote.Job {
	if j != nil {
		return j.Job
	}
	return nil
}

// GetSegments() is used anywhere we need a slice of the protobuf defined segments. Notably for use
// with rst.RecreateWorkRequests(). This is needed because in many places we can't directly use
// j.Segments because the entries are the a wrapper type around WorkRequest_Segment so they can be
// stored in the DB. It would be nice to optimize all of this, but for most jobs this should only
// need to be called once when the job is created.
func (j *Job) GetSegments() []*flex.WorkRequest_Segment {
	segments := make([]*flex.WorkRequest_Segment, 0, len(j.Segments))
	for _, s := range j.Segments {
		segments = append(segments, s.segment)
	}
	return segments
}

// InTerminalState() returns true the job cannot cannot be restarted, and there are no active work
// requests that would conflict with a new job. Jobs in this state are safe to be deleted without
// leaving orphaned requests on worker nodes.
func (j *Job) InTerminalState() bool {
	return j.GetStatus().GetState() == beeremote.Job_COMPLETED || j.GetStatus().GetState() == beeremote.Job_OFFLOADED || j.GetStatus().GetState() == beeremote.Job_CANCELLED
}

// InReservedState returns true when the job has been reserved but not scheduled.
func (j *Job) InReservedState() bool {
	return j.GetStatus().GetState() == beeremote.Job_RESERVED
}

// InActiveState() returns true if the job is active and not in a failed or terminal state. A
// CANCELLING job is active, because its work requests may still be running on the nodes.
func (j *Job) InActiveState() bool {
	switch j.GetStatus().GetState() {
	case beeremote.Job_SCHEDULED, beeremote.Job_RUNNING, beeremote.Job_CANCELLING:
		return true
	}
	return false
}

// InCancellingState returns true when a cancel owns the job, see cancelRecord.
func (j *Job) InCancellingState() bool {
	return j.GetStatus().GetState() == beeremote.Job_CANCELLING
}

// IsReadOnly reports whether the job leaves the BeeGFS file at the job's path untouched.
// Unrecognized request types are treated as a write to be safe.
func (j *Job) IsReadOnly() bool {
	request := j.GetRequest()

	var cfg *flex.JobRequestCfg
	switch request.WhichType() {
	case beeremote.JobRequest_Sync_case:
		cfg = &flex.JobRequestCfg{
			Download:  request.GetSync().GetOperation() == flex.SyncJob_DOWNLOAD,
			StubLocal: request.StubLocal,
		}
	case beeremote.JobRequest_Builder_case:
		cfg = request.GetBuilder().GetCfg()
	case beeremote.JobRequest_Mock_case:
		cfg = request.GetMock().GetCfg()
	}

	return cfg != nil && !(cfg.GetDownload() || cfg.GetStubLocal())
}

// effectiveRST returns the remote storage target the job moves data to or from.
func (j *Job) effectiveRST() uint32 {
	request := j.GetRequest()
	if request.HasBuilder() {
		return request.GetBuilder().GetCfg().GetRemoteStorageTarget()
	}
	return request.GetRemoteStorageTarget()
}

// remotePath returns the remote path regardless of the job type.
func (j *Job) remotePath() string {
	request := j.GetRequest()
	switch request.WhichType() {
	case beeremote.JobRequest_Builder_case:
		return request.GetBuilder().GetCfg().RemotePath
	case beeremote.JobRequest_Sync_case:
		return request.GetSync().GetRemotePath()
	case beeremote.JobRequest_Mock_case:
		return request.GetMock().GetCfg().GetRemotePath()
	default:
		return ""
	}
}

// isDownload reports whether the job was a download. Unrecognized request types report false.
func (j *Job) isDownload() bool {
	request := j.GetRequest()
	switch request.WhichType() {
	case beeremote.JobRequest_Builder_case:
		return request.GetBuilder().GetCfg().GetDownload()
	case beeremote.JobRequest_Sync_case:
		return request.GetSync().GetOperation() == flex.SyncJob_DOWNLOAD
	case beeremote.JobRequest_Mock_case:
		return request.GetMock().GetCfg().GetDownload()
	default:
		return false
	}
}

// outcomeRecordedBy reports whether the lastJob already records the outcome resolved by this job.
func (j *Job) outcomeRecordedBy(lastJob *Job, wantState beeremote.Job_State, mtime time.Time) bool {
	// A claimed reservation is this request's own record. It must take the outcome so it leaves
	// reserved, because a reserved job blocks every later job for its path and RST.
	if j.InReservedState() || lastJob == nil || lastJob.GetStatus().GetState() != wantState {
		return false
	}
	if j.GetRequest().WhichType() != lastJob.GetRequest().WhichType() || j.isDownload() != lastJob.isDownload() {
		return false
	}
	if remotePath := j.remotePath(); remotePath != "" && remotePath != lastJob.remotePath() {
		return false
	}
	if !mtime.IsZero() && mtime.Unix() != lastJob.GetStopMtime().GetSeconds() {
		return false
	}
	return true
}

// ConflictsWith reports whether existingJob prevents job from starting. This assumes both jobs are
// for the same path and existingJob is not in a terminal state.
func (j *Job) ConflictsWith(existingJob *Job) bool {
	existingRequest := existingJob.GetRequest()
	request := j.GetRequest()
	if request.Path != existingRequest.Path {
		return false
	}

	// A builder job does not take the access lock for it's own path and also does not perform
	// and writes to it. So a builder job must conflict with existing builder jobs.
	if existingRequest.HasBuilder() {
		// A running builder must not block other job types on its path. The requests it produces
		// may write to that path. For example, a download of a file that does not exist locally yet
		// targets the builder's own path, because the builder cannot tell yet whether the path is a
		// key or a prefix.
		return request.HasBuilder()
	}

	// Any job that modifies the file must conflict with all other jobs. Whereas, read-only
	// operations can safely co-exist.
	if !j.IsReadOnly() || !existingJob.IsReadOnly() {
		return true
	}

	return existingJob.effectiveRST() == j.effectiveRST()
}

// isReplayOf reports whether request is the request that created existing, sent again under the
// same job_id after its submitter lost the response. Remote keys jobs by path, so both are for the
// same path already. They must also agree on:
//   - the RST;
//   - the request type, and for a sync request its operation;
//   - being a plain request. A reserved or claimed job is replayed through the reservation
//     handling instead.
//
// The generation status is not compared. A submitter may learn more about the file between two
// attempts, and the job the first attempt recorded is still the answer.
func isReplayOf(request *beeremote.JobRequest, existing *Job) bool {
	recorded := existing.GetRequest()
	if recorded.GetReservation() != beeremote.JobRequest_NO_RESERVATION || request.GetReservation() != beeremote.JobRequest_NO_RESERVATION {
		return false
	}
	if recorded.GetRemoteStorageTarget() != request.GetRemoteStorageTarget() {
		return false
	}
	if recorded.WhichType() != request.WhichType() {
		return false
	}
	if request.HasSync() && recorded.GetSync().GetOperation() != request.GetSync().GetOperation() {
		return false
	}
	return true
}

type selectedConflict struct {
	job         *Job
	isReserved  bool // is the job in the reserved state
	isActive    bool // true means active, false means blocking
	jobsMatch   bool
	rstIdsMatch bool
}

// selectConflict returns details about the conflicting job if any. The returned conflicting job
// will be selected from the same remote target first. This assumes the job and all conflictingJobs
// are for the same path.
func (j *Job) selectConflict(conflictingJobs []*Job) *selectedConflict {
	var sameTarget, otherTarget *selectedConflict

	for _, existing := range conflictingJobs {
		isActive := false
		switch existing.GetStatus().GetState() {
		case beeremote.Job_COMPLETED, beeremote.Job_OFFLOADED, beeremote.Job_CANCELLED:
			continue
		case beeremote.Job_UNASSIGNED, beeremote.Job_RESERVED, beeremote.Job_SCHEDULED, beeremote.Job_RUNNING, beeremote.Job_ERROR, beeremote.Job_CANCELLING:
			isActive = true
		}
		rstIdsMatch := existing.effectiveRST() == j.effectiveRST()
		remotePathsMatch := existing.remotePath() == j.remotePath()

		conflictingJob := &selectedConflict{
			job:         existing,
			isReserved:  existing.InReservedState(),
			isActive:    isActive,
			rstIdsMatch: rstIdsMatch,
			jobsMatch:   rstIdsMatch && remotePathsMatch,
		}
		if conflictingJob.jobsMatch {
			return conflictingJob
		}

		if conflictingJob.rstIdsMatch {
			if sameTarget == nil || (!sameTarget.isActive && conflictingJob.isActive) {
				sameTarget = conflictingJob
			}
		} else if otherTarget == nil || (!otherTarget.isActive && conflictingJob.isActive) {
			otherTarget = conflictingJob
		}
	}

	if sameTarget != nil {
		return sameTarget
	}
	if otherTarget != nil {
		return otherTarget
	}
	return nil
}

// GenerateSubmission creates a JobSubmission containing one or more work requests that can be
// executed by WorkerMgr on the appropriate work node(s) based on the job type. Requests are
// generated based on the RST taking into consideration file size, worker node availability,
// operation type, and transfer method (S3, POSIX, etc.). When an error occurs retry will be false
// if the job request is invalid, typically because the RST and job type are incompatible. Otherwise
// it will be true if an ephemeral issue occurred, typically an issue contacting the RST to setup
// any prerequisites such as creating a multipart upload.
//
// We intentionally don't store individual work requests requests on-disk as they contain a lot of
// duplicate information (considering each BeeSync node needs a copy of the request). Instead we
// just store the segments and ensure GenerateSubmission() is idempotent. As a result
// GenerateSubmission() will not regenerate segments after they are initially generated and can be
// used to regenerate the original WorkSubmission. This allows GenerateSubmission() to be called
// multiple times to check on the status of outstanding work requests (e.g., after an app crash or
// because a user requests this).
//
// availableWorkers is how many work requests the cluster can run concurrently, used to avoid
// splitting a transfer into far more segments than can ever run at once. Like the file size it is
// only consulted while segments are first generated, so the segments reflect the cluster as it was
// when the job was submitted rather than as it is when the job runs.
//
// IMPORTANT: After initially generating segments subsequent calls to GenerateSubmission will not
// recheck the size of the file to determine if the generated segments are still valid, the original
// segments will always be returned. This is to discourage misuse of the GenerateSubmission()
// function as a method to determine if a file has changed and it is safe to resume a job or if it
// should be cancelled. It also ensures even if the file changes the original job submission can be
// recreated for troubleshooting.
func (j *Job) GenerateSubmission(ctx context.Context, lastSyncedJob *Job, rstClient rst.Provider, availableWorkers int) (workermgr.JobSubmission, error) {

	var workRequests []*flex.WorkRequest

	if j.Segments == nil {
		var err error
		workRequests, err = rstClient.GenerateWorkRequests(ctx, lastSyncedJob.Get(), j.Get(), availableWorkers)
		if err != nil {
			return workermgr.JobSubmission{}, err
		}

		j.Segments = make([]*Segment, 0, len(workRequests))
		for _, wr := range workRequests {
			seg := proto.Clone(wr.GetSegment()).(*flex.WorkRequest_Segment)
			j.Segments = append(j.Segments, &Segment{segment: seg})
		}

	} else {
		workRequests = rst.RecreateWorkRequests(j.Get(), j.GetSegments())
	}

	if len(workRequests) == 0 {
		return workermgr.JobSubmission{}, fmt.Errorf("generated work request is empty (this is probably a bug in the RST package)")
	}

	return workermgr.JobSubmission{JobID: j.GetId(), WorkRequests: workRequests}, nil
}

// Complete should always be called before moving the job status to a terminal state. If the job
// completed successfully and all work results are complete then abort should be false, otherwise it
// can be set to true to cancel the job. The actions it takes depends on the job and RST type. For
// example completing or aborting a multipart upload for a sync job to an S3 target. Note this is
// largely just a wrapper around the rst.Client CompleteRequests method to handle converting between
// data types used by the Job and the RST packages.
//
// The RST gets a result with parts for every request, see workResultsForRST. When the recorded
// results do not match the job's requests, a finish returns an error without calling the RST. An
// abort still calls the RST, because the abort is how a job's partial work is cleaned up.
//
// Complete reads the content lock of a sync job's file and passes it to the RST. Only sync jobs lock
// a file, so other jobs pass the zero rst.ContentLock. The lock blocks opens only, so the file may
// since have been removed or replaced, or the lock cleared by hand.
//   - A finish needs the lock, whatever state the work ended in. Without it, Complete returns an
//     error and the user decides what to do next.
//   - An abort always calls the RST, which may have work to release at the provider.
func (j *Job) Complete(ctx context.Context, client rst.Provider, abort bool, readContentLock readContentLockFn) error {
	workResults, err := j.workResultsForRST(abort)
	if err != nil {
		return err
	}
	var contentLock rst.ContentLock
	if j.Request.HasSync() {
		contentLock = readContentLock(ctx, j.Request.GetPath())
		if contentLock.Err != nil {
			// A failed read must never pass for a held lock or a missing file.
			contentLock = rst.ContentLock{Err: contentLock.Err}
		}
		if !abort {
			switch {
			case contentLock.Err != nil:
				return fmt.Errorf("unable to determine whether the file is still locked for this job: %w", contentLock.Err)
			case contentLock.Missing:
				return errors.New("the file no longer exists, so the job was not finished (the file or one of its parent directories was removed or renamed)")
			case !contentLock.Held:
				return errors.New("the file is no longer locked for this job, so it was left unchanged (the file was replaced, or the lock was cleared by hand)")
			}
		}
	}
	return client.CompleteWorkRequests(ctx, j.Get(), workResults, abort, contentLock)
}

// readContentLockFn reads the content lock of the file at path. It is rst.ReadContentLock outside
// tests.
type readContentLockFn func(ctx context.Context, path string) rst.ContentLock

// workResultsForRST runs before Complete calls the RST. It returns one result per request of the
// job, each with its parts. A request's ID is the index of its segment. The recorded results never
// change: a result that needs other parts is returned as a copy.
//
// SubmitJob records exactly one result per request, and a node splits a segment into the same parts
// as remote. So a result that is missing, or whose parts do not match its segment, can only follow a
// bug. One such bug exists: when a node answers AlreadyExists, remote keeps the node's copy of the
// request, and that copy may come from other segments of the same job. UpdateWork refuses its
// reports, but a cancel records the parts each node answers with, unchecked.
//
// The rules, per request:
//   - A result whose parts match its segment is returned as it is. checkPartsMatchSegment decides
//     what matches.
//   - A result without parts never ran, because a node lists every part in its first answer. It
//     gets the segment's parts, marked as not started.
//   - A missing result, or one whose parts do not match, is an error for a finish. Finishing from
//     it could finish a wrong object or file.
//   - For an abort, such a result gets the segment's parts with their progress unknown (Started
//     unset). A download abort then writes a stub, because the file may hold data written to
//     another plan. An upload abort uses only the upload ID.
//
// A finish also refuses a result for a request the job does not have. An abort passes it on as it
// is, so its parts still count toward whether work started.
func (j *Job) workResultsForRST(abort bool) ([]*flex.Work, error) {
	segments := j.GetSegments()
	if !abort && len(j.WorkResults) != len(segments) {
		return nil, fmt.Errorf("job %s has %d work results for %d work requests (this is a bug)", j.GetId(), len(j.WorkResults), len(segments))
	}

	workResults := make([]*flex.Work, 0, max(len(segments), len(j.WorkResults)))
	for i, segment := range segments {
		requestID := strconv.Itoa(i)
		recorded := j.WorkResults[requestID].WorkResult
		if recorded == nil {
			if !abort {
				return nil, fmt.Errorf("job %s has no work result for request %s (this is a bug)", j.GetId(), requestID)
			}
			workResults = append(workResults, &flex.Work{
				Path:      j.GetRequest().GetPath(),
				JobId:     j.GetId(),
				RequestId: requestID,
				Status: &flex.Work_Status{
					State:   flex.Work_UNKNOWN,
					Message: "no work result was recorded for this request",
				},
				Parts: newWorkPartsProgressUnknown(segment),
			})
			continue
		}

		mismatch := j.checkPartsMatchSegment(requestID, recorded.GetParts())
		if mismatch == nil {
			workResults = append(workResults, recorded)
			continue
		}

		filled := proto.Clone(recorded).(*flex.Work)
		switch {
		case len(recorded.GetParts()) == 0:
			filled.Parts = rst.NewWorkParts(segment)
		case abort:
			filled.Parts = newWorkPartsProgressUnknown(segment)
		default:
			return nil, fmt.Errorf("job %s does not match its segments (this is a bug): %w", j.GetId(), mismatch)
		}
		workResults = append(workResults, filled)
	}

	if !abort {
		return workResults, nil
	}
	extraIDs := make([]string, 0)
	for requestID := range j.WorkResults {
		if id, err := strconv.Atoi(requestID); err != nil || id < 0 || id >= len(segments) {
			extraIDs = append(extraIDs, requestID)
		}
	}
	slices.Sort(extraIDs)
	for _, requestID := range extraIDs {
		if recorded := j.WorkResults[requestID].WorkResult; recorded != nil {
			workResults = append(workResults, recorded)
		}
	}
	return workResults, nil
}

// checkPartsMatchSegment reports whether the parts a node recorded for one request are the parts of
// that request's segment. Parts that differ mean the node runs a copy of the request built from
// other segments. It returns nil on a match, and an error that says how the parts differ otherwise.
func (j *Job) checkPartsMatchSegment(requestID string, parts []*flex.Work_Part) error {
	segments := j.GetSegments()
	index, err := strconv.Atoi(requestID)
	if err != nil || index < 0 || index >= len(segments) {
		return fmt.Errorf("request %q has no segment among the job's %d", requestID, len(segments))
	}

	expected := rst.NewWorkParts(segments[index])
	if len(parts) != len(expected) {
		return fmt.Errorf("request %s has %d parts but its segment has %d", requestID, len(parts), len(expected))
	}
	if !j.Request.HasSync() {
		// Mock jobs record parts without byte ranges.
		return nil
	}
	for i, part := range parts {
		want := expected[i]
		if part.GetPartNumber() != want.GetPartNumber() || part.GetOffsetStop() != want.GetOffsetStop() {
			return fmt.Errorf("request %s has part %d ending at byte %d but its segment has part %d ending at byte %d",
				requestID, part.GetPartNumber(), part.GetOffsetStop(), want.GetPartNumber(), want.GetOffsetStop())
		}
		// A download moves OffsetStart forward as its resume point. A finished part reports
		// OffsetStop+1 and the planned start is lost, so the start is only checked to lie within
		// the part.
		if part.GetOffsetStart() < want.GetOffsetStart() || part.GetOffsetStart() > want.GetOffsetStop()+1 {
			return fmt.Errorf("request %s has part %d at offset %d, outside its segment's part %d at bytes %d-%d",
				requestID, part.GetPartNumber(), part.GetOffsetStart(), want.GetPartNumber(), want.GetOffsetStart(), want.GetOffsetStop())
		}
	}
	return nil
}

// newWorkPartsProgressUnknown returns the segment's parts with Started unset. The RST reads an unset
// Started as unknown progress, so it treats the work as possibly started.
func newWorkPartsProgressUnknown(segment *flex.WorkRequest_Segment) []*flex.Work_Part {
	parts := rst.NewWorkParts(segment)
	for _, part := range parts {
		part.Started = nil
	}
	return parts
}

func (j *Job) CompleteBuilder(ctx context.Context, client rst.Provider, abort bool, cancelReservation rst.CancelRequestFn) error {
	workResults := make([]*flex.Work, 0, len(j.WorkResults))
	for _, r := range j.WorkResults {
		workResults = append(workResults, r.WorkResult)
	}
	return client.CompleteJobBuilderRequest(ctx, j.Get(), workResults, cancelReservation, abort)
}

// cleanJobPath returns the key remote records a path's jobs under. It is an absolute path in the
// mount with no ".", "..", repeated slashes or trailing slash. Each spelling of one path then finds
// the same path entry. That matters most for the content lock: remote clears it only when no job in
// the path entry needs it, so a spelling that found an empty entry would clear the lock under a
// running job. Every lookup that can release the lock cleans its path with this function.
//
// The cleaning is lexical. It does not cover:
//   - a ".." after a symlinked directory, which the kernel resolves against the link's target;
//   - a path through a symlinked directory, or a hardlink, which names the same file differently.
func cleanJobPath(path string) string {
	return filepath.Clean("/" + path)
}

// New is the standard way to generate a Job from a JobRequest.
func New(jobRequest *beeremote.JobRequest) (*Job, error) {

	// Generate a random UUID for the job ID. SubmitJobRequest replaces it with the caller's job_id
	// when the request carries one. The job builder sets one on every request it makes for a path.
	// A CLI push or pull, and the request that starts a builder job, carry none, so they keep this
	// random ID. A random ID can collide in two ways:
	//   - It names another job on the same path. SubmitJobRequest's conflict scan compares every job
	//     on the path with the new one's ID and refuses the request as a bug.
	//   - It names a job on another path. Nothing checks this. Sync keys work by job ID, so it
	//     would treat the new work as already scheduled.
	// A random version 4 UUID makes either case unlikely enough to ignore.
	jobID := uuid.New()

	// Normalize all paths so they start with a slash. This means if the user wants to get jobs for
	// all paths (a potentially resource intensive request) they have to consciously specify "/" and
	// BeeRemote clients can use "" as a check for invalid/no input when querying by path. This also
	// clearly establishes all paths are specified as absolute paths (relative to the mount
	// point/root directory). See cleanJobPath for why the path is also cleaned.
	jobRequest.SetPath(cleanJobPath(jobRequest.GetPath()))

	timestamp := timestamppb.Now()
	newJob := &Job{
		Job: beeremote.Job_builder{
			Id:      fmt.Sprint(jobID),
			Request: jobRequest,
			Created: timestamp,
			Status: beeremote.Job_Status_builder{
				State:   beeremote.Job_UNASSIGNED,
				Message: "created",
				Updated: timestamp,
			}.Build(),
		}.Build(),
		WorkResults: make(map[string]worker.WorkResult),
	}

	switch jobRequest.WhichType() {
	case beeremote.JobRequest_Builder_case:
		return newJob, nil
	case beeremote.JobRequest_Sync_case:
		return newJob, nil
	case beeremote.JobRequest_Mock_case:
		return newJob, nil
	}
	return nil, fmt.Errorf("bad job request")
}

// GobEncode encodes the job into a byte slice for gob serialization. The method serializes the
// JobResponse using the protobuf marshaller and the Segments slice field using gob and individual
// segments using the protobuf unmarshaller. It prefixes the serialized Job field with its length to
// handle variable-length slices during deserialization. It is primarily used when storing jobs in
// the database.
func (j *Job) GobEncode() ([]byte, error) {

	// We use the proto.Marshal function because gob doesn't work properly with
	// the oneof type field in the Job.JobRequest message.
	jobData, err := proto.Marshal(j.Job)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)

	// We use Gob to encode the slice of segments. The segment.GobEncode method will be called for
	// each element to properly encode it using the protobuf marshaller.
	if err := enc.Encode(j.Segments); err != nil {
		return nil, err
	}

	// WorkResults contain proto defined WorkResponses, but these don't use a oneof type so they can
	// be encoded with Gob directly.
	if err := enc.Encode(j.WorkResults); err != nil {
		return nil, err
	}

	// Gob omits zero values even behind a pointer, so it decodes a part's Started=false as unset,
	// and an unset Started means the part started. Record which parts have Started=false so
	// GobDecode can restore them. Older versions stop reading before this value and ignore it.
	notStartedParts := make(map[string][]int)
	for id, wr := range j.WorkResults {
		for i, part := range wr.WorkResult.GetParts() {
			if part.HasStarted() && !part.GetStarted() {
				notStartedParts[id] = append(notStartedParts[id], i)
			}
		}
	}
	if err := enc.Encode(notStartedParts); err != nil {
		return nil, err
	}

	// The cancel record follows. Jobs stored by older versions end before it, and GobDecode leaves
	// their record zero.
	if err := enc.Encode(j.cancel); err != nil {
		return nil, err
	}

	// Prefix the serialized jobData with the length as a uint16.
	// We'll use this when decoding.
	jobFieldLength := make([]byte, 2)
	binary.BigEndian.PutUint16(jobFieldLength, uint16((len(jobData))))
	return slices.Concat(jobFieldLength, jobData, buf.Bytes()), nil
}

// GobDecode decodes a byte slice into a baseJob. It first extracts the length prefix to determine
// the size of the Job field. It then decodes the Job field using the protobuf unmarshaller and
// Segments slice field using gob and individual segments using the protobuf unmarshaller. Remaining
// fields do not require special handling and are just decoded using gob. It is primarily used when
// retrieving Jobs from the database.
func (j *Job) GobDecode(data []byte) error {

	jobFieldLength := binary.BigEndian.Uint16(data[:2])
	jobData := data[2 : 2+jobFieldLength]
	remainingData := data[2+jobFieldLength:]

	if j.Job == nil {
		j.Job = &beeremote.Job{}
	}

	if j.Segments == nil {
		j.Segments = make([]*Segment, 0)
	}

	if j.WorkResults == nil {
		j.WorkResults = make(map[string]worker.WorkResult)
	}

	if err := proto.Unmarshal(jobData, j.Job); err != nil {
		return err
	}

	dec := gob.NewDecoder(bytes.NewReader(remainingData))
	if err := dec.Decode(&j.Segments); err != nil {
		return nil
	}
	if err := dec.Decode(&j.WorkResults); err != nil {
		return err
	}

	// Jobs stored by older versions have no not-started parts recorded. Development builds stored a
	// bool here instead. Both decode with plain gob's Started values.
	var notStartedParts map[string][]int
	if err := dec.Decode(&notStartedParts); err != nil {
		return nil
	}
	for id, indexes := range notStartedParts {
		parts := j.WorkResults[id].WorkResult.GetParts()
		for _, i := range indexes {
			if i < 0 || i >= len(parts) {
				return fmt.Errorf("work result %s lists part index %d as not started, but it has %d parts", id, i, len(parts))
			}
			parts[i].SetStarted(false)
		}
	}

	// Jobs stored by older versions have no cancel record, and none of them is CANCELLING.
	if err := dec.Decode(&j.cancel); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("unable to decode the cancel record of job %s: %w", j.GetId(), err)
	}
	return nil
}

// Segment is a wrapper around the protobuf defined Segment type to
// allow encoding/decoding to work properly through encoding/gob.
type Segment struct {
	segment *flex.WorkRequest_Segment
}

func (s *Segment) GobEncode() ([]byte, error) {
	segmentData, err := proto.Marshal(s.segment)
	if err != nil {
		return nil, err
	}

	return segmentData, nil

}

func (s *Segment) GobDecode(data []byte) error {
	if s.segment == nil {
		s.segment = &flex.WorkRequest_Segment{}
	}

	err := proto.Unmarshal(data, s.segment)

	return err
}
