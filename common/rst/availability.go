package rst

import (
	"context"
	"fmt"
	"time"

	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// unavailableSetUpPrefix starts the reason of a target whose provider could not be built, or whose
// configuration fails its checks.
const unavailableSetUpPrefix = "cannot be set up: "

// This file decides whether a remote storage target may take work. A target may not when either
// holds:
//   - Its configuration has the unavailable field set. An admin sets it with set-state. Remote sets
//     it when it stores a change whose verify failed, and adds it to the effective configuration of
//     a target that fails its checks (see CheckStoredTarget). A target inherits its backend's.
//   - The host could not build its provider, so the ClientStore holds an unbuiltProvider for it.
//     A build fails on an invalid configuration, or on the host's environment, such as an
//     AWS_PROFILE that names no profile.
//
// ClientStore.CheckAvailable applies both rules. Remote calls it before it accepts a job, and Sync
// calls it before and between the parts of each work request.

// UnavailableError reports that a remote target may not take work. It unwraps to
// ErrRSTUnavailable, so a caller in the same process can test for it with errors.Is. It carries its
// own gRPC status, FailedPrecondition, so a caller over gRPC gets the reason as the message.
type UnavailableError struct {
	ID     uint32
	Name   string
	Reason string
}

func (e *UnavailableError) Error() string {
	return fmt.Sprintf("%s is unavailable: %s", TargetLabel(e.ID, e.Name), e.Reason)
}

func (e *UnavailableError) Unwrap() error { return ErrRSTUnavailable }

func (e *UnavailableError) GRPCStatus() *status.Status {
	return status.New(codes.FailedPrecondition, e.Error())
}

// TargetLabel names a target in messages: "remote target 3 (archive)", or "remote target 3" when
// it has no name.
func TargetLabel(id uint32, name string) string {
	if name == "" {
		return fmt.Sprintf("remote target %d", id)
	}
	return fmt.Sprintf("remote target %d (%s)", id, name)
}

// SetUpReason returns the reason a target is unavailable when it cannot be set up because of err.
func SetUpReason(err error) string {
	return unavailableSetUpPrefix + err.Error()
}

// MarkUnavailable returns a copy of config with unavailable set to reason, since now. config is not
// modified.
func MarkUnavailable(config *flex.RemoteStorageTarget, reason string) *flex.RemoteStorageTarget {
	marked := NormalizeConfig(config)
	marked.SetUnavailable(&flex.RSTUnavailable{Message: reason, Since: timestamppb.Now()})
	return marked
}

// unbuiltProvider stands in for a provider the ClientStore could not build. It keeps the target in
// the store, so lookups find it and report why it cannot be used, instead of reporting an unknown
// target. Every method that would reach the store returns the build error. The gates that call
// ClientStore.CheckAvailable refuse work before any of these methods runs, so they matter only to a
// caller that skips the gates, such as a cancel that undoes a job.
type unbuiltProvider struct {
	config *flex.RemoteStorageTarget
	err    error
}

var _ Provider = &unbuiltProvider{}

func (p *unbuiltProvider) failure() error {
	return &UnavailableError{ID: p.config.GetId(), Name: p.config.GetName(), Reason: SetUpReason(p.err)}
}

// GetJobRequest returns a request that fails its precondition with the build error. Remote records
// such a request as a job with the error, rather than running it.
func (p *unbuiltProvider) GetJobRequest(cfg *flex.JobRequestCfg) *beeremote.JobRequest {
	return BuildJobRequestWithFailedPrecondition(nil, cfg, p.failure().Error())
}

func (p *unbuiltProvider) GenerateWorkRequests(ctx context.Context, lastSyncedJob *beeremote.Job, job *beeremote.Job, availableWorkers int) ([]*flex.WorkRequest, error) {
	return nil, p.failure()
}

func (p *unbuiltProvider) ExecuteWorkRequestPart(shutdownCtx context.Context, workCtx context.Context, request *flex.WorkRequest, part *flex.Work_Part) *SchedulingResult {
	return &SchedulingResult{Err: p.failure()}
}

func (p *unbuiltProvider) CompleteWorkRequests(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool) error {
	return p.failure()
}

func (p *unbuiltProvider) ExecuteJobBuilderRequest(shutdownCtx context.Context, workCtx context.Context, log *zap.Logger, workRequest *flex.WorkRequest, remote RemoteJobCalls, workerSaturation []func() float64) *SchedulingResult {
	return &SchedulingResult{Err: p.failure()}
}

func (p *unbuiltProvider) CompleteJobBuilderRequest(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, cancelRequest CancelRequestFn, abort bool) error {
	return p.failure()
}

func (p *unbuiltProvider) GetConfig() *flex.RemoteStorageTarget {
	return NormalizeConfig(p.config)
}

func (p *unbuiltProvider) GetWalk(ctx context.Context, path string, chanSize int, resumeToken string) (<-chan *filesystem.StreamPathResult, func(), error) {
	return nil, func() {}, p.failure()
}

// SanitizeRemotePath returns remotePath unchanged. It contacts nothing, and the request it is used
// for fails later with the build error.
func (p *unbuiltProvider) SanitizeRemotePath(remotePath string) string {
	return remotePath
}

func (p *unbuiltProvider) GetRemotePathInfo(ctx context.Context, cfg *flex.JobRequestCfg) (int64, time.Time, bool, bool, error) {
	return 0, time.Time{}, false, false, p.failure()
}

func (p *unbuiltProvider) GenerateExternalId(ctx context.Context, cfg *flex.JobRequestCfg) (string, error) {
	return "", p.failure()
}

func (p *unbuiltProvider) IsWorkRequestReady(shutdownCtx context.Context, workCtx context.Context, request *flex.WorkRequest) (bool, time.Duration, error) {
	return false, 0, p.failure()
}

func (p *unbuiltProvider) IncludeRequestInBulkOperation(ctx context.Context, request *beeremote.JobRequest) (bool, string) {
	return false, ""
}

func (p *unbuiltProvider) OpenBulkOperation(ctx context.Context, stateMountPath string, operation string) (clientBulkOperation, error) {
	return nil, p.failure()
}
