package job

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/rstdb"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// notVerifiedPrefix starts the unavailable message of a change Remote stored although its verify
// failed, because the caller asked it to (allow_unavailable).
const notVerifiedPrefix = "not verified: "

// This file holds the verify of target and backend changes. Verify means Remote checks a change,
// then contacts the store, before it stores the change:
//   - A target is verified with rst.VerifyTarget: rst.CheckStoredTarget, then the type's
//     VerifyBackend, then, for a modify, the bucket.
//   - A backend is verified with rst.VerifyBackend: rst.ValidateBackend, then the type's
//     VerifyBackend. A backend modify also checks every target whose effective configuration it
//     changes, with rst.CheckStoredTarget.
//
// needsVerify decides which changes are verified. unverified decides what a change does when its
// verify failed. No client can skip the verify. The caller can only ask Remote to store a change
// whose verify failed, marked unavailable (allow_unavailable).
//
// A verify fails in one of two ways, and a refusal names each with its own gRPC code:
//   - The check failed (checkFailure). The change itself is wrong, such as a missing setting, so it
//     is InvalidArgument, as it would be on any host at any time.
//   - The store could not be reached, or refused the credentials or the bucket. The change may be
//     right and the store down, so it is FailedPrecondition.
//
// Verify contacts the store, for up to DefaultVerifyTimeout.

// needsVerify reports whether a change from before to after must be verified before Remote stores
// it. before is the stored definition. The rules:
//   - A change of anything but unavailable is verified.
//   - A change of unavailable alone is verified when it clears unavailable, because the admin then
//     says the target can take work again.
//   - A change that only sets unavailable, or changes its message, is not verified. Taking a target
//     out of service must work while its store is down, and while it fails its checks.
func needsVerify(before, after *flex.RemoteStorageTarget) bool {
	withoutStateBefore := rst.NormalizeConfig(before)
	withoutStateBefore.ClearUnavailable()
	withoutStateAfter := rst.NormalizeConfig(after)
	withoutStateAfter.ClearUnavailable()
	if !proto.Equal(withoutStateBefore, withoutStateAfter) {
		return true
	}
	return !after.HasUnavailable()
}

// checkFailure is a verify error from the check, before any contact with the store.
type checkFailure struct{ err error }

func (e *checkFailure) Error() string { return e.err.Error() }
func (e *checkFailure) Unwrap() error { return e.err }

// verifyCode returns the gRPC code that refuses a change whose verify failed with err (see the top
// of this file).
func verifyCode(err error) codes.Code {
	var check *checkFailure
	if errors.As(err, &check) {
		return codes.InvalidArgument
	}
	return codes.FailedPrecondition
}

// unverified decides what a change does when its verify failed. Its inputs:
//   - config: the definition the change would store.
//   - label: names the target or backend in the error, such as "remote target 3 (archive)".
//   - verifyErr: the verify's error. It must not be nil.
//   - allowUnavailable: the caller asked Remote to store the change anyway.
//
// The rules:
//   - Without allowUnavailable, the change is refused with the code verifyCode picks, and nothing
//     is stored. Only a refusal because the store could not be reached suggests allowUnavailable.
//     A failed check means the change itself is wrong, so the caller should fix it instead.
//   - With it, the change is stored with unavailable set to the error. A config that already has
//     unavailable keeps it, so an admin's maintenance note is never overwritten.
//
// It returns the definition to store.
func unverified(config *flex.RemoteStorageTarget, label string, verifyErr error, allowUnavailable bool) (*flex.RemoteStorageTarget, error) {
	if verifyErr == nil {
		return nil, status.Errorf(codes.Internal, "%s: a verify that passed was handled as failed (this is likely a bug)", label)
	}
	if !allowUnavailable {
		code := verifyCode(verifyErr)
		hint := ""
		if code == codes.FailedPrecondition {
			hint = " (hint: fix the store or the setting that reaches it, or use --allow-unavailable to store the change marked unavailable)"
		}
		return nil, status.Errorf(code, "%s was not stored, because Remote could not verify it: %s%s", label, verifyErr, hint)
	}
	if config.HasUnavailable() {
		return config, nil
	}
	return rst.MarkUnavailable(config, notVerifiedPrefix+verifyErr.Error()), nil
}

// verifyTarget verifies a target change from this Remote, as rst.VerifyTarget does: the check
// (rst.CheckStoredTarget), then the store (rst.ContactTarget) within DefaultVerifyTimeout. A failed
// check is returned as a checkFailure, and the store is not contacted. backend is nil for a target
// without one.
func (m *Manager) verifyTarget(ctx context.Context, definition, backend, effective *flex.RemoteStorageTarget, bucketExists bool) (string, error) {
	if err := m.workerManager.CheckRST(ctx, definition, backend, effective); err != nil {
		return "", &checkFailure{err: err}
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultVerifyTimeout)
	defer cancel()
	contact := rst.ContactTarget
	if m.contactTarget != nil {
		contact = m.contactTarget
	}
	return contact(ctx, effective, bucketExists)
}

// verifyBackend verifies a backend from this Remote, as rst.VerifyBackend does, and returns a
// failed check (rst.ValidateBackend) as a checkFailure.
func (m *Manager) verifyBackend(ctx context.Context, backend *flex.RemoteStorageTarget) (string, error) {
	if err := rst.ValidateBackend(backend); err != nil {
		return "", &checkFailure{err: err}
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultVerifyTimeout)
	defer cancel()
	contact := rst.ContactBackend
	if m.contactBackend != nil {
		contact = m.contactBackend
	}
	return contact(ctx, backend)
}

// checkTargets runs rst.CheckStoredTarget on each target in ids, as set holds them, and returns one
// error that names each target that fails, or nil. A backend modify calls it for the targets whose
// effective configuration it changes.
func (m *Manager) checkTargets(ctx context.Context, set *rstdb.Set, ids []uint32) error {
	failed := []string{}
	for _, id := range ids {
		definition := set.Live[id]
		effective, err := set.Effective(id)
		if err == nil {
			err = m.workerManager.CheckRST(ctx, definition, set.Backends[definition.GetBackend()], effective)
		}
		if err != nil {
			failed = append(failed, fmt.Sprintf("%s: %s", rst.TargetLabel(id, definition.GetName()), err))
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return &checkFailure{err: fmt.Errorf("the change would leave targets that cannot be set up: %s", strings.Join(failed, "; "))}
}

// workingCopy returns a copy of set that a change can modify before it is stored. Each live target
// and backend is cloned, because a backend rename changes the targets in place (relinkTargets).
func workingCopy(set *rstdb.Set) *rstdb.Set {
	working := &rstdb.Set{
		Live:     make(map[uint32]*flex.RemoteStorageTarget, len(set.Live)),
		Backends: make(map[string]*flex.RemoteStorageTarget, len(set.Backends)),
		Deleted:  maps.Clone(set.Deleted),
	}
	for id, config := range set.Live {
		working.Live[id] = proto.Clone(config).(*flex.RemoteStorageTarget)
	}
	for name, backend := range set.Backends {
		working.Backends[name] = proto.Clone(backend).(*flex.RemoteStorageTarget)
	}
	return working
}

// appliedEffective returns the effective configuration Remote applied for the live target id, with
// any reason it computed for the target being unavailable (see rstdb.Set.CheckedLive). It returns
// fallback when Remote holds no configuration for id, such as when the apply failed.
func (m *Manager) appliedEffective(id uint32, fallback *flex.RemoteStorageTarget) *flex.RemoteStorageTarget {
	live := m.workerManager.LiveRSTs()
	i := slices.IndexFunc(live, func(config *flex.RemoteStorageTarget) bool { return config.GetId() == id })
	if i < 0 {
		return fallback
	}
	return proto.Clone(live[i]).(*flex.RemoteStorageTarget)
}
