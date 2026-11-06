package job

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func marked(config *flex.RemoteStorageTarget, message string) *flex.RemoteStorageTarget {
	config = proto.Clone(config).(*flex.RemoteStorageTarget)
	config.SetUnavailable(&flex.RSTUnavailable{Message: message})
	return config
}

func TestNeedsVerify(t *testing.T) {
	base := s3Target(1, "one", "b1")
	renamed := proto.Clone(base).(*flex.RemoteStorageTarget)
	renamed.SetName("renamed")
	for name, tc := range map[string]struct {
		before, after *flex.RemoteStorageTarget
		want          bool
	}{
		"a change of a setting":                    {base, renamed, true},
		"a change of a setting on a marked target": {marked(base, "m"), marked(renamed, "m"), true},
		"marking unavailable":                      {base, marked(base, "m"), false},
		"changing the message only":                {marked(base, "m"), marked(base, "other"), false},
		"marking available":                        {marked(base, "m"), base, true},
		"no change at all":                         {base, base, true},
	} {
		assert.Equal(t, tc.want, needsVerify(tc.before, tc.after), name)
	}
}

func TestUnverified(t *testing.T) {
	config := s3Target(1, "one", "b1")
	contactErr := errors.New("endpoint is unreachable")

	_, err := unverified(config, "remote target 1", contactErr, false)
	requireCode(t, err, codes.FailedPrecondition)
	assert.ErrorContains(t, err, "endpoint is unreachable")
	assert.ErrorContains(t, err, "--allow-unavailable", "a store that may be down can be stored marked")

	_, err = unverified(config, "remote target 1", &checkFailure{err: errors.New("it must set region")}, false)
	requireCode(t, err, codes.InvalidArgument)
	assert.NotContains(t, err.Error(), "--allow-unavailable", "a wrong change is fixed, not stored marked")

	stored, err := unverified(config, "remote target 1", contactErr, true)
	require.NoError(t, err)
	assert.Equal(t, notVerifiedPrefix+"endpoint is unreachable", stored.GetUnavailable().GetMessage())
	assert.True(t, stored.GetUnavailable().HasSince())
	assert.False(t, config.HasUnavailable(), "the caller's config is not changed")

	stored, err = unverified(marked(config, "maintenance"), "remote target 1", contactErr, true)
	require.NoError(t, err)
	assert.Equal(t, "maintenance", stored.GetUnavailable().GetMessage(), "an admin's note is never overwritten")

	_, err = unverified(config, "remote target 1", nil, true)
	requireCode(t, err, codes.Internal)
}

// newVerifyTestManager returns a manager with one s3 target, 1, and a contact that fails while
// *down is set. contacts counts every contact.
func newVerifyTestManager(t *testing.T) (m *Manager, down *bool, contacts *int) {
	t.Helper()
	m = newRSTConfigTestManager(t)
	_, err := m.CreateRST(context.Background(), s3Target(1, "one", "b1"), CreateRSTOptions{})
	require.NoError(t, err)
	down, contacts = new(bool), new(int)
	m.contactTarget = func(context.Context, *flex.RemoteStorageTarget, bool) (string, error) {
		*contacts++
		if *down {
			return "", errors.New("endpoint is unreachable")
		}
		return "", nil
	}
	return m, down, contacts
}

func storedTarget(t *testing.T, m *Manager, id uint32) *flex.RemoteStorageTarget {
	t.Helper()
	definitions, _ := definitionsByID(t, m)
	require.Contains(t, definitions, id)
	return definitions[id]
}

func TestUpdateRSTVerify(t *testing.T) {
	ctx := context.Background()

	t.Run("a failed contact refuses the change, and stores nothing", func(t *testing.T) {
		m, down, _ := newVerifyTestManager(t)
		*down = true
		read := storedTarget(t, m, 1)
		renamed := proto.Clone(read).(*flex.RemoteStorageTarget)
		renamed.SetName("renamed")
		_, err := m.UpdateRST(ctx, renamed, read, false, false)
		requireCode(t, err, codes.FailedPrecondition)
		assert.ErrorContains(t, err, "endpoint is unreachable")
		assert.Equal(t, "one", storedTarget(t, m, 1).GetName())
	})

	t.Run("a failed check refuses the change as the caller's mistake", func(t *testing.T) {
		m, _, contacts := newVerifyTestManager(t)
		read := storedTarget(t, m, 1)
		noRegion := proto.Clone(read).(*flex.RemoteStorageTarget)
		noRegion.GetS3().SetRegion("")
		_, err := m.UpdateRST(ctx, noRegion, read, false, false)
		requireCode(t, err, codes.InvalidArgument)
		assert.Zero(t, *contacts, "a target that fails its check is not sent to the store")
	})

	t.Run("allow-unavailable stores the change marked, and the target takes no work", func(t *testing.T) {
		m, down, _ := newVerifyTestManager(t)
		*down = true
		read := storedTarget(t, m, 1)
		renamed := proto.Clone(read).(*flex.RemoteStorageTarget)
		renamed.SetName("renamed")
		resp, err := m.UpdateRST(ctx, renamed, read, false, true)
		require.NoError(t, err)
		assert.Equal(t, "endpoint is unreachable", resp.GetVerifyError())
		stored := storedTarget(t, m, 1)
		assert.Equal(t, "renamed", stored.GetName())
		assert.Equal(t, notVerifiedPrefix+"endpoint is unreachable", stored.GetUnavailable().GetMessage())
		assert.True(t, resp.GetEffective().HasUnavailable())
		assert.ErrorIs(t, m.workerManager.CheckRSTAvailable(1), rst.ErrRSTUnavailable)
	})

	t.Run("marking unavailable never contacts the store, and clearing does", func(t *testing.T) {
		m, down, contacts := newVerifyTestManager(t)
		*down = true
		read := storedTarget(t, m, 1)
		_, err := m.UpdateRST(ctx, marked(read, "maintenance"), read, false, false)
		require.NoError(t, err, "marking a target down works while its store is down")
		assert.Zero(t, *contacts)

		read = storedTarget(t, m, 1)
		cleared := proto.Clone(read).(*flex.RemoteStorageTarget)
		cleared.ClearUnavailable()
		_, err = m.UpdateRST(ctx, cleared, read, false, false)
		requireCode(t, err, codes.FailedPrecondition)
		assert.Equal(t, 1, *contacts)
		assert.Equal(t, "maintenance", storedTarget(t, m, 1).GetUnavailable().GetMessage(), "the mark stays")

		_, err = m.UpdateRST(ctx, cleared, read, false, true)
		require.NoError(t, err, "allow-unavailable may clear a mark")
		assert.Contains(t, storedTarget(t, m, 1).GetUnavailable().GetMessage(), notVerifiedPrefix,
			"but the failed verify marks it again")

		*down = false
		read = storedTarget(t, m, 1)
		cleared = proto.Clone(read).(*flex.RemoteStorageTarget)
		cleared.ClearUnavailable()
		_, err = m.UpdateRST(ctx, cleared, read, false, false)
		require.NoError(t, err)
		assert.False(t, storedTarget(t, m, 1).HasUnavailable())
		assert.NoError(t, m.workerManager.CheckRSTAvailable(1))
	})

	t.Run("a verify that passes keeps a mark", func(t *testing.T) {
		m, _, contacts := newVerifyTestManager(t)
		read := storedTarget(t, m, 1)
		_, err := m.UpdateRST(ctx, marked(read, "maintenance"), read, false, false)
		require.NoError(t, err)
		read = storedTarget(t, m, 1)
		renamed := proto.Clone(read).(*flex.RemoteStorageTarget)
		renamed.SetName("renamed")
		_, err = m.UpdateRST(ctx, renamed, read, false, false)
		require.NoError(t, err)
		assert.Equal(t, 1, *contacts)
		assert.Equal(t, "maintenance", storedTarget(t, m, 1).GetUnavailable().GetMessage(), "only set-state available clears a mark")
	})
}

func TestCreateRSTVerify(t *testing.T) {
	ctx := context.Background()
	m, down, _ := newVerifyTestManager(t)
	*down = true
	buckets := fakeBucketsOf(t, m)
	buckets.calls = nil

	_, err := m.CreateRST(ctx, s3Target(2, "two", "b2"), CreateRSTOptions{AllowUnavailable: true})
	requireCode(t, err, codes.FailedPrecondition)
	assert.ErrorContains(t, err, "its bucket cannot be created or checked")
	assert.Empty(t, buckets.calls, "no bucket is created for a target Remote could not verify")
	assert.NotContains(t, liveIDs(m), uint32(2))

	resp, err := m.CreateRST(ctx, mockTarget(3, "three"), CreateRSTOptions{AllowUnavailable: true})
	require.NoError(t, err, "a type without buckets is stored marked")
	assert.Equal(t, "endpoint is unreachable", resp.GetVerifyError())
	assert.Contains(t, resp.GetRst().GetUnavailable().GetMessage(), notVerifiedPrefix)

	_, err = m.CreateRST(ctx, mockTarget(4, "four"), CreateRSTOptions{})
	requireCode(t, err, codes.FailedPrecondition)
}

// TestNewJobsRefusedWhileUnavailable covers the gate in rstForNewWork.
func TestNewJobsRefusedWhileUnavailable(t *testing.T) {
	ctx := context.Background()
	m := newRSTConfigTestManager(t, mockTarget(1, "one"))
	read := storedTarget(t, m, 1)
	_, err := m.UpdateRST(ctx, marked(read, "maintenance"), read, false, false)
	require.NoError(t, err)

	_, err = m.SubmitJobRequest(mockJobRequest(1), "")
	requireCode(t, err, codes.FailedPrecondition)
	assert.ErrorIs(t, err, rst.ErrRSTUnavailable, "an automatic sync recognises it and retries later")
	assert.ErrorContains(t, err, "remote target 1 (one) is unavailable: maintenance")

	builder := &beeremote.JobRequest{
		Path:                "/test/myfile",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Type: &beeremote.JobRequest_Builder{Builder: &flex.BuilderJob{
			Cfg: &flex.JobRequestCfg{Path: "/test/myfile", RemoteStorageTarget: 1},
		}},
	}
	_, err = m.SubmitJobRequest(builder, "")
	assert.ErrorIs(t, err, rst.ErrRSTUnavailable, "a walk for one unavailable target is refused up front")

	read = storedTarget(t, m, 1)
	cleared := proto.Clone(read).(*flex.RemoteStorageTarget)
	cleared.ClearUnavailable()
	_, err = m.UpdateRST(ctx, cleared, read, false, false)
	require.NoError(t, err)
	_, err = m.SubmitJobRequest(mockJobRequest(1), "")
	require.NoError(t, err)
}

func TestFailedWorkReason(t *testing.T) {
	result := func(state flex.Work_State, message string) worker.WorkResult {
		return worker.WorkResult{WorkResult: &flex.Work{Status: &flex.Work_Status{State: state, Message: message}}}
	}
	job := &Job{WorkResults: map[string]worker.WorkResult{
		"c": result(flex.Work_FAILED, "third"),
		"a": result(flex.Work_COMPLETED, "done"),
		"b": result(flex.Work_FAILED, "remote target 1 is unavailable: maintenance"),
	}}
	assert.Equal(t, "remote target 1 is unavailable: maintenance", failedWorkReason(job), "the first failed request, in request ID order")
	assert.Empty(t, failedWorkReason(&Job{WorkResults: map[string]worker.WorkResult{"a": result(flex.Work_COMPLETED, "done")}}))
}

// An unavailable target clears when an admin marks it available, so the deferred upload is retried
// rather than dropped, as for an active job.
func TestPendingSyncTracker_UnavailableTargetRetries(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	cooldown := 10 * time.Second
	stub := newStubSubmit()
	stub.queueResponse(1, fmt.Errorf("rejecting job because %w", &rst.UnavailableError{ID: 1, Reason: "maintenance"}))
	tr := newTestTracker(t, clock, stub)

	tr.Mark("/foo", cooldown, []uint32{1})
	clock.Advance(cooldown + time.Second)
	tr.drainReady(context.Background())

	tr.mu.Lock()
	ps, present := tr.entries["/foo"]
	tr.mu.Unlock()
	require.True(t, present, "the upload must not be dropped while the target is unavailable")
	assert.Equal(t, clock.Now().Add(cooldown), ps.readyAt)
}
