package workermgr

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/internal/connauth"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/protobuf/go/flex"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// workCounterKey identifies a work counter dimension (state + RST ID).
type workCounterKey struct {
	state string
	rstID int
}

// newWorkTestManager creates a Manager wired with a real OTel ManualReader.
// Workers are started. Call cleanup() to stop everything.
func newWorkTestManager(t *testing.T, workerConfigs []worker.Config) (*Manager, *sdkmetric.ManualReader, func()) {
	t.Helper()

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)

	rstConfigs := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}

	mgr, err := NewManager(
		context.Background(), log, Config{}, workerConfigs, connauth.State{}, rstConfigs,
		&flex.BeeRemoteNode{}, filesystem.NewMockFS(), map[string]*flex.Feature{}, rst.DefaultStateRoot,
	)
	require.NoError(t, err)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	meter := mp.Meter("workermgr")

	workActive, err := meter.Int64Counter("remote.work.active")
	require.NoError(t, err)
	workTerminal, err := meter.Int64Counter("remote.work.terminal")
	require.NoError(t, err)

	mgr.WorkActive = workActive
	mgr.WorkTerminal = workTerminal

	require.NoError(t, mgr.Start())

	cleanup := func() {
		mgr.Stop()
		require.NoError(t, mp.Shutdown(context.Background()))
	}
	return mgr, reader, cleanup
}

// workActiveValues returns a map of (state, rstID) → cumulative value for beeremote.work.active.
func workActiveValues(t *testing.T, reader *sdkmetric.ManualReader) map[workCounterKey]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	result := make(map[workCounterKey]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "remote.work.active" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "remote.work.active must be Sum[int64] (Counter)")
			for _, dp := range data.DataPoints {
				s, _ := dp.Attributes.Value(attrState)
				r, _ := dp.Attributes.Value(attrRSTID)
				result[workCounterKey{s.AsString(), int(r.AsInt64())}] = dp.Value
			}
		}
	}
	return result
}

// workTerminalValues returns a map of (state, rstID) → cumulative value for beeremote.work.terminal.
func workTerminalValues(t *testing.T, reader *sdkmetric.ManualReader) map[workCounterKey]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	result := make(map[workCounterKey]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "remote.work.terminal" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "remote.work.terminal must be Sum[int64] (Counter)")
			for _, dp := range data.DataPoints {
				s, _ := dp.Attributes.Value(attrState)
				r, _ := dp.Attributes.Value(attrRSTID)
				result[workCounterKey{s.AsString(), int(r.AsInt64())}] = dp.Value
			}
		}
	}
	return result
}

// mockWR builds a flex.WorkRequest for the given job/request IDs with Mock type and rst.id=1.
func mockWR(jobID, requestID string) *flex.WorkRequest {
	return flex.WorkRequest_builder{
		JobId: jobID, RequestId: requestID, Path: "/test/file",
		RemoteStorageTarget: 1,
		Mock:                flex.MockJob_builder{}.Build(),
	}.Build()
}

// unknownTypeWR builds a flex.WorkRequest with no type set, so it maps to worker.Unknown.
func unknownTypeWR(jobID, requestID string) *flex.WorkRequest {
	return flex.WorkRequest_builder{
		JobId: jobID, RequestId: requestID, Path: "/test/file",
		RemoteStorageTarget: 1,
		// No type field → WhichType() default → worker.Unknown → no pool → FAILED
	}.Build()
}

// schedulingWorkerConfig returns a mock worker config that schedules all submitted work.
func schedulingWorkerConfig() worker.Config {
	return worker.Config{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork", Args: []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}
}

// schedulingAndCancellingWorkerConfig returns a mock worker config that schedules submitted work
// and returns CANCELLED when asked to update it.
func schedulingAndCancellingWorkerConfig() worker.Config {
	return worker.Config{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork", Args: []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
				},
				{
					MethodName: "UpdateWork", Args: []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_CANCELLED}.Build(), nil},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}
}

// TestWorkCounterNoPool verifies that a WR with no matching pool is counted as a
// failed terminal immediately in SubmitJob. The cascade must not double-count it.
func TestWorkCounterNoPool(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	mgr, reader, cleanup := newWorkTestManager(t, workerConfigs)
	defer cleanup()

	js := JobSubmission{
		JobID:        "job-1",
		WorkRequests: []*flex.WorkRequest{unknownTypeWR("job-1", "req-0")},
	}
	_, _, err := mgr.SubmitJob(js)
	require.Error(t, err)

	active := workActiveValues(t, reader)
	terminal := workTerminalValues(t, reader)

	assert.Empty(t, active, "FAILED WR starts terminal; never enters WorkActive")
	assert.Equal(t, int64(1), terminal[workCounterKey{"failed", 1}])
	assert.NotContains(t, terminal, workCounterKey{"unknown", 1}, "cascade must not double-count already-terminal FAILED WR")
}

// TestWorkCounterSubmitWorkError verifies that a SubmitWork communication failure
// records the WR as active "created" during assignment, then terminal "cancelled" after
// the cascade: assignment errored so AssignedNode is empty, and a WR that never reached a
// node cannot be running anywhere, so cancelling it is definitive.
//
// NOTE: this test takes ~4s. assignToLeastBusyWorker retries 4×1s when all workers error.
func TestWorkCounterSubmitWorkError(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork", Args: []any{mock.Anything},
					ReturnArgs: []any{nil, fmt.Errorf("simulated submit failure")},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	mgr, reader, cleanup := newWorkTestManager(t, workerConfigs)
	defer cleanup()

	js := JobSubmission{
		JobID:        "job-1",
		WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")},
	}
	workResults, _, err := mgr.SubmitJob(js)
	require.Error(t, err)

	// Verify the WR entered the SubmitWork-failure path: state=CREATED at assignment (pool
	// found, node ONLINE, SubmitWork returned error), then cascade sets it to CANCELLED because
	// AssignedNode="" proves the request never reached a node. Both the SubmitWork-failure path
	// and the ErrNoWorkersConnected path produce identical metric outcomes (CREATED→CANCELLED),
	// so the message from the assignment attempt is what distinguishes them.
	require.Len(t, workResults, 1)
	wr := workResults["req-0"]
	assert.Equal(t, flex.Work_CANCELLED, wr.Status().GetState())
	assert.Contains(t, wr.Status().GetMessage(), "error communicating to node")
	assert.Contains(t, wr.Status().GetMessage(), "cancelling because the request is not assigned to a node")

	active := workActiveValues(t, reader)
	terminal := workTerminalValues(t, reader)

	// WorkActive{created} was +1 in SubmitJob. No decrement on transition to terminal.
	assert.Equal(t, int64(1), active[workCounterKey{"created", 1}])
	assert.Equal(t, int64(1), terminal[workCounterKey{"cancelled", 1}])
	assert.NotContains(t, terminal, workCounterKey{"unknown", 1}, "a WR that never reached a node is cancelled, not unknown")
}

// TestWorkCounterAllScheduled verifies that successfully scheduled WRs are counted
// in WorkActive with state "scheduled" and WorkTerminal stays empty.
func TestWorkCounterAllScheduled(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wrCount int
	}{
		{"one_wr", 1},
		{"three_wrs", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, reader, cleanup := newWorkTestManager(t, []worker.Config{schedulingWorkerConfig()})
			defer cleanup()

			wrs := make([]*flex.WorkRequest, tc.wrCount)
			for i := range wrs {
				wrs[i] = mockWR("job-1", fmt.Sprintf("req-%d", i))
			}
			_, _, err := mgr.SubmitJob(JobSubmission{JobID: "job-1", WorkRequests: wrs})
			require.NoError(t, err)

			active := workActiveValues(t, reader)
			terminal := workTerminalValues(t, reader)

			assert.Equal(t, int64(tc.wrCount), active[workCounterKey{"scheduled", 1}])
			assert.Empty(t, terminal)
		})
	}
}

// TestWorkCounterPartialSchedulingWithUnknownType verifies partial scheduling:
// Mock-type WRs schedule successfully and are then cancelled by the cascade;
// unknown-type WRs fail immediately (no pool) and are not double-counted in the cascade.
func TestWorkCounterPartialSchedulingWithUnknownType(t *testing.T) {
	for _, tc := range []struct {
		name           string
		mockWRCount    int
		unknownWRCount int
		wantCancelled  int64
		wantFailed     int64
	}{
		// A5: 2 scheduled + 1 no-pool
		{"two_scheduled_one_no_pool", 2, 1, 2, 1},
		// A6: 1 scheduled + 1 no-pool
		{"one_scheduled_one_no_pool", 1, 1, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, reader, cleanup := newWorkTestManager(t, []worker.Config{schedulingAndCancellingWorkerConfig()})
			defer cleanup()

			var wrs []*flex.WorkRequest
			for i := range tc.mockWRCount {
				wrs = append(wrs, mockWR("job-1", fmt.Sprintf("req-mock-%d", i)))
			}
			for i := range tc.unknownWRCount {
				wrs = append(wrs, unknownTypeWR("job-1", fmt.Sprintf("req-unknown-%d", i)))
			}

			_, _, err := mgr.SubmitJob(JobSubmission{JobID: "job-1", WorkRequests: wrs})
			require.Error(t, err)

			active := workActiveValues(t, reader)
			terminal := workTerminalValues(t, reader)

			// WorkActive{scheduled} counts entries into scheduled state; no decrement on cancel.
			assert.Equal(t, int64(tc.mockWRCount), active[workCounterKey{"scheduled", 1}], "WorkActive{scheduled} == mockWRCount (monotonic)")
			assert.Equal(t, tc.wantCancelled, terminal[workCounterKey{"cancelled", 1}], "scheduled WRs cancelled by cascade")
			assert.Equal(t, tc.wantFailed, terminal[workCounterKey{"failed", 1}], "no-pool WRs counted as failed at submit time")
		})
	}
}

// TestWorkCounterUpdateJobUnassigned verifies that UpdateJob cancels an unassigned CREATED WR
// and records the correct metric transition (WorkActive -1, WorkTerminal{cancelled} +1).
func TestWorkCounterUpdateJobUnassigned(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	mgr, reader, cleanup := newWorkTestManager(t, workerConfigs)
	defer cleanup()

	// Pre-seed WorkActive to simulate the WR was previously recorded as active via SubmitJob.
	// Direct seeding is necessary here: the AssignedPool="" && AssignedNode="" guard in UpdateJob
	// is unreachable via SubmitJob because SubmitJob always sets AssignedPool to the resolved
	// node type. This is a unit test of that specific guard, not a full lifecycle test.
	mgr.WorkActive.Add(context.Background(), 1, metric.WithAttributes(
		attrState.String("created"), attrRSTID.Int(1),
	))

	workResults := map[string]worker.WorkResult{
		"req-0": {
			AssignedPool: "",
			AssignedNode: "",
			WorkResult: flex.Work_builder{
				RequestId: "req-0", JobId: "job-1",
				Status: flex.Work_Status_builder{State: flex.Work_CREATED}.Build(),
			}.Build(),
		},
	}
	mgr.UpdateJob(JobUpdate{
		JobID: "job-1", WorkResults: workResults,
		NewState: flex.UpdateWorkRequest_CANCELLED, RSTID: 1,
	})

	active := workActiveValues(t, reader)
	terminal := workTerminalValues(t, reader)

	// WorkActive{created} pre-seeded at 1; no decrement on transition to terminal. Stays at 1.
	assert.Equal(t, int64(1), active[workCounterKey{"created", 1}])
	assert.Equal(t, int64(1), terminal[workCounterKey{"cancelled", 1}])
}

// TestWorkCounterUpdateJobPoolNotFound verifies that UpdateJob records a terminal "unknown"
// when the WR's AssignedPool is not in the manager's nodePools.
func TestWorkCounterUpdateJobPoolNotFound(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	mgr, reader, cleanup := newWorkTestManager(t, workerConfigs)
	defer cleanup()

	// Pre-seed WorkActive to simulate the WR was previously recorded as active via SubmitJob.
	// Direct seeding is necessary here: to construct a pool-not-found scenario we need a WR
	// with AssignedPool=BeeSync, but the manager only has a Mock pool. This cannot be reached
	// through SubmitJob (which only creates WRs with the pool type it resolved). Unit test only.
	mgr.WorkActive.Add(context.Background(), 1, metric.WithAttributes(
		attrState.String("scheduled"), attrRSTID.Int(1),
	))

	// Manager has only a Mock pool; WR claims BeeSync pool (absent).
	workResults := map[string]worker.WorkResult{
		"req-0": {
			AssignedPool: worker.BeeSync,
			AssignedNode: "0",
			WorkResult: flex.Work_builder{
				RequestId: "req-0", JobId: "job-1",
				Status: flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(),
			}.Build(),
		},
	}
	mgr.UpdateJob(JobUpdate{
		JobID: "job-1", WorkResults: workResults,
		NewState: flex.UpdateWorkRequest_CANCELLED, RSTID: 1,
	})

	active := workActiveValues(t, reader)
	terminal := workTerminalValues(t, reader)

	// WorkActive{scheduled} pre-seeded at 1; no decrement on transition to terminal. Stays at 1.
	assert.Equal(t, int64(1), active[workCounterKey{"scheduled", 1}])
	assert.Equal(t, int64(1), terminal[workCounterKey{"unknown", 1}])
}

// TestWorkCounterUpdateJobNodeResponse verifies UpdateJob metric recording for
// the three node-communication outcomes: ErrWorkRequestNotFound, generic comms
// error, and successful node acknowledgment.
//
// SubmitJob is called first so the mock node is ONLINE before UpdateJob fires.
func TestWorkCounterUpdateJobNodeResponse(t *testing.T) {
	for _, tc := range []struct {
		name          string
		updateReturn  []any
		wantTermState string
	}{
		// B3: node returns ErrWorkRequestNotFound → CANCELLED
		{"work_not_found", []any{nil, worker.ErrWorkRequestNotFound}, "cancelled"},
		// B4: node returns generic error → UNKNOWN
		{"comms_error", []any{nil, fmt.Errorf("simulated comms error")}, "unknown"},
		// B5: node acks CANCELLED
		{"node_acks_cancelled", []any{flex.Work_Status_builder{State: flex.Work_CANCELLED}.Build(), nil}, "cancelled"},
		// The work request finished on the node before the cancel reached it.
		{"node_answers_completed", []any{&flex.Work_Status{State: flex.Work_COMPLETED}, nil}, "completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workerConfigs := []worker.Config{{
				ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
				MockConfig: worker.MockConfig{
					Expectations: []worker.MockExpectation{
						{MethodName: "connect", ReturnArgs: []any{false, nil}},
						{
							MethodName: "SubmitWork", Args: []any{mock.Anything},
							ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
						},
						{
							MethodName: "UpdateWork", Args: []any{mock.Anything},
							ReturnArgs: tc.updateReturn,
						},
						{MethodName: "disconnect", ReturnArgs: []any{nil}},
					},
				},
			}}
			mgr, reader, cleanup := newWorkTestManager(t, workerConfigs)
			defer cleanup()

			// SubmitJob first: ensures node is ONLINE and returns WorkResults with AssignedNode set.
			js := JobSubmission{
				JobID:        "job-1",
				WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")},
			}
			workResults, _, err := mgr.SubmitJob(js)
			require.NoError(t, err)

			mgr.UpdateJob(JobUpdate{
				JobID: "job-1", WorkResults: workResults,
				NewState: flex.UpdateWorkRequest_CANCELLED, RSTID: 1,
			})

			active := workActiveValues(t, reader)
			terminal := workTerminalValues(t, reader)

			// After SubmitJob: WorkActive{scheduled}=+1. No decrement on UpdateJob transition.
			assert.Equal(t, int64(1), active[workCounterKey{"scheduled", 1}])
			assert.Equal(t, int64(1), terminal[workCounterKey{tc.wantTermState, 1}])
		})
	}
}

func minimalWorkerConfig() worker.Config {
	return worker.Config{
		ID: "0", Name: "test-node-0", Type: worker.Mock, MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}
}

// TestRecordWorkTransitionNonTerminalToNonTerminal verifies that non-terminal → non-terminal
// transitions increment WorkActive for the new state and leave the old state unchanged.
// Covers states that exist in workStateString but are not exercised via SubmitJob/UpdateJob.
func TestRecordWorkTransitionNonTerminalToNonTerminal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		oldState flex.Work_State
		oldLabel string
		newState flex.Work_State
		newLabel string
	}{
		{"scheduled_to_running", flex.Work_SCHEDULED, "scheduled", flex.Work_RUNNING, "running"},
		{"created_to_error", flex.Work_CREATED, "created", flex.Work_ERROR, "error"},
		{"error_to_rescheduled", flex.Work_ERROR, "error", flex.Work_RESCHEDULED, "rescheduled"},
		{"rescheduled_to_scheduled", flex.Work_RESCHEDULED, "rescheduled", flex.Work_SCHEDULED, "scheduled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, reader, cleanup := newWorkTestManager(t, []worker.Config{minimalWorkerConfig()})
			defer cleanup()

			mgr.WorkActive.Add(context.Background(), 1, metric.WithAttributes(
				attrState.String(tc.oldLabel), attrRSTID.Int(1),
			))

			mgr.RecordWorkTransition(tc.oldState, tc.newState, 1)

			active := workActiveValues(t, reader)
			terminal := workTerminalValues(t, reader)

			// Old state unchanged (no decrement); new state incremented; no other keys.
			assert.Len(t, active, 2, "only oldLabel and newLabel keys expected")
			assert.Equal(t, int64(1), active[workCounterKey{tc.oldLabel, 1}])
			assert.Equal(t, int64(1), active[workCounterKey{tc.newLabel, 1}])
			assert.Empty(t, terminal)
		})
	}
}

// TestRecordWorkTransitionNonTerminalToTerminal verifies that a non-terminal → terminal
// transition increments WorkTerminal and leaves WorkActive unchanged. Covers Work_COMPLETED which
// is the normal success terminal state and not reachable via UpdateJob (only via UpdateWork
// in Commit 2).
func TestRecordWorkTransitionNonTerminalToTerminal(t *testing.T) {
	for _, tc := range []struct {
		name      string
		newState  flex.Work_State
		wantLabel string
	}{
		{"running_to_completed", flex.Work_COMPLETED, "completed"},
		{"running_to_failed", flex.Work_FAILED, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, reader, cleanup := newWorkTestManager(t, []worker.Config{minimalWorkerConfig()})
			defer cleanup()

			mgr.WorkActive.Add(context.Background(), 1, metric.WithAttributes(
				attrState.String("running"), attrRSTID.Int(1),
			))

			mgr.RecordWorkTransition(flex.Work_RUNNING, tc.newState, 1)

			active := workActiveValues(t, reader)
			terminal := workTerminalValues(t, reader)

			// WorkActive{running} pre-seeded at 1; no decrement on transition to terminal. Stays at 1.
			assert.Equal(t, int64(1), active[workCounterKey{"running", 1}])
			assert.Equal(t, int64(1), terminal[workCounterKey{tc.wantLabel, 1}])
		})
	}
}

// TestRecordWorkTransitionTerminalGuard verifies that calling recordWorkTransition with
// a terminal oldState is a no-op — the guard prevents double-counting WRs already in
// WorkTerminal. Uses Work_RUNNING as the transition target so the target label is always
// distinct from the seeded terminal label, making the "no new entries" assertion unambiguous.
func TestRecordWorkTransitionTerminalGuard(t *testing.T) {
	for _, terminalState := range []flex.Work_State{
		flex.Work_COMPLETED, flex.Work_CANCELLED, flex.Work_FAILED, flex.Work_UNKNOWN,
	} {
		t.Run(WorkStateString(terminalState), func(t *testing.T) {
			mgr, reader, cleanup := newWorkTestManager(t, []worker.Config{minimalWorkerConfig()})
			defer cleanup()

			// Seed WorkTerminal to simulate the WR was already counted.
			mgr.WorkTerminal.Add(context.Background(), 1, metric.WithAttributes(
				attrState.String(WorkStateString(terminalState)), attrRSTID.Int(1),
			))

			// Any transition from a terminal state must be ignored.
			mgr.RecordWorkTransition(terminalState, flex.Work_RUNNING, 1)

			active := workActiveValues(t, reader)
			terminal := workTerminalValues(t, reader)

			// Guard must have fired: no WorkActive changes, WorkTerminal unchanged at seed value.
			assert.Empty(t, active, "WorkActive must not change when oldState is terminal")
			assert.Equal(t, int64(1), terminal[workCounterKey{WorkStateString(terminalState), 1}], "seed value must not increase")
			assert.Len(t, terminal, 1, "no new terminal entries must be added")
		})
	}
}

// cancelAnswerNode stands in for a sync node answering a cancel. It answers with a fixed result and
// error, and records whether the pool mutex was free while the call ran.
type cancelAnswerNode struct {
	worker.Worker
	pool         *Pool
	answer       *flex.Work
	err          error
	poolLockFree bool
}

func (n *cancelAnswerNode) UpdateWork(request *flex.UpdateWorkRequest) (*flex.Work, error) {
	if n.pool.mu.TryLock() {
		n.poolLockFree = true
		n.pool.mu.Unlock()
	}
	return n.answer, n.err
}

// TestUpdateWorkRequestOnNodeLeavesPoolUnlocked checks that the pool mutex is free while a node
// answers an update. A sync node can take up to its report timeout to answer a cancel, and
// assignment to the pool must not wait for it.
func TestUpdateWorkRequestOnNodeLeavesPoolUnlocked(t *testing.T) {
	mgr, _, cleanup := newWorkTestManager(t, []worker.Config{schedulingWorkerConfig()})
	defer cleanup()

	workResults, _, err := mgr.SubmitJob(JobSubmission{
		JobID:        "job-1",
		WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")},
	})
	require.NoError(t, err)

	pool := mgr.nodePools[worker.Mock]
	node := &cancelAnswerNode{
		Worker: pool.nodeMap["0"],
		pool:   pool,
		answer: &flex.Work{
			JobId:     "job-1",
			RequestId: "req-0",
			Status:    &flex.Work_Status{State: flex.Work_CANCELLED},
		},
	}
	pool.nodeMap["0"] = node

	_, err = pool.updateWorkRequestOnNode("job-1", workResults["req-0"], flex.UpdateWorkRequest_CANCELLED)

	require.NoError(t, err)
	assert.True(t, node.poolLockFree, "the pool mutex must not be held while the node answers")
}

// TestUpdateJobCancelAnsweredCompleted covers a cancel that reaches a sync node after the work
// request finished there, so the node answers COMPLETED:
//
//   - The work is no longer running, so the cancel counts as confirmed.
//   - Remote never received the final result, so the parts in the answer replace the recorded ones.
func TestUpdateJobCancelAnsweredCompleted(t *testing.T) {
	mgr, _, cleanup := newWorkTestManager(t, []worker.Config{schedulingWorkerConfig()})
	defer cleanup()

	workResults, _, err := mgr.SubmitJob(JobSubmission{
		JobID:        "job-1",
		WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")},
	})
	require.NoError(t, err)

	pool := mgr.nodePools[worker.Mock]
	pool.nodeMap["0"] = &cancelAnswerNode{
		Worker: pool.nodeMap["0"],
		pool:   pool,
		answer: &flex.Work{
			JobId:     "job-1",
			RequestId: "req-0",
			Status:    &flex.Work_Status{State: flex.Work_COMPLETED, Message: "all parts of this work request are completed"},
			Parts:     []*flex.Work_Part{{PartNumber: 1, EntityTag: "etag-1", Completed: true}},
		},
	}

	results, confirmed := mgr.UpdateJob(JobUpdate{
		JobID: "job-1", WorkResults: workResults,
		NewState: flex.UpdateWorkRequest_CANCELLED, RSTID: 1,
	})

	assert.True(t, confirmed, "completed work is no longer running, which is all a cancel confirms")
	result := results["req-0"]
	assert.Equal(t, flex.Work_COMPLETED, result.Status().GetState())
	require.Len(t, result.WorkResult.GetParts(), 1)
	assert.Equal(t, "etag-1", result.WorkResult.GetParts()[0].GetEntityTag(), "the parts must come from the node's answer")
	assert.Equal(t, "/test/file", result.WorkResult.GetPath(), "fields remote owns must be kept")
}

// TestUpdateJobCancelKeepsProgressFromAnswer covers a download cancelled while it is writing. A
// download moves each part's OffsetStart forward as its resume point. Remote's copy of the parts
// dates from before the download began. The node's answer to the cancel carries the progress from
// its journal, and remote must keep it. The test also checks that the cancel keeps the result's
// NeverAllowedToStart, which only remote sets.
func TestUpdateJobCancelKeepsProgressFromAnswer(t *testing.T) {
	mgr, _, cleanup := newWorkTestManager(t, []worker.Config{schedulingWorkerConfig()})
	defer cleanup()

	workResults, _, err := mgr.SubmitJob(JobSubmission{
		JobID:        "job-1",
		WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")},
	})
	require.NoError(t, err)
	// The parts as remote recorded them from the node's answer to the submit, before any ran.
	recorded := workResults["req-0"]
	require.True(t, recorded.NeverAllowedToStart, "a request a node just accepted has not been let start")
	recorded.WorkResult.Parts = []*flex.Work_Part{{PartNumber: 1, OffsetStart: 0, OffsetStop: 999}}
	recorded.NeverAllowedToStart = false
	workResults["req-0"] = recorded

	pool := mgr.nodePools[worker.Mock]
	pool.nodeMap["0"] = &cancelAnswerNode{
		Worker: pool.nodeMap["0"],
		pool:   pool,
		answer: &flex.Work{
			JobId:     "job-1",
			RequestId: "req-0",
			Status:    &flex.Work_Status{State: flex.Work_CANCELLED, Message: "the work context was cancelled before all parts can be synced"},
			// The node wrote the first 400 bytes before the cancel stopped it.
			Parts: []*flex.Work_Part{{PartNumber: 1, OffsetStart: 400, OffsetStop: 999}},
		},
	}

	results, confirmed := mgr.UpdateJob(JobUpdate{
		JobID: "job-1", WorkResults: workResults,
		NewState: flex.UpdateWorkRequest_CANCELLED, RSTID: 1,
	})

	require.True(t, confirmed)
	result := results["req-0"]
	assert.Equal(t, flex.Work_CANCELLED, result.Status().GetState())
	require.Len(t, result.WorkResult.GetParts(), 1)
	assert.Equal(t, int64(400), result.WorkResult.GetParts()[0].GetOffsetStart(), "the parts must carry the node's progress")
	assert.False(t, result.NeverAllowedToStart, "the cancel must keep the flag remote recorded")
}

// TestUpdateJobCancelKeepsRecordedCompleted checks that an answer without state (NotFound, no answer,
// an error, a missing pool) keeps a recorded COMPLETED and counts as stopped. For a request not
// recorded COMPLETED, an empty answer still fails the cancel.
func TestUpdateJobCancelKeepsRecordedCompleted(t *testing.T) {
	for _, tc := range []struct {
		name          string
		recorded      flex.Work_State
		err           error
		noPool        bool
		wantState     flex.Work_State
		wantConfirmed bool
	}{
		{name: "not found", recorded: flex.Work_COMPLETED, err: fmt.Errorf("node 0: %w", worker.ErrWorkRequestNotFound), wantState: flex.Work_COMPLETED, wantConfirmed: true},
		{name: "no answer", recorded: flex.Work_COMPLETED, wantState: flex.Work_COMPLETED, wantConfirmed: true},
		{name: "communication error", recorded: flex.Work_COMPLETED, err: errors.New("connection refused"), wantState: flex.Work_COMPLETED, wantConfirmed: true},
		{name: "missing pool", recorded: flex.Work_COMPLETED, noPool: true, wantState: flex.Work_COMPLETED, wantConfirmed: true},
		{name: "no answer for running work", recorded: flex.Work_RUNNING, wantState: flex.Work_UNSPECIFIED, wantConfirmed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, cleanup := newWorkTestManager(t, []worker.Config{schedulingWorkerConfig()})
			defer cleanup()

			workResults, _, err := mgr.SubmitJob(JobSubmission{
				JobID:        "job-1",
				WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")},
			})
			require.NoError(t, err)
			recorded := workResults["req-0"]
			recorded.Status().SetState(tc.recorded)
			recorded.WorkResult.Parts = []*flex.Work_Part{{PartNumber: 1, EntityTag: "etag-1", Completed: true}}
			if tc.noPool {
				recorded.AssignedPool = worker.Type("removed")
			}
			workResults["req-0"] = recorded

			pool := mgr.nodePools[worker.Mock]
			pool.nodeMap["0"] = &cancelAnswerNode{Worker: pool.nodeMap["0"], pool: pool, err: tc.err}

			results, confirmed := mgr.UpdateJob(JobUpdate{
				JobID: "job-1", WorkResults: workResults,
				NewState: flex.UpdateWorkRequest_CANCELLED, RSTID: 1,
			})

			assert.Equal(t, tc.wantConfirmed, confirmed)
			result := results["req-0"]
			assert.Equal(t, tc.wantState, result.Status().GetState(), result.Status().GetMessage())
			if tc.wantState == flex.Work_COMPLETED {
				require.Len(t, result.WorkResult.GetParts(), 1)
				assert.Equal(t, "etag-1", result.WorkResult.GetParts()[0].GetEntityTag(), "the recorded parts must be kept")
			}
		})
	}
}

// TestSubmitJobRecordsNeverAllowedToStart checks NeverAllowedToStart on each result SubmitJob
// records. A download abort restores the file only when no request may have written.
//   - A request a node accepted waits for remote to let it start, so it wrote nothing.
//   - A copy the node already held may have written. The node client reports it with MayHaveWritten.
//   - A request that failed to schedule, and one never attempted after it, reached no node.
func TestSubmitJobRecordsNeverAllowedToStart(t *testing.T) {
	for _, tc := range []struct {
		name           string
		mayHaveWritten bool
	}{
		{name: "a request the node accepted"},
		{name: "a copy the node already held", mayHaveWritten: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := schedulingWorkerConfig()
			config.MockConfig.Expectations[1].ReturnArgs = []any{worker.MockSubmitWorkFn(func(request *flex.WorkRequest) (*flex.Work, error) {
				return &flex.Work{
					JobId: request.GetJobId(), RequestId: request.GetRequestId(),
					Status:         &flex.Work_Status{State: flex.Work_SCHEDULED},
					MayHaveWritten: tc.mayHaveWritten,
				}, nil
			}), nil}
			mgr, _, cleanup := newWorkTestManager(t, []worker.Config{config})
			defer cleanup()

			results, _, err := mgr.SubmitJob(JobSubmission{JobID: "job-1", WorkRequests: []*flex.WorkRequest{mockWR("job-1", "req-0")}})

			require.NoError(t, err)
			assert.Equal(t, !tc.mayHaveWritten, results["req-0"].NeverAllowedToStart)
		})
	}

	t.Run("requests that reached no node", func(t *testing.T) {
		mgr, _, cleanup := newWorkTestManager(t, []worker.Config{schedulingWorkerConfig()})
		defer cleanup()

		results, _, err := mgr.SubmitJob(JobSubmission{JobID: "job-1", WorkRequests: []*flex.WorkRequest{
			unknownTypeWR("job-1", "req-0"), mockWR("job-1", "req-1"),
		}})

		require.Error(t, err)
		require.Len(t, results, 2)
		assert.True(t, results["req-0"].NeverAllowedToStart, "a request that failed to schedule wrote nothing")
		assert.True(t, results["req-1"].NeverAllowedToStart, "a request never attempted wrote nothing")
	})
}
