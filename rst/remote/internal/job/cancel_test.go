package job

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// heldCancel is a cancel whose nodes do not answer until the test lets them. It lets a test act
// while the job is CANCELLING and no lock is held.
type heldCancel struct {
	// asked receives the request ID of each work request a node is asked to cancel.
	asked chan string
	// release lets every node answer.
	release chan struct{}
	// done receives the cancel's response once it returns.
	done chan *beeremote.UpdateJobsResponse
}

// newHeldCancelManager returns a manager with two mock nodes. Each node waits for held.release
// before it answers a cancel with answer.
func newHeldCancelManager(t *testing.T, answer worker.MockUpdateWorkFn) (*Manager, *heldCancel) {
	t.Helper()
	held := &heldCancel{
		asked:   make(chan string, 2),
		release: make(chan struct{}),
		done:    make(chan *beeremote.UpdateJobsResponse, 1),
	}
	m := newScriptedManager(t, 2, nil, func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
		held.asked <- request.GetRequestId()
		<-held.release
		return answer(request)
	})
	// A failed test must not leave the cancel's goroutine waiting.
	t.Cleanup(func() {
		select {
		case <-held.release:
		default:
			close(held.release)
		}
	})
	return m, held
}

// start cancels jobId in its own goroutine and waits until a node is asked to stop its work.
func (h *heldCancel) start(t *testing.T, m *Manager, jobId string, force bool) {
	t.Helper()
	go func() {
		response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:        testJobPath,
			JobId:       new(jobId),
			NewState:    beeremote.UpdateJobsRequest_CANCELLED,
			ForceUpdate: force,
		}.Build())
		if err != nil {
			response = beeremote.UpdateJobsResponse_builder{Ok: false, Message: err.Error()}.Build()
		}
		h.done <- response
	}()
	select {
	case <-h.asked:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the cancel never asked a node to stop its work")
	}
}

// finish lets the nodes answer and returns the cancel's response.
func (h *heldCancel) finish(t *testing.T) *beeremote.UpdateJobsResponse {
	t.Helper()
	close(h.release)
	select {
	case response := <-h.done:
		return response
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the cancel never returned")
		return nil
	}
}

// withinDeadline runs call and fails the test if it does not return within a few seconds. A call
// that waits for the path lock held by a cancel would block until the cancel ends.
func withinDeadline(t *testing.T, what string, call func() error) {
	t.Helper()
	require.NoError(t, answerWithinDeadline(t, what, call), what)
}

// answerWithinDeadline is withinDeadline for a call whose error is its answer.
func answerWithinDeadline(t *testing.T, what string, call func() error) error {
	t.Helper()
	result := make(chan error, 1)
	go func() { result <- call() }()
	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		require.FailNow(t, what+" waited for the cancel, so the cancel holds the path lock while it asks the nodes")
		return nil
	}
}

// TestCancelReleasesPathLockWhileNodesAnswer covers a cancel that waits for the nodes. It must not
// hold the path lock meanwhile, because a node answering a cancel may wait for its own report to
// remote, and that report needs the lock. While the nodes answer:
//   - The job is CANCELLING, and reports from the nodes are recorded without changing its state.
//   - A second cancel does not start another one. A forced second cancel makes the running one
//     forced.
//   - A request equivalent to the job is refused as blocked, so its submitter retries it.
//
// Once the nodes answer, the cancel decides how the job ends from what was recorded meanwhile.
func TestCancelReleasesPathLockWhileNodesAnswer(t *testing.T) {
	t.Run("work that completes during the cancel finishes the job", func(t *testing.T) {
		m, held := newHeldCancelManager(t, answerNotFound)
		jobId := submitSplitJob(t, m)
		recorder := recordAborts(m)

		held.start(t, m, jobId, false)
		assert.Equal(t, beeremote.Job_CANCELLING, getReservationTestJob(t, m, jobId).GetStatus().GetState())
		withinDeadline(t, "the final report of request 0", func() error { return m.UpdateWork(completedWork(jobId, "0")) })
		withinDeadline(t, "the final report of request 1", func() error { return m.UpdateWork(completedWork(jobId, "1")) })
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLING, job.GetStatus().GetState(), "only the cancel may end the job: %s", job.GetStatus().GetMessage())
		assert.Zero(t, recorder.finishes, "UpdateWork must not finish a CANCELLING job")

		response := held.finish(t)

		assert.True(t, response.GetOk(), response.GetMessage())
		job = getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_COMPLETED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.finishes)
		assert.Zero(t, recorder.aborts)
		for _, result := range response.GetResults()[0].GetWorkResults() {
			assert.Equal(t, flex.Work_COMPLETED, result.GetWork().GetStatus().GetState(), "a recorded COMPLETED outlives the node's NotFound")
		}
	})

	t.Run("work that is still running when the nodes stop it is aborted", func(t *testing.T) {
		m, held := newHeldCancelManager(t, answerState(flex.Work_CANCELLED, "cancelled"))
		jobId := submitSplitJob(t, m)
		recorder := recordAborts(m)

		held.start(t, m, jobId, false)
		start := completedWork(jobId, "0")
		start.Status = &flex.Work_Status{State: flex.Work_RUNNING}
		err := answerWithinDeadline(t, "a node asking to start request 0", func() error { return m.UpdateWork(start) })
		require.Equal(t, codes.Aborted, status.Code(err), "a request of a CANCELLING job must not start: %v", err)
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLING, job.GetStatus().GetState(), "a refused start must not move the job back to RUNNING")
		pathEntry, release, err := m.pathStore.GetAndLockEntry(newReservationRequest(false, "").GetPath())
		require.NoError(t, err)
		recorded := pathEntry.Value[jobId].WorkResults["0"].WorkResult.GetStatus().GetState()
		require.NoError(t, release())
		assert.Equal(t, flex.Work_CANCELLED, recorded, "the node drops a refused start, so remote records it")

		response := held.finish(t)

		assert.True(t, response.GetOk(), response.GetMessage())
		job = getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Zero(t, recorder.finishes)
		assert.Equal(t, 1, recorder.aborts)
	})

	t.Run("a second cancel joins the running one and can force it", func(t *testing.T) {
		m, held := newHeldCancelManager(t, answerNotFound)
		jobId := submitSplitJob(t, m)
		recorder := recordAborts(m)

		held.start(t, m, jobId, false)
		var second *beeremote.UpdateJobsResponse
		withinDeadline(t, "a second cancel", func() error {
			second = cancelJob(t, m, jobId, false)
			return nil
		})
		assert.False(t, second.GetOk(), "the job has not ended yet")
		assert.Contains(t, second.GetMessage(), "already in progress")
		var forced *beeremote.UpdateJobsResponse
		withinDeadline(t, "a forced cancel", func() error {
			forced = cancelJob(t, m, jobId, true)
			return nil
		})
		assert.False(t, forced.GetOk(), "the job has not ended yet")
		assert.Contains(t, forced.GetMessage(), "now forced")
		reportCompleted(t, m, jobId, "0")
		reportCompleted(t, m, jobId, "1")

		response := held.finish(t)

		assert.True(t, response.GetOk(), response.GetMessage())
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), "a forced cancel aborts a job it finished: %s", job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.finishes)
		assert.Equal(t, 1, recorder.aborts)
	})

	t.Run("an equivalent request is blocked until the cancel ends", func(t *testing.T) {
		m, held := newHeldCancelManager(t, answerState(flex.Work_CANCELLED, "cancelled"))
		jobId := submitSplitJob(t, m)

		held.start(t, m, jobId, false)
		withinDeadline(t, "an equivalent request", func() error {
			result, err := m.SubmitJobRequest(beeremote.JobRequest_builder{
				Path:                testJobPath,
				Name:                "split job",
				RemoteStorageTarget: 1,
				Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
			}.Build(), "")
			if !errors.Is(err, rst.ErrJobBlockedByActiveJob) {
				return errors.Join(errors.New("want ErrJobBlockedByActiveJob, so the submitter retries"), err)
			}
			assert.Equal(t, jobId, result.GetJob().GetId(), "the answer names the job being cancelled")
			return nil
		})

		response := held.finish(t)
		assert.True(t, response.GetOk(), response.GetMessage())
	})
}

// storeCancellingJob submits a split job and records it as CANCELLING, the way a cancel leaves it
// when remote stops before the nodes answered.
func storeCancellingJob(t *testing.T, m *Manager, forced bool) string {
	t.Helper()
	jobId := submitSplitJob(t, m)
	pathEntry, commitAndRelease, err := m.pathStore.GetAndLockEntry(testJobPath)
	require.NoError(t, err)
	job := pathEntry.Value[jobId]
	job.cancel = cancelRecord{From: job.GetStatus().GetState(), Forced: forced}
	job.GetStatus().SetState(beeremote.Job_CANCELLING)
	require.NoError(t, commitAndRelease())
	return jobId
}

// TestOrphanedCancel covers a job left CANCELLING by a cancel that stopped before it decided how
// the job ends, for example because remote restarted. Remote does not resume such a cancel. The
// job's last report ends it by the cancel's rules, or the job's next cancel takes it over.
func TestOrphanedCancel(t *testing.T) {
	report := func(t *testing.T, m *Manager, jobId string, requestID string, state flex.Work_State) {
		t.Helper()
		work := completedWork(jobId, requestID)
		work.Status = &flex.Work_Status{State: state}
		require.NoError(t, m.UpdateWork(work))
	}

	for _, tc := range []struct {
		name         string
		forced       bool
		state1       flex.Work_State
		wantState    beeremote.Job_State
		wantFinishes int
		wantAborts   int
	}{
		{name: "work that completed is finished", state1: flex.Work_COMPLETED, wantState: beeremote.Job_COMPLETED, wantFinishes: 1},
		{name: "a forced cancel aborts work that completed", forced: true, state1: flex.Work_COMPLETED, wantState: beeremote.Job_CANCELLED, wantFinishes: 1, wantAborts: 1},
		{name: "work that was cancelled is aborted", state1: flex.Work_CANCELLED, wantState: beeremote.Job_CANCELLED, wantAborts: 1},
		{name: "a failed request is left to the next cancel", state1: flex.Work_FAILED, wantState: beeremote.Job_UNKNOWN},
	} {
		t.Run("the last report ends the job: "+tc.name, func(t *testing.T) {
			m := newScriptedManager(t, 2, nil, answerNotFound)
			jobId := storeCancellingJob(t, m, tc.forced)
			recorder := recordAborts(m)

			report(t, m, jobId, "0", flex.Work_COMPLETED)
			require.Equal(t, beeremote.Job_CANCELLING, getReservationTestJob(t, m, jobId).GetStatus().GetState(), "request 1 may still report")
			report(t, m, jobId, "1", tc.state1)

			job := getReservationTestJob(t, m, jobId)
			assert.Equal(t, tc.wantState, job.GetStatus().GetState(), job.GetStatus().GetMessage())
			assert.Equal(t, tc.wantFinishes, recorder.finishes)
			assert.Equal(t, tc.wantAborts, recorder.aborts)
		})
	}

	t.Run("a request that never reports leaves the job to the next cancel", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		jobId := storeCancellingJob(t, m, false)
		recorder := recordAborts(m)
		report(t, m, jobId, "0", flex.Work_COMPLETED)
		require.Equal(t, beeremote.Job_CANCELLING, getReservationTestJob(t, m, jobId).GetStatus().GetState())

		response := cancelJob(t, m, jobId, false)

		assert.True(t, response.GetOk(), response.GetMessage())
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Zero(t, recorder.finishes, "request 1 never completed")
		assert.Equal(t, 1, recorder.aborts)
		assert.Empty(t, m.cancelsInFlight, "a finished cancel must not stay in flight")
	})

	t.Run("a cancel takes over and keeps a recorded force", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerCompleted)
		jobId := storeCancellingJob(t, m, true)
		recorder := recordAborts(m)

		response := cancelJob(t, m, jobId, false)

		assert.True(t, response.GetOk(), response.GetMessage())
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), "the interrupted cancel was forced: %s", job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.finishes)
		assert.Equal(t, 1, recorder.aborts)
	})
}

// TestCancelRecordGob checks that the cancel record survives the path database, and that a job
// stored without one decodes with a zero record.
func TestCancelRecordGob(t *testing.T) {
	job := &Job{
		Job: beeremote.Job_builder{
			Id:      "1",
			Request: beeremote.JobRequest_builder{Path: testJobPath, Mock: &flex.MockJob{}}.Build(),
			Status:  beeremote.Job_Status_builder{State: beeremote.Job_CANCELLING}.Build(),
		}.Build(),
		WorkResults: map[string]worker.WorkResult{"0": {AssignedNode: "0", WorkResult: &flex.Work{RequestId: "0"}}},
		cancel:      cancelRecord{From: beeremote.Job_RUNNING, Forced: true},
	}

	t.Run("a stored record decodes", func(t *testing.T) {
		data, err := job.GobEncode()
		require.NoError(t, err)
		decoded := &Job{}
		require.NoError(t, decoded.GobDecode(data))
		assert.Equal(t, job.cancel, decoded.cancel)
		assert.Equal(t, beeremote.Job_CANCELLING, decoded.GetStatus().GetState())
	})

	t.Run("a job stored without a record decodes with a zero one", func(t *testing.T) {
		// Older versions wrote the same values up to and including the slot before the cancel record.
		jobData, err := proto.Marshal(job.Job)
		require.NoError(t, err)
		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		require.NoError(t, enc.Encode(job.Segments))
		require.NoError(t, enc.Encode(job.WorkResults))
		require.NoError(t, enc.Encode(map[string][]int{}))
		length := binary.BigEndian.AppendUint16(nil, uint16(len(jobData)))

		decoded := &Job{}
		require.NoError(t, decoded.GobDecode(slices.Concat(length, jobData, buf.Bytes())))
		assert.Zero(t, decoded.cancel)
		assert.Len(t, decoded.WorkResults, 1)
	})
}

// useCountingMetrics replaces m's job counters with ones a test can read.
func useCountingMetrics(t *testing.T, m *Manager) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	meter := provider.Meter("job")
	var err error
	m.metrics.jobTerminal, err = meter.Int64Counter("remote.job.terminal")
	require.NoError(t, err)
	m.metrics.jobDuration, err = meter.Float64Histogram("remote.job.duration")
	require.NoError(t, err)
	m.metrics.jobActive, err = meter.Int64Counter("remote.job.active")
	require.NoError(t, err)
	return reader
}

// TestCancelMetrics checks that the job metrics see CANCELLING and the state a cancel ends a job
// in.
func TestCancelMetrics(t *testing.T) {
	t.Run("a job entering CANCELLING is counted as active", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		reader := useCountingMetrics(t, m)
		jobId := submitSplitJob(t, m)
		recordAborts(m)

		response := cancelJob(t, m, jobId, false)

		require.True(t, response.GetOk(), response.GetMessage())
		assert.Equal(t, int64(1), jobActiveValues(t, reader)[counterKey{"cancelling", 1}])
		assert.Equal(t, int64(1), jobTerminalValues(t, reader)[counterKey{"cancelled", 1}])
	})

	// A job a restart left CANCELLING ends from its last report. When its lock then cannot be
	// released, it ends FAILED, and the metrics must count it FAILED, not CANCELLED.
	t.Run("an orphaned cancel whose lock release fails is counted as failed", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		reader := useCountingMetrics(t, m)
		jobId := storeCancellingJob(t, m, false)
		recordAborts(m)
		m.releaseUnusedFileLockFn = func(string, map[string]*Job) (bool, error) {
			return false, errors.New("entry is in use")
		}

		for _, requestID := range []string{"0", "1"} {
			work := completedWork(jobId, requestID)
			work.Status = &flex.Work_Status{State: flex.Work_CANCELLED}
			require.NoError(t, m.UpdateWork(work))
		}

		job := getReservationTestJob(t, m, jobId)
		require.Equal(t, beeremote.Job_FAILED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		terminal := jobTerminalValues(t, reader)
		assert.Equal(t, int64(1), terminal[counterKey{"failed", 1}])
		assert.Zero(t, terminal[counterKey{"cancelled", 1}])
	})
}

// TestStartAnswers covers remote's answer when a node asks to start a work request by reporting it
// RUNNING. A node writes nothing until the answer is OK, see refuseStart.
func TestStartAnswers(t *testing.T) {
	start := func(jobId string, requestID string) *flex.Work {
		work := completedWork(jobId, requestID)
		work.Status = &flex.Work_Status{State: flex.Work_RUNNING}
		return work
	}
	report := func(t *testing.T, m *Manager, jobId string, requestID string, state flex.Work_State) {
		t.Helper()
		work := completedWork(jobId, requestID)
		work.Status = &flex.Work_Status{State: state}
		require.NoError(t, m.UpdateWork(work))
	}
	recordedState := func(t *testing.T, m *Manager, jobId string, requestID string) flex.Work_State {
		t.Helper()
		pathEntry, release, err := m.pathStore.GetAndLockEntry(newReservationRequest(false, "").GetPath())
		require.NoError(t, err)
		defer func() { require.NoError(t, release()) }()
		return pathEntry.Value[jobId].WorkResults[requestID].WorkResult.GetStatus().GetState()
	}
	neverAllowedToStart := func(t *testing.T, m *Manager, jobId string, requestID string) bool {
		t.Helper()
		pathEntry, release, err := m.pathStore.GetAndLockEntry(newReservationRequest(false, "").GetPath())
		require.NoError(t, err)
		defer func() { require.NoError(t, release()) }()
		return pathEntry.Value[jobId].WorkResults[requestID].NeverAllowedToStart
	}

	t.Run("a request of a scheduled job may start, and the job is RUNNING", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		jobId := submitSplitJob(t, m)
		require.True(t, neverAllowedToStart(t, m, jobId, "0"), "a submitted request has not been let start")

		require.NoError(t, m.UpdateWork(start(jobId, "0")))

		assert.Equal(t, beeremote.Job_RUNNING, getReservationTestJob(t, m, jobId).GetStatus().GetState())
		assert.Equal(t, flex.Work_RUNNING, recordedState(t, m, jobId, "0"))
		assert.False(t, neverAllowedToStart(t, m, jobId, "0"), "the node writes once remote answers OK")
		assert.True(t, neverAllowedToStart(t, m, jobId, "1"), "the other request has not asked to start")
	})

	t.Run("a request the job does not have must not start", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		jobId := submitSplitJob(t, m)

		err := m.UpdateWork(start(jobId, "7"))

		assert.Equal(t, codes.NotFound, status.Code(err), err)
	})

	t.Run("a request of a job remote does not know must not start", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		submitSplitJob(t, m)

		err := m.UpdateWork(start("a-job-remote-never-committed", "0"))

		assert.Equal(t, codes.NotFound, status.Code(err), err)
	})

	for _, ended := range []flex.Work_State{flex.Work_COMPLETED, flex.Work_CANCELLED, flex.Work_FAILED} {
		t.Run("a request recorded "+ended.String()+" must not start again", func(t *testing.T) {
			m := newScriptedManager(t, 2, nil, answerNotFound)
			jobId := submitSplitJob(t, m)
			report(t, m, jobId, "0", ended)

			err := m.UpdateWork(start(jobId, "0"))

			assert.Equal(t, codes.Aborted, status.Code(err), err)
			assert.Equal(t, ended, recordedState(t, m, jobId, "0"), "a refused start must not change the record")
			assert.True(t, neverAllowedToStart(t, m, jobId, "0"), "a refused start must not count as allowed")
		})
	}

	t.Run("a request of a job that ended must not start", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		jobId := submitSplitJob(t, m)
		recordAborts(m)
		require.True(t, cancelJob(t, m, jobId, false).GetOk())
		require.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())

		err := m.UpdateWork(start(jobId, "0"))

		assert.Equal(t, codes.Aborted, status.Code(err), err)
	})

	t.Run("a request of a CANCELLING job must not start, and the job ends once the others did", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, answerNotFound)
		jobId := storeCancellingJob(t, m, false)
		recorder := recordAborts(m)

		err := m.UpdateWork(start(jobId, "0"))

		require.Equal(t, codes.Aborted, status.Code(err), err)
		assert.Equal(t, flex.Work_CANCELLED, recordedState(t, m, jobId, "0"), "the node drops a refused start, so remote records it")
		require.Equal(t, beeremote.Job_CANCELLING, getReservationTestJob(t, m, jobId).GetStatus().GetState(), "request 1 may still report")

		err = m.UpdateWork(start(jobId, "1"))

		require.Equal(t, codes.Aborted, status.Code(err), err)
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Zero(t, recorder.finishes)
		assert.Equal(t, 1, recorder.aborts)
		require.Len(t, recorder.abortResults, 2)
		for _, result := range recorder.abortResults {
			assert.False(t, result.GetMayHaveWritten(), "request %s was never let start, so a download abort may restore the file", result.GetRequestId())
		}
	})
}

// TestMergeCancelAnswersKeepsNeverAllowedToStart checks that a node's answer to a cancel never
// changes the recorded NeverAllowedToStart. Only remote sets the flag. The answer carries the copy
// taken when the cancel began, so the record is the authority. Taking a stale true from the answer
// would let a download abort restore a file the request may have written.
func TestMergeCancelAnswersKeepsNeverAllowedToStart(t *testing.T) {
	job := &Job{
		Job: &beeremote.Job{Id: "job-1"},
		WorkResults: map[string]worker.WorkResult{
			"0": {AssignedNode: "0", WorkResult: &flex.Work{RequestId: "0", Status: &flex.Work_Status{State: flex.Work_UNKNOWN}}},
		},
	}
	pending := &pendingCancel{
		sent: map[string]worker.WorkResult{
			"0": {AssignedNode: "0", NeverAllowedToStart: true, WorkResult: &flex.Work{RequestId: "0", Status: &flex.Work_Status{State: flex.Work_CANCELLED}}},
		},
		sentParts: map[string][]*flex.Work_Part{},
	}

	mergeCancelAnswers(job, pending)

	assert.Equal(t, flex.Work_CANCELLED, job.WorkResults["0"].WorkResult.GetStatus().GetState(), "the answer is taken")
	assert.False(t, job.WorkResults["0"].NeverAllowedToStart, "the recorded flag is kept")
}
