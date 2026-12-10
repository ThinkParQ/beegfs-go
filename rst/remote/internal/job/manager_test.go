package job

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/common/kvstore"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/internal/connauth"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/workermgr"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testDBBasePath = "/tmp"
	// testJobPath is the file newScriptedManager creates. newReservationRequest and
	// getReservationTestJob use the same path.
	testJobPath = "/test/bulkfile"
)

// counterKey identifies a job counter dimension (state label + RST ID).
type counterKey struct {
	state string
	rstID int
}

// Helper function to create a temporary path for testing under the provided
// path. Returns the full path that should be used for BadgerDB and a function
// that should be called (usually with defer) to cleanup after the test. Will
// fail the test if the cleanup function encounters any errors
func tempPathForTesting(path string) (string, func(t require.TestingT), error) {
	tempDBPath, err := os.MkdirTemp(path, "mapStoreTestMode")
	if err != nil {
		return "", nil, err
	}

	cleanup := func(t require.TestingT) {
		require.NoError(t, os.RemoveAll(tempDBPath), "error cleaning up after test")
	}

	return tempDBPath, cleanup, nil

}

func TestManage(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}
	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_SCHEDULED,
								Message: "test expects a scheduled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "UpdateWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_CANCELLED,
								Message: "test expects a cancelled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}

	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 0), 0644, false)

	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(), flex.RemoteStorageTarget_builder{Id: 2, Mock: new("test")}.Build()}
	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	// When we initially submit a job the state should be scheduled:
	//
	// The cfg declares an upload that does not stub the local file. That makes the job read-only
	// with respect to /test/myfile, which is what lets the RST 2 job below run alongside it. A mock
	// job with no cfg is treated as a write and would conflict across RSTs.
	testJobRequest := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test job 1",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 4, Cfg: &flex.JobRequestCfg{}}.Build(),
		RemoteStorageTarget: 1,
	}.Build()

	_, err = jobManager.SubmitJobRequest(testJobRequest, "")
	require.NoError(t, err)

	getJobRequestsByPrefix := beeremote.GetJobsRequest_builder{
		ByPathPrefix:        new("/"),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()

	responses := make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobRequestsByPrefix, responses)
	require.NoError(t, err)
	getJobsResponse := <-responses
	assert.Equal(t, beeremote.Job_SCHEDULED, getJobsResponse.GetResults()[0].GetJob().GetStatus().GetState())

	assert.Len(t, getJobsResponse.GetResults()[0].GetWorkResults(), 4)
	for _, wr := range getJobsResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_SCHEDULED, wr.GetWork().GetStatus().GetState())
	}

	scheduledJobID := getJobsResponse.GetResults()[0].GetJob().GetId()

	// If we try to submit another job for the same path with the same RST an error should be returned:
	jr, err := jobManager.SubmitJobRequest(testJobRequest, "")
	assert.NotNil(t, jr) // Should get back the original job request.
	assert.Error(t, err)

	// No job should be created:
	getJobRequestsByPath := beeremote.GetJobsRequest_builder{
		ByExactPath: new("/test/myfile"),
	}.Build()
	responses = make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobRequestsByPath, responses)
	require.NoError(t, err)
	getJobsResponse = <-responses
	assert.Len(t, getJobsResponse.GetResults(), 1)
	assert.Equal(t, beeremote.Job_SCHEDULED, getJobsResponse.GetResults()[0].GetJob().GetStatus().GetState())

	// If we schedule a read-only job for a different RST it should be scheduled:
	testJobRequest2 := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test job 1",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 4, Cfg: &flex.JobRequestCfg{}}.Build(),
		RemoteStorageTarget: 2,
	}.Build()
	jr, err = jobManager.SubmitJobRequest(testJobRequest2, "")
	assert.NoError(t, err)
	assert.Equal(t, beeremote.Job_SCHEDULED, jr.GetJob().GetStatus().GetState())

	// If we cancel a job the state of the job and work requests should update:
	updateJobRequest := beeremote.UpdateJobsRequest_builder{
		Path:     "/test/myfile",
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	_, err = jobManager.UpdateJobs(updateJobRequest)
	require.NoError(t, err)

	getJobRequestsByID := beeremote.GetJobsRequest_builder{
		ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
			JobId: scheduledJobID,
			Path:  testJobRequest2.GetPath(),
		}.Build(),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()

	responses = make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobRequestsByID, responses)
	require.NoError(t, err)
	getJobsResponse = <-responses
	require.Len(t, getJobsResponse.GetResults(), 1)
	assert.Equal(t, beeremote.Job_CANCELLED, getJobsResponse.GetResults()[0].GetJob().GetStatus().GetState())

	for _, wr := range getJobsResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_CANCELLED, wr.GetWork().GetStatus().GetState())
	}

}

// Use interactive JobMgr methods to submit and update jobs for this test. The channels are mostly
// just asynchronous wrappers around these anyway, so using these directly lets us also test what
// they return under different conditions.
//
// TODO: https://github.com/ThinkParQ/bee-remote/issues/37
// Test updating multiple jobs for the same path, including when one job updates and the other has a
// problem.
func TestUpdateJobRequestDelete(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}
	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_SCHEDULED,
								Message: "test expects a scheduled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "UpdateWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_CANCELLED,
								Message: "test expects a cancelled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)
	mountPoint.CreateWriteClose("/test/myfile2", make([]byte, 20), 0644, false)

	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(), flex.RemoteStorageTarget_builder{Id: 2, Mock: new("test")}.Build()}
	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	// Submit two jobs for testing:
	testJobRequest1 := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test job 1",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 4}.Build(),
		RemoteStorageTarget: 1,
	}.Build()
	testJobRequest2 := beeremote.JobRequest_builder{
		Path:                "/test/myfile2",
		Name:                "test job 2",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
		RemoteStorageTarget: 2,
	}.Build()

	_, err = jobManager.SubmitJobRequest(testJobRequest1, "")
	require.NoError(t, err)

	// We only interact with the second job request by its job ID:
	submitJobResponse2, err := jobManager.SubmitJobRequest(testJobRequest2, "")
	require.NoError(t, err)

	////////////////////////////////////
	// First test deleting jobs by path:
	////////////////////////////////////
	// If we delete a job that has not yet reached a terminal state, nothing should happen:
	deleteJobByPathRequest := beeremote.UpdateJobsRequest_builder{
		Path:     testJobRequest1.GetPath(),
		NewState: beeremote.UpdateJobsRequest_DELETED,
	}.Build()
	deleteJobByPathResponse, err := jobManager.UpdateJobs(deleteJobByPathRequest)
	require.NoError(t, err)                          // Only internal errors should return an error.
	assert.False(t, deleteJobByPathResponse.GetOk()) // Response should not be okay.
	assert.Contains(t, deleteJobByPathResponse.GetMessage(), "because it has not reached a terminal state")

	// Status on the job should not change:
	assert.Equal(t, beeremote.Job_SCHEDULED, deleteJobByPathResponse.GetResults()[0].GetJob().GetStatus().GetState())
	assert.Equal(t, "finished scheduling work requests", deleteJobByPathResponse.GetResults()[0].GetJob().GetStatus().GetMessage())

	// Work results should all still be scheduled:
	assert.Len(t, deleteJobByPathResponse.GetResults()[0].GetWorkResults(), 4)
	for _, wr := range deleteJobByPathResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_SCHEDULED, wr.GetWork().GetStatus().GetState())
	}

	// If the cancellation query includes a remote target other than the one for this job, nothing
	// should happen, the response should be ok, and no results should be included:
	cancelJobByPathRequest := beeremote.UpdateJobsRequest_builder{
		Path: testJobRequest1.GetPath(),
		// The wrong remote target for the first job request.
		RemoteTargets: map[uint32]bool{testJobRequest1.GetRemoteStorageTarget() + 1: false},
		NewState:      beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	cancelJobByPathResponse, err := jobManager.UpdateJobs(cancelJobByPathRequest)
	require.NoError(t, err)
	assert.True(t, cancelJobByPathResponse.GetOk())
	assert.Len(t, cancelJobByPathResponse.GetResults(), 0)

	// If the cancellation query does not include any remote targets, the job should be cancelled:
	cancelJobByPathRequest.SetRemoteTargets(nil)

	// Work results should all be cancelled:
	cancelJobByPathResponse, err = jobManager.UpdateJobs(cancelJobByPathRequest)
	require.NoError(t, err)
	assert.True(t, cancelJobByPathResponse.GetOk())
	assert.Len(t, cancelJobByPathResponse.GetResults()[0].GetWorkResults(), 4)
	for _, wr := range cancelJobByPathResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_CANCELLED, wr.GetWork().GetStatus().GetState())
	}

	// Then delete it:
	deleteJobByPathResponse, err = jobManager.UpdateJobs(deleteJobByPathRequest)
	assert.NoError(t, err)
	assert.True(t, deleteJobByPathResponse.GetOk())
	assert.Equal(t, "job scheduled for deletion", deleteJobByPathResponse.GetResults()[0].GetJob().GetStatus().GetMessage())

	// Verify the job was fully deleted:
	getJobRequestsByPath := beeremote.GetJobsRequest_builder{
		ByExactPath:         new(testJobRequest1.GetPath()),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()
	responses := make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobRequestsByPath, responses)
	assert.ErrorIs(t, err, kvstore.ErrEntryNotInDB)

	////////////////////////////////
	// Then test deleting by job ID:
	////////////////////////////////

	// If we delete a job that has not yet reached a terminal state, nothing should happen:
	deleteJobByIDRequest := beeremote.UpdateJobsRequest_builder{
		JobId:    new(submitJobResponse2.GetJob().GetId()),
		Path:     submitJobResponse2.GetJob().GetRequest().GetPath(),
		NewState: beeremote.UpdateJobsRequest_DELETED,
	}.Build()
	updateJobByIDResponse, err := jobManager.UpdateJobs(deleteJobByIDRequest)
	require.NoError(t, err)                        // Only internal errors should return an error.
	assert.False(t, updateJobByIDResponse.GetOk()) // However the response should not be okay.
	assert.Contains(t, updateJobByIDResponse.GetMessage(), "because it has not reached a terminal state")

	// Status on the job should not change:
	assert.Equal(t, beeremote.Job_SCHEDULED, updateJobByIDResponse.GetResults()[0].GetJob().GetStatus().GetState())
	assert.Equal(t, "finished scheduling work requests", updateJobByIDResponse.GetResults()[0].GetJob().GetStatus().GetMessage())

	assert.Len(t, updateJobByIDResponse.GetResults()[0].GetWorkResults(), 2)
	for _, wr := range updateJobByIDResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_SCHEDULED, wr.GetWork().GetStatus().GetState())
	}

	// If the cancellation query includes a remote target other than the one for this job ID, there
	// should be no error, but response should be !ok and there should be no results:
	cancelJobByIDRequest := beeremote.UpdateJobsRequest_builder{
		JobId:    new(submitJobResponse2.GetJob().GetId()),
		Path:     submitJobResponse2.GetJob().GetRequest().GetPath(),
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
		// The wrong remote target!
		RemoteTargets: map[uint32]bool{submitJobResponse2.GetJob().GetRequest().GetRemoteStorageTarget() + 1: true},
	}.Build()
	cancelJobByIDResponse, err := jobManager.UpdateJobs(cancelJobByIDRequest)
	require.NoError(t, err)
	assert.False(t, cancelJobByIDResponse.GetOk())
	assert.Len(t, cancelJobByIDResponse.GetResults(), 0)

	// If no remote targets are set in the request, the job should be cancelled with no errors and
	// the response should be ok and contain cancelled work requests:
	cancelJobByIDRequest.SetRemoteTargets(nil)
	cancelJobByIDResponse, err = jobManager.UpdateJobs(cancelJobByIDRequest)
	require.NoError(t, err)
	assert.True(t, cancelJobByIDResponse.GetOk())
	assert.Len(t, cancelJobByIDResponse.GetResults()[0].GetWorkResults(), 2)
	for _, wr := range cancelJobByIDResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_CANCELLED, wr.GetWork().GetStatus().GetState())
	}

	// Then delete it:
	updateJobByIDResponse, err = jobManager.UpdateJobs(deleteJobByIDRequest)
	assert.NoError(t, err)
	assert.True(t, updateJobByIDResponse.GetOk())
	assert.Equal(t, "job scheduled for deletion", updateJobByIDResponse.GetResults()[0].GetJob().GetStatus().GetMessage())

	// Verify the job was fully deleted:
	getJobRequestsByID := beeremote.GetJobsRequest_builder{
		ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
			JobId: submitJobResponse2.GetJob().GetId(),
			Path:  submitJobResponse2.GetJob().GetRequest().GetPath(),
		}.Build(),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()
	responses = make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobRequestsByID, responses)
	assert.ErrorIs(t, err, kvstore.ErrEntryNotInDB)

	////////////////////////////////
	// Test deleting completed jobs:
	////////////////////////////////

	response, err := jobManager.SubmitJobRequest(testJobRequest1, "")
	require.NoError(t, err)
	require.NotNil(t, response)
	// Complete the job by simulating a worker node updating the results.
	for i := range 4 {
		result := flex.Work_builder{
			Path:      response.GetJob().GetRequest().GetPath(),
			JobId:     response.GetJob().GetId(),
			RequestId: strconv.Itoa(i),
			Status: flex.Work_Status_builder{
				State:   flex.Work_COMPLETED,
				Message: "complete",
			}.Build(),
			Parts: []*flex.Work_Part{},
		}.Build()
		err = jobManager.UpdateWork(result)
		require.NoError(t, err)
	}

	// Refuse to cancel completed jobs:
	updateJobByIDRequest := beeremote.UpdateJobsRequest_builder{
		JobId:    new(response.GetJob().GetId()),
		Path:     response.GetJob().GetRequest().GetPath(),
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	cancelJobByIDResponse, err = jobManager.UpdateJobs(updateJobByIDRequest)
	require.NoError(t, err)
	assert.True(t, cancelJobByIDResponse.GetOk())
	assert.Contains(t, cancelJobByIDResponse.GetMessage(), "rejecting update for completed job")

	// Refuse to delete completed jobs by ID and path, the overall response should be ok:
	updateJobByIDRequest.SetNewState(beeremote.UpdateJobsRequest_DELETED)
	deleteJobByIDResp, err := jobManager.UpdateJobs(updateJobByIDRequest)
	require.NoError(t, err)
	assert.True(t, deleteJobByIDResp.GetOk())
	assert.Contains(t, deleteJobByIDResp.GetMessage(), "rejecting update for completed job")

	// Refuse to delete completed jobs by path, the overall response should be ok:
	updateJobByPathRequest := beeremote.UpdateJobsRequest_builder{
		Path:     response.GetJob().GetRequest().GetPath(),
		NewState: beeremote.UpdateJobsRequest_DELETED,
	}.Build()
	deleteJobByPathResp, err := jobManager.UpdateJobs(updateJobByPathRequest)
	require.NoError(t, err)
	assert.True(t, deleteJobByPathResp.GetOk())
	assert.Contains(t, deleteJobByPathResp.GetMessage(), "rejecting update for completed job")

	// Status on the job should have not changed at any point:
	assert.Equal(t, beeremote.Job_COMPLETED, deleteJobByPathResp.GetResults()[0].GetJob().GetStatus().GetState())
	assert.Equal(t, "successfully completed job", deleteJobByPathResp.GetResults()[0].GetJob().GetStatus().GetMessage())

	assert.Len(t, deleteJobByPathResp.GetResults()[0].GetWorkResults(), 4)
	for _, wr := range deleteJobByPathResp.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_COMPLETED, wr.GetWork().GetStatus().GetState())
	}

	// Deleting completed jobs by job ID and path is allowed when the update is forced:
	updateJobByIDRequest.SetForceUpdate(true)
	deleteJobByIDResp, err = jobManager.UpdateJobs(updateJobByIDRequest)
	require.NoError(t, err)
	assert.True(t, deleteJobByIDResp.GetOk())
	assert.Contains(t, deleteJobByIDResp.GetMessage(), "")
	assert.Len(t, deleteJobByIDResp.GetResults(), 1)
	assert.Equal(t, beeremote.Job_COMPLETED, deleteJobByPathResp.GetResults()[0].GetJob().GetStatus().GetState())
	assert.Contains(t, deleteJobByIDResp.GetResults()[0].GetJob().GetStatus().GetMessage(), "job scheduled for deletion")

	responses = make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), beeremote.GetJobsRequest_builder{
		ByExactPath: new("response.Job.Request.Path"),
	}.Build(), responses)
	assert.ErrorIs(t, kvstore.ErrEntryNotInDB, err)
}

// Test fault conditions
// Schedule a job and one or more work requests fail == job should be cancelled.
// Cancel a job and one or more work request don't cancel == job should be failed.
// Schedule a job and one or more work requests fail and refuse to cancel == job should be failed.
func TestManageErrorHandling(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}

	// This allows us to modify the expected status to what we expect in
	// different steps of the test after we initialize worker manager.
	expectedStatus := flex.Work_Status_builder{
		State:   flex.Work_CANCELLED,
		Message: "test expects a cancelled request",
	}.Build()

	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							expectedStatus,
							nil,
						},
					},
					{
						MethodName: "UpdateWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							expectedStatus,
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}

	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 30), 0644, false)

	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	// When we initially submit a job the state should be cancelled if any work
	// requests aren't scheduled but were able to be cancelled:
	testJobRequest := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test job 1",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 4}.Build(),
		RemoteStorageTarget: 1,
	}.Build()
	// An error is expected: the mock worker refuses to schedule the work requests, so JobMgr
	// cancels whatever it did schedule and the overall job ends up cancelled.
	_, err = jobManager.SubmitJobRequest(testJobRequest, "")
	assert.Error(t, err)

	getJobRequestsByPrefix := beeremote.GetJobsRequest_builder{
		ByPathPrefix:        new("/"),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()
	responses := make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobRequestsByPrefix, responses)
	require.NoError(t, err)
	getJobsResponse := <-responses
	require.Len(t, getJobsResponse.GetResults(), 1)
	assert.Equal(t, beeremote.Job_CANCELLED, getJobsResponse.GetResults()[0].GetJob().GetStatus().GetState())

	// JobMgr should have cancelled all outstanding requests:
	assert.Len(t, getJobsResponse.GetResults()[0].GetWorkResults(), 4)
	for _, wr := range getJobsResponse.GetResults()[0].GetWorkResults() {
		assert.Equal(t, flex.Work_CANCELLED, wr.GetWork().GetStatus().GetState())
	}

	// If we submit a job the state should be unknown if any work requests were failed and unable to
	// be cancelled.
	expectedStatus.SetState(flex.Work_FAILED)
	expectedStatus.SetMessage("test expects a failed request")

	jobResponse, err := jobManager.SubmitJobRequest(testJobRequest, "")
	assert.Error(t, err)
	assert.Equal(t, beeremote.Job_UNKNOWN, jobResponse.GetJob().GetStatus().GetState())
	jobID := jobResponse.GetJob().GetId()

	// We should not be able to delete jobs in an unknown state:
	updateJobRequest := beeremote.UpdateJobsRequest_builder{
		JobId:    new(jobID),
		Path:     testJobRequest.GetPath(),
		NewState: beeremote.UpdateJobsRequest_DELETED,
	}.Build()
	updateJobResponse, err := jobManager.UpdateJobs(updateJobRequest)
	require.NoError(t, err)
	assert.Equal(t, beeremote.Job_UNKNOWN, updateJobResponse.GetResults()[0].GetJob().GetStatus().GetState())

	// We should reject new jobs while there is a job in an unknown state:
	jobResponse, err = jobManager.SubmitJobRequest(testJobRequest, "")
	require.Error(t, err)
	assert.NotNil(t, jobResponse) // Should get back the job in an unknown state.

	// We should be able to cancel jobs in an unknown state once the WRs can be cancelled:
	expectedStatus.SetState(flex.Work_CANCELLED)
	expectedStatus.SetMessage("test expects a cancelled request")

	updateJobRequest = beeremote.UpdateJobsRequest_builder{
		JobId:    new(jobID),
		Path:     testJobRequest.GetPath(),
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	updateJobResponse, err = jobManager.UpdateJobs(updateJobRequest)
	require.NoError(t, err)
	assert.Equal(t, beeremote.Job_CANCELLED, updateJobResponse.GetResults()[0].GetJob().GetStatus().GetState())

	// Submit another jobs whose work requests cannot be scheduled and an error occurs cancelling
	// them so the overall job status is unknown:
	expectedStatus.SetState(flex.Work_UNKNOWN)
	expectedStatus.SetMessage("test expects the work request status is unknown")

	jobResponse, err = jobManager.SubmitJobRequest(testJobRequest, "")
	assert.Error(t, err)
	assert.Equal(t, beeremote.Job_UNKNOWN, jobResponse.GetJob().GetStatus().GetState())
	jobID = jobResponse.GetJob().GetId()

	// Even if we cannot contact the worker nodes to determine the WR statuses, we can still force
	// the job to be cancelled:
	updateJobRequest = beeremote.UpdateJobsRequest_builder{
		JobId:       new(jobID),
		Path:        testJobRequest.GetPath(),
		NewState:    beeremote.UpdateJobsRequest_CANCELLED,
		ForceUpdate: true,
	}.Build()

	updateJobResponse, err = jobManager.UpdateJobs(updateJobRequest)
	require.NoError(t, err)
	require.True(t, updateJobResponse.GetOk())
	assert.Equal(t, beeremote.Job_CANCELLED, updateJobResponse.GetResults()[0].GetJob().GetStatus().GetState())
}

func TestUpdateJobResults(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}
	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_SCHEDULED,
								Message: "test expects a scheduled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}

	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 15), 0644, false)

	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	testJobRequest := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test job 1",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
		RemoteStorageTarget: 1,
	}.Build()

	// Verify once all WRs are in the same terminal state the job state
	// transitions correctly:
	for _, expectedStatus := range []flex.Work_State{flex.Work_COMPLETED, flex.Work_CANCELLED} {

		js, err := jobManager.SubmitJobRequest(testJobRequest, "")
		require.NoError(t, err)

		// The first response should not finish the job:
		workResponse1 := flex.Work_builder{
			Path:      js.GetJob().GetRequest().GetPath(),
			JobId:     js.GetJob().GetId(),
			RequestId: "0",
			Status: flex.Work_Status_builder{
				State:   expectedStatus,
				Message: expectedStatus.String(),
			}.Build(),
			Parts: []*flex.Work_Part{},
		}.Build()

		err = jobManager.UpdateWork(workResponse1)
		require.NoError(t, err)

		getJobsRequest := beeremote.GetJobsRequest_builder{
			ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
				JobId: js.GetJob().GetId(),
				Path:  js.GetJob().GetRequest().GetPath(),
			}.Build(),
			IncludeWorkRequests: false,
			IncludeWorkResults:  true,
		}.Build()
		responses := make(chan *beeremote.GetJobsResponse, 1)
		err = jobManager.GetJobs(context.Background(), getJobsRequest, responses)
		require.NoError(t, err)
		resp := <-responses

		// Work result order is not guaranteed...
		for _, wr := range resp.GetResults()[0].GetWorkResults() {
			if wr.GetWork().GetRequestId() == "0" {
				require.Equal(t, expectedStatus, wr.GetWork().GetStatus().GetState())
			} else {
				require.Equal(t, flex.Work_SCHEDULED, wr.GetWork().GetStatus().GetState())
			}
		}
		require.Equal(t, beeremote.Job_SCHEDULED, resp.GetResults()[0].GetJob().GetStatus().GetState())

		// The second response should finish the job:
		workResponse2 := flex.Work_builder{
			Path:      js.GetJob().GetRequest().GetPath(),
			JobId:     js.GetJob().GetId(),
			RequestId: "1",
			Status: flex.Work_Status_builder{
				State:   expectedStatus,
				Message: expectedStatus.String(),
			}.Build(),
			Parts: []*flex.Work_Part{},
		}.Build()
		err = jobManager.UpdateWork(workResponse2)
		require.NoError(t, err)

		responses = make(chan *beeremote.GetJobsResponse, 1)
		err = jobManager.GetJobs(context.Background(), getJobsRequest, responses)
		require.NoError(t, err)
		resp = <-responses
		require.Equal(t, expectedStatus, resp.GetResults()[0].GetWorkResults()[0].GetWork().GetStatus().GetState())
		require.Equal(t, expectedStatus, resp.GetResults()[0].GetWorkResults()[1].GetWork().GetStatus().GetState())
		switch expectedStatus {
		case flex.Work_COMPLETED:
			require.Equal(t, beeremote.Job_COMPLETED, resp.GetResults()[0].GetJob().GetStatus().GetState())
		case flex.Work_CANCELLED:
			require.Equal(t, beeremote.Job_CANCELLED, resp.GetResults()[0].GetJob().GetStatus().GetState())
		default:
			require.Fail(t, "received an unexpected status", "likely the test needs to be updated to add a new status compare the job status against")
		}

	}

	// Test if all WRs are in a terminal state but there is a mismatch the job
	// state is unknown:
	js, err := jobManager.SubmitJobRequest(testJobRequest, "")
	require.NoError(t, err)

	workResult1 := flex.Work_builder{
		Path:      js.GetJob().GetRequest().GetPath(),
		JobId:     js.GetJob().GetId(),
		RequestId: "0",
		Status: flex.Work_Status_builder{
			State:   flex.Work_COMPLETED,
			Message: flex.Work_COMPLETED.String(),
		}.Build(),
		Parts: []*flex.Work_Part{},
	}.Build()

	workResult2 := flex.Work_builder{
		Path:      js.GetJob().GetRequest().GetPath(),
		JobId:     js.GetJob().GetId(),
		RequestId: "1",
		Status: flex.Work_Status_builder{
			State:   flex.Work_CANCELLED,
			Message: flex.Work_CANCELLED.String(),
		}.Build(),
		Parts: []*flex.Work_Part{},
	}.Build()

	err = jobManager.UpdateWork(workResult1)
	require.NoError(t, err)
	err = jobManager.UpdateWork(workResult2)
	require.NoError(t, err)

	getJobsRequest := beeremote.GetJobsRequest_builder{
		ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
			JobId: js.GetJob().GetId(),
			Path:  js.GetJob().GetRequest().GetPath(),
		}.Build(),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()

	responses := make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobsRequest, responses)
	require.NoError(t, err)
	resp := <-responses
	require.Equal(t, beeremote.Job_UNKNOWN, resp.GetResults()[0].GetJob().GetStatus().GetState())

}

// TestUpdateWorkIgnoresTerminalStateJob verifies that a late-arriving COMPLETED work result does
// not re-trigger job completion on an already-cancelled job. The work result should be persisted
// for inspection but the job state must remain CANCELLED.
func TestUpdateWorkIgnoresTerminalStateJob(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}
	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_SCHEDULED,
								Message: "test expects a scheduled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}

	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 15), 0644, false)

	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	testJobRequest := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test job terminal guard",
		Priority:            3,
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
		RemoteStorageTarget: 1,
	}.Build()

	js, err := jobManager.SubmitJobRequest(testJobRequest, "")
	require.NoError(t, err)

	jobID := js.GetJob().GetId()
	jobPath := js.GetJob().GetRequest().GetPath()

	// Move the job to CANCELLED by sending CANCELLED results for both work requests.
	for _, reqID := range []string{"0", "1"} {
		err = jobManager.UpdateWork(flex.Work_builder{
			Path:      jobPath,
			JobId:     jobID,
			RequestId: reqID,
			Status: flex.Work_Status_builder{
				State:   flex.Work_CANCELLED,
				Message: "cancelled",
			}.Build(),
			Parts: []*flex.Work_Part{},
		}.Build())
		require.NoError(t, err)
	}

	// Verify the job is CANCELLED.
	getJobsRequest := beeremote.GetJobsRequest_builder{
		ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
			JobId: jobID,
			Path:  jobPath,
		}.Build(),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()
	responses := make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobsRequest, responses)
	require.NoError(t, err)
	resp := <-responses
	require.Equal(t, beeremote.Job_CANCELLED, resp.GetResults()[0].GetJob().GetStatus().GetState())
	cancelledMessage := resp.GetResults()[0].GetJob().GetStatus().GetMessage()

	// Now send a late-arriving COMPLETED result for request "0" (simulates Sync journal replay).
	err = jobManager.UpdateWork(flex.Work_builder{
		Path:      jobPath,
		JobId:     jobID,
		RequestId: "0",
		Status: flex.Work_Status_builder{
			State:   flex.Work_COMPLETED,
			Message: "all parts of this work request are completed",
		}.Build(),
		Parts: []*flex.Work_Part{},
	}.Build())
	require.NoError(t, err, "UpdateWork should return nil for terminal state jobs")

	// Verify the job is STILL CANCELLED and the status message is unchanged.
	responses = make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobsRequest, responses)
	require.NoError(t, err)
	resp = <-responses
	require.Equal(t, beeremote.Job_CANCELLED, resp.GetResults()[0].GetJob().GetStatus().GetState(),
		"job state must remain CANCELLED after a late-arriving COMPLETED work result")
	require.Equal(t, cancelledMessage, resp.GetResults()[0].GetJob().GetStatus().GetMessage(),
		"job status message should not change after a late-arriving work result")

	// Verify the work result WAS persisted on the job for inspection.
	for _, wr := range resp.GetResults()[0].GetWorkResults() {
		if wr.GetWork().GetRequestId() == "0" {
			require.Equal(t, flex.Work_COMPLETED, wr.GetWork().GetStatus().GetState(),
				"the late-arriving work result should be persisted for inspection")
		}
	}
}

func TestUpdateJobsCancelsFailedBuilderJob(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}
	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_SCHEDULED,
								Message: "test expects a scheduled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}

	mountPoint := filesystem.NewMockFS()
	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	mockRST, ok := workerManager.RemoteStorageTargets[1].(*rst.MockClient)
	require.True(t, ok)

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	builderRequest := beeremote.JobRequest_builder{
		Path:                "/test/builder",
		Name:                "builder job",
		Priority:            3,
		RemoteStorageTarget: 1,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/test/builder",
				RemoteStorageTarget: 1,
				Download:            true,
				RemotePath:          "remote/test/builder",
			}.Build(),
		}.Build(),
	}.Build()

	mockRST.On("GenerateWorkRequests", mock.MatchedBy(func(job *beeremote.Job) bool {
		return job.GetRequest().HasBuilder() &&
			job.GetRequest().GetPath() == builderRequest.GetPath() &&
			job.GetRequest().GetRemoteStorageTarget() == builderRequest.GetRemoteStorageTarget()
	}), 0).Return([]*flex.WorkRequest{
		flex.WorkRequest_builder{
			JobId:               "ignored-by-worker-manager",
			RequestId:           "0",
			Path:                builderRequest.GetPath(),
			RemoteStorageTarget: 1,
			Mock:                flex.MockJob_builder{}.Build(),
		}.Build(),
	}, nil, nil).Once()

	jobResponse, err := jobManager.SubmitJobRequest(builderRequest, "")
	require.NoError(t, err)
	require.NotNil(t, jobResponse)

	jobID := jobResponse.GetJob().GetId()
	const failedMessage = "job builder failed to complete bulk operation(s): bulk restore session failed"
	// A builder job is completed through CompleteJobBuilderRequest, not CompleteWorkRequests, so
	// the provider also gets the callback that releases the jobs its bulk operations reserved.
	mockRST.On("CompleteJobBuilderRequest", mock.MatchedBy(func(job *beeremote.Job) bool {
		return job.GetId() == jobID && job.GetRequest().HasBuilder()
	}), mock.MatchedBy(func(workResults []*flex.Work) bool {
		return len(workResults) == 1 &&
			workResults[0].GetRequestId() == "0" &&
			workResults[0].GetStatus().GetState() == flex.Work_FAILED
	}), true).Return(nil).Once()

	workResult := flex.Work_builder{
		Path:      builderRequest.GetPath(),
		JobId:     jobID,
		RequestId: "0",
		Status: flex.Work_Status_builder{
			State:   flex.Work_FAILED,
			Message: failedMessage,
		}.Build(),
		Parts: []*flex.Work_Part{},
	}.Build()

	err = jobManager.UpdateWork(workResult)
	require.NoError(t, err)

	getJobsRequest := beeremote.GetJobsRequest_builder{
		ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
			JobId: jobID,
			Path:  builderRequest.GetPath(),
		}.Build(),
		IncludeWorkRequests: false,
		IncludeWorkResults:  true,
	}.Build()
	responses := make(chan *beeremote.GetJobsResponse, 1)
	err = jobManager.GetJobs(context.Background(), getJobsRequest, responses)
	require.NoError(t, err)
	getJobsResponse := <-responses
	require.Equal(t, beeremote.Job_FAILED, getJobsResponse.GetResults()[0].GetJob().GetStatus().GetState())
	storedWork := getJobsResponse.GetResults()[0].GetWorkResults()[0].GetWork()
	require.Equal(t, flex.Work_FAILED, storedWork.GetStatus().GetState())
	require.Equal(t, failedMessage, storedWork.GetStatus().GetMessage())

	updateJobRequest := beeremote.UpdateJobsRequest_builder{
		JobId:    new(jobID),
		Path:     builderRequest.GetPath(),
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	updateJobResponse, err := jobManager.UpdateJobs(updateJobRequest)
	require.NoError(t, err)
	require.True(t, updateJobResponse.GetOk())
	require.Equal(t, beeremote.Job_CANCELLED, updateJobResponse.GetResults()[0].GetJob().GetStatus().GetState())

	mockRST.AssertExpectations(t)
}

func TestSubmitJobRequestSentinelErrorHandling(t *testing.T) {
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err, "error setting up for test")
	defer cleanupPathDBPath(t)

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)
	workerMgrConfig := workermgr.Config{}
	workerConfigs := []worker.Config{
		{
			ID:                  "0",
			Name:                "test-node-0",
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{
				Expectations: []worker.MockExpectation{
					{
						MethodName: "connect",
						ReturnArgs: []any{false, nil},
					},
					{
						MethodName: "SubmitWork",
						Args:       []any{mock.Anything},
						ReturnArgs: []any{
							flex.Work_Status_builder{
								State:   flex.Work_SCHEDULED,
								Message: "test expects a scheduled request",
							}.Build(),
							nil,
						},
					},
					{
						MethodName: "disconnect",
						ReturnArgs: []any{nil},
					},
				},
			},
		},
	}

	mountPoint := filesystem.NewMockFS()
	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	workerManager, err := workermgr.NewManager(context.Background(), log, workerMgrConfig, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobMgrConfig := Config{
		PathDBPath: tmpPathDBPath,
	}

	jobManager := NewManager(log, jobMgrConfig, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())

	baseTestJobRequest := &beeremote.JobRequest{
		Path:     "/test/myfile",
		Name:     "test job 1",
		Priority: 3,
		Type: &beeremote.JobRequest_Mock{
			Mock: &flex.MockJob{NumTestSegments: 4},
		},
		RemoteStorageTarget: 1,
	}

	// Test already completed job request and verify database is updated
	testAlreadyCompleteJobRequest := proto.Clone(baseTestJobRequest).(*beeremote.JobRequest)
	testAlreadyCompleteJobRequest.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
		State:   beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE,
		Message: time.Now().String(),
	})
	result, err := jobManager.SubmitJobRequest(testAlreadyCompleteJobRequest, "")
	require.ErrorIs(t, err, rst.ErrJobAlreadyComplete)
	assert.NotEmpty(t, result.Job.Status.GetMessage()) // verifies database update
	require.NotNil(t, result)

	// Test already offloaded job request and verify database is updated
	testAlreadyOffloadedJobRequest := proto.Clone(baseTestJobRequest).(*beeremote.JobRequest)
	testAlreadyOffloadedJobRequest.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
		State: beeremote.JobRequest_GenerationStatus_ALREADY_OFFLOADED,
	})
	result, err = jobManager.SubmitJobRequest(testAlreadyOffloadedJobRequest, "")
	assert.NotEmpty(t, result.Job.Status.GetMessage()) // verifies database update
	require.ErrorIs(t, err, rst.ErrJobAlreadyOffloaded)
	require.NotNil(t, result)

	// Test job request already exists.
	// Repeat same job request twice without updating any of the work requests and verify job already exists
	testAlreadyExistJobRequest := proto.Clone(baseTestJobRequest).(*beeremote.JobRequest)
	testAlreadyExistJobRequest.SetPath("/test/myfile2")
	result, err = jobManager.SubmitJobRequest(testAlreadyExistJobRequest, "")
	require.Nil(t, err)
	require.NotNil(t, result)
	result, err = jobManager.SubmitJobRequest(testAlreadyExistJobRequest, "")
	require.ErrorIs(t, err, rst.ErrJobAlreadyExists)
	require.NotNil(t, result)

	// Test an active job for the same RST but a different remote path. The jobs do not move the same
	// object, so the caller must not be told the job already exists. The block clears when the
	// active job finishes, so the error must be the retryable one.
	testOtherRemotePathJobRequest := proto.Clone(testAlreadyExistJobRequest).(*beeremote.JobRequest)
	testOtherRemotePathJobRequest.GetMock().SetCfg(flex.JobRequestCfg_builder{RemotePath: "other-key"}.Build())
	result, err = jobManager.SubmitJobRequest(testOtherRemotePathJobRequest, "")
	require.ErrorIs(t, err, rst.ErrJobBlockedByActiveJob)
	require.NotErrorIs(t, err, rst.ErrJobAlreadyExists)
	require.NotNil(t, result)

	// Test job request with failed-precondition. This should be distinguished from job request
	// submissions that fails with failed-precondition where GenerateWorkRequests() returns an
	// ErrJobFailedPrecondition error.
	testFailedPreconditionJobRequest := proto.Clone(baseTestJobRequest).(*beeremote.JobRequest)
	testFailedPreconditionJobRequest.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
		State: beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
	})
	result, err = jobManager.SubmitJobRequest(testFailedPreconditionJobRequest, "")
	require.Equal(t, result.Job.Status.State, beeremote.Job_CANCELLED)
	require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
	require.NotNil(t, result)

	// A builder that has no provider for a path, because the file has no rstIds or names one that
	// does not exist, builds the request without a client. Remote must record it as a job carrying
	// the error rather than reject it, so the user can see why the path was not synced.
	noClientCfg := flex.JobRequestCfg_builder{Path: "/test/no-rst", RemotePath: "key"}.Build()
	testNoClientJobRequest := rst.BuildJobRequestWithFailedPrecondition(nil, noClientCfg, "stub file is not readable")
	result, err = jobManager.SubmitJobRequest(testNoClientJobRequest, "")
	require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
	require.NotNil(t, result)
	require.Equal(t, beeremote.Job_CANCELLED, result.Job.Status.State)
	require.Contains(t, result.Job.Status.GetMessage(), "stub file is not readable")
	require.Zero(t, result.Job.Request.GetRemoteStorageTarget())

	// Test an error is creating job request that is not a failed-precondition.
	testFailedJobRequest := proto.Clone(baseTestJobRequest).(*beeremote.JobRequest)
	testFailedJobRequest.Type = &beeremote.JobRequest_Mock{
		Mock: &flex.MockJob{ShouldFail: true},
	}
	result, err = jobManager.SubmitJobRequest(testFailedJobRequest, "")
	require.NotNil(t, err)
	require.Equal(t, result.Job.Status.State, beeremote.Job_FAILED)
}

// newObserverManager creates a minimal Manager backed by an observer logger and
// noop OTel metrics — enough to test recordJobTerminal and defer-based recording.
// Do not call other Manager methods from tests that use this helper; fields like
// workerManager are nil and will panic if accessed.
func newObserverManager(t *testing.T) (*Manager, *observer.ObservedLogs) {
	t.Helper()
	core, observed := observer.New(zapcore.DebugLevel)
	noopMeter := noop.NewMeterProvider().Meter("test")
	jobRequests, err := noopMeter.Int64Counter("test.requests")
	require.NoError(t, err)
	jobTerminal, err := noopMeter.Int64Counter("test.terminal")
	require.NoError(t, err)
	jobDuration, err := noopMeter.Float64Histogram("test.duration")
	require.NoError(t, err)
	jobActive, err := noopMeter.Int64Counter("test.active")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &Manager{
		log:       &logger.Logger{Logger: zap.New(core)},
		ctx:       ctx,
		ctxCancel: cancel,
		metrics: managerMetrics{
			jobRequests: jobRequests,
			jobTerminal: jobTerminal,
			jobDuration: jobDuration,
			jobActive:   jobActive,
		},
	}, observed
}

// TestTerminalStateLogLevels verifies that the full chain from beeremote.Job_State
// through jobStateString into recordJobTerminal emits the correct log level
// and preserves the state field for each terminal state.
func TestTerminalStateLogLevels(t *testing.T) {
	tests := []struct {
		state         beeremote.Job_State
		expectedLevel zapcore.Level
	}{
		{beeremote.Job_FAILED, zapcore.WarnLevel},
		{beeremote.Job_UNKNOWN, zapcore.WarnLevel},
		{beeremote.Job_CANCELLED, zapcore.InfoLevel},
		{beeremote.Job_COMPLETED, zapcore.DebugLevel},
		{beeremote.Job_OFFLOADED, zapcore.DebugLevel},
	}

	for _, tt := range tests {
		t.Run(tt.state.String(), func(t *testing.T) {
			m, observed := newObserverManager(t)
			testJob := &Job{
				Job: beeremote.Job_builder{
					Request: &beeremote.JobRequest{},
					Status:  beeremote.Job_Status_builder{}.Build(),
				}.Build(),
			}
			stateStr := jobStateString(tt.state)
			m.recordJobTerminal(testJob, stateStr)
			logs := observed.All()
			require.Len(t, logs, 1)
			assert.Equal(t, tt.expectedLevel, logs[0].Level)
			assert.Equal(t, "job reached terminal state", logs[0].Message)
			assert.Equal(t, stateStr, logs[0].ContextMap()["state"])
		})
	}
}

// TestNoDoubleRecordOnAlreadyTerminal verifies that the defer guard in
// updateJobState skips recording when the job's initial state is already
// terminal. Tests DELETED updates (which require no workerManager) across all
// five terminal starting states. Force-cancel (COMPLETED → CANCELLED) exercises
// workerManager and is covered by the integration tests instead.
func TestNoDoubleRecordOnAlreadyTerminal(t *testing.T) {
	// CANCELLED, COMPLETED, OFFLOADED are "clean" terminal states: DELETED succeeds.
	for _, startState := range []beeremote.Job_State{
		beeremote.Job_CANCELLED,
		beeremote.Job_COMPLETED,
		beeremote.Job_OFFLOADED,
	} {
		t.Run(startState.String()+"_deleted", func(t *testing.T) {
			m, observed := newObserverManager(t)
			testJob := &Job{
				Job: beeremote.Job_builder{
					Request: &beeremote.JobRequest{},
					Status:  beeremote.Job_Status_builder{State: startState}.Build(),
				}.Build(),
			}
			// COMPLETED/OFFLOADED require forceUpdate to bypass the early "already done" return.
			forceUpdate := startState == beeremote.Job_COMPLETED || startState == beeremote.Job_OFFLOADED
			success, safeToDelete, msg, _ := m.updateJobState("", testJob, beeremote.UpdateJobsRequest_DELETED, forceUpdate, false)
			assert.True(t, success)
			assert.True(t, safeToDelete)
			// Empty message confirms the DELETED code path was taken, not an early-
			// return from another branch (e.g., the already-cancelled guard).
			assert.Empty(t, msg)
			// State must remain unchanged after marking for deletion.
			assert.Equal(t, startState, testJob.GetStatus().GetState())
			assert.Equal(t, 0, observed.Len(), "no log for terminal → terminal transition")

			// Also verify jobActive counter stays zero: terminal → terminal must never increment.
			mc, reader, cleanup := newCountingManager(t)
			defer cleanup()
			testJob2 := &Job{
				Job: beeremote.Job_builder{
					Request: &beeremote.JobRequest{},
					Status:  beeremote.Job_Status_builder{State: startState}.Build(),
				}.Build(),
			}
			mc.updateJobState("", testJob2, beeremote.UpdateJobsRequest_DELETED, forceUpdate, false)
			counts := jobActiveValues(t, reader)
			for k, v := range counts {
				assert.Equal(t, int64(0), v, "terminal → terminal must not increment jobActive; unexpected increment for key %v", k)
			}
		})
	}

	// FAILED and UNKNOWN require user intervention: DELETED is rejected and the
	// state is preserved.
	for _, startState := range []beeremote.Job_State{beeremote.Job_FAILED, beeremote.Job_UNKNOWN} {
		t.Run(startState.String()+"_delete_rejected", func(t *testing.T) {
			m, observed := newObserverManager(t)
			testJob := &Job{
				Job: beeremote.Job_builder{
					Request: &beeremote.JobRequest{},
					Status:  beeremote.Job_Status_builder{State: startState}.Build(),
				}.Build(),
			}
			success, safeToDelete, _, _ := m.updateJobState("", testJob, beeremote.UpdateJobsRequest_DELETED, false, false)
			assert.False(t, success)
			assert.False(t, safeToDelete)
			assert.Equal(t, startState, testJob.GetStatus().GetState())
			assert.Equal(t, 0, observed.Len(), "no log when delete is rejected for a terminal job")

			// Also verify jobActive counter stays zero: rejected delete must never increment.
			mc, reader, cleanup := newCountingManager(t)
			defer cleanup()
			testJob2 := &Job{
				Job: beeremote.Job_builder{
					Request: &beeremote.JobRequest{},
					Status:  beeremote.Job_Status_builder{State: startState}.Build(),
				}.Build(),
			}
			mc.updateJobState("", testJob2, beeremote.UpdateJobsRequest_DELETED, false, false)
			counts := jobActiveValues(t, reader)
			for k, v := range counts {
				assert.Equal(t, int64(0), v, "rejected delete must not increment jobActive; unexpected increment for key %v", k)
			}
		})
	}
}

// TestUpdateJobStateDeferFiresOnTerminalTransition is a direct unit test for the
// defer in updateJobState: verifies that recordJobTerminal (and thus the
// jobTerminal counter) is called exactly once when the job transitions from a
// non-terminal state to a terminal state. This catches bugs where the defer guard
// condition is accidentally inverted or the defer itself is removed.
func TestUpdateJobStateDeferFiresOnTerminalTransition(t *testing.T) {
	// connect + disconnect only: no UpdateWork expectations needed because
	// UpdateJob with empty WorkResults iterates over nothing and succeeds without
	// contacting any worker node.
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	m, reader, cleanup := newFullCountingManager(t, workerConfigs, []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}, filesystem.NewMockFS(), Config{})
	defer cleanup()

	// Pre-insert a SCHEDULED (non-terminal) job with no work requests so that
	// workerManager.UpdateJob succeeds without any mock worker calls.
	_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/scheduled")
	require.NoError(t, err)
	entry.Value = map[string]*Job{
		"job-1": {
			Job: beeremote.Job_builder{
				Id:      "job-1",
				Request: beeremote.JobRequest_builder{Path: "/test/scheduled", RemoteStorageTarget: 1, Mock: flex.MockJob_builder{}.Build()}.Build(),
				Status:  beeremote.Job_Status_builder{State: beeremote.Job_SCHEDULED}.Build(),
			}.Build(),
			WorkResults: map[string]worker.WorkResult{},
		},
	}
	require.NoError(t, commit())

	req := beeremote.UpdateJobsRequest_builder{
		Path:     "/test/scheduled",
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	resp, err := m.UpdateJobs(req)
	require.NoError(t, err)
	require.True(t, resp.GetOk(), resp.GetMessage())
	assert.Equal(t, beeremote.Job_CANCELLED, resp.GetResults()[0].GetJob().GetStatus().GetState())

	// recordJobTerminal must have been called exactly once: SCHEDULED → CANCELLED
	// is a non-terminal → terminal transition, which is the defer's trigger condition.
	termCounts := jobTerminalValues(t, reader)
	assert.Equal(t, int64(1), termCounts[counterKey{"cancelled", 1}], "recordJobTerminal must fire once for SCHEDULED → CANCELLED transition")
}

// TestJobStateString pins every beeremote.Job_State enum value to its expected
// metric label. A missing case here will catch proto enum additions before they
// silently accumulate under "unknown" in production metrics.
func TestJobStateString(t *testing.T) {
	tests := []struct {
		state    beeremote.Job_State
		expected string
	}{
		{beeremote.Job_UNSPECIFIED, "unspecified"},
		{beeremote.Job_UNKNOWN, "unknown"},
		{beeremote.Job_UNASSIGNED, "unassigned"},
		{beeremote.Job_SCHEDULED, "scheduled"},
		{beeremote.Job_RUNNING, "running"},
		{beeremote.Job_ERROR, "error"},
		{beeremote.Job_COMPLETED, "completed"},
		{beeremote.Job_OFFLOADED, "offloaded"},
		{beeremote.Job_CANCELLED, "cancelled"},
		{beeremote.Job_FAILED, "failed"},
		// Unrecognized values fall through to "unrecognized".
		{beeremote.Job_State(9999), "unrecognized"},
	}
	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			assert.Equal(t, tt.expected, jobStateString(tt.state))
		})
	}
}

// newCountingManager creates a Manager backed by a real Badger pathStore and a
// real OTel ManualReader, suitable for verifying counter behavior. It does NOT
// start the manager or wire up a workerManager — callers must only invoke methods
// that do not dereference workerManager. Safe paths: updateJobState with DELETED
// (terminal initial state) and CANCELLED→CANCELLED no-op. Unsafe: any cancel/update
// path that reaches workerManager.UpdateJob or workerManager.RemoteStorageTargets.
func newCountingManager(t *testing.T) (*Manager, *sdkmetric.ManualReader, func()) {
	t.Helper()
	tmpPath, cleanupPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	meter := mp.Meter("job")
	jobTerminal, err := meter.Int64Counter("remote.job.terminal")
	require.NoError(t, err)
	jobDuration, err := meter.Float64Histogram("remote.job.duration")
	require.NoError(t, err)
	jobActive, err := meter.Int64Counter("remote.job.active")
	require.NoError(t, err)

	pathDBOpts := badger.DefaultOptions(tmpPath).WithLogger(nil)
	pathStore, closeDB, err := kvstore.NewMapStore[map[string]*Job](pathDBOpts)
	require.NoError(t, err)

	noopMeter := noop.NewMeterProvider().Meter("noop")
	jobRequests, err := noopMeter.Int64Counter("noop.requests")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		log:       &logger.Logger{Logger: zap.NewNop()},
		ctx:       ctx,
		ctxCancel: cancel,
		pathStore: pathStore,
		metrics: managerMetrics{
			jobRequests: jobRequests,
			jobTerminal: jobTerminal,
			jobDuration: jobDuration,
			jobActive:   jobActive,
		},
		releaseUnusedFileLockFn: func(string, map[string]*Job) (bool, error) { return false, nil },
	}

	cleanup := func() {
		cancel()
		require.NoError(t, mp.Shutdown(context.Background()))
		require.NoError(t, closeDB())
		cleanupPath(t)
	}
	return m, reader, cleanup
}

// jobActiveValues collects metric data and returns a map of (state, rstID) → cumulative value
// for the beeremote.job.active counter (counts state entries, never decrements).
func jobActiveValues(t *testing.T, reader *sdkmetric.ManualReader) map[counterKey]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	result := make(map[counterKey]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "remote.job.active" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "remote.job.active should be a Sum[int64] (Counter)")
			for _, dp := range data.DataPoints {
				s, _ := dp.Attributes.Value(attrState)
				r, _ := dp.Attributes.Value(attrRSTID)
				result[counterKey{s.AsString(), int(r.AsInt64())}] = dp.Value
			}
		}
	}
	return result
}

// jobTerminalValues collects metric data and returns a map of (state, rstID) → cumulative value
// for the beeremote.job.terminal counter (incremented by recordJobTerminal).
func jobTerminalValues(t *testing.T, reader *sdkmetric.ManualReader) map[counterKey]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	result := make(map[counterKey]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "remote.job.terminal" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "remote.job.terminal should be a Sum[int64] (Counter)")
			for _, dp := range data.DataPoints {
				s, _ := dp.Attributes.Value(attrState)
				r, _ := dp.Attributes.Value(attrRSTID)
				result[counterKey{s.AsString(), int(r.AsInt64())}] = dp.Value
			}
		}
	}
	return result
}

// TestJobCounterOnDelete verifies that deleting a terminal job does not affect
// jobActive (terminal jobs are never tracked) (scenarios 13 and 14).
func TestJobCounterOnDelete(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state beeremote.Job_State
	}{
		{"completed", beeremote.Job_COMPLETED},
		{"cancelled", beeremote.Job_CANCELLED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, reader, cleanup := newCountingManager(t)
			defer cleanup()

			// Insert a terminal job directly into the store.
			_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/file")
			require.NoError(t, err)
			entry.Value = map[string]*Job{
				"job-1": {
					Job: beeremote.Job_builder{
						Id:      "job-1",
						Request: beeremote.JobRequest_builder{Path: "/test/file", RemoteStorageTarget: 1}.Build(),
						Status:  beeremote.Job_Status_builder{State: tc.state}.Build(),
					}.Build(),
				},
			}
			require.NoError(t, commit())

			// Delete the job.
			req := beeremote.UpdateJobsRequest_builder{
				Path:        "/test/file",
				NewState:    beeremote.UpdateJobsRequest_DELETED,
				ForceUpdate: true,
			}.Build()
			resp, err := m.UpdateJobs(req)
			require.NoError(t, err)
			require.True(t, resp.GetOk(), resp.GetMessage())

			stateStr := jobStateString(tc.state)
			counts := jobActiveValues(t, reader)
			assert.Equal(t, int64(0), counts[counterKey{stateStr, 1}], "terminal job never tracked; counter must stay zero after delete")
		})
	}
}

// TestJobCounterNoopTransitions verifies that operations that do not change job
// state do not modify the counter (scenarios 15 and 16).
func TestJobCounterNoopTransitions(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       beeremote.Job_State
		newState    beeremote.UpdateJobsRequest_NewState
		forceUpdate bool
	}{
		// Already cancelled + no force → returned as success with a warning; state unchanged.
		{"cancelled_noop", beeremote.Job_CANCELLED, beeremote.UpdateJobsRequest_CANCELLED, false},
		// Completed + no force cancel → ok=true but state unchanged (not a semantic rejection).
		{"completed_cancel_noop", beeremote.Job_COMPLETED, beeremote.UpdateJobsRequest_CANCELLED, false},
		// Offloaded + no force cancel → ok=true but state unchanged.
		{"offloaded_cancel_noop", beeremote.Job_OFFLOADED, beeremote.UpdateJobsRequest_CANCELLED, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, reader, cleanup := newCountingManager(t)
			defer cleanup()

			_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/file")
			require.NoError(t, err)
			entry.Value = map[string]*Job{
				"job-1": {
					Job: beeremote.Job_builder{
						Id:      "job-1",
						Request: beeremote.JobRequest_builder{Path: "/test/file", RemoteStorageTarget: 1}.Build(),
						Status:  beeremote.Job_Status_builder{State: tc.state}.Build(),
					}.Build(),
				},
			}
			require.NoError(t, commit())

			stateStr := jobStateString(tc.state)

			req := beeremote.UpdateJobsRequest_builder{
				Path:        "/test/file",
				NewState:    tc.newState,
				ForceUpdate: tc.forceUpdate,
			}.Build()
			resp, err := m.UpdateJobs(req)
			require.NoError(t, err)
			assert.True(t, resp.GetOk(), "no-op update should return ok=true")
			require.Len(t, resp.GetResults(), 1)
			assert.Equal(t, tc.state, resp.GetResults()[0].GetJob().GetStatus().GetState(), "job state must not change for a no-op transition")

			counts := jobActiveValues(t, reader)
			assert.Equal(t, int64(0), counts[counterKey{stateStr, 1}], "terminal job never tracked; counter must stay zero for no-op transition")

			termCounts := jobTerminalValues(t, reader)
			assert.Equal(t, int64(0), termCounts[counterKey{stateStr, 1}], "recordJobTerminal must not fire for no-op transition (initialState is already terminal)")
		})
	}

}

// TestJobCounterRSTIsolation verifies that counters for different RST IDs never
// bleed into each other (scenario 18).
func TestJobCounterRSTIsolation(t *testing.T) {
	m, reader, cleanup := newCountingManager(t)
	defer cleanup()

	addJob := func(path, id string, rstID uint32, state beeremote.Job_State) {
		_, entry, commit, err := m.pathStore.CreateAndLockEntry(path)
		if err == kvstore.ErrEntryAlreadyExistsInDB {
			entry, commit, err = m.pathStore.GetAndLockEntry(path)
		}
		require.NoError(t, err)
		if entry.Value == nil {
			entry.Value = make(map[string]*Job)
		}
		entry.Value[id] = &Job{
			Job: beeremote.Job_builder{
				Id:      id,
				Request: beeremote.JobRequest_builder{Path: path, RemoteStorageTarget: rstID}.Build(),
				Status:  beeremote.Job_Status_builder{State: state}.Build(),
			}.Build(),
		}
		require.NoError(t, commit())
		stateStr := jobStateString(state)
		if !isTerminalState(state) {
			m.metrics.jobActive.Add(context.Background(), +1, metric.WithAttributes(attrState.String(stateStr), attrRSTID.Int(int(rstID))))
		}
	}

	addJob("/a", "j1", 1, beeremote.Job_SCHEDULED)
	addJob("/b", "j2", 1, beeremote.Job_SCHEDULED)
	addJob("/c", "j3", 2, beeremote.Job_COMPLETED)

	counts := jobActiveValues(t, reader)
	assert.Equal(t, int64(2), counts[counterKey{"scheduled", 1}])
	assert.Equal(t, int64(0), counts[counterKey{"completed", 2}], "terminal job never tracked")
	assert.Equal(t, int64(0), counts[counterKey{"scheduled", 2}], "RST 2 should have no scheduled jobs")
	assert.Equal(t, int64(0), counts[counterKey{"completed", 1}], "RST 1 should have no completed jobs")

	// Delete the RST-2 completed job via the production UpdateJobs path and
	// verify RST-1 counters are unaffected. ForceUpdate bypasses the "don't
	// delete completed jobs" guard.
	delResp, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
		Path:        "/c",
		NewState:    beeremote.UpdateJobsRequest_DELETED,
		ForceUpdate: true,
	}.Build())
	require.NoError(t, err)
	require.True(t, delResp.GetOk(), delResp.GetMessage())

	counts = jobActiveValues(t, reader)
	assert.Equal(t, int64(2), counts[counterKey{"scheduled", 1}], "RST 1 scheduled count unchanged after RST 2 deletion")
	assert.Equal(t, int64(0), counts[counterKey{"completed", 2}], "RST 2 completed count never tracked")
	assert.Equal(t, int64(0), counts[counterKey{"completed", 1}], "RST 1 completed count must still be zero (no cross-RST bleed)")
}

// TestJobCounterOnSubmitAndWork verifies counter behavior across the full
// SubmitJobRequest → UpdateWork lifecycle (scenarios 1, 6, 7, 8, 9).
func TestJobCounterOnSubmitAndWork(t *testing.T) {
	for _, tc := range []struct {
		name          string
		workState     flex.Work_State
		expectedState beeremote.Job_State
	}{
		{"completed", flex.Work_COMPLETED, beeremote.Job_COMPLETED},
		{"cancelled", flex.Work_CANCELLED, beeremote.Job_CANCELLED},
		{"failed", flex.Work_FAILED, beeremote.Job_FAILED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workerConfigs := []worker.Config{{
				ID:                  "0",
				Name:                "test-node-0",
				Type:                worker.Mock,
				MaxReconnectBackOff: 5,
				MockConfig: worker.MockConfig{
					Expectations: []worker.MockExpectation{
						{MethodName: "connect", ReturnArgs: []any{false, nil}},
						{
							MethodName: "SubmitWork",
							Args:       []any{mock.Anything},
							ReturnArgs: []any{
								flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil,
							},
						},
						{MethodName: "disconnect", ReturnArgs: []any{nil}},
					},
				},
			}}
			mountPoint := filesystem.NewMockFS()
			mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)
			m, reader, cleanup := newFullCountingManager(t, workerConfigs, []*flex.RemoteStorageTarget{
				flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
			}, mountPoint, Config{})
			defer cleanup()

			jr := beeremote.JobRequest_builder{
				Path:                "/test/myfile",
				Name:                "test",
				Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
				RemoteStorageTarget: 1,
			}.Build()

			// Baseline: all counters start at zero.
			counts := jobActiveValues(t, reader)
			assert.Equal(t, int64(0), counts[counterKey{"scheduled", 1}], "baseline: counter must start at zero")

			js, err := m.SubmitJobRequest(jr, "")
			require.NoError(t, err)

			// After submit: job +1 scheduled; both WRs active as scheduled.
			counts = jobActiveValues(t, reader)
			assert.Equal(t, int64(1), counts[counterKey{"scheduled", 1}], "job should be counted as scheduled after submit")
			workActive := workActiveValues(t, reader)
			assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "both WRs should be active as scheduled after submit")

			// Send first work result — job should still be scheduled (not all WRs done).
			require.NoError(t, m.UpdateWork(flex.Work_builder{
				Path: js.GetJob().GetRequest().GetPath(), JobId: js.GetJob().GetId(), RequestId: "0",
				Status: flex.Work_Status_builder{State: tc.workState}.Build(), Parts: []*flex.Work_Part{},
			}.Build()))

			counts = jobActiveValues(t, reader)
			assert.Equal(t, int64(1), counts[counterKey{"scheduled", 1}], "job should still be scheduled after first WR")
			workActive = workActiveValues(t, reader)
			assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "WorkActive is monotonic; stays at 2 after first WR completes")
			workTerm0 := workTerminalValues(t, reader)
			assert.Equal(t, int64(1), workTerm0[counterKey{workermgr.WorkStateString(tc.workState), 1}], "after WR 0: WorkTerminal{%s} == 1", workermgr.WorkStateString(tc.workState))

			// Send second (final) work result — job transitions to terminal; no longer tracked.
			require.NoError(t, m.UpdateWork(flex.Work_builder{
				Path: js.GetJob().GetRequest().GetPath(), JobId: js.GetJob().GetId(), RequestId: "1",
				Status: flex.Work_Status_builder{State: tc.workState}.Build(), Parts: []*flex.Work_Part{},
			}.Build()))

			expectedStateStr := jobStateString(tc.expectedState)
			workStateStr := workermgr.WorkStateString(tc.workState)
			counts = jobActiveValues(t, reader)
			assert.Equal(t, int64(1), counts[counterKey{"scheduled", 1}], "scheduled count stays at 1 after terminal — cumulative counter never decrements")
			assert.Equal(t, int64(0), counts[counterKey{expectedStateStr, 1}], "terminal state never incremented in jobActive")
			workActive = workActiveValues(t, reader)
			assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "WorkActive is monotonic; stays at 2 after both WRs complete")
			workTerm := workTerminalValues(t, reader)
			assert.Equal(t, int64(2), workTerm[counterKey{workStateStr, 1}], "both WRs should be counted as terminal")
		})
	}
}

// TestJobCounterMixedWorkResults verifies that a job whose work requests reach
// different terminal states is counted as unknown (scenario 9).
func TestJobCounterMixedWorkResults(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork",
					Args:       []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)

	m, reader, cleanup := newFullCountingManager(t, workerConfigs, []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}, mountPoint, Config{})
	defer cleanup()

	jr := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test",
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
		RemoteStorageTarget: 1,
	}.Build()
	js, err := m.SubmitJobRequest(jr, "")
	require.NoError(t, err)

	// Send mismatched terminal results: WR 0 completes, WR 1 is cancelled.
	require.NoError(t, m.UpdateWork(flex.Work_builder{
		Path: js.GetJob().GetRequest().GetPath(), JobId: js.GetJob().GetId(), RequestId: "0",
		Status: flex.Work_Status_builder{State: flex.Work_COMPLETED}.Build(), Parts: []*flex.Work_Part{},
	}.Build()))
	require.NoError(t, m.UpdateWork(flex.Work_builder{
		Path: js.GetJob().GetRequest().GetPath(), JobId: js.GetJob().GetId(), RequestId: "1",
		Status: flex.Work_Status_builder{State: flex.Work_CANCELLED}.Build(), Parts: []*flex.Work_Part{},
	}.Build()))

	counts := jobActiveValues(t, reader)
	assert.Equal(t, int64(1), counts[counterKey{"scheduled", 1}], "job entered scheduled once; cumulative counter never decrements")
	assert.Equal(t, int64(0), counts[counterKey{"unknown", 1}], "UNKNOWN is terminal; not tracked in jobActive")
}

// TestJobCounterOnSubmitSentinelErrors verifies that sentinel-path jobs
// (completed, offloaded, cancelled, failed) are not tracked in jobActive
// because all sentinel states are terminal (scenarios 2–5).
func TestJobCounterOnSubmitSentinelErrors(t *testing.T) {
	// No SubmitWork expectation: sentinel paths never reach the worker.
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	remoteStorageTargets := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}

	for _, tc := range []struct {
		name          string
		genStatus     *beeremote.JobRequest_GenerationStatus
		expectedState string
		expectedErr   error
	}{
		{
			name: "already_complete",
			genStatus: &beeremote.JobRequest_GenerationStatus{
				State:   beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE,
				Message: "2024-01-01T00:00:00Z",
			},
			expectedState: "completed",
			expectedErr:   rst.ErrJobAlreadyComplete,
		},
		{
			name: "already_offloaded",
			genStatus: &beeremote.JobRequest_GenerationStatus{
				State: beeremote.JobRequest_GenerationStatus_ALREADY_OFFLOADED,
			},
			expectedState: "offloaded",
			expectedErr:   rst.ErrJobAlreadyOffloaded,
		},
		{
			name: "failed_precondition",
			genStatus: &beeremote.JobRequest_GenerationStatus{
				State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
				Message: "test precondition failure",
			},
			expectedState: "cancelled",
			expectedErr:   rst.ErrJobFailedPrecondition,
		},
		{
			name: "generic_error",
			genStatus: &beeremote.JobRequest_GenerationStatus{
				State:   beeremote.JobRequest_GenerationStatus_ERROR,
				Message: "test error",
			},
			expectedState: "failed",
			expectedErr:   nil, // generic errors are not sentinel typed
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, reader, cleanup := newFullCountingManager(t, workerConfigs, remoteStorageTargets, filesystem.NewMockFS(), Config{})
			defer cleanup()

			req := &beeremote.JobRequest{
				Path:                "/sentinel/" + tc.name,
				RemoteStorageTarget: 1,
				Type:                &beeremote.JobRequest_Mock{Mock: &flex.MockJob{NumTestSegments: 1}},
			}
			req.SetGenerationStatus(tc.genStatus)

			_, err := m.SubmitJobRequest(req, "")
			if tc.expectedErr != nil {
				require.ErrorIs(t, err, tc.expectedErr)
			} else {
				require.Error(t, err, "sentinel paths always return a non-nil error")
			}

			counts := jobActiveValues(t, reader)
			assert.Equal(t, int64(0), counts[counterKey{tc.expectedState, 1}],
				"sentinel state %s is terminal; must not be tracked in jobActive", tc.expectedState)
		})
	}
}

// newFullCountingManager creates a Manager wired with a real workerManager
// and a real OTel ManualReader. It is used for counter tests that need to
// exercise code paths requiring workerManager (cancel, force-cancel, etc.).
func newFullCountingManager(t *testing.T, workerConfigs []worker.Config, remoteStorageTargets []*flex.RemoteStorageTarget, mountPoint filesystem.Provider, cfg Config) (*Manager, *sdkmetric.ManualReader, func()) {
	t.Helper()

	log, err := logger.New(logger.Config{Type: "stdout", Level: 5}, nil)
	require.NoError(t, err)

	workerManager, err := workermgr.NewManager(context.Background(), log, workermgr.Config{}, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	tmpPath, cleanupPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	jobMeter := mp.Meter("job")
	jobRequests, err := jobMeter.Int64Counter("remote.job.requests")
	require.NoError(t, err)
	jobTerminal, err := jobMeter.Int64Counter("remote.job.terminal")
	require.NoError(t, err)
	jobDuration, err := jobMeter.Float64Histogram("remote.job.duration")
	require.NoError(t, err)
	jobActive, err := jobMeter.Int64Counter("remote.job.active")
	require.NoError(t, err)

	// Wire workermgr instruments from the same provider so the shared reader
	// captures both job and work metrics.
	workMeter := mp.Meter("workermgr")
	workActive, err := workMeter.Int64Counter("remote.work.active")
	require.NoError(t, err)
	workTerminal, err := workMeter.Int64Counter("remote.work.terminal")
	require.NoError(t, err)
	workerManager.WorkActive = workActive
	workerManager.WorkTerminal = workTerminal

	pathDBOpts := badger.DefaultOptions(tmpPath).WithLogger(nil)
	pathStore, closeDB, err := kvstore.NewMapStore[map[string]*Job](pathDBOpts)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		log:           log,
		ctx:           ctx,
		ctxCancel:     cancel,
		config:        cfg,
		pathStore:     pathStore,
		workerManager: workerManager,
		metrics: managerMetrics{
			jobRequests: jobRequests,
			jobTerminal: jobTerminal,
			jobDuration: jobDuration,
			jobActive:   jobActive,
		},
		releaseUnusedFileLockFn: func(string, map[string]*Job) (bool, error) { return false, nil },
	}

	cleanup := func() {
		workerManager.Stop()
		cancel()
		require.NoError(t, mp.Shutdown(context.Background()))
		require.NoError(t, closeDB())
		cleanupPath(t)
	}
	return m, reader, cleanup
}

// TestJobCounterCancelFromFailed verifies counter behavior when cancelling a job
// that is already in FAILED state (scenario 10: RST reachable → CANCELLED;
// scenario 11: RST gone → stays FAILED, no counter change).
func TestJobCounterCancelFromFailed(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	remoteStorageTargets := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}

	t.Run("scenario10_rst_reachable", func(t *testing.T) {
		m, reader, cleanup := newFullCountingManager(t, workerConfigs, remoteStorageTargets, filesystem.NewMockFS(), Config{})
		defer cleanup()

		// Insert a FAILED job directly and set the counter. The Mock job type
		// is required so that the Mock RST's CompleteWorkRequests returns nil.
		_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/failed")
		require.NoError(t, err)
		entry.Value = map[string]*Job{
			"job-1": {
				Job: beeremote.Job_builder{
					Id:      "job-1",
					Request: beeremote.JobRequest_builder{Path: "/test/failed", RemoteStorageTarget: 1, Mock: flex.MockJob_builder{}.Build()}.Build(),
					Status:  beeremote.Job_Status_builder{State: beeremote.Job_FAILED}.Build(),
				}.Build(),
				WorkResults: map[string]worker.WorkResult{},
			},
		}
		require.NoError(t, commit())

		// Cancel it (RST is reachable — the Mock RST supports abort).
		req := beeremote.UpdateJobsRequest_builder{
			Path:     "/test/failed",
			NewState: beeremote.UpdateJobsRequest_CANCELLED,
		}.Build()
		resp, err := m.UpdateJobs(req)
		require.NoError(t, err)
		require.True(t, resp.GetOk(), resp.GetMessage())
		assert.Equal(t, beeremote.Job_CANCELLED, resp.GetResults()[0].GetJob().GetStatus().GetState())

		counts := jobActiveValues(t, reader)
		assert.Equal(t, int64(0), counts[counterKey{"failed", 1}], "FAILED is terminal; never tracked")
		assert.Equal(t, int64(0), counts[counterKey{"cancelled", 1}], "CANCELLED is terminal; never tracked")
	})

	t.Run("scenario11_rst_gone", func(t *testing.T) {
		m, reader, cleanup := newFullCountingManager(t, workerConfigs, remoteStorageTargets, filesystem.NewMockFS(), Config{})
		defer cleanup()

		// Insert a FAILED job.
		_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/failed")
		require.NoError(t, err)
		entry.Value = map[string]*Job{
			"job-1": {
				Job: beeremote.Job_builder{
					Id:      "job-1",
					Request: beeremote.JobRequest_builder{Path: "/test/failed", RemoteStorageTarget: 1, Mock: flex.MockJob_builder{}.Build()}.Build(),
					Status:  beeremote.Job_Status_builder{State: beeremote.Job_FAILED}.Build(),
				}.Build(),
				WorkResults: map[string]worker.WorkResult{},
			},
		}
		require.NoError(t, commit())

		// Remove the RST so the cancel path detects it is gone.
		delete(m.workerManager.RemoteStorageTargets, 1)

		req := beeremote.UpdateJobsRequest_builder{
			Path:     "/test/failed",
			NewState: beeremote.UpdateJobsRequest_CANCELLED,
		}.Build()
		resp, err := m.UpdateJobs(req)
		require.NoError(t, err)
		require.False(t, resp.GetOk(), "cancel should fail when RST is gone")
		assert.Equal(t, beeremote.Job_FAILED, resp.GetResults()[0].GetJob().GetStatus().GetState())

		counts := jobActiveValues(t, reader)
		assert.Equal(t, int64(0), counts[counterKey{"failed", 1}], "FAILED is terminal; never tracked")
		assert.Equal(t, int64(0), counts[counterKey{"cancelled", 1}], "CANCELLED is terminal; never tracked")

		// Verify the persisted state was not modified.
		stored, releaseFn, err := m.pathStore.GetAndLockEntry("/test/failed")
		require.NoError(t, err)
		defer func() { require.NoError(t, releaseFn()) }()
		require.Len(t, stored.Value, 1)
		assert.Equal(t, beeremote.Job_FAILED, stored.Value["job-1"].GetStatus().GetState(),
			"persisted state must remain FAILED after failed cancel")
	})
}

// TestJobCounterForceCancelUnknown verifies that force-cancelling an UNKNOWN job
// does not affect jobActive — both UNKNOWN and CANCELLED are terminal (scenario 12).
func TestJobCounterForceCancelUnknown(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "UpdateWork",
					Args:       []any{mock.Anything},
					ReturnArgs: []any{
						flex.Work_Status_builder{State: flex.Work_CANCELLED}.Build(), nil,
					},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	remoteStorageTargets := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}

	m, reader, cleanup := newFullCountingManager(t, workerConfigs, remoteStorageTargets, filesystem.NewMockFS(), Config{})
	defer cleanup()

	// Insert an UNKNOWN job with one work result (needed for UpdateJob call).
	// The Mock job type is required so CompleteWorkRequests returns nil.
	_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/unknown")
	require.NoError(t, err)
	entry.Value = map[string]*Job{
		"job-1": {
			Job: beeremote.Job_builder{
				Id:      "job-1",
				Request: beeremote.JobRequest_builder{Path: "/test/unknown", RemoteStorageTarget: 1, Mock: flex.MockJob_builder{}.Build()}.Build(),
				Status:  beeremote.Job_Status_builder{State: beeremote.Job_UNKNOWN}.Build(),
			}.Build(),
			WorkResults: map[string]worker.WorkResult{
				"wr-0": {WorkResult: flex.Work_builder{
					Path:      "/test/unknown",
					JobId:     "job-1",
					RequestId: "wr-0",
					Status:    flex.Work_Status_builder{State: flex.Work_UNKNOWN}.Build(),
					Parts:     []*flex.Work_Part{},
				}.Build()},
			},
		},
	}
	require.NoError(t, commit())

	req := beeremote.UpdateJobsRequest_builder{
		Path:        "/test/unknown",
		NewState:    beeremote.UpdateJobsRequest_CANCELLED,
		ForceUpdate: true,
	}.Build()
	resp, err := m.UpdateJobs(req)
	require.NoError(t, err)
	require.True(t, resp.GetOk(), resp.GetMessage())
	assert.Equal(t, beeremote.Job_CANCELLED, resp.GetResults()[0].GetJob().GetStatus().GetState())

	counts := jobActiveValues(t, reader)
	assert.Equal(t, int64(0), counts[counterKey{"unknown", 1}], "UNKNOWN is terminal; never tracked")
	assert.Equal(t, int64(0), counts[counterKey{"cancelled", 1}], "CANCELLED is terminal; never tracked")
}

// TestJobCounterGC verifies that GC removes terminal jobs from the store without
// affecting jobActive, and that the new submitted job is tracked as scheduled (scenario 17).
func TestJobCounterGC(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork",
					Args:       []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	remoteStorageTargets := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/file", make([]byte, 10), 0644, false)

	// MinJobEntriesPerRST=1, MaxJobEntriesPerRST=2: GC triggers when len>2 and keeps the newest
	// entry, so the 2 oldest are deleted.
	cfg := Config{MinJobEntriesPerRST: 1, MaxJobEntriesPerRST: 2}
	m, reader, cleanup := newFullCountingManager(t, workerConfigs, remoteStorageTargets, mountPoint, cfg)
	defer cleanup()

	// Pre-insert 3 terminal completed jobs for the same path+RST so GC triggers on next submit.
	_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/file")
	require.NoError(t, err)
	entry.Value = map[string]*Job{}
	for i := range 3 {
		id := strconv.Itoa(i)
		entry.Value[id] = &Job{
			Job: beeremote.Job_builder{
				Id:      id,
				Request: beeremote.JobRequest_builder{Path: "/test/file", RemoteStorageTarget: 1}.Build(),
				Status:  beeremote.Job_Status_builder{State: beeremote.Job_COMPLETED}.Build(),
				Created: &timestamppb.Timestamp{Seconds: int64(i)},
			}.Build(),
		}
	}
	require.NoError(t, commit())

	// Baseline: terminal jobs not tracked.
	counts := jobActiveValues(t, reader)
	assert.Equal(t, int64(0), counts[counterKey{"completed", 1}], "baseline: terminal jobs never tracked")

	// Submit a new job — GC fires and removes 2 oldest, then new job is added as scheduled.
	jr := beeremote.JobRequest_builder{
		Path:                "/test/file",
		Name:                "new job",
		Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
		RemoteStorageTarget: 1,
	}.Build()
	_, err = m.SubmitJobRequest(jr, "")
	require.NoError(t, err)

	counts = jobActiveValues(t, reader)
	assert.Equal(t, int64(0), counts[counterKey{"completed", 1}], "completed jobs never tracked regardless of GC")
	assert.Equal(t, int64(1), counts[counterKey{"scheduled", 1}], "new submitted job should be counted as scheduled")

	// Verify GC removed the two oldest jobs (IDs "0" and "1") and kept the newest ("2").
	storedEntry, releaseFn, err := m.pathStore.GetAndLockEntry("/test/file")
	require.NoError(t, err)
	defer func() { require.NoError(t, releaseFn()) }()
	assert.NotContains(t, storedEntry.Value, "0", "oldest job (id=0) must have been GC'd")
	assert.NotContains(t, storedEntry.Value, "1", "second oldest job (id=1) must have been GC'd")
	assert.Contains(t, storedEntry.Value, "2", "newest historical job (id=2) must be retained")
}

// TestSelectJobHistory checks which jobs a submit takes from a path's history and which jobs GC
// removes. Each job's ID is its age: job "0" is the newest.
func TestSelectJobHistory(t *testing.T) {
	newJob := func(id int, state beeremote.Job_State) *Job {
		return &Job{Job: beeremote.Job_builder{
			Id:      strconv.Itoa(id),
			Status:  beeremote.Job_Status_builder{State: state}.Build(),
			Created: &timestamppb.Timestamp{Seconds: int64(100 - id)},
		}.Build()}
	}
	ids := func(jobs []*Job) []string {
		out := []string{}
		for _, j := range jobs {
			out = append(out, j.GetId())
		}
		slices.Sort(out)
		return out
	}
	idOf := func(j *Job) string {
		if j == nil {
			return ""
		}
		return j.GetId()
	}

	const failed = beeremote.Job_FAILED
	const completed = beeremote.Job_COMPLETED
	const offloaded = beeremote.Job_OFFLOADED

	tests := []struct {
		name              string
		states            []beeremote.Job_State // index is the job's age, newest first
		force             bool
		wantLastJob       string
		wantLastSyncedJob string
		wantExpired       []string
	}{
		{
			name:        "no history selects and expires nothing",
			wantExpired: []string{},
		},
		{
			name:              "at max nothing expires",
			states:            []beeremote.Job_State{completed, completed, completed, completed},
			wantLastJob:       "0",
			wantLastSyncedJob: "0",
			wantExpired:       []string{},
		},
		{
			name:              "above max only the newest min are kept",
			states:            []beeremote.Job_State{completed, completed, completed, completed, completed},
			wantLastJob:       "0",
			wantLastSyncedJob: "0",
			wantExpired:       []string{"2", "3", "4"},
		},
		{
			name:              "a newer failed job does not displace the last synced job",
			states:            []beeremote.Job_State{failed, completed, failed},
			wantLastJob:       "0",
			wantLastSyncedJob: "1",
			wantExpired:       []string{},
		},
		{
			name:              "an offloaded job counts as synced",
			states:            []beeremote.Job_State{failed, offloaded},
			wantLastJob:       "0",
			wantLastSyncedJob: "1",
			wantExpired:       []string{},
		},
		{
			name:              "the last synced job survives GC past min",
			states:            []beeremote.Job_State{failed, failed, failed, failed, completed, completed},
			wantLastJob:       "0",
			wantLastSyncedJob: "4",
			wantExpired:       []string{"2", "3", "5"},
		},
		{
			name:              "a forced request gets the last synced job but no last job",
			states:            []beeremote.Job_State{failed, completed},
			force:             true,
			wantLastSyncedJob: "1",
			wantExpired:       []string{},
		},
		{
			name:        "no synced job leaves it nil",
			states:      []beeremote.Job_State{failed, failed},
			wantLastJob: "0",
			wantExpired: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			terminalJobs := []*Job{}
			// Insert oldest first so the function has to sort.
			for id := len(tt.states) - 1; id >= 0; id-- {
				terminalJobs = append(terminalJobs, newJob(id, tt.states[id]))
			}

			lastJob, lastSyncedJob, expired := selectJobHistory(terminalJobs, tt.force, 2, 4)
			assert.Equal(t, tt.wantLastJob, idOf(lastJob), "lastJob")
			assert.Equal(t, tt.wantLastSyncedJob, idOf(lastSyncedJob), "lastSyncedJob")
			assert.Equal(t, tt.wantExpired, ids(expired), "expired jobs")
		})
	}
}

// TestSubmitJobRequestGCOnlyTouchesRequestRST submits to RST 1 on a path whose history belongs to
// RST 2 alone. GC runs only for the RST being submitted to, because only a submit to an RST adds
// terminal jobs for it. So RST 2's history must be left alone even though it is above the max.
// The submit must also succeed when the requested RST has no history at all.
func TestSubmitJobRequestGCOnlyTouchesRequestRST(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork",
					Args:       []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	remoteStorageTargets := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
		flex.RemoteStorageTarget_builder{Id: 2, Mock: new("test")}.Build(),
	}
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/file", make([]byte, 10), 0644, false)

	cfg := Config{MinJobEntriesPerRST: 1, MaxJobEntriesPerRST: 2}
	m, _, cleanup := newFullCountingManager(t, workerConfigs, remoteStorageTargets, mountPoint, cfg)
	defer cleanup()

	_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/file")
	require.NoError(t, err)
	entry.Value = map[string]*Job{}
	for i := range 4 {
		id := "rst2-" + strconv.Itoa(i)
		entry.Value[id] = &Job{
			Job: beeremote.Job_builder{
				Id:      id,
				Request: beeremote.JobRequest_builder{Path: "/test/file", RemoteStorageTarget: 2}.Build(),
				Status:  beeremote.Job_Status_builder{State: beeremote.Job_COMPLETED}.Build(),
				Created: &timestamppb.Timestamp{Seconds: int64(i)},
			}.Build(),
		}
	}
	require.NoError(t, commit())

	jr := beeremote.JobRequest_builder{
		Path:                "/test/file",
		Name:                "new job",
		Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
		RemoteStorageTarget: 1,
	}.Build()
	_, err = m.SubmitJobRequest(jr, "")
	require.NoError(t, err)

	storedEntry, releaseFn, err := m.pathStore.GetAndLockEntry("/test/file")
	require.NoError(t, err)
	defer func() { require.NoError(t, releaseFn()) }()
	for i := range 4 {
		assert.Contains(t, storedEntry.Value, "rst2-"+strconv.Itoa(i), "a submit to RST 1 must not GC RST 2's history")
	}
}

// TestJobCounterOnSubmitWorkError verifies that when the worker returns an error
// from SubmitWork, jobActive is not incremented (UNKNOWN is terminal).
//
// NOTE: this test takes ~4s. assignToLeastBusyWorker (pool.go) performs
// 4 retry iterations each sleeping 1s when all workers return errors.
// This is the real production retry path; there is no shortcut.
func TestJobCounterOnSubmitWorkError(t *testing.T) {
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork",
					Args:       []any{mock.Anything},
					ReturnArgs: []any{nil, fmt.Errorf("simulated submit failure")},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)
	m, reader, cleanup := newFullCountingManager(t, workerConfigs, []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}, mountPoint, Config{})
	defer cleanup()

	jr := beeremote.JobRequest_builder{
		Path:                "/test/myfile",
		Name:                "test",
		Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
		RemoteStorageTarget: 1,
	}.Build()

	_, err := m.SubmitJobRequest(jr, "")
	require.Error(t, err, "SubmitJobRequest must return an error when SubmitWork fails")

	counts := jobActiveValues(t, reader)
	assert.Equal(t, int64(0), counts[counterKey{"unknown", 1}], "UNKNOWN is terminal; not tracked in jobActive")
	assert.Equal(t, int64(0), counts[counterKey{"scheduled", 1}], "scheduled count must be zero after SubmitWork error")
	assert.Equal(t, int64(0), counts[counterKey{"cancelled", 1}], "cancelled count must be zero: job lands in UNKNOWN, not CANCELLED, when SubmitWork fails")
}

// TestJobCounterNeverNegativeOnRestart verifies that jobs loaded from the DB on
// restart do not cause the counter to undercount or behave incorrectly. The counter
// is a monotonic Int64Counter: DB-loaded jobs are invisible to it (counter starts at
// zero). When those jobs are later cancelled via UpdateJobs, jobActive stays at zero
// (was never incremented for DB-loaded jobs) and jobTerminal increments correctly.
func TestJobCounterNeverNegativeOnRestart(t *testing.T) {
	// connect + disconnect only: cancel with empty WorkResults needs no worker calls.
	workerConfigs := []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
	m, reader, cleanup := newFullCountingManager(t, workerConfigs, []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}, filesystem.NewMockFS(), Config{})
	defer cleanup()

	// Pre-populate the store with SCHEDULED jobs as if restored from Badger on restart.
	// These were never counted by this process's counter, so counter starts at zero.
	_, entry, commit, err := m.pathStore.CreateAndLockEntry("/test/file")
	require.NoError(t, err)
	entry.Value = map[string]*Job{
		"job-1": {
			Job: beeremote.Job_builder{
				Id:      "job-1",
				Request: beeremote.JobRequest_builder{Path: "/test/file", RemoteStorageTarget: 1, Mock: flex.MockJob_builder{}.Build()}.Build(),
				Status:  beeremote.Job_Status_builder{State: beeremote.Job_SCHEDULED}.Build(),
			}.Build(),
			WorkResults: map[string]worker.WorkResult{},
		},
		"job-2": {
			Job: beeremote.Job_builder{
				Id:      "job-2",
				Request: beeremote.JobRequest_builder{Path: "/test/file", RemoteStorageTarget: 1, Mock: flex.MockJob_builder{}.Build()}.Build(),
				Status:  beeremote.Job_Status_builder{State: beeremote.Job_SCHEDULED}.Build(),
			}.Build(),
			WorkResults: map[string]worker.WorkResult{},
		},
	}
	require.NoError(t, commit())

	// Counter must start at zero — DB-restored jobs must not be pre-counted.
	counts := jobActiveValues(t, reader)
	assert.Equal(t, int64(0), counts[counterKey{"scheduled", 1}], "DB-restored jobs must not be pre-counted; counter must start at zero on restart")

	// Cancel both DB-restored jobs on this same manager (simulating post-restart UpdateJobs).
	// jobActive["scheduled"] must stay at zero throughout: it was never incremented for these
	// jobs, so there is nothing to decrement — no negative values possible.
	req := beeremote.UpdateJobsRequest_builder{
		Path:     "/test/file",
		NewState: beeremote.UpdateJobsRequest_CANCELLED,
	}.Build()
	resp, err := m.UpdateJobs(req)
	require.NoError(t, err)
	require.True(t, resp.GetOk(), resp.GetMessage())

	counts = jobActiveValues(t, reader)
	assert.Equal(t, int64(0), counts[counterKey{"scheduled", 1}], "jobActive[scheduled] must stay zero after cancelling DB-restored jobs — counter was never incremented for them")
	assert.Equal(t, int64(0), counts[counterKey{"cancelled", 1}], "CANCELLED is terminal; never tracked in jobActive")

	// recordJobTerminal must have fired twice: both SCHEDULED → CANCELLED transitions.
	termCounts := jobTerminalValues(t, reader)
	assert.Equal(t, int64(2), termCounts[counterKey{"cancelled", 1}], "recordJobTerminal must fire once per job for SCHEDULED → CANCELLED")
}

// workActiveValues collects the beeremote.work.active counter values,
// keyed by (state, rstID). Uses the same counterKey type as jobActiveValues.
func workActiveValues(t *testing.T, reader *sdkmetric.ManualReader) map[counterKey]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	result := make(map[counterKey]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "remote.work.active" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "remote.work.active should be a Sum[int64] (Counter)")
			for _, dp := range data.DataPoints {
				s, _ := dp.Attributes.Value(attrState)
				r, _ := dp.Attributes.Value(attrRSTID)
				result[counterKey{s.AsString(), int(r.AsInt64())}] = dp.Value
			}
		}
	}
	return result
}

// workTerminalValues collects the beeremote.work.terminal counter values,
// keyed by (state, rstID).
func workTerminalValues(t *testing.T, reader *sdkmetric.ManualReader) map[counterKey]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	result := make(map[counterKey]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "remote.work.terminal" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "remote.work.terminal should be a Sum[int64] (Counter)")
			for _, dp := range data.DataPoints {
				s, _ := dp.Attributes.Value(attrState)
				r, _ := dp.Attributes.Value(attrRSTID)
				result[counterKey{s.AsString(), int(r.AsInt64())}] = dp.Value
			}
		}
	}
	return result
}

// submitJobWith2WRs submits a job with 2 mock work requests for RST 1 and
// returns the result. Fails the test immediately on error.
func submitJobWith2WRs(t *testing.T, m *Manager, path string) *beeremote.JobResult {
	t.Helper()
	jr := beeremote.JobRequest_builder{
		Path:                path,
		Name:                "test",
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
		RemoteStorageTarget: 1,
	}.Build()
	js, err := m.SubmitJobRequest(jr, "")
	require.NoError(t, err)
	return js
}

// sendWorkResult sends a single work result to UpdateWork and fails the test on error.
func sendWorkResult(t *testing.T, m *Manager, js *beeremote.JobResult, reqID string, state flex.Work_State) {
	t.Helper()
	require.NoError(t, m.UpdateWork(flex.Work_builder{
		Path:      js.GetJob().GetRequest().GetPath(),
		JobId:     js.GetJob().GetId(),
		RequestId: reqID,
		Status:    flex.Work_Status_builder{State: state}.Build(),
		Parts:     []*flex.Work_Part{},
	}.Build()))
}

// scheduledWorkerConfigs returns a single mock worker that schedules all WRs.
func scheduledWorkerConfigs() []worker.Config {
	return []worker.Config{{
		ID:                  "0",
		Name:                "test-node-0",
		Type:                worker.Mock,
		MaxReconnectBackOff: 5,
		MockConfig: worker.MockConfig{
			Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{
					MethodName: "SubmitWork",
					Args:       []any{mock.Anything},
					ReturnArgs: []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED}.Build(), nil},
				},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			},
		},
	}}
}

// TestUpdateWorkCounters verifies that UpdateWork records per-WR metric
// transitions correctly across all terminal work states (C1–C4) and mixed
// states (C5), and when the RST is removed before the last WR arrives (C6).
func TestUpdateWorkCounters(t *testing.T) {
	for _, tc := range []struct {
		name           string
		state0         flex.Work_State
		state1         flex.Work_State
		wantTerm0      string
		wantTerm1      string
		wantTerm1Count int64               // cumulative WorkTerminal for wantTerm1 after both WRs
		wantJobState   beeremote.Job_State // 0 (UNSPECIFIED) = skip job-state assertion (C4: UNKNOWN WRs never trigger job-terminal logic)
	}{
		{"C1_completed", flex.Work_COMPLETED, flex.Work_COMPLETED, "completed", "completed", 2, beeremote.Job_COMPLETED},
		{"C2_cancelled", flex.Work_CANCELLED, flex.Work_CANCELLED, "cancelled", "cancelled", 2, beeremote.Job_CANCELLED},
		{"C3_failed", flex.Work_FAILED, flex.Work_FAILED, "failed", "failed", 2, beeremote.Job_FAILED},
		{"C4_unknown", flex.Work_UNKNOWN, flex.Work_UNKNOWN, "unknown", "unknown", 2, beeremote.Job_UNSPECIFIED},
		{"C5_mixed", flex.Work_COMPLETED, flex.Work_CANCELLED, "completed", "cancelled", 1, beeremote.Job_UNKNOWN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mountPoint := filesystem.NewMockFS()
			mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)
			m, reader, cleanup := newFullCountingManager(t, scheduledWorkerConfigs(), []*flex.RemoteStorageTarget{
				flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
			}, mountPoint, Config{})
			defer cleanup()

			js := submitJobWith2WRs(t, m, "/test/myfile")

			workActive := workActiveValues(t, reader)
			assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "both WRs active as scheduled after submit")

			sendWorkResult(t, m, js, "0", tc.state0)

			workActive = workActiveValues(t, reader)
			assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "WorkActive is monotonic; stays at 2 after first WR completes")
			workTerm := workTerminalValues(t, reader)
			assert.Equal(t, int64(1), workTerm[counterKey{tc.wantTerm0, 1}], "after WR 0: WorkTerminal{%s} == 1", tc.wantTerm0)

			sendWorkResult(t, m, js, "1", tc.state1)

			workActive = workActiveValues(t, reader)
			assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "WorkActive is monotonic; stays at 2 after both WRs complete")
			workTerm = workTerminalValues(t, reader)
			assert.Equal(t, tc.wantTerm1Count, workTerm[counterKey{tc.wantTerm1, 1}], "after WR 1: WorkTerminal{%s} == %d", tc.wantTerm1, tc.wantTerm1Count)
			// For mixed states, verify wantTerm0 counter was not overwritten by WR1.
			if tc.wantTerm0 != tc.wantTerm1 {
				assert.Equal(t, int64(1), workTerm[counterKey{tc.wantTerm0, 1}], "after WR 1: WorkTerminal{%s} must still be 1", tc.wantTerm0)
			}
			// Verify job reached expected terminal state (skip for C4 where UNKNOWN WRs
			// never trigger job-terminal logic because WorkResult.InTerminalState returns
			// false for UNKNOWN and RequiresUserIntervention also returns false).
			if tc.wantJobState != beeremote.Job_UNSPECIFIED {
				responses := make(chan *beeremote.GetJobsResponse, 1)
				require.NoError(t, m.GetJobs(context.Background(), beeremote.GetJobsRequest_builder{
					ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
						JobId: js.GetJob().GetId(),
						Path:  js.GetJob().GetRequest().GetPath(),
					}.Build(),
				}.Build(), responses))
				resp := <-responses
				assert.Equal(t, tc.wantJobState, resp.GetResults()[0].GetJob().GetStatus().GetState(), "job should be in expected terminal state")
			}
		})
	}

	t.Run("C6_rst_gone_before_last_wr", func(t *testing.T) {
		mountPoint := filesystem.NewMockFS()
		mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)
		m, reader, cleanup := newFullCountingManager(t, scheduledWorkerConfigs(), []*flex.RemoteStorageTarget{
			flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
		}, mountPoint, Config{})
		defer cleanup()

		js := submitJobWith2WRs(t, m, "/test/myfile")

		sendWorkResult(t, m, js, "0", flex.Work_COMPLETED)

		// Remove RST before second WR arrives.
		delete(m.workerManager.RemoteStorageTargets, 1)

		sendWorkResult(t, m, js, "1", flex.Work_COMPLETED)

		// Work counters reflect actual WR terminal states regardless of job outcome.
		workActive := workActiveValues(t, reader)
		assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "C6: WorkActive is monotonic; stays at 2 after both WRs complete")
		workTerm := workTerminalValues(t, reader)
		assert.Equal(t, int64(2), workTerm[counterKey{"completed", 1}], "C6: WorkTerminal{completed} == 2 despite RST gone")

		// Job should be FAILED because the RST was not found.
		responses := make(chan *beeremote.GetJobsResponse, 1)
		require.NoError(t, m.GetJobs(context.Background(), beeremote.GetJobsRequest_builder{
			ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
				JobId: js.GetJob().GetId(),
				Path:  js.GetJob().GetRequest().GetPath(),
			}.Build(),
		}.Build(), responses))
		resp := <-responses
		assert.Equal(t, beeremote.Job_FAILED, resp.GetResults()[0].GetJob().GetStatus().GetState(), "C6: job should be FAILED when RST removed")
	})
}

// TestWorkCounterRSTIsolation verifies that WorkActive counters for different
// RST IDs never contaminate each other (D1).
func TestWorkCounterRSTIsolation(t *testing.T) {
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/file1", make([]byte, 10), 0644, false)
	mountPoint.CreateWriteClose("/test/file2", make([]byte, 10), 0644, false)

	m, reader, cleanup := newFullCountingManager(t, scheduledWorkerConfigs(), []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
		flex.RemoteStorageTarget_builder{Id: 2, Mock: new("test")}.Build(),
	}, mountPoint, Config{})
	defer cleanup()

	// Job A: RST 1, 2 WRs.
	jsA, err := m.SubmitJobRequest(beeremote.JobRequest_builder{
		Path:                "/test/file1",
		Name:                "job-a",
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
		RemoteStorageTarget: 1,
	}.Build(), "")
	require.NoError(t, err)

	// Job B: RST 2, 1 WR.
	jsB, err := m.SubmitJobRequest(beeremote.JobRequest_builder{
		Path:                "/test/file2",
		Name:                "job-b",
		Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
		RemoteStorageTarget: 2,
	}.Build(), "")
	require.NoError(t, err)
	// jsB is intentionally left in-progress to keep RST 2 WRs in WorkActive.
	_ = jsB

	workActive := workActiveValues(t, reader)
	assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "D1: RST 1 should have 2 active WRs")
	assert.Equal(t, int64(1), workActive[counterKey{"scheduled", 2}], "D1: RST 2 should have 1 active WR")

	// Complete job A's WRs and verify RST 2 unaffected.
	sendWorkResult(t, m, jsA, "0", flex.Work_COMPLETED)
	sendWorkResult(t, m, jsA, "1", flex.Work_COMPLETED)

	workActive = workActiveValues(t, reader)
	assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "D1: RST 1 WorkActive monotonic; stays at 2 after completion")
	assert.Equal(t, int64(1), workActive[counterKey{"scheduled", 2}], "D1: RST 2 unaffected by RST 1 completions")
	workTerm := workTerminalValues(t, reader)
	assert.Equal(t, int64(2), workTerm[counterKey{"completed", 1}], "D1: RST 1 WorkTerminal{completed} == 2")
	assert.Equal(t, int64(0), workTerm[counterKey{"completed", 2}], "D1: RST 2 WorkTerminal{completed} must be zero (no cross-contamination)")
}

// TestWorkCounterBalance verifies that after all WRs complete WorkActive equals the number
// of WR state entries (monotonic; never decrements) and WorkTerminal accounts for all WRs (D2).
func TestWorkCounterBalance(t *testing.T) {
	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose("/test/myfile", make([]byte, 10), 0644, false)
	m, reader, cleanup := newFullCountingManager(t, scheduledWorkerConfigs(), []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build(),
	}, mountPoint, Config{})
	defer cleanup()

	js := submitJobWith2WRs(t, m, "/test/myfile")

	sendWorkResult(t, m, js, "0", flex.Work_COMPLETED)
	sendWorkResult(t, m, js, "1", flex.Work_COMPLETED)

	workActive := workActiveValues(t, reader)
	// Each of the 2 WRs entered scheduled state once; WorkActive is monotonic (never decrements).
	assert.Equal(t, int64(2), workActive[counterKey{"scheduled", 1}], "D2: WorkActive{scheduled} == 2 (one entry per WR, no decrements)")
	workTerm := workTerminalValues(t, reader)
	assert.Equal(t, int64(2), workTerm[counterKey{"completed", 1}], "D2: 2 WRs must be counted in WorkTerminal{completed}")
}

// newReservationManager builds a job manager with one mock RST and one mock worker that accepts
// whatever it is given. The reservation tests only care about which job a submission lands on, not
// about how its work requests fare, so the worker always reports the work as scheduled.
func newReservationManager(t *testing.T) *Manager {
	t.Helper()
	return newScriptedManager(t, 1, nil, answerState(flex.Work_SCHEDULED, "scheduled"))
}

// newScriptedManager builds a job manager with one mock RST and nodeCount mock sync nodes. Each node
// answers SubmitWork with submit, or with SCHEDULED when submit is nil, and UpdateWork with answer.
// With two nodes, request "0" runs on node 0 and "1" on node 1.
func newScriptedManager(t *testing.T, nodeCount int, submit worker.MockSubmitWorkFn, answer worker.MockUpdateWorkFn) *Manager {
	t.Helper()
	tmpPathDBPath, cleanupPathDBPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(t, err)
	t.Cleanup(func() { cleanupPathDBPath(t) })

	log, err := logger.New(logger.Config{Type: "stdout", Level: 3}, nil)
	require.NoError(t, err)

	mountPoint := filesystem.NewMockFS()
	mountPoint.CreateWriteClose(testJobPath, make([]byte, 30), 0644, false)

	submitReturns := []any{flex.Work_Status_builder{State: flex.Work_SCHEDULED, Message: "scheduled"}.Build(), nil}
	if submit != nil {
		submitReturns = []any{submit}
	}
	workerConfigs := make([]worker.Config, 0, nodeCount)
	for i := range nodeCount {
		workerConfigs = append(workerConfigs, worker.Config{
			ID:                  strconv.Itoa(i),
			Name:                fmt.Sprintf("test-node-%d", i),
			Type:                worker.Mock,
			MaxReconnectBackOff: 5,
			MockConfig: worker.MockConfig{Expectations: []worker.MockExpectation{
				{MethodName: "connect", ReturnArgs: []any{false, nil}},
				{MethodName: "SubmitWork", Args: []any{mock.Anything}, ReturnArgs: submitReturns},
				{MethodName: "UpdateWork", Args: []any{mock.Anything}, ReturnArgs: []any{answer}},
				{MethodName: "disconnect", ReturnArgs: []any{nil}},
			}},
		})
	}

	remoteStorageTargets := []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	workerManager, err := workermgr.NewManager(context.Background(), log, workermgr.Config{}, workerConfigs, connauth.State{}, remoteStorageTargets, &flex.BeeRemoteNode{}, mountPoint, map[string]*flex.Feature{}, rst.DefaultStateRoot)
	require.NoError(t, err)
	require.NoError(t, workerManager.Start())

	jobManager := NewManager(log, Config{PathDBPath: tmpPathDBPath}, workerManager, withIgnoreReleaseUnusedFileLockFn())
	require.NoError(t, jobManager.Start())
	return jobManager
}

// answerState answers every UpdateWork call with state and message.
func answerState(state flex.Work_State, message string) worker.MockUpdateWorkFn {
	return func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
		return &flex.Work{
			JobId:     request.GetJobId(),
			RequestId: request.GetRequestId(),
			Status:    &flex.Work_Status{State: state, Message: message},
		}, nil
	}
}

// newReservationRequest builds the request the builder sends for a path a bulk operation handles.
// reserve true asks remote to create the reservation, false with a jobId claims one that already
// exists. Both name the job with jobId, which the builder mints rather than learning from remote.
// reserve false with no jobId builds an ordinary request.
func newReservationRequest(reserve bool, jobId string) *beeremote.JobRequest {
	request := beeremote.JobRequest_builder{
		Path:                "/test/bulkfile",
		Name:                "bulk job",
		RemoteStorageTarget: 1,
		Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
	}.Build()
	if reserve {
		request.SetReservation(beeremote.JobRequest_RESERVE)
	} else if jobId != "" {
		request.SetReservation(beeremote.JobRequest_CLAIM)
	}
	if jobId != "" {
		request.SetJobId(jobId)
	}
	return request
}

// TestSubmitJobRequestReservations pins how SubmitJobRequest reads the reservation action and
// job_id:
//
//   - RESERVE with a job_id creates the reservation under that ID.
//   - RESERVE with no job_id is refused, because remote does not mint reservation IDs.
//   - CLAIM with a job_id claims the job that ID names.
//   - NO_RESERVATION is an ordinary request, with or without a job_id, and is covered elsewhere.
func TestSubmitJobRequestReservations(t *testing.T) {
	t.Run("a request that reserves creates the job under the ID it supplied", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()

		result, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")

		require.NoError(t, err)
		assert.Equal(t, reservedJobId, result.GetJob().GetId(), "the reserved job must take the ID the builder minted")
		assert.Equal(t, beeremote.Job_RESERVED, result.GetJob().GetStatus().GetState())
		assert.Empty(t, result.GetWorkRequests(), "a reserved job has no work yet")
	})

	t.Run("a request that reserves without an ID is refused", func(t *testing.T) {
		m := newReservationManager(t)

		_, err := m.SubmitJobRequest(newReservationRequest(true, ""), "")

		require.ErrorContains(t, err, "must name the reserved job with job_id")
	})

	t.Run("a request that claims takes over the reserved job rather than making a new one", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)

		claimed, err := m.SubmitJobRequest(newReservationRequest(false, reservedJobId), "")

		require.NoError(t, err)
		assert.Equal(t, reservedJobId, claimed.GetJob().GetId(), "the claim must run as the job that was reserved")
		assert.NotEqual(t, beeremote.Job_RESERVED, claimed.GetJob().GetStatus().GetState(), "claiming must take the job out of RESERVED")
	})

	t.Run("a claim of an ID remote never saw reports the reservation as missing", func(t *testing.T) {
		m := newReservationManager(t)

		_, err := m.SubmitJobRequest(newReservationRequest(false, uuid.NewString()), "")

		// Distinct from a job that exists but has moved on, so the message can say remote has no
		// record of it.
		require.ErrorIs(t, err, rst.ErrReservationMissing)
		// It still satisfies the broad error, so callers that only care that the claim failed, and
		// the gRPC status mapping, keep working.
		require.ErrorIs(t, err, rst.ErrJobNotReserved)
	})

	t.Run("a claim of a job that is no longer reserved is not reported as missing", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		_, err = m.SubmitJobRequest(newReservationRequest(false, reservedJobId), "")
		require.NoError(t, err)

		_, err = m.SubmitJobRequest(newReservationRequest(false, reservedJobId), "")

		// The job still exists, so the error must not say there is no record of it.
		require.Error(t, err)
		assert.NotErrorIs(t, err, rst.ErrReservationMissing, "a job that exists must never look like one that was never recorded")
	})

	// A claim that resolves without work must record the outcome on the reserved job, even when an
	// earlier job already records the same outcome. Returning the earlier job instead would leave
	// the reserved job RESERVED, and a RESERVED job blocks every later job for its path and RST.
	t.Run("a claim that is already complete moves the reserved job out of RESERVED", func(t *testing.T) {
		m := newReservationManager(t)
		// Keep finished jobs so the earlier job is still the claim's last job. The default of zero
		// would delete it when the reservation is submitted.
		m.config.MaxJobEntriesPerRST = 10
		mtime := "2026-10-01T12:00:00Z"
		alreadyComplete := &beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE,
			Message: mtime,
		}
		earlier := newReservationRequest(false, "")
		earlier.SetGenerationStatus(alreadyComplete)
		earlierResult, err := m.SubmitJobRequest(earlier, "")
		require.ErrorIs(t, err, rst.ErrJobAlreadyComplete)

		reservedJobId := uuid.NewString()
		_, err = m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)

		claim := newReservationRequest(false, reservedJobId)
		claim.SetGenerationStatus(alreadyComplete)
		claimed, err := m.SubmitJobRequest(claim, "")

		require.ErrorIs(t, err, rst.ErrJobAlreadyComplete)
		assert.Equal(t, reservedJobId, claimed.GetJob().GetId(), "the claim must report its own job, not the earlier one")
		assert.NotEqual(t, earlierResult.GetJob().GetId(), claimed.GetJob().GetId())
		assert.Equal(t, beeremote.Job_COMPLETED, getReservationTestJob(t, m, reservedJobId).GetStatus().GetState())
	})

	// The RST can be removed from remote's configuration between the reservation and the claim. The
	// claim is refused either way. A claim that may have changed the file can't be undone without
	// the RST, so its job is FAILED and keeps the lock. A claim whose request reports that nothing
	// was changed is CANCELLED.
	for _, tc := range []struct {
		name             string
		generationStatus *beeremote.JobRequest_GenerationStatus
		want             beeremote.Job_State
	}{
		{"a direct claim", nil, beeremote.Job_FAILED},
		{"a builder claim", &beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE,
			Message: "2026-10-01T12:00:00Z",
		}, beeremote.Job_CANCELLED},
	} {
		t.Run(tc.name+" for an RST that no longer exists ends the reserved job", func(t *testing.T) {
			m := newReservationManager(t)
			reservedJobId := uuid.NewString()
			_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
			require.NoError(t, err)
			delete(m.workerManager.RemoteStorageTargets, 1)

			claim := newReservationRequest(false, reservedJobId)
			if tc.generationStatus != nil {
				claim.SetGenerationStatus(tc.generationStatus)
			}
			_, err = m.SubmitJobRequest(claim, "")

			require.ErrorContains(t, err, "requested RST does not exist")
			assert.Equal(t, tc.want, getReservationTestJob(t, m, reservedJobId).GetStatus().GetState())
		})
	}
}

// TestSubmitJobRequestReserveReplays pins what a RESERVE answers when its job_id already names a
// job on the path. A builder job reschedules after a crash and walks its paths again under the same
// IDs, so a replayed reserve must hand back the job in whatever state it reached:
//   - still RESERVED: nil, so the builder takes the lock and verifies the file again;
//   - claimed: the answer the claim got, so an accepted claim is not reserved a second time;
//   - cancelled before a claim: ErrJobNotReserved, so the builder moves on.
//
// A reserve under a different ID is another builder's, and must be refused by the reservation that
// already holds the path rather than replace or cancel it.
func TestSubmitJobRequestReserveReplays(t *testing.T) {
	reserve := func(t *testing.T, m *Manager, jobId string) {
		t.Helper()
		_, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")
		require.NoError(t, err)
	}

	t.Run("a replay of a job still reserved answers with the reservation", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		reserve(t, m, jobId)

		result, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")

		require.NoError(t, err)
		assert.Equal(t, beeremote.Job_RESERVED, result.GetJob().GetStatus().GetState())
	})

	t.Run("a replay of a job already claimed answers with the claim's answer", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		reserve(t, m, jobId)
		_, err := m.SubmitJobRequest(newReservationRequest(false, jobId), "")
		require.NoError(t, err)

		result, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")

		require.NoError(t, err, "an accepted claim answers nil, as the claim itself did")
		assert.Equal(t, beeremote.JobRequest_CLAIM, result.GetJob().GetRequest().GetReservation(), "the caller tells a claimed job from a reservation by its request")
		assert.NotEqual(t, beeremote.Job_RESERVED, result.GetJob().GetStatus().GetState())
	})

	t.Run("a replay of a reservation its builder cancelled answers with that cancel", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		reserve(t, m, jobId)
		cancel := newReservationRequest(false, jobId)
		cancel.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
			Message: "file changed",
		})
		_, err := m.SubmitJobRequest(cancel, "")
		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
		require.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())

		result, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")

		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
		assert.Equal(t, beeremote.Job_CANCELLED, result.GetJob().GetStatus().GetState())
	})

	t.Run("a replay of a reservation cancelled before any claim answers not reserved", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		reserve(t, m, jobId)
		require.NoError(t, m.cancelReservedRequest(newReservationRequest(true, jobId).GetPath(), jobId))

		result, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")

		require.ErrorIs(t, err, rst.ErrJobNotReserved)
		assert.Equal(t, beeremote.Job_CANCELLED, result.GetJob().GetStatus().GetState())
	})

	t.Run("a replay for another RST is refused as a collision", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		reserve(t, m, jobId)
		replay := newReservationRequest(true, jobId)
		replay.SetRemoteStorageTarget(2)

		_, err := m.SubmitJobRequest(replay, "")

		require.ErrorIs(t, err, rst.ErrJobNotAllowed)
		assert.Equal(t, beeremote.Job_RESERVED, getReservationTestJob(t, m, jobId).GetStatus().GetState(), "a collision must leave the reservation alone")
	})

	t.Run("a reserve under another ID is refused by the reservation holding the path", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		reserve(t, m, jobId)

		result, err := m.SubmitJobRequest(newReservationRequest(true, uuid.NewString()), "")

		require.ErrorIs(t, err, rst.ErrJobNotAllowed)
		assert.Equal(t, jobId, result.GetJob().GetId(), "remote answers with the reservation that blocked the request")
		assert.Equal(t, beeremote.Job_RESERVED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
	})
}

// getReservationTestJob reads one job back from m by path and ID.
func getReservationTestJob(t *testing.T, m *Manager, jobId string) *beeremote.Job {
	t.Helper()
	request := beeremote.GetJobsRequest_builder{
		ByJobIdAndPath: beeremote.GetJobsRequest_QueryIdAndPath_builder{
			JobId: jobId,
			Path:  newReservationRequest(false, "").GetPath(),
		}.Build(),
	}.Build()
	responses := make(chan *beeremote.GetJobsResponse, 1)
	require.NoError(t, m.GetJobs(context.Background(), request, responses))
	response := <-responses
	require.Len(t, response.GetResults(), 1)
	return response.GetResults()[0].GetJob()
}

// TestCancelReservedJob pins how a job still in RESERVED is cancelled. A reserved job has no work
// requests, but its claimer may already have changed the file. So the cancel runs the RST abort,
// which undoes the plan from the reservation's request. Who may cancel differs:
//
//   - Bulk teardown always may, through cancelReservedRequest.
//   - A user needs the force flag.
func TestCancelReservedJob(t *testing.T) {
	t.Run("bulk teardown aborts a reservation and releases its lock", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		// Count only the releases the teardown makes. Submitting the reservation also attempts one,
		// which the rule refuses because the reservation needs the lock.
		var lockReleases int
		m.releaseUnusedFileLockFn = func(string, map[string]*Job) (bool, error) {
			lockReleases++
			return true, nil
		}
		recorder := recordAborts(m)

		err = m.cancelReservedRequest(newReservationRequest(false, "").GetPath(), reservedJobId)

		require.NoError(t, err)
		job := getReservationTestJob(t, m, reservedJobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), "teardown must not leave the reservation blocking the path")
		assert.Equal(t, 1, recorder.aborts, "the claimer may already have changed the file")
		assert.Equal(t, 1, lockReleases, "the lock must be released together with the reservation")
	})

	t.Run("bulk teardown keeps a reservation whose abort failed", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		decisions := recordLockReleases(m)
		recorder := recordAborts(m)
		recorder.err = errors.New("unable to remove the placeholder")

		err = m.cancelReservedRequest(newReservationRequest(false, "").GetPath(), reservedJobId)

		require.Error(t, err)
		job := getReservationTestJob(t, m, reservedJobId)
		assert.Equal(t, beeremote.Job_FAILED, job.GetStatus().GetState())
		assert.Contains(t, job.GetStatus().GetMessage(), "unable to remove the placeholder")
		assert.Empty(t, decisions(), "a FAILED reservation keeps the lock so a cancel can retry the abort")
	})

	t.Run("a user cancel without force leaves a reservation in place", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		recorder := recordAborts(m)

		response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:     newReservationRequest(false, "").GetPath(),
			JobId:    new(reservedJobId),
			NewState: beeremote.UpdateJobsRequest_CANCELLED,
		}.Build())

		require.NoError(t, err)
		assert.Contains(t, response.GetMessage(), "rejecting cancel for reserved job")
		assert.Equal(t, beeremote.Job_RESERVED, getReservationTestJob(t, m, reservedJobId).GetStatus().GetState())
		assert.Equal(t, 0, recorder.aborts)
	})

	t.Run("a forced user cancel aborts a reservation", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		recorder := recordAborts(m)

		_, err = m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:        newReservationRequest(false, "").GetPath(),
			JobId:       new(reservedJobId),
			NewState:    beeremote.UpdateJobsRequest_CANCELLED,
			ForceUpdate: true,
		}.Build())

		require.NoError(t, err)
		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, reservedJobId).GetStatus().GetState())
		assert.Equal(t, 1, recorder.aborts)
	})

	t.Run("a claim of a cancelled reservation aborts it again", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		require.NoError(t, m.cancelReservedRequest(newReservationRequest(false, "").GetPath(), reservedJobId))
		// The claimer applied its plan after the cancel's abort ran, then claimed.
		recorder := recordAborts(m)

		_, err = m.SubmitJobRequest(newReservationRequest(false, reservedJobId), "")

		require.ErrorIs(t, err, rst.ErrJobNotReserved)
		assert.Equal(t, 1, recorder.aborts, "the claim's changes must be undone")
		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, reservedJobId).GetStatus().GetState())
	})
}

// TestSubmitJobRequestRejectsStateRoot checks that Remote refuses any job for a path inside the
// configured state root. The CLI sends a single file straight to Remote without a builder walk, so
// this check is the only one between such a request and the bulk operation state files.
func TestSubmitJobRequestRejectsStateRoot(t *testing.T) {
	newRequest := func(path string) *beeremote.JobRequest {
		return beeremote.JobRequest_builder{
			Path:                path,
			Name:                "state root job",
			RemoteStorageTarget: 1,
			Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
		}.Build()
	}

	tests := []struct {
		name      string
		stateRoot string
		path      string
		rejected  bool
	}{
		{name: "the default state root itself", stateRoot: rst.DefaultStateRoot, path: "/.beegfs-rst", rejected: true},
		{name: "a file below the default state root", stateRoot: rst.DefaultStateRoot, path: "/.beegfs-rst/job/1/state.bin", rejected: true},
		{name: "an unset state root means the default", stateRoot: "", path: "/.beegfs-rst/job/1/state.bin", rejected: true},
		{name: "a path that escapes back into the state root", stateRoot: rst.DefaultStateRoot, path: "/test/../.beegfs-rst/x", rejected: true},
		{name: "a file below a custom state root", stateRoot: "custom/state", path: "/custom/state/job/1/state.bin", rejected: true},
		{name: "the default state root when a custom one is set", stateRoot: "custom/state", path: "/.beegfs-rst/job/1/state.bin"},
		{name: "a sibling that only shares a name prefix", stateRoot: rst.DefaultStateRoot, path: "/.beegfs-rst2/file"},
		{name: "an ordinary file", stateRoot: rst.DefaultStateRoot, path: "/test/bulkfile"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := newReservationManager(t)
			m.config.StateRoot = test.stateRoot

			_, err := m.SubmitJobRequest(newRequest(test.path), "")
			if test.rejected {
				require.ErrorIs(t, err, rst.ErrJobNotAllowed)
				assert.ErrorContains(t, err, "state root")
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestAnyJobNeedsFileLock lists every job state so that a new state fails the test until someone
// decides whether a job in that state still relies on the content lock.
func TestAnyJobNeedsFileLock(t *testing.T) {
	type want struct {
		job     bool // a sync job in this state keeps the lock
		builder bool // a builder job in this state keeps the lock
	}
	needsLock := map[beeremote.Job_State]want{
		beeremote.Job_UNSPECIFIED: {job: true, builder: false},
		beeremote.Job_UNKNOWN:     {job: true, builder: false},
		beeremote.Job_UNASSIGNED:  {job: true, builder: false},
		beeremote.Job_RESERVED:    {job: true, builder: false},
		beeremote.Job_SCHEDULED:   {job: true, builder: true},
		beeremote.Job_RUNNING:     {job: true, builder: true},
		beeremote.Job_CANCELLING:  {job: true, builder: true},
		beeremote.Job_ERROR:       {job: true, builder: false},
		beeremote.Job_FAILED:      {job: true, builder: false},
		beeremote.Job_CANCELLED:   {job: false, builder: false},
		beeremote.Job_COMPLETED:   {job: false, builder: false},
		beeremote.Job_OFFLOADED:   {job: false, builder: false},
	}

	newJob := func(state beeremote.Job_State) *Job {
		return &Job{Job: beeremote.Job_builder{
			Request: beeremote.JobRequest_builder{Sync: &flex.SyncJob{}}.Build(),
			Status:  beeremote.Job_Status_builder{State: state}.Build(),
		}.Build()}
	}
	newBuilderJob := func(state beeremote.Job_State) *Job {
		return &Job{Job: beeremote.Job_builder{
			Request: beeremote.JobRequest_builder{Builder: &flex.BuilderJob{}}.Build(),
			Status:  beeremote.Job_Status_builder{State: state}.Build(),
		}.Build()}
	}

	for name, value := range beeremote.Job_State_value {
		state := beeremote.Job_State(value)
		t.Run(name, func(t *testing.T) {
			want, ok := needsLock[state]
			require.True(t, ok, "add job state %s to this test", name)

			// The state decides alone, and a job that needs the lock is found among jobs that do not.
			assert.Equal(t, want.job, anyJobNeedsFileLock(map[string]*Job{"1": newJob(state)}), "sync job")
			assert.Equal(t, want.job, anyJobNeedsFileLock(map[string]*Job{
				"1": newJob(beeremote.Job_COMPLETED),
				"2": newJob(state),
				"3": newJob(beeremote.Job_CANCELLED),
			}), "sync job among finished jobs")
			assert.Equal(t, want.builder, anyJobNeedsFileLock(map[string]*Job{"1": newBuilderJob(state)}), "builder job")
		})
	}

	assert.False(t, anyJobNeedsFileLock(nil), "a path with no jobs does not need the lock")
}

// TestUpdateJobsReleasesLockBeforeCommit checks that UpdateJobs decides the lock release while it
// still holds the path entry. The stub reads the committed entry during the release. If the release
// ran after the commit, as it once did from a defer, the committed job would already be CANCELLED.
func TestUpdateJobsReleasesLockBeforeCommit(t *testing.T) {
	m := newReservationManager(t)
	path := newReservationRequest(false, "").GetPath()
	reservedJobId := uuid.NewString()
	_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
	require.NoError(t, err)

	var lockReleases int
	m.releaseUnusedFileLockFn = func(releasePath string, jobs map[string]*Job) (bool, error) {
		lockReleases++
		assert.Equal(t, beeremote.Job_CANCELLED, jobs[reservedJobId].GetStatus().GetState(), "the release must see the update it follows")

		committed, err := m.pathStore.GetEntry(releasePath)
		require.NoError(t, err)
		assert.Equal(t, beeremote.Job_RESERVED, committed.Value[reservedJobId].GetStatus().GetState(), "the release must run before the entry is committed")
		return true, nil
	}

	_, err = m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
		Path:        path,
		JobId:       new(reservedJobId),
		NewState:    beeremote.UpdateJobsRequest_CANCELLED,
		ForceUpdate: true,
	}.Build())

	require.NoError(t, err)
	assert.Equal(t, 1, lockReleases)
	assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, reservedJobId).GetStatus().GetState())
}

// TestSubmitJobRequestReplays checks that a request sent again under the same job_id, after its
// submitter lost the response, gets back the job and the answer the first request got. Remote
// commits the path entry before it replies, so a lost reply does not mean nothing was recorded.
func TestSubmitJobRequestReplays(t *testing.T) {
	path := newReservationRequest(false, "").GetPath()
	plainWithId := func(jobId string) *beeremote.JobRequest {
		request := newReservationRequest(false, "")
		request.SetJobId(jobId)
		return request
	}
	jobsOnPath := func(t *testing.T, m *Manager) int {
		t.Helper()
		entry, err := m.pathStore.GetEntry(path)
		require.NoError(t, err)
		return len(entry.Value)
	}

	t.Run("a replayed request gets its job back instead of a second job", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		first, err := m.SubmitJobRequest(plainWithId(jobId), "")
		require.NoError(t, err)
		require.Equal(t, jobId, first.GetJob().GetId(), "the job must be created under the caller's ID")

		replay, err := m.SubmitJobRequest(plainWithId(jobId), "")

		require.NoError(t, err)
		assert.Equal(t, jobId, replay.GetJob().GetId())
		assert.Equal(t, 1, jobsOnPath(t, m))
		assert.Equal(t, beeremote.SubmitJobResponse_CREATED, getReservationTestJob(t, m, jobId).GetSubmitStatus())
	})

	t.Run("a replayed refusal gets the same refusal back", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		refused := func() *beeremote.JobRequest {
			request := plainWithId(jobId)
			request.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
				State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
				Message: "the file changed",
			})
			return request
		}
		_, err := m.SubmitJobRequest(refused(), "")
		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)

		replay, err := m.SubmitJobRequest(refused(), "")

		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
		assert.Equal(t, jobId, replay.GetJob().GetId())
		assert.Equal(t, 1, jobsOnPath(t, m))
	})

	t.Run("a job ID that names a different request is refused", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(plainWithId(jobId), "")
		require.NoError(t, err)

		other := plainWithId(jobId)
		other.SetRemoteStorageTarget(2)
		_, err = m.SubmitJobRequest(other, "")

		require.ErrorIs(t, err, rst.ErrJobNotAllowed)
		assert.ErrorContains(t, err, "already names a job for a different request")
		assert.Equal(t, 1, jobsOnPath(t, m))
	})

	t.Run("a claim without a job ID is refused", func(t *testing.T) {
		m := newReservationManager(t)
		claim := newReservationRequest(false, "")
		claim.SetReservation(beeremote.JobRequest_CLAIM)

		_, err := m.SubmitJobRequest(claim, "")

		require.ErrorIs(t, err, rst.ErrJobNotAllowed)
		assert.ErrorContains(t, err, "must name the reserved job with job_id")
	})

	t.Run("a replayed claim that was accepted answers already exists", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		_, err = m.SubmitJobRequest(newReservationRequest(false, reservedJobId), "")
		require.NoError(t, err)

		_, err = m.SubmitJobRequest(newReservationRequest(false, reservedJobId), "")

		require.ErrorIs(t, err, rst.ErrJobAlreadyExists, "the sync node treats this answer to a claim as success")
	})

	t.Run("a replayed claim that was refused gets its refusal back", func(t *testing.T) {
		m := newReservationManager(t)
		reservedJobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, reservedJobId), "")
		require.NoError(t, err)
		claim := func() *beeremote.JobRequest {
			request := newReservationRequest(false, reservedJobId)
			request.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
				State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
				Message: "object no longer exists",
			})
			return request
		}
		_, err = m.SubmitJobRequest(claim(), "")
		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)

		_, err = m.SubmitJobRequest(claim(), "")

		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
		assert.NotErrorIs(t, err, rst.ErrJobAlreadyExists, "a refused claim must not be reported as claimed")
	})
}

// TestSubmitJobRequestReplaysWithoutStoredAnswer checks replays of jobs that have no stored submit
// answer. Remote records INVALID when a request fails with an error that has no status of its own.
// Such a job answers from its state, so a job that was not refused never replays as a refusal.
func TestSubmitJobRequestReplaysWithoutStoredAnswer(t *testing.T) {
	path := newReservationRequest(false, "").GetPath()
	// withoutStoredAnswer rewrites a stored job to have no submit answer and the given state.
	withoutStoredAnswer := func(t *testing.T, m *Manager, jobId string, state beeremote.Job_State) {
		t.Helper()
		entry, commit, err := m.pathStore.GetAndLockEntry(path)
		require.NoError(t, err)
		job := entry.Value[jobId]
		job.SetSubmitStatus(beeremote.SubmitJobResponse_INVALID)
		job.GetStatus().SetState(state)
		require.NoError(t, commit())
	}
	plainWithId := func(jobId string) *beeremote.JobRequest {
		request := newReservationRequest(false, "")
		request.SetJobId(jobId)
		return request
	}

	t.Run("a job that was not refused replays as accepted", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(plainWithId(jobId), "")
		require.NoError(t, err)
		withoutStoredAnswer(t, m, jobId, beeremote.Job_SCHEDULED)

		replay, err := m.SubmitJobRequest(plainWithId(jobId), "")

		require.NoError(t, err, "a job with no stored answer must not be read as refused, or the builder would undo under it")
		assert.Equal(t, jobId, replay.GetJob().GetId())
	})

	t.Run("a job that failed replays as refused", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(plainWithId(jobId), "")
		require.NoError(t, err)
		withoutStoredAnswer(t, m, jobId, beeremote.Job_FAILED)

		_, err = m.SubmitJobRequest(plainWithId(jobId), "")

		require.Error(t, err)
		assert.ErrorContains(t, err, "was not accepted")
	})
}

// TestSubmitStatus checks the mapping between submit errors and wire statuses, and that a stored
// status rebuilds an error that maps back to the same status.
func TestSubmitStatus(t *testing.T) {
	tests := []struct {
		err  error
		want beeremote.SubmitJobResponse_ResponseStatus
	}{
		{nil, beeremote.SubmitJobResponse_CREATED},
		{rst.ErrJobAlreadyComplete, beeremote.SubmitJobResponse_ALREADY_COMPLETE},
		{rst.ErrJobAlreadyOffloaded, beeremote.SubmitJobResponse_ALREADY_OFFLOADED},
		{rst.ErrJobAlreadyExists, beeremote.SubmitJobResponse_EXISTING},
		{rst.ErrJobFailedPrecondition, beeremote.SubmitJobResponse_FAILED_PRECONDITION},
		// ErrJobBlockedByActiveJob unwraps to ErrJobNotAllowed and must keep its own status.
		{rst.ErrJobBlockedByActiveJob, beeremote.SubmitJobResponse_BLOCKED_BY_ACTIVE_JOB},
		{rst.ErrJobNotAllowed, beeremote.SubmitJobResponse_NOT_ALLOWED},
		// ErrReservationMissing unwraps to ErrJobNotReserved and must keep its own status.
		{rst.ErrReservationMissing, beeremote.SubmitJobResponse_RESERVATION_MISSING},
		{rst.ErrJobNotReserved, beeremote.SubmitJobResponse_NOT_RESERVED},
	}
	for _, tt := range tests {
		t.Run(tt.want.String(), func(t *testing.T) {
			got, ok := SubmitResponseStatus(tt.err)
			require.True(t, ok)
			assert.Equal(t, tt.want, got)

			job := &Job{Job: beeremote.Job_builder{
				Id:           "job",
				Status:       beeremote.Job_Status_builder{Message: "detail"}.Build(),
				SubmitStatus: got,
			}.Build()}
			roundTrip, ok := SubmitResponseStatus(storedSubmitError(job))
			require.True(t, ok)
			assert.Equal(t, tt.want, roundTrip, "a replay must get the same status as the first request")
		})
	}

	status, ok := SubmitResponseStatus(errors.New("an unexpected failure"))
	assert.False(t, ok, "other errors are returned to the caller as gRPC errors")
	assert.Equal(t, beeremote.SubmitJobResponse_INVALID, status)
}

// TestSubmitJobRequestRejectsAlreadyExistsFromGeneration checks that generating work requests can't
// produce an EXISTING answer. Only the conflict check may answer EXISTING, because only it can name
// the active job the answer refers to, and a sync node counts EXISTING as success for a claim.
func TestSubmitJobRequestRejectsAlreadyExistsFromGeneration(t *testing.T) {
	m := newReservationManager(t)
	mockRST, ok := m.workerManager.RemoteStorageTargets[1].(*rst.MockClient)
	require.True(t, ok)
	mockRST.On("GenerateWorkRequests", mock.Anything, mock.Anything).Return(nil, nil, rst.ErrJobAlreadyExists)

	request := beeremote.JobRequest_builder{
		Path:                "/test/bulkfile",
		RemoteStorageTarget: 1,
		Sync:                flex.SyncJob_builder{Operation: flex.SyncJob_UPLOAD}.Build(),
	}.Build()
	result, err := m.SubmitJobRequest(request, "")

	require.Error(t, err)
	assert.NotErrorIs(t, err, rst.ErrJobAlreadyExists, "the answer must not reach the caller as EXISTING")
	assert.ErrorContains(t, err, "this is a bug")
	assert.Equal(t, beeremote.Job_FAILED, result.GetJob().GetStatus().GetState(), "the request is recorded so the failure is visible")
}

// recordLockReleases replaces the release function with one that applies the real rule but never
// touches a file. Each call appends whether the rule kept the lock. The returned function reads
// the decisions so far.
func recordLockReleases(m *Manager) func() []bool {
	var kept []bool
	m.releaseUnusedFileLockFn = func(path string, jobs map[string]*Job) (bool, error) {
		needed := anyJobNeedsFileLock(jobs)
		kept = append(kept, needed)
		return !needed, nil
	}
	return func() []bool { return kept }
}

// TestSubmitJobRequestReleasesAtEndOfCall checks that every submit ends with a release attempt
// decided by the rule, so a refused or terminal request never leaves a lock no job needs.
func TestSubmitJobRequestReleasesAtEndOfCall(t *testing.T) {
	t.Run("a scheduled job keeps the lock", func(t *testing.T) {
		m := newReservationManager(t)
		decisions := recordLockReleases(m)

		_, err := m.SubmitJobRequest(newReservationRequest(false, ""), "")

		require.NoError(t, err)
		assert.Equal(t, []bool{true}, decisions())
	})

	t.Run("a refused request releases the lock", func(t *testing.T) {
		m := newReservationManager(t)
		decisions := recordLockReleases(m)
		request := newReservationRequest(false, "")
		request.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
			Message: "the file changed",
		})

		_, err := m.SubmitJobRequest(request, "")

		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition)
		assert.Equal(t, []bool{false}, decisions(), "the CANCELLED job needs no lock")
	})

	t.Run("a refused claim releases the lock", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")
		require.NoError(t, err)
		require.NoError(t, m.cancelReservedRequest(newReservationRequest(false, "").GetPath(), jobId))
		decisions := recordLockReleases(m)

		_, err = m.SubmitJobRequest(newReservationRequest(false, jobId), "")

		require.ErrorIs(t, err, rst.ErrJobNotReserved)
		assert.Equal(t, []bool{false}, decisions(), "no job needs the lock, so the claimer undoes unlocked")
	})
}

// TestSubmitJobRequestRecordsFailedRelease checks that a release that fails at the end of a request
// is recorded on a FAILED job of that request. The job shows the stuck lock, and cancelling it
// retries the release.
func TestSubmitJobRequestRecordsFailedRelease(t *testing.T) {
	path := newReservationRequest(false, "").GetPath()
	// failReleases makes every release the rule allows fail, as an unreachable metadata server
	// would.
	failReleases := func(m *Manager) {
		m.releaseUnusedFileLockFn = func(path string, jobs map[string]*Job) (bool, error) {
			if anyJobNeedsFileLock(jobs) {
				return false, nil
			}
			return false, errors.New("metadata server unreachable")
		}
	}
	requireFailedRelease := func(t *testing.T, m *Manager, result *beeremote.JobResult) {
		t.Helper()
		job := getReservationTestJob(t, m, result.GetJob().GetId())
		assert.Equal(t, beeremote.Job_FAILED, job.GetStatus().GetState())
		assert.Contains(t, job.GetStatus().GetMessage(), "unable to release the content lock, cancel this job to try again")
	}
	refused := func(jobId string) *beeremote.JobRequest {
		request := newReservationRequest(false, "")
		request.SetJobId(jobId)
		request.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION,
			Message: "the file changed",
		})
		return request
	}

	t.Run("the job the request recorded is turned FAILED", func(t *testing.T) {
		m := newReservationManager(t)
		failReleases(m)
		jobId := uuid.NewString()

		result, err := m.SubmitJobRequest(refused(jobId), "")

		require.ErrorIs(t, err, rst.ErrJobFailedPrecondition, "the answer is not changed")
		require.Equal(t, jobId, result.GetJob().GetId())
		requireFailedRelease(t, m, result)
	})

	t.Run("a request that recorded nothing gets a FAILED job under its ID", func(t *testing.T) {
		m := newReservationManager(t)
		failReleases(m)
		jobId := uuid.NewString()

		result, err := m.SubmitJobRequest(newReservationRequest(false, jobId), "")

		require.ErrorIs(t, err, rst.ErrReservationMissing)
		require.Equal(t, jobId, result.GetJob().GetId())
		requireFailedRelease(t, m, result)
	})

	t.Run("another request's job is left alone", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(refused(jobId), "")
		require.Error(t, err)
		failReleases(m)
		other := refused(jobId)
		other.SetRemoteStorageTarget(2)

		result, err := m.SubmitJobRequest(other, "")

		require.ErrorIs(t, err, rst.ErrJobNotAllowed)
		require.NotEqual(t, jobId, result.GetJob().GetId(), "the failure must be recorded on a job of its own")
		requireFailedRelease(t, m, result)
		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
	})

	t.Run("cancelling the FAILED job retries the release", func(t *testing.T) {
		m := newReservationManager(t)
		failReleases(m)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(refused(jobId), "")
		require.Error(t, err)
		decisions := recordLockReleases(m)

		_, err = m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:     path,
			JobId:    new(jobId),
			NewState: beeremote.UpdateJobsRequest_CANCELLED,
		}.Build())

		require.NoError(t, err)
		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
		assert.Equal(t, []bool{false}, decisions(), "the cancel must retry the release")
	})
}

// abortRecorder wraps an RST and counts the aborts remote asks it for. A test reads aborts to
// prove a cancel did or did not reach the RST abort.
type abortRecorder struct {
	rst.Provider
	aborts int
	// err, when set, is what every abort returns.
	err error
	// events, when set, gets "abort" appended for every abort, so a test can order it against
	// other calls.
	events *[]string
	// finishes counts the calls that complete a job instead of aborting it.
	finishes int
	// finishErr, when set, is what every such call returns.
	finishErr error
	// abortResults holds the work results the last abort was given.
	abortResults []*flex.Work
	// abortContentLock holds the content lock the last abort was given.
	abortContentLock rst.ContentLock
}

func (r *abortRecorder) CompleteWorkRequests(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool, contentLock rst.ContentLock) error {
	if !abort {
		r.finishes++
		if r.finishErr != nil {
			return r.finishErr
		}
	}
	if abort {
		r.aborts++
		r.abortResults = workResults
		r.abortContentLock = contentLock
		if r.events != nil {
			*r.events = append(*r.events, "abort")
		}
		if r.err != nil {
			return r.err
		}
	}
	return r.Provider.CompleteWorkRequests(ctx, job, workResults, abort, contentLock)
}

// recordAborts replaces RST 1 of m with an abortRecorder and returns it.
func recordAborts(m *Manager) *abortRecorder {
	recorder := &abortRecorder{Provider: m.workerManager.RemoteStorageTargets[1]}
	m.workerManager.RemoteStorageTargets[1] = recorder
	return recorder
}

// TestCancelJobAbort checks when a cancel runs the RST abort. The abort decides from the job's own
// request and work results what to undo, and it is safe to repeat. So a cancel runs it for every
// job, except one whose request reports that nothing was changed. The RST's own abort tests cover
// what it undoes for each kind of job.
func TestCancelJobAbort(t *testing.T) {
	path := newReservationRequest(false, "").GetPath()
	failReleases := func(m *Manager) {
		m.releaseUnusedFileLockFn = func(path string, jobs map[string]*Job) (bool, error) {
			if anyJobNeedsFileLock(jobs) {
				return false, nil
			}
			return false, errors.New("metadata server unreachable")
		}
	}
	cancel := func(t *testing.T, m *Manager, jobId string, force bool) {
		t.Helper()
		response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:        path,
			JobId:       new(jobId),
			NewState:    beeremote.UpdateJobsRequest_CANCELLED,
			ForceUpdate: force,
		}.Build())
		require.NoError(t, err)
		require.True(t, response.GetOk(), response.GetMessage())
	}

	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprintf("a refused claim whose release failed (force=%t)", force), func(t *testing.T) {
			m := newReservationManager(t)
			failReleases(m)
			jobId := uuid.NewString()
			// A claim of a job that does not exist is refused before any job is recorded. Its own
			// job undoes its changes, and the failed release records it.
			recorder := recordAborts(m)
			_, err := m.SubmitJobRequest(newReservationRequest(false, jobId), "")
			require.ErrorIs(t, err, rst.ErrReservationMissing)
			require.Equal(t, beeremote.Job_FAILED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
			require.Equal(t, 1, recorder.aborts, "remote undoes a refused claim's changes")
			decisions := recordLockReleases(m)

			cancel(t, m, jobId, force)

			assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
			assert.Equal(t, 2, recorder.aborts, "the cancel repeats the abort, which is safe")
			assert.Equal(t, []bool{false}, decisions(), "the cancel must retry the release")
		})

		t.Run(fmt.Sprintf("a finished job whose release failed (force=%t)", force), func(t *testing.T) {
			m := newReservationManager(t)
			result, err := m.SubmitJobRequest(newReservationRequest(false, ""), "")
			require.NoError(t, err)
			jobId := result.GetJob().GetId()
			failReleases(m)
			for _, work := range result.GetWorkResults() {
				require.NoError(t, m.UpdateWork(flex.Work_builder{
					Path:      path,
					JobId:     jobId,
					RequestId: work.GetWork().GetRequestId(),
					Status:    flex.Work_Status_builder{State: flex.Work_COMPLETED}.Build(),
					Parts:     []*flex.Work_Part{},
				}.Build()))
			}
			job := getReservationTestJob(t, m, jobId)
			require.Equal(t, beeremote.Job_FAILED, job.GetStatus().GetState())
			require.Contains(t, job.GetStatus().GetMessage(), "unable to clear lock")
			decisions := recordLockReleases(m)
			recorder := recordAborts(m)

			cancel(t, m, jobId, force)

			assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
			assert.Equal(t, 1, recorder.aborts, "the abort finds the finished work and leaves it")
			assert.Equal(t, []bool{false}, decisions(), "the cancel must retry the release")
		})
	}

	t.Run("a refused claim is aborted before the lock release", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")
		require.NoError(t, err)
		var events []string
		recorder := recordAborts(m)
		recorder.events = &events
		m.releaseUnusedFileLockFn = func(path string, jobs map[string]*Job) (bool, error) {
			events = append(events, "release")
			return !anyJobNeedsFileLock(jobs), nil
		}
		claim := newReservationRequest(false, jobId)
		claim.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_ERROR,
			Message: "rollback also failed",
		})

		_, err = m.SubmitJobRequest(claim, "")

		require.Error(t, err)
		assert.Equal(t, []string{"abort", "release"}, events, "the undo must run while the lock still holds")
		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
	})

	t.Run("a refused claim whose abort failed keeps the lock", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")
		require.NoError(t, err)
		recorder := recordAborts(m)
		recorder.err = errors.New("unable to restore the stub")
		decisions := recordLockReleases(m)
		claim := newReservationRequest(false, jobId)
		claim.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{
			State:   beeremote.JobRequest_GenerationStatus_ERROR,
			Message: "rollback also failed",
		})

		_, err = m.SubmitJobRequest(claim, "")

		require.Error(t, err)
		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_FAILED, job.GetStatus().GetState())
		assert.Contains(t, job.GetStatus().GetMessage(), "unable to restore the stub")
		assert.Equal(t, []bool{true}, decisions())
	})

	t.Run("a refused claim for a removed RST is aborted once the RST is back", func(t *testing.T) {
		m := newReservationManager(t)
		jobId := uuid.NewString()
		_, err := m.SubmitJobRequest(newReservationRequest(true, jobId), "")
		require.NoError(t, err)
		// Remote refuses the claim because RST 1 is gone, then the RST is configured again.
		provider := m.workerManager.RemoteStorageTargets[1]
		delete(m.workerManager.RemoteStorageTargets, 1)
		_, err = m.SubmitJobRequest(newReservationRequest(false, jobId), "")
		require.Error(t, err)
		m.workerManager.RemoteStorageTargets[1] = provider
		require.Equal(t, beeremote.Job_FAILED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
		recorder := recordAborts(m)

		cancel(t, m, jobId, false)

		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
		assert.Equal(t, 1, recorder.aborts)
	})

	// A request that carries a generation status is never scheduled. Its status decides whether a
	// cancel may run the RST abort. ERROR is defined as needing CompleteWorkRequests to clean up,
	// so it keeps the abort. The release at the end of these submits succeeds, so only the
	// generation status can mark the job.
	for _, tc := range []struct {
		state      beeremote.JobRequest_GenerationStatus_State
		message    string
		recorded   beeremote.Job_State
		force      bool
		wantAborts int
	}{
		{beeremote.JobRequest_GenerationStatus_ERROR, "rollback also failed", beeremote.Job_FAILED, false, 1},
		{beeremote.JobRequest_GenerationStatus_FAILED_PRECONDITION, "the file changed", beeremote.Job_CANCELLED, true, 0},
		{beeremote.JobRequest_GenerationStatus_ALREADY_COMPLETE, "", beeremote.Job_COMPLETED, true, 0},
		{beeremote.JobRequest_GenerationStatus_ALREADY_OFFLOADED, "", beeremote.Job_OFFLOADED, true, 0},
	} {
		t.Run(fmt.Sprintf("a request with generation status %s", tc.state), func(t *testing.T) {
			m := newReservationManager(t)
			recordLockReleases(m)
			jobId := uuid.NewString()
			request := newReservationRequest(false, "")
			request.SetJobId(jobId)
			request.SetGenerationStatus(&beeremote.JobRequest_GenerationStatus{State: tc.state, Message: tc.message})
			_, err := m.SubmitJobRequest(request, "")
			require.Error(t, err)
			require.Equal(t, tc.recorded, getReservationTestJob(t, m, jobId).GetStatus().GetState())
			recorder := recordAborts(m)

			cancel(t, m, jobId, tc.force)

			assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
			assert.Equal(t, tc.wantAborts, recorder.aborts)
		})
	}

	t.Run("a job that failed after its work ran is aborted", func(t *testing.T) {
		m := newReservationManager(t)
		result, err := m.SubmitJobRequest(newReservationRequest(false, ""), "")
		require.NoError(t, err)
		jobId := result.GetJob().GetId()
		for _, work := range result.GetWorkResults() {
			require.NoError(t, m.UpdateWork(flex.Work_builder{
				Path:      path,
				JobId:     jobId,
				RequestId: work.GetWork().GetRequestId(),
				Status:    flex.Work_Status_builder{State: flex.Work_FAILED}.Build(),
				Parts:     []*flex.Work_Part{},
			}.Build()))
		}
		require.Equal(t, beeremote.Job_FAILED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
		recorder := recordAborts(m)

		cancel(t, m, jobId, true)

		assert.Equal(t, 1, recorder.aborts, "work ran and failed, so the RST may hold partial results")
	})

	t.Run("a forced cancel whose abort failed leaves the job cancelled", func(t *testing.T) {
		m := newReservationManager(t)
		result, err := m.SubmitJobRequest(newReservationRequest(false, ""), "")
		require.NoError(t, err)
		jobId := result.GetJob().GetId()
		// A FAILED job skips stopping its work on a cancel that is not forced, so the abort decides
		// the outcome.
		for _, work := range result.GetWorkResults() {
			require.NoError(t, m.UpdateWork(flex.Work_builder{
				Path:      path,
				JobId:     jobId,
				RequestId: work.GetWork().GetRequestId(),
				Status:    flex.Work_Status_builder{State: flex.Work_FAILED}.Build(),
				Parts:     []*flex.Work_Part{},
			}.Build()))
		}
		recorder := recordAborts(m)
		recorder.err = errors.New("failed to replace incomplete download with stub file")

		response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:     path,
			JobId:    new(jobId),
			NewState: beeremote.UpdateJobsRequest_CANCELLED,
		}.Build())
		require.NoError(t, err)
		require.False(t, response.GetOk())
		job := getReservationTestJob(t, m, jobId)
		require.Equal(t, beeremote.Job_FAILED, job.GetStatus().GetState())
		require.Contains(t, job.GetStatus().GetMessage(), "failed to replace incomplete download with stub file")

		cancel(t, m, jobId, true)

		assert.Equal(t, beeremote.Job_CANCELLED, getReservationTestJob(t, m, jobId).GetStatus().GetState(), "force leaves the file as it is")
	})
}

// TestCancelAnsweredCompleted covers a cancel that loses the race with the job's work. The sync
// node finished the work request before the cancel reached it, so it answers COMPLETED, and Remote
// has not yet processed the final result. The cancel must end in a defined state:
//
//   - Every work request completed: the job is finished, not aborted, and ends COMPLETED. An abort
//     cannot undo every kind of finished work.
//   - Every work request completed and the cancel is forced: the job is finished, then aborted,
//     and ends CANCELLED. That is how a forced cancel of a job that already completed ends.
//   - The finish fails: a plain cancel leaves the job FAILED and fails. A forced cancel aborts the
//     job and ends CANCELLED.
//   - Any work request really cancelled: the job is aborted and ends CANCELLED, as before.
//
// Except for a failed plain cancel, the cancel succeeds and the file lock no job needs is released.
// A failed cancel keeps the lock.
func TestCancelAnsweredCompleted(t *testing.T) {
	finishErr := errors.New("remote object changed")
	for _, tc := range []struct {
		name         string
		answer       flex.Work_State
		force        bool
		finishErr    error
		wantOk       bool
		wantState    beeremote.Job_State
		wantFinishes int
		wantAborts   int
		wantResponse string
		// noRelease is set when the cancel fails. The job keeps its lock, so no release is tried.
		noRelease bool
	}{
		{name: "work completed before the cancel", answer: flex.Work_COMPLETED, wantOk: true, wantState: beeremote.Job_COMPLETED, wantFinishes: 1, wantResponse: "completed before it could be cancelled"},
		{name: "work completed before a forced cancel", answer: flex.Work_COMPLETED, force: true, wantOk: true, wantState: beeremote.Job_CANCELLED, wantFinishes: 1, wantAborts: 1},
		{name: "finish failed", answer: flex.Work_COMPLETED, finishErr: finishErr, wantState: beeremote.Job_FAILED, wantFinishes: 1, noRelease: true},
		{name: "finish failed on a forced cancel", answer: flex.Work_COMPLETED, force: true, finishErr: finishErr, wantOk: true, wantState: beeremote.Job_CANCELLED, wantFinishes: 1, wantAborts: 1},
		{name: "work cancelled", answer: flex.Work_CANCELLED, wantOk: true, wantState: beeremote.Job_CANCELLED, wantAborts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newScriptedManager(t, 1, nil, answerState(tc.answer, ""))
			result, err := m.SubmitJobRequest(newReservationRequest(false, ""), "")
			require.NoError(t, err)
			jobId := result.GetJob().GetId()
			recorder := recordAborts(m)
			recorder.finishErr = tc.finishErr
			decisions := recordLockReleases(m)

			response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
				Path:        newReservationRequest(false, "").GetPath(),
				JobId:       new(jobId),
				NewState:    beeremote.UpdateJobsRequest_CANCELLED,
				ForceUpdate: tc.force,
			}.Build())

			require.NoError(t, err)
			assert.Equal(t, tc.wantOk, response.GetOk(), response.GetMessage())
			assert.Contains(t, response.GetMessage(), tc.wantResponse)
			job := getReservationTestJob(t, m, jobId)
			assert.Equal(t, tc.wantState, job.GetStatus().GetState(), job.GetStatus().GetMessage())
			assert.Equal(t, tc.wantFinishes, recorder.finishes, "finishes")
			assert.Equal(t, tc.wantAborts, recorder.aborts, "aborts")
			if tc.noRelease {
				assert.Empty(t, decisions(), "a failed cancel must keep the lock")
			} else {
				assert.Equal(t, []bool{false}, decisions(), "the cancel must release the lock no job needs")
			}
		})
	}
}

// TestForcedCancelNeverFinishesATerminalJob covers a forced cancel of a job that already finished,
// while a node still answers COMPLETED for its work. That happens when the node has not yet dropped
// the work request it reported. The job must not be finished a second time. For a CANCELLED job a
// second finish could write a stub over a file that no lock protects any more. UpdateWork has the
// same guard for a late result.
func TestForcedCancelNeverFinishesATerminalJob(t *testing.T) {
	m := newScriptedManager(t, 1, nil, answerState(flex.Work_COMPLETED, ""))
	result, err := m.SubmitJobRequest(newReservationRequest(false, ""), "")
	require.NoError(t, err)
	jobId := result.GetJob().GetId()
	recorder := recordAborts(m)
	cancel := func(force bool) {
		t.Helper()
		response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
			Path:        newReservationRequest(false, "").GetPath(),
			JobId:       new(jobId),
			NewState:    beeremote.UpdateJobsRequest_CANCELLED,
			ForceUpdate: force,
		}.Build())
		require.NoError(t, err)
		require.True(t, response.GetOk(), response.GetMessage())
	}

	cancel(false)
	require.Equal(t, beeremote.Job_COMPLETED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
	require.Equal(t, 1, recorder.finishes)

	cancel(true)
	job := getReservationTestJob(t, m, jobId)
	assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
	assert.Equal(t, 1, recorder.finishes, "a completed job must not be finished again")
	assert.Equal(t, 1, recorder.aborts)

	cancel(true)
	job = getReservationTestJob(t, m, jobId)
	assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
	assert.Equal(t, 1, recorder.finishes, "a cancelled job must not be finished again")
	assert.Equal(t, 2, recorder.aborts)
}

// submitSplitJob submits a job with two requests and returns its ID.
func submitSplitJob(t *testing.T, m *Manager) string {
	t.Helper()
	result, err := m.SubmitJobRequest(beeremote.JobRequest_builder{
		Path:                testJobPath,
		Name:                "split job",
		RemoteStorageTarget: 1,
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
	}.Build(), "")
	require.NoError(t, err)
	require.Len(t, result.GetWorkResults(), 2)
	return result.GetJob().GetId()
}

// completedWork is the result a node reports, or answers a cancel with, once requestID finished.
func completedWork(jobId string, requestID string) *flex.Work {
	return &flex.Work{
		Path:      testJobPath,
		JobId:     jobId,
		RequestId: requestID,
		Status:    &flex.Work_Status{State: flex.Work_COMPLETED, Message: "all parts of this work request are completed"},
		Parts:     []*flex.Work_Part{{PartNumber: 1, EntityTag: "etag-" + requestID, Completed: true}},
	}
}

// reportCompleted delivers requestID's final report to remote, as its node does once it finishes.
func reportCompleted(t *testing.T, m *Manager, jobId string, requestID string) {
	t.Helper()
	require.NoError(t, m.UpdateWork(completedWork(jobId, requestID)))
}

// cancelJob cancels jobId and returns the response.
func cancelJob(t *testing.T, m *Manager, jobId string, force bool) *beeremote.UpdateJobsResponse {
	t.Helper()
	response, err := m.UpdateJobs(beeremote.UpdateJobsRequest_builder{
		Path:        testJobPath,
		JobId:       new(jobId),
		NewState:    beeremote.UpdateJobsRequest_CANCELLED,
		ForceUpdate: force,
	}.Build())
	require.NoError(t, err)
	return response
}

// Answers a sync node gives to a cancel for a request it already finished.
var (
	// answerNotFound is a node that holds no other request of the job.
	answerNotFound = func(*flex.UpdateWorkRequest) (*flex.Work, error) {
		return nil, fmt.Errorf("node: %w", worker.ErrWorkRequestNotFound)
	}
	// answerNothing is a node that still holds another request of the same job.
	answerNothing = func(*flex.UpdateWorkRequest) (*flex.Work, error) { return nil, nil }
	// answerUnreachable is a node remote cannot reach.
	answerUnreachable = func(*flex.UpdateWorkRequest) (*flex.Work, error) {
		return nil, errors.New("connection refused")
	}
	// answerCompleted is a node that finished the request but has not delivered its report.
	answerCompleted = func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
		return completedWork(request.GetJobId(), request.GetRequestId()), nil
	}
)

// TestCancelRacesLastSegment covers a cancel that races the last request of a split job. Request
// "0" reported COMPLETED earlier, and request "1"'s node answers COMPLETED. A plain cancel must end
// the job COMPLETED and a forced one CANCELLED, whatever request 0's node answers: NotFound on two
// nodes, nothing on one node, or an error when it is unreachable.
func TestCancelRacesLastSegment(t *testing.T) {
	for _, tc := range []struct {
		name      string
		nodes     int
		answer0   worker.MockUpdateWorkFn
		force     bool
		wantState beeremote.Job_State
		wantAbort int
	}{
		{name: "two nodes", nodes: 2, answer0: answerNotFound, wantState: beeremote.Job_COMPLETED},
		{name: "two nodes forced", nodes: 2, answer0: answerNotFound, force: true, wantState: beeremote.Job_CANCELLED, wantAbort: 1},
		{name: "one node", nodes: 1, answer0: answerNothing, wantState: beeremote.Job_COMPLETED},
		{name: "one node forced", nodes: 1, answer0: answerNothing, force: true, wantState: beeremote.Job_CANCELLED, wantAbort: 1},
		{name: "unreachable node", nodes: 2, answer0: answerUnreachable, wantState: beeremote.Job_COMPLETED},
		{name: "unreachable node forced", nodes: 2, answer0: answerUnreachable, force: true, wantState: beeremote.Job_CANCELLED, wantAbort: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newScriptedManager(t, tc.nodes, nil, func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
				if request.GetRequestId() == "0" {
					return tc.answer0(request)
				}
				return answerCompleted(request)
			})
			jobId := submitSplitJob(t, m)
			reportCompleted(t, m, jobId, "0")
			require.Equal(t, beeremote.Job_SCHEDULED, getReservationTestJob(t, m, jobId).GetStatus().GetState(), "one request is still running")
			recorder := recordAborts(m)

			response := cancelJob(t, m, jobId, tc.force)

			assert.True(t, response.GetOk(), response.GetMessage())
			job := getReservationTestJob(t, m, jobId)
			assert.Equal(t, tc.wantState, job.GetStatus().GetState(), job.GetStatus().GetMessage())
			assert.Equal(t, 1, recorder.finishes, "the finished work must be finished, not only aborted")
			assert.Equal(t, tc.wantAbort, recorder.aborts)
			assert.Contains(t, job.GetStatus().GetMessage(), "completed before they could be cancelled")
		})
	}
}

// TestCancelRetryAfterUnreachableNode checks that a cancel that cannot reach a running request
// leaves the job UNKNOWN and untouched, and that a retry once the node answers finishes the job.
func TestCancelRetryAfterUnreachableNode(t *testing.T) {
	var reachable atomic.Bool
	m := newScriptedManager(t, 2, nil, func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
		if request.GetRequestId() == "0" {
			return answerNotFound(request)
		}
		if !reachable.Load() {
			return answerUnreachable(request)
		}
		return answerCompleted(request)
	})
	jobId := submitSplitJob(t, m)
	reportCompleted(t, m, jobId, "0")
	recorder := recordAborts(m)

	response := cancelJob(t, m, jobId, false)
	require.False(t, response.GetOk(), response.GetMessage())
	job := getReservationTestJob(t, m, jobId)
	require.Equal(t, beeremote.Job_UNKNOWN, job.GetStatus().GetState(), job.GetStatus().GetMessage())
	require.Zero(t, recorder.finishes)
	require.Zero(t, recorder.aborts)

	reachable.Store(true)
	response = cancelJob(t, m, jobId, false)

	assert.True(t, response.GetOk(), response.GetMessage())
	job = getReservationTestJob(t, m, jobId)
	assert.Equal(t, beeremote.Job_COMPLETED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
	assert.Equal(t, 1, recorder.finishes)
	assert.Zero(t, recorder.aborts)
}

// TestForcedCancelNeverFinishesAFailedJob checks that a forced cancel aborts a job left FAILED by a
// failed finish, although its recorded COMPLETED results survive the cancel.
func TestForcedCancelNeverFinishesAFailedJob(t *testing.T) {
	m := newScriptedManager(t, 2, nil, answerNotFound)
	jobId := submitSplitJob(t, m)
	recorder := recordAborts(m)
	recorder.finishErr = errors.New("remote object changed")
	reportCompleted(t, m, jobId, "0")
	reportCompleted(t, m, jobId, "1")
	require.Equal(t, beeremote.Job_FAILED, getReservationTestJob(t, m, jobId).GetStatus().GetState())
	require.Equal(t, 1, recorder.finishes)

	response := cancelJob(t, m, jobId, true)

	assert.True(t, response.GetOk(), response.GetMessage())
	job := getReservationTestJob(t, m, jobId)
	assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
	assert.Equal(t, 1, recorder.finishes, "a FAILED job must not be finished again")
	assert.Equal(t, 1, recorder.aborts)
}

// TestLateReportAfterUnconfirmedCancel covers a final report that lands after a cancel left the job
// UNKNOWN. If the other request had completed, the job is finished. If it was cancelled, the mixed
// results wait for the user's next cancel, which aborts the job.
func TestLateReportAfterUnconfirmedCancel(t *testing.T) {
	t.Run("both requests completed", func(t *testing.T) {
		m := newScriptedManager(t, 2, nil, func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
			if request.GetRequestId() == "0" {
				return answerNotFound(request)
			}
			return answerUnreachable(request)
		})
		jobId := submitSplitJob(t, m)
		reportCompleted(t, m, jobId, "0")
		recorder := recordAborts(m)
		require.False(t, cancelJob(t, m, jobId, false).GetOk())
		require.Equal(t, beeremote.Job_UNKNOWN, getReservationTestJob(t, m, jobId).GetStatus().GetState())

		reportCompleted(t, m, jobId, "1")

		job := getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_COMPLETED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.finishes)
		assert.Zero(t, recorder.aborts)
	})

	t.Run("one request cancelled", func(t *testing.T) {
		var secondCancel atomic.Bool
		m := newScriptedManager(t, 2, nil, func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
			switch {
			case request.GetRequestId() == "1" && !secondCancel.Load():
				return answerUnreachable(request)
			case request.GetRequestId() == "1":
				// The node delivered its report, so it no longer holds the request.
				return answerNotFound(request)
			case !secondCancel.Load():
				return &flex.Work{JobId: request.GetJobId(), RequestId: "0", Status: &flex.Work_Status{State: flex.Work_CANCELLED}}, nil
			default:
				return answerNotFound(request)
			}
		})
		jobId := submitSplitJob(t, m)
		recorder := recordAborts(m)
		require.False(t, cancelJob(t, m, jobId, false).GetOk())
		require.Equal(t, beeremote.Job_UNKNOWN, getReservationTestJob(t, m, jobId).GetStatus().GetState())

		reportCompleted(t, m, jobId, "1")

		job := getReservationTestJob(t, m, jobId)
		require.Equal(t, beeremote.Job_UNKNOWN, job.GetStatus().GetState(), "mixed results must wait for the user: "+job.GetStatus().GetMessage())
		require.Zero(t, recorder.aborts, "a late report must not abort the job on its own")

		secondCancel.Store(true)
		response := cancelJob(t, m, jobId, false)

		assert.True(t, response.GetOk(), response.GetMessage())
		job = getReservationTestJob(t, m, jobId)
		assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.aborts)
	})
}

// TestFailedSubmitAbortsWithPartsForEveryRequest covers a submit that fails partway through a split
// job. Request "0" is accepted, then finishes before the cleanup cancel reaches it, so its node
// answers COMPLETED. Request "1" is never accepted, so remote has no parts for it. The abort must
// still get parts for request 1, none started or completed. Otherwise it sees only request 0's
// completed parts and treats a partly written download as finished. See the matching case in
// common/rst's TestCompleteSyncWorkRequestsDownloadAbort for what the abort does with these results.
func TestFailedSubmitAbortsWithPartsForEveryRequest(t *testing.T) {
	// Like sync, the node lists every part when it accepts a request.
	accept := func(request *flex.WorkRequest) (*flex.Work, error) {
		if request.GetRequestId() == "1" {
			return nil, errors.New("connection reset")
		}
		return &flex.Work{
			Path:      request.GetPath(),
			JobId:     request.GetJobId(),
			RequestId: request.GetRequestId(),
			Status:    &flex.Work_Status{State: flex.Work_SCHEDULED},
			Parts:     rst.NewWorkParts(request.GetSegment()),
		}, nil
	}
	m := newScriptedManager(t, 1, accept, answerCompleted)
	recorder := recordAborts(m)

	result, err := m.SubmitJobRequest(beeremote.JobRequest_builder{
		Path:                testJobPath,
		Name:                "split job",
		RemoteStorageTarget: 1,
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
	}.Build(), "")

	require.Error(t, err, "a submit that could not schedule every request reports an error")
	job := getReservationTestJob(t, m, result.GetJob().GetId())
	assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
	require.Equal(t, 1, recorder.aborts)
	require.Len(t, recorder.abortResults, 2)

	byID := map[string]*flex.Work{}
	for _, r := range recorder.abortResults {
		byID[r.GetRequestId()] = r
	}
	require.NotEmpty(t, byID["0"].GetParts())
	for _, part := range byID["0"].GetParts() {
		assert.True(t, part.GetCompleted(), "request 0 finished before the cleanup cancel")
	}
	require.NotEmpty(t, byID["1"].GetParts(), "the abort must get parts for the request no node accepted")
	for _, part := range byID["1"].GetParts() {
		assert.False(t, part.GetCompleted())
	}
	assert.False(t, byID["1"].GetMayHaveWritten(), "a request no node accepted wrote nothing")
}

// TestUpdateWorkRefusesPartsFromOtherSegments covers a node that runs a copy of a request built from
// other segments. Remote adopts such a copy when a replayed claim generates new segments and the
// node answers AlreadyExists, because it still holds the request from the first claim. The copy
// reports the same number of parts over other byte ranges. Remote must not record its reports, and
// must not finish the job while the copy may still run. A cancel then stops the work and aborts.
func TestUpdateWorkRefusesPartsFromOtherSegments(t *testing.T) {
	segments := []*flex.WorkRequest_Segment{
		{OffsetStart: 0, OffsetStop: 9, PartsStart: 1, PartsStop: 2},
		{OffsetStart: 10, OffsetStop: 19, PartsStart: 3, PartsStop: 4},
	}
	// staleSegment is request "0" as the first claim cut it, when the file got one segment.
	staleSegment := &flex.WorkRequest_Segment{OffsetStart: 0, OffsetStop: 19, PartsStart: 1, PartsStop: 2}
	const jobId = "sync-job"

	report := func(requestID string, state flex.Work_State, segment *flex.WorkRequest_Segment) *flex.Work {
		parts := rst.NewWorkParts(segment)
		for _, part := range parts {
			part.Completed = state == flex.Work_COMPLETED
		}
		return &flex.Work{Path: testJobPath, JobId: jobId, RequestId: requestID, Status: &flex.Work_Status{State: state}, Parts: parts}
	}
	// downloaded returns a report with each part's OffsetStart moved forward the way the S3 provider
	// moves it as a download writes: to OffsetStop+1 for a completed part, partway otherwise.
	downloaded := func(requestID string, state flex.Work_State, segment *flex.WorkRequest_Segment) *flex.Work {
		work := report(requestID, state, segment)
		for _, part := range work.GetParts() {
			if part.GetCompleted() {
				part.OffsetStart = part.GetOffsetStop() + 1
			} else {
				part.OffsetStart += 2
			}
		}
		return work
	}
	// newManager stores a scheduled sync job split into segments, one request per mock node. Each
	// node answers a cancel with answer.
	newManager := func(t *testing.T, operation flex.SyncJob_Operation, answer worker.MockUpdateWorkFn) (*Manager, *abortRecorder) {
		m := newScriptedManager(t, 2, nil, answer)
		m.readContentLock = func(context.Context, string) rst.ContentLock { return rst.ContentLock{Held: true} }
		// The mock RST answers mock jobs on its own and asks its expectations for any other job.
		m.workerManager.RemoteStorageTargets[1].(*rst.MockClient).On("CompleteWorkRequests", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		recorder := recordAborts(m)
		// The job is stored directly instead of submitted, so nothing else waits for the nodes to
		// connect before a cancel reaches them.
		require.Eventually(t, func() bool { return m.workerManager.AvailableWorkers(worker.Mock) == 2*worker.AssumedNumWorkers },
			10*time.Second, 10*time.Millisecond, "the mock nodes never came online")

		job := &Job{
			Job: &beeremote.Job{
				Id: jobId,
				Request: &beeremote.JobRequest{Path: testJobPath, RemoteStorageTarget: 1,
					Type: &beeremote.JobRequest_Sync{Sync: &flex.SyncJob{Operation: operation}}},
				Status: &beeremote.Job_Status{State: beeremote.Job_SCHEDULED},
			},
			WorkResults: map[string]worker.WorkResult{},
		}
		for i, segment := range segments {
			requestID := strconv.Itoa(i)
			job.Segments = append(job.Segments, &Segment{segment: segment})
			// A request a node just accepted has not been let start.
			job.WorkResults[requestID] = worker.WorkResult{AssignedNode: requestID, AssignedPool: worker.Mock, NeverAllowedToStart: true, WorkResult: report(requestID, flex.Work_SCHEDULED, segment)}
		}
		_, entry, commit, err := m.pathStore.CreateAndLockEntry(testJobPath)
		require.NoError(t, err)
		entry.Value = map[string]*Job{jobId: job}
		require.NoError(t, commit())
		return m, recorder
	}
	answerCancelled := answerState(flex.Work_CANCELLED, "cancelled")
	getJob := func(t *testing.T, m *Manager) *Job {
		t.Helper()
		entry, release, err := m.pathStore.GetAndLockEntry(testJobPath)
		require.NoError(t, err)
		defer func() { require.NoError(t, release()) }()
		return entry.Value[jobId]
	}

	t.Run("a report from other segments is refused and keeps the job from finishing", func(t *testing.T) {
		m, recorder := newManager(t, flex.SyncJob_UPLOAD, answerCancelled)

		err := m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment))

		require.Equal(t, codes.FailedPrecondition, status.Code(err), "a node retries this code, so the copy stays reachable by a cancel: %v", err)
		job := getJob(t, m)
		assert.Equal(t, beeremote.Job_UNKNOWN, job.GetStatus().GetState())
		assert.Contains(t, job.GetStatus().GetMessage(), "does not match the job's segments")
		recorded := job.WorkResults["0"].WorkResult
		assert.Equal(t, flex.Work_UNKNOWN, recorded.GetStatus().GetState())
		assert.NoError(t, job.checkPartsMatchSegment("0", recorded.GetParts()), "the recorded parts must stay those of the segment")
		assert.False(t, job.WorkResults["0"].NeverAllowedToStart, "the copy may have written, so the request must not count as never started")

		require.NoError(t, m.UpdateWork(report("1", flex.Work_COMPLETED, segments[1])))
		assert.Equal(t, beeremote.Job_UNKNOWN, getJob(t, m).GetStatus().GetState(), "the other request finishing must not finish the job")
		assert.Zero(t, recorder.finishes)
		assert.Zero(t, recorder.aborts)

		response := cancelJob(t, m, jobId, false)

		assert.True(t, response.GetOk(), response.GetMessage())
		assert.Equal(t, beeremote.Job_CANCELLED, getJob(t, m).GetStatus().GetState(), getJob(t, m).GetStatus().GetMessage())
		assert.Zero(t, recorder.finishes)
		assert.Equal(t, 1, recorder.aborts)
	})

	t.Run("only the first refusal on a path is a warning", func(t *testing.T) {
		m, _ := newManager(t, flex.SyncJob_UPLOAD, answerCancelled)
		core, observed := observer.New(zapcore.DebugLevel)
		m.log = &logger.Logger{Logger: zap.New(core)}
		refusals := func(level zapcore.Level) int {
			n := 0
			for _, entry := range observed.FilterMessage("refusing a work result whose parts do not match the job's segments").All() {
				if entry.Level == level {
					n++
				}
			}
			return n
		}

		// A node resends its refused report. A report from the other request sets the job back to
		// RUNNING in between, and then that request's own copy is refused too.
		require.Error(t, m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment)))
		require.Error(t, m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment)))
		require.NoError(t, m.UpdateWork(report("1", flex.Work_RUNNING, segments[1])))
		require.Error(t, m.UpdateWork(report("0", flex.Work_FAILED, staleSegment)))
		require.Error(t, m.UpdateWork(report("1", flex.Work_COMPLETED, staleSegment)))

		assert.Equal(t, 1, refusals(zapcore.WarnLevel))
		assert.Equal(t, 3, refusals(zapcore.DebugLevel))

		// Once a matching report replaced the only refused result, a new refusal warns again.
		require.NoError(t, m.UpdateWork(report("0", flex.Work_RUNNING, segments[0])))
		require.NoError(t, m.UpdateWork(report("1", flex.Work_RUNNING, segments[1])))
		require.Error(t, m.UpdateWork(report("1", flex.Work_COMPLETED, staleSegment)))
		assert.Equal(t, 2, refusals(zapcore.WarnLevel))
	})

	t.Run("a matching report replaces the refused one and the job finishes", func(t *testing.T) {
		m, recorder := newManager(t, flex.SyncJob_UPLOAD, answerCancelled)

		require.Error(t, m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment)))
		require.NoError(t, m.UpdateWork(report("0", flex.Work_COMPLETED, segments[0])))
		require.NoError(t, m.UpdateWork(report("1", flex.Work_COMPLETED, segments[1])))

		job := getJob(t, m)
		assert.Equal(t, beeremote.Job_COMPLETED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.finishes)
	})

	// A copy from an older plan asks to start. It has written nothing, so remote refuses the start
	// and records nothing. The request may come from a copy its node already replaced with the
	// current one, so the job must not stop for it.
	for _, cancelling := range []bool{false, true} {
		t.Run(fmt.Sprintf("a start from other segments is refused and recorded nowhere (cancelling=%t)", cancelling), func(t *testing.T) {
			m, _ := newManager(t, flex.SyncJob_DOWNLOAD, answerCancelled)
			core, observed := observer.New(zapcore.DebugLevel)
			m.log = &logger.Logger{Logger: zap.New(core)}
			wantState := beeremote.Job_SCHEDULED
			if cancelling {
				pathEntry, commitAndRelease, err := m.pathStore.GetAndLockEntry(testJobPath)
				require.NoError(t, err)
				pathEntry.Value[jobId].GetStatus().SetState(beeremote.Job_CANCELLING)
				require.NoError(t, commitAndRelease())
				wantState = beeremote.Job_CANCELLING
			}

			err := m.UpdateWork(report("0", flex.Work_RUNNING, staleSegment))

			require.Equal(t, codes.FailedPrecondition, status.Code(err), "the node discards a copy on this code: %v", err)
			job := getJob(t, m)
			assert.Equal(t, wantState, job.GetStatus().GetState(), job.GetStatus().GetMessage())
			recorded := job.WorkResults["0"].WorkResult
			assert.Equal(t, flex.Work_SCHEDULED, recorded.GetStatus().GetState(), recorded.GetStatus().GetMessage())
			assert.NoError(t, job.checkPartsMatchSegment("0", recorded.GetParts()))
			assert.Zero(t, observed.FilterLevelExact(zapcore.WarnLevel).Len(), "an expected refusal must not warn")

			if !cancelling {
				// The current copy then starts and finishes the job.
				require.NoError(t, m.UpdateWork(report("0", flex.Work_RUNNING, segments[0])))
				require.NoError(t, m.UpdateWork(report("0", flex.Work_COMPLETED, segments[0])))
				require.NoError(t, m.UpdateWork(report("1", flex.Work_COMPLETED, segments[1])))
				assert.Equal(t, beeremote.Job_COMPLETED, getJob(t, m).GetStatus().GetState(), getJob(t, m).GetStatus().GetMessage())
			}
		})
	}

	t.Run("a finished job does not record a report from other segments", func(t *testing.T) {
		m, _ := newManager(t, flex.SyncJob_UPLOAD, answerCancelled)
		require.NoError(t, m.UpdateWork(report("0", flex.Work_COMPLETED, segments[0])))
		require.NoError(t, m.UpdateWork(report("1", flex.Work_COMPLETED, segments[1])))
		require.Equal(t, beeremote.Job_COMPLETED, getJob(t, m).GetStatus().GetState())

		require.NoError(t, m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment)), "a node drops a report remote answers without an error")

		job := getJob(t, m)
		assert.NoError(t, job.checkPartsMatchSegment("0", job.WorkResults["0"].WorkResult.GetParts()))
	})
	t.Run("a refused report leaves a CANCELLING job to its cancel", func(t *testing.T) {
		m, _ := newManager(t, flex.SyncJob_UPLOAD, answerCancelled)
		pathEntry, commitAndRelease, err := m.pathStore.GetAndLockEntry(testJobPath)
		require.NoError(t, err)
		pathEntry.Value[jobId].GetStatus().SetState(beeremote.Job_CANCELLING)
		require.NoError(t, commitAndRelease())

		err = m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment))

		require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
		job := getJob(t, m)
		assert.Equal(t, beeremote.Job_CANCELLING, job.GetStatus().GetState(), "only the cancel may end the job")
		assert.Equal(t, flex.Work_UNKNOWN, job.WorkResults["0"].WorkResult.GetStatus().GetState())
	})
	t.Run("a download whose parts moved forward is recorded and finishes", func(t *testing.T) {
		m, recorder := newManager(t, flex.SyncJob_DOWNLOAD, answerCancelled)

		require.NoError(t, m.UpdateWork(downloaded("0", flex.Work_RUNNING, segments[0])))
		require.NoError(t, m.UpdateWork(downloaded("0", flex.Work_COMPLETED, segments[0])))
		require.NoError(t, m.UpdateWork(downloaded("1", flex.Work_COMPLETED, segments[1])))

		job := getJob(t, m)
		assert.Equal(t, beeremote.Job_COMPLETED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
		assert.Equal(t, 1, recorder.finishes)
		assert.Zero(t, recorder.aborts)
	})

	// A stale copy that finished its work keeps resending its refused report, so a cancel reaches it
	// on its node. The node answers COMPLETED with the copy's parts. The cancel must abort the job,
	// not finish it from those parts, whether it is forced or not.
	// A silent copy never reported, so no refusal marked its request as one that may have written.
	// Only its answer to the cancel shows it.
	for _, tc := range []struct {
		operation flex.SyncJob_Operation
		force     bool
		silent    bool
	}{
		{operation: flex.SyncJob_UPLOAD},
		{operation: flex.SyncJob_UPLOAD, force: true},
		{operation: flex.SyncJob_DOWNLOAD},
		{operation: flex.SyncJob_DOWNLOAD, force: true},
		{operation: flex.SyncJob_DOWNLOAD, silent: true},
	} {
		t.Run(fmt.Sprintf("a %sstale copy answering COMPLETED to a %s cancel of a %s is aborted", map[bool]string{false: "", true: "silent "}[tc.silent], map[bool]string{false: "plain", true: "forced"}[tc.force], tc.operation), func(t *testing.T) {
			answerCompletedWork := func(request *flex.UpdateWorkRequest) (*flex.Work, error) {
				if request.GetRequestId() == "0" {
					return report("0", flex.Work_COMPLETED, staleSegment), nil
				}
				return report("1", flex.Work_COMPLETED, segments[1]), nil
			}
			m, recorder := newManager(t, tc.operation, answerCompletedWork)
			if !tc.silent {
				require.Equal(t, codes.FailedPrecondition, status.Code(m.UpdateWork(report("0", flex.Work_COMPLETED, staleSegment))))
			}
			require.NoError(t, m.UpdateWork(report("1", flex.Work_COMPLETED, segments[1])))

			response := cancelJob(t, m, jobId, tc.force)

			job := getJob(t, m)
			assert.True(t, response.GetOk(), response.GetMessage())
			assert.Equal(t, beeremote.Job_CANCELLED, job.GetStatus().GetState(), job.GetStatus().GetMessage())
			assert.Zero(t, recorder.finishes, "the job must not finish from the copy's parts")
			assert.Equal(t, 1, recorder.aborts)
			assert.Equal(t, flex.Work_CANCELLED, job.WorkResults["0"].WorkResult.GetStatus().GetState())
			assert.NoError(t, job.checkPartsMatchSegment("0", job.WorkResults["0"].WorkResult.GetParts()), "the recorded parts must be the segment's")
			var aborted *flex.Work
			for _, result := range recorder.abortResults {
				if result.GetRequestId() == "0" {
					aborted = result
				}
			}
			require.NotNil(t, aborted, "the abort must get request 0's result")
			assert.True(t, aborted.GetMayHaveWritten(), "the copy may have written, so the abort must not read the request as never started")
		})
	}
}

// TestUpdateWorkForUnknownPath checks that a report for a path remote has no jobs for is answered
// NotFound. The path store wraps its missing-entry error, so the check must unwrap it.
func TestUpdateWorkForUnknownPath(t *testing.T) {
	m := newScriptedManager(t, 1, nil, answerState(flex.Work_CANCELLED, "cancelled"))

	err := m.UpdateWork(completedWork("job", "0"))

	assert.Equal(t, codes.NotFound, status.Code(err), err)
}
