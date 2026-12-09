package workmgr

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/beegfs/beegrpc"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/common/kvstore"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/beeremote"
	pbr "github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testDBBasePath = "/tmp"
	// For some tests we need to wait before moving on. This defines the default number of seconds
	// to wait. If for some reason various timeouts such as pollForWorkTicker are adjusted, it is
	// likely tests will break and this will need to be adjusted.
	defaultSleepTime = 2
)

// Use to easily create requests using proto.Clone():
//
//	testRequest1 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
var baseTestRequest = flex.WorkRequest_builder{
	JobId:      "0",
	RequestId:  "0",
	ExternalId: "extid",
	Path:       "/foo/bar",
	Segment: flex.WorkRequest_Segment_builder{
		OffsetStart: 0,
		OffsetStop:  1024,
		PartsStart:  1,
		PartsStop:   2,
	}.Build(),
	RemoteStorageTarget: 0,
	Sync: flex.SyncJob_builder{
		Operation: flex.SyncJob_UPLOAD,
	}.Build(),
}.Build()

// When setting up expectations we can't directly craft some expected structs (notably protobufs)
// because they may contain types not easily comparable using the default equality checks. Instead
// we define a series of helper functions that only compare the fields we are concerned about when
// asserting a particular expectation.

// matchJobAndRequest ID allows setting different expectations for different requests.
// It is commonly used as an arg to Mock.On().
func matchJobAndRequestID(expectedJobID string, expectedRequestID string) any {
	return mock.MatchedBy(func(actual *flex.WorkRequest) bool {
		return actual.GetJobId() == expectedJobID && actual.GetRequestId() == expectedRequestID
	})
}

// matchRespIDsAndStatus allows setting different response state expectations for unique requests.
// It is commonly used as either a an arg to Mock.On() or returnArg to Mock.On().Return().
func matchRespIDsAndStatus(expectedJobID string, expectedRequestID string, expectedState flex.Work_State) any {
	return mock.MatchedBy(func(actual *flex.Work) bool {
		return actual.GetJobId() == expectedJobID && actual.GetRequestId() == expectedRequestID && actual.GetStatus().GetState() == expectedState
	})
}

func matchSubmittedJobRequest(expectedPath string, expectedOperation string, expectedJobIndex int64) any {
	return mock.MatchedBy(func(actual *pbr.JobRequest) bool {
		return actual.GetPath() == expectedPath &&
			actual.HasSync() &&
			actual.GetSync().GetOperation() == flex.SyncJob_DOWNLOAD &&
			actual.HasBulkInfo() &&
			actual.GetBulkInfo().GetOperation() == expectedOperation &&
			actual.GetBulkInfo().GetJobIndex() == expectedJobIndex
	})
}

type testConfig struct {
	Config
	logLevel   int8
	rstConfigs []*flex.RemoteStorageTarget
	// authSecret is the secret of the node's own BeeGFS client, or nil for none.
	authSecret []byte
}

type getTestMgrOpt func(*testConfig)

func WithActiveWQSize(s int) getTestMgrOpt {
	return func(cfg *testConfig) {
		cfg.ActiveWorkQueueSize = s
	}
}

func WithNumWorkers(n int) getTestMgrOpt {
	return func(cfg *testConfig) {
		cfg.NumWorkers = n
	}
}

// By default tests log at the debug level. Benchmark tests in particular are sensitive to logging
// at higher verbosity and as much as a 2x performance boost has been observed switching benchmark
// tests from DEBUG to INFO. Levels follow the logger.Config convention: 3=info, 5=debug.
func WithLogLevel(l int8) getTestMgrOpt {
	return func(cfg *testConfig) {
		cfg.logLevel = l
	}
}

// By default the manager is setup with a single mock RST. Optionally one or more RSTs can be
// specified instead.
func WithRSTs(rstConfigs []*flex.RemoteStorageTarget) getTestMgrOpt {
	return func(cfg *testConfig) {
		cfg.rstConfigs = rstConfigs
	}
}

// WithAuthSecret gives the node's BeeRemote client secret, as if the node's BeeGFS client used
// connection authentication with that secret.
func WithAuthSecret(secret []byte) getTestMgrOpt {
	return func(cfg *testConfig) {
		cfg.authSecret = secret
	}
}

// Used to get a test setup for either unit or benchmark testing with a reasonable set of defaults.
// Note deferred functions must always be called to cleanup, even if getting the default test setup
// returns an error.
func getTestManager(tb testing.TB, opts ...getTestMgrOpt) (*Manager, []func(testing.TB), error) {
	deferredFuncs := []func(testing.TB){}

	tempWorkJournalPath, cleanupWorkJournalPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(tb, err, "error setting up for test")
	deferredFuncs = append(deferredFuncs, cleanupWorkJournalPath)

	tempJobStorePath, cleanupTempJobStorePath, err := tempPathForTesting(testDBBasePath)
	deferredFuncs = append(deferredFuncs, cleanupTempJobStorePath)
	require.NoError(tb, err, "error setting up for test")

	config := testConfig{
		Config: Config{
			WorkJournalPath:     tempWorkJournalPath,
			JobStorePath:        tempJobStorePath,
			ActiveWorkQueueSize: 10,
			NumWorkers:          1,
		},
		logLevel: 5, // debug
	}

	for _, opt := range opts {
		opt(&config)
	}

	log, err := logger.New(logger.Config{Type: "stdout", Level: config.logLevel}, nil)
	require.NoError(tb, err)

	if config.rstConfigs == nil {
		config.rstConfigs = []*flex.RemoteStorageTarget{flex.RemoteStorageTarget_builder{Id: 1, Mock: new("test")}.Build()}
	}

	beeRemoteCfg := beeremote.Config{TlsDisable: true}
	beeRemoteCfg.SetAuth(config.authSecret, "/unused")
	beeRemoteClient, err := beeremote.New(beeRemoteCfg)
	if err != nil {
		return nil, deferredFuncs, err
	}

	mountPoint := filesystem.NewMockFS()

	mgr, err := NewAndStart(log, config.Config, beeRemoteClient, mountPoint)
	if err != nil {
		return nil, deferredFuncs, err
	}
	err = mgr.UpdateConfig(context.Background(), config.rstConfigs, flex.BeeRemoteNode_builder{
		Id:      "0",
		Address: "mock:0",
	}.Build(), "test-sync-node", rst.DefaultStateRoot)
	return mgr, deferredFuncs, err

}

// Note tests for handling RST updates the included in that package.
func TestUpdateConfig(t *testing.T) {

	rstConfigs := []*flex.RemoteStorageTarget{
		flex.RemoteStorageTarget_builder{
			Id: 1,
			S3: flex.RemoteStorageTarget_S3_builder{
				Bucket:      "bucket",
				EndpointUrl: "https://url",
			}.Build(),
		}.Build(),
	}

	mgr, deferredFuncs, err := getTestManager(t, WithRSTs(rstConfigs))
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	equalBRConfig := flex.BeeRemoteNode_builder{
		Id:      "0",
		Address: "mock:0",
	}.Build()

	// No change to the config should not return an error:
	assert.NoError(t, mgr.UpdateConfig(context.Background(), rstConfigs, equalBRConfig, "", rst.DefaultStateRoot))

	// Updating BR config is allowed:
	notEqualBRConfig := flex.BeeRemoteNode_builder{
		Id:      "1",
		Address: "mock:0",
	}.Build()
	assert.NoError(t, mgr.UpdateConfig(context.Background(), rstConfigs, notEqualBRConfig, "", rst.DefaultStateRoot))

	// A remote whose features can't be checked is refused, and the previous configuration is kept.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	unreachable := listener.Addr().String()
	require.NoError(t, listener.Close())
	unreachableBRConfig := flex.BeeRemoteNode_builder{
		Id:      "2",
		Address: unreachable,
	}.Build()
	err = mgr.UpdateConfig(context.Background(), rstConfigs, unreachableBRConfig, "", rst.DefaultStateRoot)
	assert.ErrorIs(t, err, beeremote.ErrUnavailable)
	assert.True(t, mgr.beeRemoteClient.CompareConfig(notEqualBRConfig), "the previous remote configuration must be kept")
}

// TestUpdateConfigRemoteRejectsSecret checks a Remote that rejects the node's secret. The node must
// refuse the configuration and keep the previous one, because it could never report back to that
// Remote. The error is not ErrUnavailable, so the node does not wait for Remote to retry as if
// Remote were down, and it carries a hint for the operator.
func TestUpdateConfigRemoteRejectsSecret(t *testing.T) {
	rstConfigs := []*flex.RemoteStorageTarget{{Id: 1, Type: &flex.RemoteStorageTarget_Mock{Mock: "test"}}}
	mgr, deferredFuncs, err := getTestManager(t, WithRSTs(rstConfigs), WithAuthSecret([]byte("node secret")))
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()
	// getTestManager configures the mock Remote.
	before := &flex.BeeRemoteNode{Id: "0", Address: "mock:0"}
	require.True(t, mgr.beeRemoteClient.CompareConfig(before))

	features := map[string]*flex.Feature{}
	for _, f := range requiredRemoteFeatures {
		features[f] = nil
	}
	remoteSecret := []byte("remote secret")
	addr := startAuthRemote(t, features, beegrpc.AuthServerOptions(remoteSecret, zap.NewNop())...)

	err = mgr.UpdateConfig(context.Background(), rstConfigs, &flex.BeeRemoteNode{Id: "2", Address: addr}, "", rst.DefaultStateRoot)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.NotErrorIs(t, err, beeremote.ErrUnavailable)
	assert.ErrorContains(t, err, "connAuthFile")
	assert.True(t, mgr.beeRemoteClient.CompareConfig(before), "the previous remote configuration must be kept")
}

// authRemote is a Remote that only answers GetCapabilities.
type authRemote struct {
	pbr.UnimplementedBeeRemoteServer
	features map[string]*flex.Feature
}

func (s *authRemote) GetCapabilities(context.Context, *flex.GetCapabilitiesRequest) (*flex.GetCapabilitiesResponse, error) {
	return &flex.GetCapabilitiesResponse{
		BuildInfo:      &flex.BuildInfo{BinaryName: "beegfs-remote", Version: "test"},
		Features:       s.features,
		StartTimestamp: timestamppb.Now(),
	}, nil
}

// startAuthRemote serves a Remote with features on a local port without TLS, with server opts, and
// returns its address.
func startAuthRemote(t *testing.T, features map[string]*flex.Feature, opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(opts...)
	pbr.RegisterBeeRemoteServer(server, &authRemote{features: features})
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	return lis.Addr().String()
}

func TestSubmitWorkRequest(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	// Get access to underlying Mock arguments to set expectations:
	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(0, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	// Submit test requests:

	// First simulate a successful request:
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("0", "0"), mock.Anything).Return(nil).Times(2)
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("0", "0")).Return(true, time.Duration(0), nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_COMPLETED)).Return(nil).Times(1)
	testRequest1 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	resp, err := mgr.SubmitWorkRequest(testRequest1)
	require.NoError(t, err)
	require.NotNil(t, resp)
	// A second copy of the same request is replaced or refused depending on whether remote already
	// allowed the first to start. TestStartWaitsForRemote covers both, because here it is a race.

	// Then simulate the RST returning an error (note if an error happens the state is always failed):
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("1", "0"), mock.Anything).Return(fmt.Errorf("test wants an error")).Times(1)
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("1", "0")).Return(true, time.Duration(0), nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "0", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "0", flex.Work_FAILED)).Return(nil).Times(1)
	testRequest2 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	testRequest2.SetJobId("1")
	resp, err = mgr.SubmitWorkRequest(testRequest2)
	require.NoError(t, err)
	require.NotNil(t, resp)

	// If requests are in a terminal state and we were able to send responses to BeeRemote then all
	// internal stores should be empty. activeWork is read under activeWorkMu because the manage
	// goroutine deletes from it as work completes.
	require.Eventually(t, func() bool {
		mgr.activeWorkMu.RLock()
		activeLen := len(mgr.activeWork)
		mgr.activeWorkMu.RUnlock()
		return assertDBEntriesLenForTesting(mgr, 0) == nil && activeLen == 0
	}, 5*time.Second, 25*time.Millisecond)

	// Then simulate the request completing, but it was not able to be sent to BeeRemote.
	// Also for some "reason" a job ID was skipped, but it should still get picked up.
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("3", "1"), mock.Anything).Return(nil).Times(2)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("3", "1", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("3", "1", flex.Work_COMPLETED)).Return(fmt.Errorf("test requests a failed response from BeeRemote"))
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("3", "1")).Return(true, time.Duration(0), nil).Times(1)
	testRequest3 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	testRequest3.SetJobId("3")
	testRequest3.SetRequestId("1")
	resp, err = mgr.SubmitWorkRequest(testRequest3)
	require.NoError(t, err)
	require.NotNil(t, resp)

	// Sleep a bit to allow time for the requests to process.
	time.Sleep(defaultSleepTime * time.Second)

	// Because we can't send the item to BeeRemote it should still be in the DB and activeWork map.
	// The sleep above already gave the request time to reach that state, so this asserts it stayed
	// there rather than waiting for it to arrive.
	require.NoError(t, assertDBEntriesLenForTesting(mgr, 1))
	mgr.activeWorkMu.RLock()
	activeLen := len(mgr.activeWork)
	mgr.activeWorkMu.RUnlock()
	require.Equal(t, 1, activeLen)

	// Assert all expectations set for the entire test were met.
	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)

	// At this point we're still trying to send the result for one of the work requests to
	// BeeRemote. This should be cancelled when we return and stop the manager. If the test times
	// out more than likely something went wrong around how contexts are setup.
}

// Verifies a builder work request completes in a single execution, the worker forwards the
// bulk-generated child job request to BeeRemote with its BulkInfo intact, then marks the builder
// work request completed and cleans up its local state.
func TestSubmitBuilderWorkRequestWithBulkOperation_CompletesInSingleExecution(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(rst.JobBuilderRstId, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	// Submit a builder work request that should emit a single bulk-tagged child job.
	builderRequest := flex.WorkRequest_builder{
		JobId:               "bulk-builder-job",
		RequestId:           "0",
		ExternalId:          "builder-extid",
		Path:                "/bulk/source",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/bulk/source",
				RemoteStorageTarget: 0,
				Download:            true,
				RemotePath:          "remote/bulk-source",
			}.Build(),
		}.Build(),
	}.Build()

	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("bulk-builder-job", "0")).Return(true, time.Duration(0), nil).Times(1)
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-job", "0"), mock.Anything).
		Run(func(args mock.Arguments) {
			submit := args.Get(2).(rst.RemoteJobCalls).Submit
			submitRequest := func(ctx context.Context, request *pbr.JobRequest) { _ = submit(ctx, request) }
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-job/0",
					Operation:      "retrieve",
					JobIndex:       0,
				},
			})
		}).
		Return(false, time.Duration(0), nil, nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-job", "0", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source", "retrieve", 0)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-job", "0", flex.Work_COMPLETED)).Return(nil).Times(1)

	// Queue the builder work and let the worker drive it through completion.
	resp, err := mgr.SubmitWorkRequest(builderRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)

	// A successful builder flow should leave no persisted or active work behind. activeWork is read
	// under activeWorkMu because the manage goroutine deletes from it as work completes.
	require.Eventually(t, func() bool {
		mgr.activeWorkMu.RLock()
		activeLen := len(mgr.activeWork)
		mgr.activeWorkMu.RUnlock()
		return assertDBEntriesLenForTesting(mgr, 0) == nil && activeLen == 0
	}, 5*time.Second, 25*time.Millisecond)
	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)
}

// Verifies the resume path for builder bulk operations. The first execution generates a bulk child
// job and reschedules the builder work, the second execution represents the bulk operation still
// pending and reschedules again without submitting a new child job, and the third execution
// completes by submitting the final bulk child job. The test checks that the builder work remains
// persisted while the bulk operation is incomplete and is only cleaned up after the bulk flow
// finishes.
func TestSubmitBuilderWorkRequestWithBulkOperation_ReschedulesThenCompletes(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(rst.JobBuilderRstId, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	// Submit a builder work request whose initial walk, later bulk wait, and final completion
	// happen across three separate executions.
	builderRequest := flex.WorkRequest_builder{
		JobId:               "bulk-builder-reschedule-job",
		RequestId:           "0",
		ExternalId:          "builder-extid",
		Path:                "/bulk/source",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/bulk/source",
				RemoteStorageTarget: 0,
				Download:            true,
				RemotePath:          "remote/bulk-source",
			}.Build(),
		}.Build(),
	}.Build()

	firstRescheduleSent := make(chan struct{})
	secondRescheduleSent := make(chan struct{})
	completedSent := make(chan struct{})

	getWorkState := func() (flex.Work_State, bool) {
		jobEntry, getErr := mgr.jobStore.GetEntry("bulk-builder-reschedule-job")
		if getErr != nil {
			return flex.Work_CREATED, false
		}
		submissionID, ok := jobEntry.Value["0"]
		if !ok {
			return flex.Work_CREATED, false
		}

		workEntry, getErr := mgr.workJournal.GetEntry(submissionID)
		if getErr != nil {
			return flex.Work_CREATED, false
		}
		return workEntry.Value.WorkResult.GetStatus().GetState(), true
	}

	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("bulk-builder-reschedule-job", "0")).Return(true, time.Duration(0), nil).Times(3)
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-reschedule-job", "0"), mock.Anything).
		Run(func(args mock.Arguments) {
			submit := args.Get(2).(rst.RemoteJobCalls).Submit
			submitRequest := func(ctx context.Context, request *pbr.JobRequest) { _ = submit(ctx, request) }
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source/first",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source/first",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-reschedule-job/0",
					Operation:      "retrieve",
					JobIndex:       0,
				},
			})
		}).
		// The delay has to be at least workDelayMinimum. Anything shorter is absorbed in-process by
		// processBuilder's fast path, which loops without persisting the reschedule, so the
		// Work_RESCHEDULED update these tests wait on would never be sent.
		Return(true, workDelayMinimum+500*time.Millisecond, nil, nil).Once()
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-reschedule-job", "0"), mock.Anything).
		// The delay has to be at least workDelayMinimum. Anything shorter is absorbed in-process by
		// processBuilder's fast path, which loops without persisting the reschedule, so the
		// Work_RESCHEDULED update these tests wait on would never be sent.
		Return(true, workDelayMinimum+500*time.Millisecond, nil, nil).Once()
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-reschedule-job", "0"), mock.Anything).
		Run(func(args mock.Arguments) {
			submit := args.Get(2).(rst.RemoteJobCalls).Submit
			submitRequest := func(ctx context.Context, request *pbr.JobRequest) { _ = submit(ctx, request) }
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source/final",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source/final",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-reschedule-job/0",
					Operation:      "retrieve",
					JobIndex:       1,
				},
			})
		}).
		Return(false, time.Duration(0), nil, nil).Once()

	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-reschedule-job", "0", flex.Work_RUNNING)).Return(nil).Times(3)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-reschedule-job", "0", flex.Work_RESCHEDULED)).
		Run(func(args mock.Arguments) { close(firstRescheduleSent) }).
		Return(nil).Once()
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-reschedule-job", "0", flex.Work_RESCHEDULED)).
		Run(func(args mock.Arguments) { close(secondRescheduleSent) }).
		Return(nil).Once()
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-reschedule-job", "0", flex.Work_COMPLETED)).
		Run(func(args mock.Arguments) { close(completedSent) }).
		Return(nil).Once()
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source/first", "retrieve", 0)).Return(nil).Times(1)
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source/final", "retrieve", 1)).Return(nil).Times(1)

	// Start the first execution.
	resp, err := mgr.SubmitWorkRequest(builderRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)

	// After the initial builder pass, the request should be rescheduled with persisted state.
	select {
	case <-firstRescheduleSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first builder reschedule")
	}
	require.Eventually(t, func() bool {
		state, ok := getWorkState()
		return ok && state == flex.Work_RESCHEDULED
	}, 2*time.Second, 25*time.Millisecond)
	require.NoError(t, assertDBEntriesLenForTesting(mgr, 1))

	// The next execution represents the outstanding bulk operation still waiting to finish.
	select {
	case <-secondRescheduleSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second builder reschedule")
	}
	require.Eventually(t, func() bool {
		state, ok := getWorkState()
		return ok && state == flex.Work_RESCHEDULED
	}, 2*time.Second, 25*time.Millisecond)
	require.NoError(t, assertDBEntriesLenForTesting(mgr, 1))

	// The final execution should submit the last child job and clean everything up.
	select {
	case <-completedSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for builder completion")
	}
	require.Eventually(t, func() bool {
		mgr.activeWorkMu.RLock()
		activeLen := len(mgr.activeWork)
		mgr.activeWorkMu.RUnlock()
		return assertDBEntriesLenForTesting(mgr, 0) == nil && activeLen == 0
	}, 2*time.Second, 25*time.Millisecond)

	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)
}

// Verifies that a builder round asking to reschedule does not run again when remote answers its
// RESCHEDULED update with NotFound. Remote answers that way when the job was deleted, for example
// by a force delete while sync was unreachable. The worker must drop the request and its entries
// instead of scheduling another round.
func TestBuilderRescheduleDiscardedWhenRemoteJobIsGone(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(rst.JobBuilderRstId, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	builderRequest := flex.WorkRequest_builder{
		JobId:               "builder-gone-job",
		RequestId:           "0",
		ExternalId:          "builder-extid",
		Path:                "/builder/source",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/builder/source",
				RemoteStorageTarget: 0,
				RemotePath:          "remote/builder-source",
			}.Build(),
		}.Build(),
	}.Build()

	// The expectations have no call limit so a second round, if one runs, is counted below instead
	// of panicking inside the worker goroutine.
	roundDelay := workDelayMinimum + 500*time.Millisecond
	rescheduleSent := make(chan struct{})
	var rescheduleOnce sync.Once
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("builder-gone-job", "0")).Return(true, time.Duration(0), nil)
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("builder-gone-job", "0"), mock.Anything).
		Return(true, roundDelay, nil, nil)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("builder-gone-job", "0", flex.Work_RUNNING)).Return(nil)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("builder-gone-job", "0", flex.Work_RESCHEDULED)).
		Run(func(mock.Arguments) { rescheduleOnce.Do(func() { close(rescheduleSent) }) }).
		Return(status.Error(codes.NotFound, "job not found"))

	_, err = mgr.SubmitWorkRequest(builderRequest)
	require.NoError(t, err)

	select {
	case <-rescheduleSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the builder reschedule update")
	}
	require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 2*time.Second, 25*time.Millisecond)

	// Wait past the round delay so a wrongly scheduled second round has time to start.
	time.Sleep(2 * roundDelay)
	mockRST.AssertNumberOfCalls(t, "ExecuteJobBuilderRequest", 1)
}

// Verifies that a request waiting to become ready does not run again when remote answers its
// RESCHEDULED update with NotFound. The worker must drop the request and its entries instead of
// checking readiness again after the delay.
func TestNotReadyRescheduleDiscardedWhenRemoteJobIsGone(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(0, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	// The expectations have no call limit so a second readiness check, if one runs, is counted
	// below instead of panicking inside the worker goroutine.
	rescheduleSent := make(chan struct{})
	var rescheduleOnce sync.Once
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("0", "0")).Return(false, workDelayMinimum, nil)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RESCHEDULED)).
		Run(func(mock.Arguments) { rescheduleOnce.Do(func() { close(rescheduleSent) }) }).
		Return(status.Error(codes.NotFound, "job not found"))

	_, err = mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
	require.NoError(t, err)

	select {
	case <-rescheduleSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the not ready reschedule update")
	}
	require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 2*time.Second, 25*time.Millisecond)

	// Wait past the delay so a wrongly scheduled second check has time to start.
	time.Sleep(2 * workDelayMinimum)
	mockRST.AssertNumberOfCalls(t, "IsWorkRequestReady", 1)
	mockRST.AssertNotCalled(t, "ExecuteWorkRequestPart", mock.Anything, mock.Anything, mock.Anything)
}

// Verifies that if a builder execution submits one or more bulk child jobs and then reports an
// error, the worker still forwards the already-emitted child jobs, marks the builder work as
// cancelled because the bulk operation did not finish, and cleans up the local work state.
func TestSubmitBuilderWorkRequestWithBulkOperation_FailsAfterPartialSubmission(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(rst.JobBuilderRstId, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	builderRequest := flex.WorkRequest_builder{
		JobId:               "bulk-builder-bulkerr-job",
		RequestId:           "0",
		ExternalId:          "builder-extid",
		Path:                "/bulk/source",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/bulk/source",
				RemoteStorageTarget: 0,
				Download:            true,
				RemotePath:          "remote/bulk-source",
			}.Build(),
		}.Build(),
	}.Build()

	failedSent := make(chan struct{})

	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("bulk-builder-bulkerr-job", "0")).Return(true, time.Duration(0), nil).Times(1)
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-bulkerr-job", "0"), mock.Anything).
		Run(func(args mock.Arguments) {
			submit := args.Get(2).(rst.RemoteJobCalls).Submit
			submitRequest := func(ctx context.Context, request *pbr.JobRequest) { _ = submit(ctx, request) }
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source/first",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source/first",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-bulkerr-job/0",
					Operation:      "retrieve",
					JobIndex:       0,
				},
			})
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source/second",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source/second",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-bulkerr-job/0",
					Operation:      "retrieve",
					JobIndex:       1,
				},
			})
		}).
		Return(false, time.Duration(0), fmt.Errorf("bulk restore session failed")).Once()

	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-bulkerr-job", "0", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source/first", "retrieve", 0)).Return(nil).Times(1)
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source/second", "retrieve", 1)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-bulkerr-job", "0", flex.Work_CANCELLED)).
		Run(func(args mock.Arguments) {
			actual := args.Get(0).(*flex.Work)
			require.Contains(t, actual.GetStatus().GetMessage(), "bulk restore session failed")
			close(failedSent)
		}).
		Return(nil).Once()

	resp, err := mgr.SubmitWorkRequest(builderRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)

	select {
	case <-failedSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for builder cancellation after builder error")
	}

	require.Eventually(t, func() bool {
		mgr.activeWorkMu.RLock()
		activeLen := len(mgr.activeWork)
		mgr.activeWorkMu.RUnlock()
		return assertDBEntriesLenForTesting(mgr, 0) == nil && activeLen == 0
	}, 2*time.Second, 25*time.Millisecond)

	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)
}

// Verifies that if a builder reports an error before any bulk operations were actually created,
// the worker still reports the builder as cancelled and includes the reason so BeeRemote can decide
// whether any cleanup is needed.
func TestSubmitBuilderWorkRequestWithBulkErrAndNoBulkOperations_FailsWithReason(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(rst.JobBuilderRstId, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	builderRequest := flex.WorkRequest_builder{
		JobId:               "bulk-builder-no-bulkops-job",
		RequestId:           "0",
		ExternalId:          "builder-extid",
		Path:                "/bulk/source",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/bulk/source",
				RemoteStorageTarget: 0,
				Download:            true,
				RemotePath:          "remote/bulk-source",
			}.Build(),
		}.Build(),
	}.Build()

	failedSent := make(chan struct{})

	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("bulk-builder-no-bulkops-job", "0")).Return(true, time.Duration(0), nil).Times(1)
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-no-bulkops-job", "0"), mock.Anything).
		Return(false, time.Duration(0), fmt.Errorf("bulk restore session failed before session creation")).Once()

	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-no-bulkops-job", "0", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-no-bulkops-job", "0", flex.Work_CANCELLED)).
		Run(func(args mock.Arguments) {
			actual := args.Get(0).(*flex.Work)
			require.Contains(t, actual.GetStatus().GetMessage(), "bulk restore session failed before session creation")
			close(failedSent)
		}).
		Return(nil).Once()

	resp, err := mgr.SubmitWorkRequest(builderRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)

	select {
	case <-failedSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for builder cancellation after builder error without bulk operations")
	}

	require.Eventually(t, func() bool {
		mgr.activeWorkMu.RLock()
		activeLen := len(mgr.activeWork)
		mgr.activeWorkMu.RUnlock()
		return assertDBEntriesLenForTesting(mgr, 0) == nil && activeLen == 0
	}, 2*time.Second, 25*time.Millisecond)

	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)
}

// Verifies that the worker does not perform any duplicate-child suppression itself across builder
// reschedule/resume. If the builder emits the same bulk child job again on a later execution, the
// worker forwards it again to BeeRemote, which then rejects it as AlreadyExists and causes the
// builder work to end in a cancelled/error-counted terminal state.
func TestSubmitBuilderWorkRequestWithBulkOperation_DuplicateChildSubmissionAcrossResume(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(rst.JobBuilderRstId, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	builderRequest := flex.WorkRequest_builder{
		JobId:               "bulk-builder-duplicate-job",
		RequestId:           "0",
		ExternalId:          "builder-extid",
		Path:                "/bulk/source",
		RemoteStorageTarget: rst.JobBuilderRstId,
		Builder: flex.BuilderJob_builder{
			Cfg: flex.JobRequestCfg_builder{
				Path:                "/bulk/source",
				RemoteStorageTarget: 0,
				Download:            true,
				RemotePath:          "remote/bulk-source",
			}.Build(),
		}.Build(),
	}.Build()

	firstRescheduleSent := make(chan struct{})
	cancelledSent := make(chan struct{})

	getWorkState := func() (flex.Work_State, bool) {
		jobEntry, getErr := mgr.jobStore.GetEntry("bulk-builder-duplicate-job")
		if getErr != nil {
			return flex.Work_CREATED, false
		}
		submissionID, ok := jobEntry.Value["0"]
		if !ok {
			return flex.Work_CREATED, false
		}

		workEntry, getErr := mgr.workJournal.GetEntry(submissionID)
		if getErr != nil {
			return flex.Work_CREATED, false
		}
		return workEntry.Value.WorkResult.GetStatus().GetState(), true
	}

	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("bulk-builder-duplicate-job", "0")).Return(true, time.Duration(0), nil).Times(2)
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-duplicate-job", "0"), mock.Anything).
		Run(func(args mock.Arguments) {
			submit := args.Get(2).(rst.RemoteJobCalls).Submit
			submitRequest := func(ctx context.Context, request *pbr.JobRequest) { _ = submit(ctx, request) }
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source/duplicate",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source/duplicate",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-duplicate-job/0",
					Operation:      "retrieve",
					JobIndex:       0,
				},
			})
		}).
		// The delay has to be at least workDelayMinimum. Anything shorter is absorbed in-process by
		// processBuilder's fast path, which loops without persisting the reschedule, so the
		// Work_RESCHEDULED update these tests wait on would never be sent.
		Return(true, workDelayMinimum+500*time.Millisecond, nil, nil).Once()
	mockRST.On("ExecuteJobBuilderRequest", mock.Anything, matchJobAndRequestID("bulk-builder-duplicate-job", "0"), mock.Anything).
		Run(func(args mock.Arguments) {
			submit := args.Get(2).(rst.RemoteJobCalls).Submit
			submitRequest := func(ctx context.Context, request *pbr.JobRequest) { _ = submit(ctx, request) }
			submitRequest(context.Background(), &pbr.JobRequest{
				Path:                "/bulk/source/duplicate",
				RemoteStorageTarget: 0,
				Type: &pbr.JobRequest_Sync{
					Sync: &flex.SyncJob{
						Operation:  flex.SyncJob_DOWNLOAD,
						RemotePath: "remote/bulk-source/duplicate",
					},
				},
				BulkInfo: &flex.BulkJobRequestInfo{
					StateMountPath: ".beegfs-rst/job/bulk-builder-duplicate-job/0",
					Operation:      "retrieve",
					JobIndex:       0,
				},
			})
		}).
		Return(false, time.Duration(0), nil, nil).Once()

	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-duplicate-job", "0", flex.Work_RUNNING)).Return(nil).Times(2)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-duplicate-job", "0", flex.Work_RESCHEDULED)).
		Run(func(args mock.Arguments) { close(firstRescheduleSent) }).
		Return(nil).Once()
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source/duplicate", "retrieve", 0)).Return(nil).Once()
	mockBeeRemote.On("submitJob", matchSubmittedJobRequest("/bulk/source/duplicate", "retrieve", 0)).
		Return(status.Error(codes.AlreadyExists, "duplicate child job")).Once()
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("bulk-builder-duplicate-job", "0", flex.Work_CANCELLED)).
		Run(func(args mock.Arguments) { close(cancelledSent) }).
		Return(nil).Once()

	resp, err := mgr.SubmitWorkRequest(builderRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)

	select {
	case <-firstRescheduleSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first builder reschedule")
	}

	require.Eventually(t, func() bool {
		state, ok := getWorkState()
		return ok && state == flex.Work_RESCHEDULED
	}, 2*time.Second, 25*time.Millisecond)

	select {
	case <-cancelledSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for duplicate child submission result")
	}

	require.Eventually(t, func() bool {
		mgr.activeWorkMu.RLock()
		activeLen := len(mgr.activeWork)
		mgr.activeWorkMu.RUnlock()
		return assertDBEntriesLenForTesting(mgr, 0) == nil && activeLen == 0
	}, 2*time.Second, 25*time.Millisecond)

	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)
}

// A cancel that arrives while a worker sends a request's final result must not deadlock. UpdateWork
// locks the job entry and waits for the journal entry. The worker holds the journal entry until the
// result is sent and then cleans up both entries. The final result is sent detached from the
// request's context, so the cancel does not abort it and the cleanup always runs.
func TestCancelDuringFinalUpdateDoesNotDeadlock(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)

	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(0, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	inFinalRPC := make(chan struct{})
	releaseFinalRPC := make(chan struct{})
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("0", "0")).Return(true, time.Duration(0), nil).Times(1)
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("0", "0"), mock.Anything).Return(nil).Times(2)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_COMPLETED)).
		Run(func(mock.Arguments) {
			close(inFinalRPC)
			<-releaseFinalRPC
		}).Return(nil).Times(1)

	_, err = mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
	require.NoError(t, err)

	select {
	case <-inFinalRPC:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never reached the final UpdateWork RPC")
	}

	type result struct {
		work *flex.Work
		err  error
	}
	updateDone := make(chan result, 1)
	go func() {
		work, err := mgr.UpdateWork(flex.UpdateWorkRequest_builder{JobId: "0", RequestId: "0", NewState: flex.UpdateWorkRequest_CANCELLED}.Build())
		updateDone <- result{work, err}
	}()
	// Give UpdateWork time to lock the job entry and block on the journal entry, then let the final
	// RPC succeed so the worker moves on to its cleanup.
	time.Sleep(300 * time.Millisecond)
	close(releaseFinalRPC)

	select {
	case r := <-updateDone:
		// The worker already reported COMPLETED, so the cancel finds nothing left to cancel.
		require.Nil(t, r.work)
		require.Equal(t, codes.NotFound, status.Code(r.err))
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock: UpdateWork did not return after the worker's final RPC succeeded")
	}

	require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 5*time.Second, 25*time.Millisecond)

	stopped := make(chan struct{})
	go func() {
		mgr.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return, the worker is still blocked in its cleanup")
	}
}

// This test intentionally reuses the same job ID (potentially with different requests for that
// job), to also verify handling when the node has multiple requests for the same job.
func TestUpdateRequests(t *testing.T) {
	// Intentionally set the activeWQSize and numWorkers to 1 so we can test update behavior when
	// requests are both active and inactive.
	mgr, deferredFuncs, err := getTestManager(t, WithActiveWQSize(1), WithNumWorkers(1))
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	// Get access to underlying Mock arguments to set expectations:
	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(0, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)

	// newFailedSent returns a channel signalling that a work result remote refused has been
	// attempted, along with the Run function that signals it. The expectations below deliberately
	// keep failing, so the worker retries them and a draining worker takes one final attempt once
	// remote is told to stop, meaning each can be called more than once. Every block also gets its
	// own channel because the expectations from earlier blocks stay registered for the rest of the
	// test.
	newFailedSent := func() (chan struct{}, func(mock.Arguments)) {
		ch := make(chan struct{})
		var once sync.Once
		return ch, func(mock.Arguments) { once.Do(func() { close(ch) }) }
	}

	// Simulate a request that isn't completed due to an error from the RST (note if an error
	// happens the state is always failed). Force the the request to stay active because it can't
	// send a response to BeeRemote.
	failedSent, onFailedSent := newFailedSent()
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("1", "2"), mock.Anything).Return(fmt.Errorf("test wants an error")).Times(1)
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("1", "2")).Return(true, time.Duration(0), nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "2", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "2", flex.Work_FAILED)).
		Run(onFailedSent).
		Return(fmt.Errorf("test requests a failed response from BeeRemote"))
	testRequest2 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	testRequest2.SetJobId("1")
	testRequest2.SetRequestId("2")
	resp, err := mgr.SubmitWorkRequest(testRequest2)
	require.NoError(t, err)
	require.NotNil(t, resp)

	select {
	case <-failedSent:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for failed work result")
	}

	// Now try to cancel the request:
	updateRequest := flex.UpdateWorkRequest_builder{
		JobId:     "1",
		RequestId: "2",
		NewState:  flex.UpdateWorkRequest_CANCELLED,
	}.Build()

	// We should be able to cancel requests with an error:
	resp, err = mgr.UpdateWork(updateRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, flex.Work_CANCELLED, resp.GetStatus().GetState())

	// Resubmit the same job ID and request. This time there is no error on the RST.
	// Force the the request to stay active because it can't send a response to BeeRemote.
	failedSent, onFailedSent = newFailedSent()
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("1", "2"), mock.Anything).Return(nil).Times(2)
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("1", "2")).Return(true, time.Duration(0), nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "2", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "2", flex.Work_COMPLETED)).
		Run(onFailedSent).
		Return(fmt.Errorf("test requests a failed response from BeeRemote"))
	testRequest2_2 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	testRequest2_2.SetJobId("1")
	testRequest2_2.SetRequestId("2")
	resp, err = mgr.SubmitWorkRequest(testRequest2_2)
	require.NoError(t, err)
	require.NotNil(t, resp)

	select {
	case <-failedSent:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for completed work result")
	}

	// We should not be able to cancel completed requests:
	resp, err = mgr.UpdateWork(updateRequest)
	require.Error(t, err)
	require.NotNil(t, resp)
	require.Equal(t, flex.Work_COMPLETED, resp.GetStatus().GetState())
	require.Equal(t, true, resp.GetParts()[0].GetCompleted())
	require.Equal(t, true, resp.GetParts()[1].GetCompleted())

	// Test is intentionally only configured with one worker. Since we sent an update request, the
	// worker should no longer be trying to send the request to BeeRemote making it available for
	// another request. Force the the request to stay active (tying up the worker) because it can't
	// send a response to BeeRemote.
	failedSent, onFailedSent = newFailedSent()
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("1", "3"), mock.Anything).Return(nil).Times(2)
	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("1", "3")).Return(true, time.Duration(0), nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "3", flex.Work_RUNNING)).Return(nil).Times(1)
	mockBeeRemote.On("updateWork", matchRespIDsAndStatus("1", "3", flex.Work_COMPLETED)).
		Run(onFailedSent).
		Return(fmt.Errorf("test requests a failed response from BeeRemote"))
	testRequest3 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	testRequest3.SetJobId("1")
	testRequest3.SetRequestId("3")
	resp, err = mgr.SubmitWorkRequest(testRequest3)
	require.NoError(t, err)
	require.NotNil(t, resp)

	select {
	case <-failedSent:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for third completed work result")
	}

	// Now submit another request for the same job:
	testRequest4 := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	testRequest4.SetJobId("1")
	testRequest4.SetRequestId("4")
	resp, err = mgr.SubmitWorkRequest(testRequest4)
	require.NoError(t, err)
	require.NotNil(t, resp)

	// Because the worker is busy and activeWQSize=1 this request should not become active. Read
	// under activeWorkMu because the manage goroutine deletes from the map as work completes.
	mgr.activeWorkMu.RLock()
	activeLen := len(mgr.activeWork)
	mgr.activeWorkMu.RUnlock()
	require.Equal(t, 1, activeLen)

	// Then cancel the inactive request:
	updateRequest.SetRequestId("4")
	resp, err = mgr.UpdateWork(updateRequest)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, flex.Work_CANCELLED, resp.GetStatus().GetState())
	require.Equal(t, false, resp.GetParts()[0].GetCompleted())
	require.Equal(t, false, resp.GetParts()[1].GetCompleted())

	// At the end of the test we should have one entry in each DB and one request for job 1:
	require.NoError(t, assertDBEntriesLenForTesting(mgr, 1))
	jobEntry, err := mgr.jobStore.GetEntry("1")
	require.NoError(t, err)
	require.Len(t, jobEntry.Value, 1)

	// Assert all expectations set for the entire test were met.
	mockRST.AssertExpectations(t)
	mockBeeRemote.AssertExpectations(t)
}

func BenchmarkSubmitWorkRequests(b *testing.B) {
	// Intentionally set the activeWQSize to 1 so we can test update behavior when requests are both
	// active and inactive.
	mgr, deferredFuncs, err := getTestManager(b, WithActiveWQSize(40000), WithNumWorkers(2), WithLogLevel(3))
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](b)
		}
	}()
	require.NoError(b, err)
	defer mgr.Stop()

	// Get access to underlying Mock arguments to set expectations:
	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(0, mockRST)
	mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mockRST.On("IsWorkRequestReady", mock.Anything).Return(true, time.Duration(0), nil)
	mockBeeRemote.On("updateWork", mock.Anything).Return(nil)

	requests := []*flex.WorkRequest{}
	for i := range b.N {
		req := proto.Clone(baseTestRequest).(*flex.WorkRequest)
		req.SetJobId(strconv.Itoa(i))
		requests = append(requests, req)
	}

	b.ResetTimer()
	for i := range b.N {
		mgr.SubmitWorkRequest(requests[i])
	}
	b.StopTimer()
}

// Used for benchmarking the work journal and job store directly to compare overhead of WorkMgr
// versus just creating entries in the work journal and job stor directly.
func BenchmarkBadgerDB(b *testing.B) {
	deferredFuncs := []func(testing.TB){}
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](b)
		}
	}()

	tempWorkJournalPath, cleanupWorkJournalPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(b, err, "error setting up for test")
	deferredFuncs = append(deferredFuncs, cleanupWorkJournalPath)

	tempJobStorePath, cleanupTempJobStorePath, err := tempPathForTesting(testDBBasePath)
	deferredFuncs = append(deferredFuncs, cleanupTempJobStorePath)
	require.NoError(b, err, "error setting up for test")

	l := zaptest.NewLogger(b, zaptest.Level(zapcore.InfoLevel))

	// prevGOMAXPROCS := runtime.GOMAXPROCS(8)
	// defer runtime.GOMAXPROCS(prevGOMAXPROCS) // Restore after benchmark

	wjOpts := badger.DefaultOptions(tempWorkJournalPath)
	wjOpts = wjOpts.WithLogger(logger.NewBadgerLoggerBridge(tempWorkJournalPath, l))

	wjOpts = wjOpts.WithCompression(options.None)
	wjOpts = wjOpts.WithDetectConflicts(false)

	workJournalDB, closeWJ, err := kvstore.NewMapStore[workEntry](wjOpts)
	require.NoError(b, err)
	defer closeWJ()

	jsOpts := badger.DefaultOptions(tempJobStorePath)
	jsOpts = jsOpts.WithLogger(logger.NewBadgerLoggerBridge(tempJobStorePath, l))

	jsOpts.WithCompression(options.None)
	jsOpts = jsOpts.WithDetectConflicts(false)

	jobStoreDB, closeJS, err := kvstore.NewMapStore[map[string]string](jsOpts)
	require.NoError(b, err)
	defer closeJS()

	workEntries := []workEntry{}
	for i := range b.N {
		we := workEntry{
			WorkRequest: &workRequest{
				WorkRequest: proto.Clone(baseTestRequest).(*flex.WorkRequest),
			},
			WorkResult: &work{
				Work: flex.Work_builder{
					Path:      "/foo",
					JobId:     strconv.Itoa(i),
					RequestId: "string",
					Parts: []*flex.Work_Part{
						{},
						{},
					},
				}.Build(),
			},
		}
		workEntries = append(workEntries, we)
	}

	// // Create a file to write the CPU profile to
	// f, err := os.Create("test.prof")
	// require.NoError(b, err)
	// defer f.Close() // make sure to close the file when done

	// // Start the CPU profiler
	// err = pprof.StartCPUProfile(f)
	// require.NoError(b, err)
	b.ResetTimer()
	for i := range b.N {
		_, e, commit, err := workJournalDB.CreateAndLockEntry("")
		require.NoError(b, err)
		e.Value = workEntries[i]
		commit()

		jobID := strconv.Itoa(i)
		_, e2, commit2, err := jobStoreDB.CreateAndLockEntry(jobID)
		require.NoError(b, err)
		e2.Value = make(map[string]string)
		e2.Value[jobID] = "0"
		commit2()
	}
	b.StopTimer()
	// pprof.StopCPUProfile()
}

// Used to only benchmark the work journal, primarily for the purpose of manually experimenting with
// different BadgerDB settings to optimize performance.
func BenchmarkWorkJournal(b *testing.B) {

	deferredFuncs := []func(testing.TB){}
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](b)
		}
	}()
	tempWorkJournalPath, cleanupWorkJournalPath, err := tempPathForTesting(testDBBasePath)
	require.NoError(b, err, "error setting up for test")
	deferredFuncs = append(deferredFuncs, cleanupWorkJournalPath)
	l := zaptest.NewLogger(b, zaptest.Level(zapcore.InfoLevel))

	// prevGOMAXPROCS := runtime.GOMAXPROCS(128)
	// defer runtime.GOMAXPROCS(prevGOMAXPROCS) // Restore after benchmark

	wjOpts := badger.DefaultOptions(tempWorkJournalPath)
	wjOpts = wjOpts.WithLogger(logger.NewBadgerLoggerBridge(tempWorkJournalPath, l))

	wjOpts = wjOpts.WithDetectConflicts(false)
	wjOpts = wjOpts.WithCompression(options.None)
	wjOpts = wjOpts.WithValueLogFileSize(1<<30 - 1)
	wjOpts = wjOpts.WithMemTableSize(512 << 20)
	wjOpts = wjOpts.WithNumCompactors(2)

	workJournalDB, closeWJ, err := kvstore.NewMapStore[workEntry](wjOpts)
	require.NoError(b, err)
	defer closeWJ()

	workEntries := []workEntry{}
	for i := range b.N * 2 {
		we := workEntry{
			WorkRequest: &workRequest{
				WorkRequest: proto.Clone(baseTestRequest).(*flex.WorkRequest),
			},
			WorkResult: &work{
				Work: flex.Work_builder{
					Path:      "/foo",
					JobId:     strconv.Itoa(i),
					RequestId: "string",
					Parts: []*flex.Work_Part{
						{},
						{},
					},
				}.Build(),
			},
		}
		workEntries = append(workEntries, we)
	}

	b.ResetTimer()
	for i := range b.N {
		_, e, commit, err := workJournalDB.CreateAndLockEntry("")
		require.NoError(b, err)
		e.Value = workEntries[i]
		commit()
	}
	b.StopTimer()
}

// Used to only benchmark the job store, primarily for the purpose of manually experimenting with
// different BadgerDB settings to optimize performance.
func BenchmarkJobStore(b *testing.B) {
	deferredFuncs := []func(testing.TB){}
	defer func() {
		// Deferred function calls should happen LIFO.
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](b)
		}
	}()

	tempJobStorePath, cleanupTempJobStorePath, err := tempPathForTesting(testDBBasePath)
	deferredFuncs = append(deferredFuncs, cleanupTempJobStorePath)
	require.NoError(b, err, "error setting up for test")

	l := zaptest.NewLogger(b, zaptest.Level(zapcore.InfoLevel))

	jsOpts := badger.DefaultOptions(tempJobStorePath)
	jsOpts = jsOpts.WithLogger(logger.NewBadgerLoggerBridge(tempJobStorePath, l))

	jsOpts.WithCompression(options.None)
	jsOpts = jsOpts.WithDetectConflicts(false)

	jobStoreDB, closeJS, err := kvstore.NewMapStore[map[string]string](jsOpts)
	require.NoError(b, err)
	defer closeJS()

	b.ResetTimer()
	for i := range b.N {
		jobID := strconv.Itoa(i)
		_, e2, commit2, err := jobStoreDB.CreateAndLockEntry(jobID)
		require.NoError(b, err)
		e2.Value = make(map[string]string)
		e2.Value[jobID] = "0"
		commit2()
	}
	b.StopTimer()
}

// Stop must not close the job store or work journal while a call admitted on behalf of Remote is
// still using them. The call is held open directly through admitRPC because the real calls finish
// too quickly to observe the wait.
func TestStopWaitsForAdmittedRPCs(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)

	releaseRPC, err := mgr.admitRPC()
	require.NoError(t, err)

	stopped := make(chan struct{})
	go func() {
		mgr.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("Stop returned while an admitted call was still in progress")
	case <-time.After(200 * time.Millisecond):
	}
	// The manager context is only cancelled after the admitted call finishes, so the stores are
	// still open.
	require.NoError(t, mgr.mgrCtx.Err())

	releaseRPC()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after the admitted call finished")
	}
}

// Once Stop has run, calls on behalf of Remote are rejected without touching the closed stores. A
// rejected submission must return the bare ErrStopping so the server can tell Remote that nothing
// was recorded.
func TestRPCsRejectedAfterStop(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	mgr.Stop()

	work, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
	require.Nil(t, work)
	require.ErrorIs(t, err, ErrStopping)

	work, err = mgr.UpdateWork(flex.UpdateWorkRequest_builder{JobId: "0", RequestId: "0", NewState: flex.UpdateWorkRequest_CANCELLED}.Build())
	require.Nil(t, work)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestStartWaitsForRemote covers the start of a work request. A node writes nothing until remote
// answered OK to the request's RUNNING report, see askToStart.
func TestStartWaitsForRemote(t *testing.T) {
	startTestManager := func(t *testing.T) (*Manager, *rst.MockClient, *beeremote.MockProvider) {
		t.Helper()
		mgr, deferredFuncs, err := getTestManager(t)
		t.Cleanup(func() {
			mgr.Stop()
			for i := len(deferredFuncs) - 1; i >= 0; i-- {
				deferredFuncs[i](t)
			}
		})
		require.NoError(t, err)
		mockRST := &rst.MockClient{}
		mgr.remoteStorageTargets.SetMockClientForTesting(0, mockRST)
		mockBeeRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)
		mockRST.On("IsWorkRequestReady", matchJobAndRequestID("0", "0")).Return(true, time.Duration(0), nil)
		return mgr, mockRST, mockBeeRemote
	}

	for _, code := range []codes.Code{codes.NotFound, codes.Aborted, codes.FailedPrecondition} {
		t.Run("a request remote refuses to start is discarded without writing: "+code.String(), func(t *testing.T) {
			mgr, mockRST, mockBeeRemote := startTestManager(t)
			mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(status.Error(code, "test refuses the start")).Times(1)

			_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
			require.NoError(t, err)

			require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 5*time.Second, 25*time.Millisecond,
				"a refused request must leave no journal or job entry")
			mockRST.AssertNotCalled(t, "ExecuteWorkRequestPart", mock.Anything, mock.Anything, mock.Anything)
			mockBeeRemote.AssertExpectations(t)
		})
	}

	t.Run("a request waits until remote can answer, then writes", func(t *testing.T) {
		mgr, mockRST, mockBeeRemote := startTestManager(t)
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(status.Error(codes.Unavailable, "test remote is down")).Times(1)
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil).Times(1)
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_COMPLETED)).Return(nil).Times(1)
		mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("0", "0"), mock.Anything).Return(nil).Times(2)

		_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
		require.NoError(t, err)

		require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 10*time.Second, 25*time.Millisecond)
		mockRST.AssertExpectations(t)
		mockBeeRemote.AssertExpectations(t)
	})

	t.Run("a copy remote never allowed to start is replaced by a new copy of the request", func(t *testing.T) {
		mgr, mockRST, mockBeeRemote := startTestManager(t)
		asking := make(chan struct{})
		var once sync.Once
		// The first copy waits for remote's answer until it is cancelled. The second copy may start.
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil, func(ctx context.Context) error {
			once.Do(func() { close(asking) })
			<-ctx.Done()
			return status.Error(codes.Canceled, ctx.Err().Error())
		}).Times(1)
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil).Times(1)
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_COMPLETED)).Return(nil).Times(1)
		mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("0", "0"), mock.Anything).Return(nil).Times(2)

		_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
		require.NoError(t, err)
		select {
		case <-asking:
		case <-time.After(5 * time.Second):
			t.Fatal("the worker never asked remote to start the request")
		}

		replaced := make(chan error, 1)
		go func() {
			_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
			replaced <- err
		}()
		select {
		case err := <-replaced:
			require.NoError(t, err, "a copy that never started must be replaced, not adopted")
		case <-time.After(5 * time.Second):
			t.Fatal("the replacement waited for remote's answer to the old copy")
		}

		require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 10*time.Second, 25*time.Millisecond)
		mockRST.AssertExpectations(t)
		mockBeeRemote.AssertExpectations(t)
	})

	t.Run("a copy remote allowed to start is not replaced", func(t *testing.T) {
		mgr, mockRST, mockBeeRemote := startTestManager(t)
		writing := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil).Times(1)
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_COMPLETED)).Return(nil).Times(1)
		mockRST.On("ExecuteWorkRequestPart", mock.Anything, matchJobAndRequestID("0", "0"), mock.Anything).Run(func(mock.Arguments) {
			once.Do(func() { close(writing) })
			<-release
		}).Return(nil).Times(2)

		_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
		require.NoError(t, err)
		select {
		case <-writing:
		case <-time.After(5 * time.Second):
			t.Fatal("the request never started writing")
		}

		// A replacement would cancel the writing copy and wait for it, so the call is bounded.
		resubmitted := make(chan error, 1)
		go func() {
			_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
			resubmitted <- err
		}()
		select {
		case err = <-resubmitted:
			close(release)
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("the resubmission waited for the writing copy, so it tried to replace it")
		}

		assert.Equal(t, codes.AlreadyExists, status.Code(err), "a copy that may have written must be adopted: %v", err)
		require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 10*time.Second, 25*time.Millisecond)
		mockRST.AssertExpectations(t)
	})

	t.Run("a cancel during the wait answers CANCELLED at once and nothing is written", func(t *testing.T) {
		mgr, mockRST, mockBeeRemote := startTestManager(t)
		asking := make(chan struct{})
		var once sync.Once
		mockBeeRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_RUNNING)).Return(nil, func(ctx context.Context) error {
			once.Do(func() { close(asking) })
			<-ctx.Done()
			return status.Error(codes.Canceled, ctx.Err().Error())
		})

		_, err := mgr.SubmitWorkRequest(proto.Clone(baseTestRequest).(*flex.WorkRequest))
		require.NoError(t, err)
		select {
		case <-asking:
		case <-time.After(5 * time.Second):
			t.Fatal("the worker never asked remote to start the request")
		}

		type result struct {
			work *flex.Work
			err  error
		}
		cancelled := make(chan result, 1)
		go func() {
			work, err := mgr.UpdateWork(flex.UpdateWorkRequest_builder{JobId: "0", RequestId: "0", NewState: flex.UpdateWorkRequest_CANCELLED}.Build())
			cancelled <- result{work, err}
		}()
		select {
		case r := <-cancelled:
			require.NoError(t, r.err)
			assert.Equal(t, flex.Work_CANCELLED, r.work.GetStatus().GetState(), r.work.GetStatus().GetMessage())
		case <-time.After(5 * time.Second):
			t.Fatal("the cancel waited for remote's answer to the start")
		}
		require.Eventually(t, func() bool { return assertDBEntriesLenForTesting(mgr, 0) == nil }, 5*time.Second, 25*time.Millisecond)
		mockRST.AssertNotCalled(t, "ExecuteWorkRequestPart", mock.Anything, mock.Anything, mock.Anything)
	})
}
