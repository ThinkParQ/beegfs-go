package workmgr

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/protobuf/proto"
)

// The tests in this file cover failUnavailable: work on a target that may not take work fails, before
// it starts and between its parts.

func mockTargetConfig(unavailable string) []*flex.RemoteStorageTarget {
	config := &flex.RemoteStorageTarget{Id: 1, Name: "one", Type: &flex.RemoteStorageTarget_Mock{Mock: "test"}}
	if unavailable != "" {
		config.SetUnavailable(&flex.RSTUnavailable{Message: unavailable})
	}
	return []*flex.RemoteStorageTarget{config}
}

// failedWork returns a channel that receives each FAILED result the node sends Remote.
func failedWork(mockRemote *beeremote.MockProvider) chan *flex.Work {
	failed := make(chan *flex.Work, 1)
	mockRemote.On("updateWork", matchRespIDsAndStatus("0", "0", flex.Work_FAILED)).
		Run(func(args mock.Arguments) { failed <- proto.Clone(args.Get(0).(*flex.Work)).(*flex.Work) }).
		Return(nil)
	mockRemote.On("updateWork", mock.Anything).Return(nil)
	return failed
}

func TestUnavailableTargetFailsWorkBeforeItStarts(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	require.NoError(t, mgr.UpdateConfig(context.Background(), mockTargetConfig("maintenance"), testRemote, "test-sync-node", rst.DefaultStateRoot))
	// A provider without expectations fails the test on any call, so it also shows the store is
	// never contacted.
	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(1, mockRST)
	mockRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)
	failed := failedWork(mockRemote)

	request := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	request.SetRemoteStorageTarget(1)
	_, err = mgr.SubmitWorkRequest(request)
	require.NoError(t, err)

	select {
	case work := <-failed:
		assert.Equal(t, "remote target 1 (one) is unavailable: maintenance", work.GetStatus().GetMessage())
		for _, part := range work.GetParts() {
			assert.False(t, part.GetCompleted())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the work request did not fail")
	}
	mockRST.AssertExpectations(t)
}

func TestUnavailableTargetFailsWorkBetweenParts(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	require.NoError(t, mgr.UpdateConfig(context.Background(), mockTargetConfig(""), testRemote, "test-sync-node", rst.DefaultStateRoot))
	mockRST := &rst.MockClient{}
	mgr.remoteStorageTargets.SetMockClientForTesting(1, mockRST)
	mockRemote, _ := mgr.beeRemoteClient.Provider.(*beeremote.MockProvider)
	failed := failedWork(mockRemote)

	mockRST.On("IsWorkRequestReady", matchJobAndRequestID("0", "0")).Return(true, time.Duration(0), nil)
	// An admin marks the target unavailable while the first part transfers. The part in flight still
	// completes, and the second part never starts.
	mockRST.On("ExecuteWorkRequestPart", mock.Anything, mock.Anything, mock.Anything).
		Run(func(mock.Arguments) {
			require.NoError(t, mgr.UpdateConfig(context.Background(), mockTargetConfig("maintenance"), testRemote, "test-sync-node", rst.DefaultStateRoot))
		}).
		Return(nil).Once()

	request := proto.Clone(baseTestRequest).(*flex.WorkRequest)
	request.SetRemoteStorageTarget(1)
	_, err = mgr.SubmitWorkRequest(request)
	require.NoError(t, err)

	select {
	case work := <-failed:
		assert.Equal(t, "remote target 1 (one) is unavailable: maintenance", work.GetStatus().GetMessage())
		parts := work.GetParts()
		require.Len(t, parts, 2)
		assert.True(t, parts[0].GetCompleted(), "the part that finished is reported, so a resume can skip it")
		assert.False(t, parts[1].GetCompleted())
	case <-time.After(5 * time.Second):
		t.Fatal("the work request did not fail")
	}
	mockRST.AssertNumberOfCalls(t, "ExecuteWorkRequestPart", 1)
}

// A target this node cannot set up does not make the node refuse the configuration. The node stays
// ready for the other targets, and reports the target, so the server can answer PARTIAL.
func TestUnbuildableTargetIsAcceptedPartially(t *testing.T) {
	mgr, deferredFuncs, err := getTestManager(t)
	defer func() {
		for i := len(deferredFuncs) - 1; i >= 0; i-- {
			deferredFuncs[i](t)
		}
	}()
	require.NoError(t, err)
	defer mgr.Stop()

	noRegion := &flex.RemoteStorageTarget{Id: 2, Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{
		EndpointUrl: "https://s3.example.com", Bucket: "b", AccessKey: "k", SecretKey: "s"}}}
	set := append(mockTargetConfig(""), noRegion)
	require.NoError(t, mgr.UpdateConfig(context.Background(), set, testRemote, "test-sync-node", rst.DefaultStateRoot))

	mgr.readyMu.Lock()
	ready := mgr.ready
	mgr.readyMu.Unlock()
	assert.True(t, ready, "the node keeps taking work for the targets it can set up")
	require.Contains(t, mgr.UnbuiltRSTs(), uint32(2))
	assert.ErrorIs(t, mgr.remoteStorageTargets.CheckAvailable(2), rst.ErrRSTUnavailable)
	assert.NoError(t, mgr.remoteStorageTargets.CheckAvailable(1))
}
