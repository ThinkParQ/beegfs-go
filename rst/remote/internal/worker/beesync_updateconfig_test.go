package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
)

const (
	// badRSTID marks a configuration the configServer refuses.
	badRSTID = 99
	// unbuiltRSTID marks a target the configServer cannot set up, so it applies the rest (PARTIAL).
	unbuiltRSTID = 98
)

// configServer is a sync node that accepts every configuration except one naming badRSTID, applies
// one naming unbuiltRSTID partially, and remembers the last configuration it received.
type configServer struct {
	testWorkerNodeServer
	mu   sync.Mutex
	last *flex.UpdateConfigRequest
}

func (s *configServer) UpdateConfig(ctx context.Context, request *flex.UpdateConfigRequest) (*flex.UpdateConfigResponse, error) {
	s.mu.Lock()
	s.last = request
	s.mu.Unlock()
	for _, r := range request.GetRsts() {
		switch r.GetId() {
		case badRSTID:
			return &flex.UpdateConfigResponse{Result: flex.UpdateConfigResponse_FAILURE, Message: "bad rst"}, nil
		case unbuiltRSTID:
			return &flex.UpdateConfigResponse{Result: flex.UpdateConfigResponse_PARTIAL, Message: "remote target 98 cannot be set up on this node"}, nil
		}
	}
	return &flex.UpdateConfigResponse{Result: flex.UpdateConfigResponse_SUCCESS}, nil
}

func (s *configServer) BulkUpdateWork(ctx context.Context, request *flex.BulkUpdateWorkRequest) (*flex.BulkUpdateWorkResponse, error) {
	return &flex.BulkUpdateWorkResponse{Success: true}, nil
}

func (s *configServer) Heartbeat(ctx context.Context, request *flex.HeartbeatRequest) (*flex.HeartbeatResponse, error) {
	return &flex.HeartbeatResponse{State: flex.HeartbeatResponse_READY}, nil
}

func (s *configServer) lastRSTs() []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := []uint32{}
	for _, r := range s.last.GetRsts() {
		ids = append(ids, r.GetId())
	}
	return ids
}

func configWith(ids ...uint32) *flex.UpdateConfigRequest {
	rsts := []*flex.RemoteStorageTarget{}
	for _, id := range ids {
		rsts = append(rsts, &flex.RemoteStorageTarget{Id: id})
	}
	return &flex.UpdateConfigRequest{
		Rsts:      rsts,
		BeeRemote: &flex.BeeRemoteNode{Address: "127.0.0.1:12345"},
	}
}

// A node that rejects a pushed configuration leaves service, and reconnects with whatever
// configuration its ConfigFn returns then. It rejoins only once that configuration is accepted.
func TestBeeSyncNodeUpdateConfigRejectionReconnects(t *testing.T) {
	server := &configServer{}
	addr, cleanup := startWorkerNodeServer(t, server)
	t.Cleanup(cleanup)

	n, err := newWorkerNodeFromConfig(zap.NewNop(), Config{
		ID: "node-1", Name: "node-1", Type: BeeSync, Address: addr, TlsDisable: true,
		HeartbeatInterval: 1, MaxReconnectBackOff: 1,
	})
	require.NoError(t, err)
	node := n.(*BeeSyncNode)
	t.Cleanup(node.Stop)

	var current atomic.Pointer[flex.UpdateConfigRequest]
	current.Store(configWith(1))
	go node.Handle(&sync.WaitGroup{}, func() (*flex.UpdateConfigRequest, func()) { return current.Load(), func() {} }, &flex.BulkUpdateWorkRequest{}, map[string]*flex.Feature{})
	require.Eventually(t, func() bool { return node.GetState() == ONLINE }, 5*time.Second, 10*time.Millisecond)

	// An accepted push keeps the node online and carries its ID.
	note, err := node.UpdateConfig(configWith(1, 2))
	require.NoError(t, err)
	assert.Empty(t, note)
	assert.Equal(t, []uint32{1, 2}, server.lastRSTs())
	assert.Equal(t, ONLINE, node.GetState())

	// A push the node applies partially is accepted. The node stays online, and its note says which
	// target it could not set up.
	note, err = node.UpdateConfig(configWith(1, unbuiltRSTID))
	require.NoError(t, err)
	assert.Equal(t, "remote target 98 cannot be set up on this node", note)
	assert.Equal(t, ONLINE, node.GetState())

	// A rejected push takes the node out of service. Its reconnects send the current
	// configuration, which Remote now serves with the bad RST, so they keep failing.
	current.Store(configWith(1, 2, badRSTID))
	_, err = node.UpdateConfig(current.Load())
	require.ErrorIs(t, err, ErrConfigRejected)
	require.Eventually(t, func() bool { return node.GetState() == OFFLINE }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(1500 * time.Millisecond)
	assert.Equal(t, OFFLINE, node.GetState(), "the node must stay out of service while the configuration is rejected")

	// Once Remote serves a configuration the node accepts, the next reconnect brings it back.
	current.Store(configWith(1, 3))
	require.Eventually(t, func() bool { return node.GetState() == ONLINE }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, []uint32{1, 3}, server.lastRSTs())
}

func TestBeeSyncNodeUpdateConfigNeedsConnection(t *testing.T) {
	n, err := newWorkerNodeFromConfig(zap.NewNop(), Config{ID: "node-1", Name: "node-1", Type: BeeSync, Address: "127.0.0.1:1", TlsDisable: true})
	require.NoError(t, err)
	_, err = n.UpdateConfig(configWith(1))
	assert.ErrorIs(t, err, ErrNodeNotConnected)
}
