package worker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestNewWorkerNodesFromConfigAuthSecret checks that every node gets the secret, that a nil secret
// gives none, and that the caller's configs stay unchanged.
func TestNewWorkerNodesFromConfigAuthSecret(t *testing.T) {
	configs := []Config{{ID: "1", Type: BeeSync}, {ID: "2", Type: Mock}}
	for _, secret := range [][]byte{[]byte("secret"), nil} {
		nodes, err := NewWorkerNodesFromConfig(zap.NewNop(), configs, secret)
		require.NoError(t, err)
		require.Len(t, nodes, len(configs))
		for _, n := range nodes {
			var got []byte
			switch node := n.(type) {
			case *BeeSyncNode:
				got = node.config.authSecret
			case *MockNode:
				got = node.config.authSecret
			default:
				t.Fatalf("unexpected node type %T", n)
			}
			assert.Equal(t, secret, got, "node %s", n.GetID())
		}
	}
	for _, c := range configs {
		assert.Nil(t, c.authSecret, "config %s was changed", c.ID)
	}
}
