package subscribermgr

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/watch/internal/subscriber"
	"github.com/thinkparq/beegfs-go/watch/internal/types"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type subscriberConfigs []subscriber.Config

func (c subscriberConfigs) GetSMConfig() (HandlerConfig, []subscriber.Config) {
	return HandlerConfig{MaxReconnectBackOff: 1, MaxWaitForResponseAfterConnect: 1}, c
}

func TestUpdateConfigurationWarnsOnlyForSubscribersThatSkipNodeIDDetection(t *testing.T) {
	core, observed := observer.New(zap.WarnLevel)
	var wg sync.WaitGroup
	sm := New(&logger.Logger{Logger: zap.New(core)}, types.NewMultiCursorRingBuffer(64, 8), &wg, nil)
	t.Cleanup(func() {
		for _, h := range sm.handlers {
			h.Stop()
		}
	})

	grpcSubscriber := func(id int, name string, skipNodeIDDetection bool) subscriber.Config {
		return subscriber.Config{
			ID:                  id,
			Name:                name,
			Type:                "grpc",
			SkipNodeIDDetection: skipNodeIDDetection,
			GrpcConfig:          subscriber.GrpcConfig{Address: "localhost:50051"},
		}
	}
	require.NoError(t, sm.UpdateConfiguration(subscriberConfigs{
		grpcSubscriber(1, "skips", true),
		grpcSubscriber(2, "waits", false),
	}))

	warnings := observed.FilterMessageSnippet("skip-node-id-detection").All()
	require.Len(t, warnings, 1)
	assert.EqualValues(t, 1, warnings[0].ContextMap()["id"])
	assert.Equal(t, "skips", warnings[0].ContextMap()["name"])
}
