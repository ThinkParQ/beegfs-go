package mgmtdaddr

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// TestResolve checks the address a service hands to CTL. An explicit address and auto with a
// readable client pass through. auto without a client falls back to Legacy, with a warning, so a
// service that never set the address keeps starting.
func TestResolve(t *testing.T) {
	testCases := []struct {
		name        string
		configured  string
		clientFound bool
		want        string
		wantWarn    bool
	}{
		{"explicitWithClient", "mgmtd:8010", true, "mgmtd:8010", false},
		{"explicitWithoutClient", "mgmtd:8010", false, "mgmtd:8010", false},
		{"autoWithClient", "auto", true, "auto", false},
		{"autoWithoutClient", "auto", false, Legacy, true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			core, logs := observer.New(zapcore.DebugLevel)
			got := Resolve(tc.configured, tc.clientFound, "/mnt/beegfs", &logger.Logger{Logger: zap.New(core)})
			assert.Equal(t, tc.want, got)
			if !tc.wantWarn {
				assert.Zero(t, logs.Len())
				return
			}
			require.Equal(t, 1, logs.Len())
			entry := logs.All()[0]
			assert.Equal(t, zapcore.WarnLevel, entry.Level)
			assert.Equal(t, "/mnt/beegfs", entry.ContextMap()["mountPoint"])
		})
	}

	t.Run("nilLogger", func(t *testing.T) {
		assert.Equal(t, Legacy, Resolve("auto", false, "/mnt/beegfs", nil))
	})
}
