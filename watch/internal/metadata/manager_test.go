package metadata

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestNewWarnsOnlyWhenEventVersionIsSet(t *testing.T) {
	eventVersionWarnings := func(t *testing.T, eventVersion string) []observer.LoggedEntry {
		t.Helper()
		core, observed := observer.New(zap.WarnLevel)
		_, cleanup, err := New(context.Background(), &logger.Logger{Logger: zap.New(core)}, []Config{{
			EventLogTarget:         filepath.Join(t.TempDir(), "events.sock"),
			EventBufferSize:        16,
			EventBufferGCFrequency: 4,
			EventVersion:           eventVersion,
		}})
		require.NoError(t, err)
		t.Cleanup(cleanup)
		return observed.FilterMessageSnippet("event-version").All()
	}

	t.Run("set", func(t *testing.T) {
		warnings := eventVersionWarnings(t, "1.0")
		require.Len(t, warnings, 1)
		assert.Equal(t, "1.0", warnings[0].ContextMap()["event-version"])
	})

	t.Run("unset", func(t *testing.T) {
		assert.Empty(t, eventVersionWarnings(t, ""))
	})
}
