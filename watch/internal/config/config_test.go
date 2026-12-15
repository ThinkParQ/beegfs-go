package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/configmgr"
	"github.com/thinkparq/beegfs-go/watch/internal/metadata"
	"github.com/thinkparq/beegfs-go/watch/internal/subscriber"
)

func TestConfigWithDeprecatedKeysLoads(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "beegfs-watch.toml")
	require.NoError(t, os.WriteFile(cfgFile, []byte(`
[[metadata]]
event-log-target = "/run/beegfs/eventlog"
event-buffer-size = 16
event-buffer-gc-frequency = 4
event-version = "2.0"

[[subscriber]]
id = 1
name = "test"
type = "grpc"
grpc-address = "localhost:50051"
skip-node-id-detection = true
`), 0644))
	flags := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
	flags.String(configmgr.FlagConfigFile, cfgFile, "")
	require.NoError(t, flags.Parse(nil))

	_, err := configmgr.New(flags, "BEEWATCH_", &AppConfig{})
	require.NoError(t, err)
}

func TestUpdateAllowed(t *testing.T) {
	currentConfig := AppConfig{
		Metadata: []metadata.Config{
			{
				EventLogTarget:         "/path",
				EventBufferSize:        100,
				EventBufferGCFrequency: 5,
			},
		},
	}
	newConfig := AppConfig{
		Metadata: []metadata.Config{
			{
				EventLogTarget:         "/path/changed",
				EventBufferSize:        100,
				EventBufferGCFrequency: 5,
			},
		},
	}
	newConfig2 := AppConfig{
		Metadata: []metadata.Config{
			{
				EventLogTarget:         "/path",
				EventBufferSize:        100,
				EventBufferGCFrequency: 5,
			},
			{
				EventLogTarget:         "/new/path",
				EventBufferSize:        100,
				EventBufferGCFrequency: 5,
			},
		},
	}
	assert.NoError(t, currentConfig.UpdateAllowed(&currentConfig))
	assert.Error(t, currentConfig.UpdateAllowed(&newConfig))
	assert.Error(t, currentConfig.UpdateAllowed(&newConfig2))
}

func TestValidateSendAuthSecret(t *testing.T) {
	newConfig := func(authDisable bool) *AppConfig {
		c := &AppConfig{
			Metadata: []metadata.Config{{EventLogTarget: "/run/beegfs/eventlog", EventBufferSize: 1, EventBufferGCFrequency: 1}},
			Subscribers: []subscriber.Config{
				{Type: "grpc", ID: 1, Name: "remote", GrpcConfig: subscriber.GrpcConfig{SendAuthSecret: true}},
			},
		}
		c.Management.AuthDisable = authDisable
		return c
	}
	assert.NoError(t, newConfig(false).ValidateConfig())
	assert.ErrorContains(t, newConfig(true).ValidateConfig(), "grpc-send-auth-secret")
}
