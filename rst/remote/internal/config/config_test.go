package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/configmgr"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/common/telemetry"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/job"
	"github.com/thinkparq/protobuf/go/flex"
)

func TestValidateServiceName(t *testing.T) {
	t.Run("empty service-name with OTLP enabled returns error", func(t *testing.T) {
		cfg := AppConfig{
			Telemetry: telemetry.Config{
				OTLP: telemetry.OTLPConfig{Enabled: true},
			},
		}
		err := cfg.ValidateConfig()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "service-name must be set when telemetry is enabled")
	})

	t.Run("empty service-name with Logs enabled returns error", func(t *testing.T) {
		cfg := AppConfig{
			Telemetry: telemetry.Config{
				Logs: telemetry.LogsConfig{Enabled: true},
			},
		}
		err := cfg.ValidateConfig()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "service-name must be set when telemetry is enabled")
	})

	t.Run("non-empty service-name passes service-name check", func(t *testing.T) {
		cfg := AppConfig{
			ServiceName: "test-svc",
			Telemetry: telemetry.Config{
				OTLP: telemetry.OTLPConfig{Enabled: true},
			},
		}
		err := cfg.ValidateConfig()
		// Some other validation may fail, but not the service-name check.
		if err != nil {
			assert.NotContains(t, err.Error(), "service-name must be set")
		}
	})

	t.Run("no telemetry enabled does not require service-name", func(t *testing.T) {
		cfg := AppConfig{
			// ServiceName intentionally empty; no telemetry enabled.
			Telemetry: telemetry.Config{},
		}
		err := cfg.ValidateConfig()
		// Other fields may fail, but not the service-name check.
		if err != nil {
			assert.NotContains(t, err.Error(), "service-name must be set")
		}
	})
}

// TestDeprecatedRequestQueueDepthStillParses guards backwards compatibility for configuration files
// written against v8.4.1 and earlier, which shipped a job.request-queue-depth setting.
//
// The setting no longer does anything, but configuration is decoded with UnmarshalExact, which
// rejects any key that has no matching struct field. Deleting job.Config.RequestQueueDepth would
// therefore turn a harmlessly ignored setting into a startup failure for every user who set it.
// The field is retained solely to keep those files parsing.
//
// If this test fails because the field was removed, that removal is a breaking change: it belongs
// in a major release, with a note telling users to drop the setting first.
func TestDeprecatedRequestQueueDepthStillParses(t *testing.T) {
	// A minimal configuration that satisfies ValidateConfig, which configmgr runs after decoding.
	const baseCfg = `
[job]
path-db = "/var/lib/beegfs/remote/path.badger"
min-job-entries-per-rst = 2
max-job-entries-per-rst = 4
`

	// loadCfg writes body to a temporary config file and loads it the way beegfs-remote does.
	loadCfg := func(t *testing.T, body string) (*AppConfig, error) {
		t.Helper()
		cfgFile := filepath.Join(t.TempDir(), "beegfs-remote.toml")
		require.NoError(t, os.WriteFile(cfgFile, []byte(body), 0644))
		flags := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
		flags.String(configmgr.FlagConfigFile, cfgFile, "")

		cfgMgr, err := configmgr.New(flags, "BEEREMOTE_", &AppConfig{}, SetRSTTypeHook())
		if err != nil {
			return nil, err
		}
		cfg, ok := cfgMgr.Get().(*AppConfig)
		require.True(t, ok, "expected the config manager to return an *AppConfig")
		return cfg, nil
	}

	t.Run("a config file setting the deprecated key still parses", func(t *testing.T) {
		cfg, err := loadCfg(t, baseCfg+"request-queue-depth = 2048\n")
		require.NoError(t, err)
		//lint:ignore SA1019 asserting the deprecated field still decodes is the point of this test.
		assert.Equal(t, 2048, cfg.Job.RequestQueueDepth)
	})

	// Without this case the one above would keep passing if strict decoding were ever turned off,
	// which would leave the guard above asserting nothing.
	t.Run("an unknown key in the same section is still rejected", func(t *testing.T) {
		_, err := loadCfg(t, baseCfg+"not-a-real-setting = 1\n")
		require.Error(t, err)
	})
}

// Protobuf enums decode to their numeric value by default, which would force operators to look up
// what an operation is numbered rather than naming it the way the proto does.
func TestProtoEnumsInRSTConfigParseByName(t *testing.T) {
	const baseCfg = `
[job]
path-db = "/var/lib/beegfs/remote/path.badger"
min-job-entries-per-rst = 2
max-job-entries-per-rst = 4

[[remote-storage-target]]
id = "1"
name = "xtreemstore"

  [remote-storage-target.xtreemstore.s3]
  endpoint-url = "https://xtreemstore:9000"
  bucket = "my-bucket"

  [[remote-storage-target.xtreemstore.bulk-operations]]
  retryDelay = "45s"
`

	loadCfg := func(t *testing.T, body string) (*AppConfig, error) {
		t.Helper()
		cfgFile := filepath.Join(t.TempDir(), "beegfs-remote.toml")
		require.NoError(t, os.WriteFile(cfgFile, []byte(body), 0644))
		flags := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
		flags.String(configmgr.FlagConfigFile, cfgFile, "")

		cfgMgr, err := configmgr.New(flags, "BEEREMOTE_", &AppConfig{}, SetRSTTypeHook())
		if err != nil {
			return nil, err
		}
		cfg, ok := cfgMgr.Get().(*AppConfig)
		require.True(t, ok, "expected the config manager to return an *AppConfig")
		return cfg, nil
	}

	getOperation := func(t *testing.T, cfg *AppConfig) flex.RemoteStorageTarget_XtreemStore_BulkOperation_Operation {
		t.Helper()
		require.Len(t, cfg.RemoteStorageTargets, 1)
		bulkOperations := cfg.RemoteStorageTargets[0].GetXtreemstore().GetBulkOperations()
		require.Len(t, bulkOperations, 1)
		return bulkOperations[0].GetOperation()
	}

	t.Run("an enum value name decodes to that value", func(t *testing.T) {
		cfg, err := loadCfg(t, baseCfg+`  operation = "EFFICIENT_RETRIEVE"`+"\n")
		require.NoError(t, err)
		assert.Equal(t, flex.RemoteStorageTarget_XtreemStore_BulkOperation_EFFICIENT_RETRIEVE, getOperation(t, cfg))
	})

	// Keys elsewhere in the RST configuration are matched ignoring case and "-", so values are too.
	t.Run("an enum value name is matched ignoring case and separators", func(t *testing.T) {
		cfg, err := loadCfg(t, baseCfg+`  operation = "efficient-retrieve"`+"\n")
		require.NoError(t, err)
		assert.Equal(t, flex.RemoteStorageTarget_XtreemStore_BulkOperation_EFFICIENT_RETRIEVE, getOperation(t, cfg))
	})

	t.Run("a numeric enum value still decodes", func(t *testing.T) {
		cfg, err := loadCfg(t, baseCfg+"  operation = 1\n")
		require.NoError(t, err)
		assert.Equal(t, flex.RemoteStorageTarget_XtreemStore_BulkOperation_EFFICIENT_RETRIEVE, getOperation(t, cfg))
	})

	t.Run("a name that is not an enum value is rejected and lists the valid names", func(t *testing.T) {
		_, err := loadCfg(t, baseCfg+`  operation = "not-an-operation"`+"\n")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "EFFICIENT_RETRIEVE")
	})
}

// TestValidateStateRoot covers what ValidateConfig does with job.state-root. The rules themselves
// are pinned by TestValidateStateRoot in common/rst; what matters here is that ValidateConfig
// applies them and writes the cleaned value back, since that value is what reaches the Sync nodes.
func TestValidateStateRoot(t *testing.T) {
	// validConfig is everything ValidateConfig checks besides the state root, so a failure here is
	// always about the state root.
	validConfig := func(stateRoot string) AppConfig {
		return AppConfig{
			ServiceName: "test-svc",
			Job: job.Config{
				PathDBPath:          "/var/lib/beegfs/remote/path.badger",
				StateRoot:           stateRoot,
				MinJobEntriesPerRST: 2,
				MaxJobEntriesPerRST: 4,
			},
		}
	}

	t.Run("an unset state root defaults", func(t *testing.T) {
		cfg := validConfig("")
		require.NoError(t, cfg.ValidateConfig())
		assert.Equal(t, rst.DefaultStateRoot, cfg.Job.StateRoot)
	})

	t.Run("a valid state root is cleaned in place", func(t *testing.T) {
		cfg := validConfig("./state/bulk/")
		require.NoError(t, cfg.ValidateConfig())
		assert.Equal(t, "state/bulk", cfg.Job.StateRoot)
	})

	t.Run("an absolute state root is rejected", func(t *testing.T) {
		cfg := validConfig("/mnt/beegfs/.beegfs-rst")
		err := cfg.ValidateConfig()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "job.state-root is invalid")
	})

	t.Run("a state root outside the mount is rejected", func(t *testing.T) {
		cfg := validConfig("../outside")
		err := cfg.ValidateConfig()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "job.state-root is invalid")
	})
}

// An optional enum field is a pointer, and the pointer type also satisfies protoEnumType. The hook
// must leave it to mapstructure, which unwraps the pointer and calls the hook again with the enum.
func TestStringToProtoEnumHookOptionalEnum(t *testing.T) {
	var target struct {
		Operation *flex.RemoteStorageTarget_XtreemStore_BulkOperation_Operation
	}
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		DecodeHook: StringToProtoEnumHook(),
		Result:     &target,
	})
	require.NoError(t, err)

	require.NotPanics(t, func() {
		err = decoder.Decode(map[string]any{"operation": "efficient-retrieve"})
	})
	require.NoError(t, err)
	require.NotNil(t, target.Operation)
	assert.Equal(t, flex.RemoteStorageTarget_XtreemStore_BulkOperation_EFFICIENT_RETRIEVE, *target.Operation)
}

// TestAuthSettingsDecode checks that the [auth] settings decode to their zero values when absent,
// and to the given values from the configuration file, the environment and the command line. The
// flags match those registered in main. connauth treats the zero values as unset.
func TestAuthSettingsDecode(t *testing.T) {
	const baseCfg = `
[job]
path-db = "/var/lib/beegfs/remote/path.badger"
min-job-entries-per-rst = 2
max-job-entries-per-rst = 4
`
	loadCfg := func(t *testing.T, body string, args ...string) *AppConfig {
		t.Helper()
		cfgFile := filepath.Join(t.TempDir(), "beegfs-remote.toml")
		require.NoError(t, os.WriteFile(cfgFile, []byte(body), 0644))
		flags := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
		flags.String(configmgr.FlagConfigFile, cfgFile, "")
		flags.String("auth.auth-file", "", "")
		flags.Bool("auth.auth-disable", false, "")
		require.NoError(t, flags.Parse(args))
		cfgMgr, err := configmgr.New(flags, "BEEREMOTE_", &AppConfig{}, SetRSTTypeHook())
		require.NoError(t, err)
		cfg, ok := cfgMgr.Get().(*AppConfig)
		require.True(t, ok)
		return cfg
	}

	t.Run("absent keys decode to zero values", func(t *testing.T) {
		cfg := loadCfg(t, baseCfg)
		assert.Empty(t, cfg.Auth.AuthFile)
		assert.False(t, cfg.Auth.AuthDisable)
	})

	t.Run("keys in the config file decode to set values", func(t *testing.T) {
		cfg := loadCfg(t, baseCfg+"[auth]\nauth-file = \"/run/secrets/conn.auth\"\n")
		assert.Equal(t, "/run/secrets/conn.auth", cfg.Auth.AuthFile)
		assert.False(t, cfg.Auth.AuthDisable)
	})

	t.Run("environment variables decode to set values", func(t *testing.T) {
		t.Setenv("BEEREMOTE_AUTH__AUTH_DISABLE", "true")
		cfg := loadCfg(t, baseCfg)
		assert.True(t, cfg.Auth.AuthDisable)
		assert.Empty(t, cfg.Auth.AuthFile)
	})

	t.Run("flags decode to set values and override the config file", func(t *testing.T) {
		cfg := loadCfg(t, baseCfg+"[auth]\nauth-file = \"/run/secrets/conn.auth\"\n", "--auth.auth-file=/run/secrets/flag.auth")
		assert.Equal(t, "/run/secrets/flag.auth", cfg.Auth.AuthFile)
		cfg = loadCfg(t, baseCfg, "--auth.auth-disable")
		assert.True(t, cfg.Auth.AuthDisable)
	})
}

// TestDeprecatedMgmtdAuthStillParses checks that a configuration file written for an earlier version
// still loads. Earlier versions read management.auth-file and management.auth-disable. Both are now
// ignored, but a file that sets them must not stop Remote from starting. The flags match those
// registered in main. Remote warns when either setting is not its zero value, so absent keys must
// decode to zero values.
func TestDeprecatedMgmtdAuthStillParses(t *testing.T) {
	const jobCfg = `
[job]
path-db = "/var/lib/beegfs/remote/path.badger"
min-job-entries-per-rst = 2
max-job-entries-per-rst = 4
`
	loadCfg := func(t *testing.T, body string) *AppConfig {
		t.Helper()
		cfgFile := filepath.Join(t.TempDir(), "beegfs-remote.toml")
		require.NoError(t, os.WriteFile(cfgFile, []byte(body), 0644))
		flags := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
		flags.String(configmgr.FlagConfigFile, cfgFile, "")
		flags.String("management.auth-file", "", "")
		flags.Bool("management.auth-disable", false, "")
		require.NoError(t, flags.Parse(nil))
		cfgMgr, err := configmgr.New(flags, "BEEREMOTE_", &AppConfig{}, SetRSTTypeHook())
		require.NoError(t, err)
		cfg, ok := cfgMgr.Get().(*AppConfig)
		require.True(t, ok)
		return cfg
	}

	t.Run("set keys decode and do not fill in [auth]", func(t *testing.T) {
		cfg := loadCfg(t, "[management]\nauth-file = \"/etc/beegfs/old.auth\"\nauth-disable = true\n"+jobCfg)
		authFile, authDisable := cfg.Management.AuthFile, cfg.Management.AuthDisable
		assert.Equal(t, "/etc/beegfs/old.auth", authFile)
		assert.True(t, authDisable)
		assert.Empty(t, cfg.Auth.AuthFile, "the deprecated settings must not fill in [auth]")
		assert.False(t, cfg.Auth.AuthDisable, "the deprecated settings must not fill in [auth]")
	})

	t.Run("absent keys decode to zero values", func(t *testing.T) {
		cfg := loadCfg(t, jobCfg)
		authFile, authDisable := cfg.Management.AuthFile, cfg.Management.AuthDisable
		assert.Empty(t, authFile)
		assert.False(t, authDisable)
	})
}
