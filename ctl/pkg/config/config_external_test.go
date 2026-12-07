package config

import (
	"os"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// initViperForTest runs InitViperFromExternal with cfg and resets CTL's process-wide state after
// the test.
func initViperForTest(t *testing.T, cfg GlobalConfig) {
	t.Helper()
	// Clear the BEEGFS_ variables viper binds, so only cfg decides. t.Setenv restores them.
	for _, key := range []string{"BEEGFS_MOUNT", "BEEGFS_ALLOW_UNVERIFIED_MOUNT", "BEEGFS_BINARY_NAME"} {
		t.Setenv(key, "")
		require.NoError(t, os.Unsetenv(key))
	}
	t.Cleanup(func() {
		viper.Reset()
		alreadyInitViperFromExt = false
		globalCfg = GlobalConfig{}
		globalMount = nil
	})
	require.NoError(t, InitViperFromExternal(cfg))
}

// TestInitViperFromExternalMount checks that GlobalConfig.Mount selects the filesystem like --mount.
// It once reached viper only as a default, which viper.IsSet() ignores.
func TestInitViperFromExternalMount(t *testing.T) {
	t.Run("mount set", func(t *testing.T) {
		initViperForTest(t, GlobalConfig{Mount: "/mnt/beegfs", MgmtdAddress: "auto", AllowUnverifiedMount: true})
		assert.True(t, viper.IsSet(BeeGFSMountPointKey))
		mount, selectedBy, err := selectedMount()
		require.NoError(t, err)
		assert.Equal(t, "/mnt/beegfs", mount)
		assert.Contains(t, selectedBy, "/mnt/beegfs")
		assert.True(t, viper.GetBool(AllowUnverifiedMountKey))
	})

	t.Run("mount empty", func(t *testing.T) {
		initViperForTest(t, GlobalConfig{MgmtdAddress: "auto"})
		assert.False(t, viper.IsSet(BeeGFSMountPointKey))
		mount, _, err := selectedMount()
		require.NoError(t, err)
		assert.Equal(t, "", mount, "an empty Mount selects nothing")
		assert.False(t, viper.GetBool(AllowUnverifiedMountKey))
	})
}
