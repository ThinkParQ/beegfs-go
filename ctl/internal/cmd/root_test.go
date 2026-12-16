package cmd

import (
	"os"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cmdConfig "github.com/thinkparq/beegfs-go/ctl/internal/config"
	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
)

func TestIsGeneratedCommand(t *testing.T) {
	root := &cobra.Command{Use: BinaryName}
	help := &cobra.Command{Use: "help"}
	// cobra adds this hidden command itself when it executes. It is built here the same way.
	complete := &cobra.Command{Use: cobra.ShellCompRequestCmd + " [command-line]", Aliases: []string{cobra.ShellCompNoDescRequestCmd}}
	completion := &cobra.Command{Use: "completion"}
	bash := &cobra.Command{Use: "bash"}
	entry := &cobra.Command{Use: "entry"}
	entryHelp := &cobra.Command{Use: "help"}
	entryInfo := &cobra.Command{Use: "info"}
	root.AddCommand(help, complete, completion, entry)
	completion.AddCommand(bash)
	entry.AddCommand(entryHelp, entryInfo)

	for _, c := range []*cobra.Command{help, complete, bash} {
		assert.True(t, isGeneratedCommand(c), c.CommandPath())
	}
	for _, c := range []*cobra.Command{root, completion, entry, entryHelp, entryInfo} {
		assert.False(t, isGeneratedCommand(c), c.CommandPath())
	}
}

// TestRootOnlyFlagError checks that the error names where a root-only value came from: the flag
// when it was typed, and the environment variable otherwise.
func TestRootOnlyFlagError(t *testing.T) {
	const envVar = "BEEGFS_MGMTD_ADDR"
	for _, test := range []struct {
		name  string
		args  []string
		unset bool
		env   string
		want  string // "" when no error is expected.
	}{
		{name: "not set", unset: true},
		{name: "empty variable", env: ""},
		{name: "typed flag", unset: true, args: []string{"--mgmtd-addr=host:8010"}, want: "only root is allowed to set --mgmtd-addr"},
		{name: "variable", env: "host:8010", want: "only root is allowed to set BEEGFS_MGMTD_ADDR, which is set in the environment"},
		{name: "typed flag and variable", args: []string{"--mgmtd-addr=host:8010"}, env: "other:8010", want: "only root is allowed to set --mgmtd-addr"},
	} {
		t.Run(test.name, func(t *testing.T) {
			// t.Setenv() restores the caller's environment afterwards, also for the unset case.
			t.Setenv(envVar, test.env)
			if test.unset {
				require.NoError(t, os.Unsetenv(envVar))
			}
			viper.Reset()
			t.Cleanup(viper.Reset)
			root := &cobra.Command{Use: BinaryName}
			cmdConfig.InitGlobalFlags(root)
			require.NoError(t, root.ParseFlags(test.args))

			err := rootOnlyFlagError(root, config.ManagementAddrKey, "")
			if test.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, test.want)
		})
	}
}
