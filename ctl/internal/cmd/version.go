package cmd

import (
	"fmt"
	"syscall"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
	"golang.org/x/sys/unix"
)

var (
	BinaryName = "beegfs"
	Version    = "local-build"
	Commit     = "unknown"
	BuildTime  = "unknown"
)

var versionCmd = &cobra.Command{
	Use:   "version",
	Short: "Print the command line tool version",
	Annotations: map[string]string{
		"authorization.AllowAllUsers": "",
		"health.SkipAlerts":           "",
	},
	Args: cobra.NoArgs,
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Printf("Version: %s | Commit %s | Built: %s\n", Version, Commit, BuildTime)
		fmt.Printf("\nHint: The version displayed here is that of the command line tool, which may differ from BeeGFS itself.\n")

		if viper.GetBool(config.DebugKey) {
			fmt.Println("\nDebug Info:")
			euid := syscall.Geteuid()
			uid := syscall.Getuid()
			// main lowers the setgid group with setgid.Drop before this runs, so egid equals gid. The
			// saved gid still shows the setgid group, if the binary has one.
			gid, egid, sgid := unix.Getresgid()
			fmt.Printf("* The binary is running with the following permissions: euid %d | uid %d | egid %d | gid %d | saved set-gid %d\n", euid, uid, egid, gid, sgid)
		}
	},
}
