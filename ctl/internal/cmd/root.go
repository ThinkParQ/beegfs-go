package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"

	"github.com/mitchellh/go-wordwrap"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/benchmark"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/buddygroup"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/copy"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/debug"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/entry"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/health"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/index"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/license"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/node"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/pool"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/quota"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/rst"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/stats"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmd/target"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmdfmt"
	cmdConfig "github.com/thinkparq/beegfs-go/ctl/internal/config"
	"github.com/thinkparq/beegfs-go/ctl/internal/util"
	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
	"go.uber.org/zap"
	"golang.org/x/term"
)

const (
	helpMinTermWidth = 80
	helpMaxTermWidth = 150
)

var (
	helpBulletRegex = regexp.MustCompile(`^\s*([-*•]\s+|\d+\.\s+)`)
	paragraphRegex  = regexp.MustCompile("\n\n+")
)

// rootLongHelp builds the long help text for the root command. It runs each time the root help is
// printed, not when the command is built. Viper only sees --disable-emojis after cobra parses the
// flags, so reading the setting any earlier would always return the default.
func rootLongHelp() string {
	// This is the first line of the root help message. The line of "=" below it is sized to match,
	// since the version width may vary.
	header := fmt.Sprintf("BeeGFS Command Line Tool: %s", Version)
	heart, bee := "💛", "🐝"
	if viper.GetBool(config.DisableEmojisKey) {
		heart, bee = "<3", ""
	}
	return fmt.Sprintf(`%s\
%s
This tool allows you to inspect, configure, and monitor BeeGFS.

* View help for specific commands with "<command> --help".
* For full product documentation, visit: https://doc.beegfs.io/.
* Questions?
  - If you have an active support contract, please visit: https://www.beegfs.io/c/enterprise/
  - For community support, check out: https://github.com/ThinkParQ/beegfs/blob/master/SUPPORT.md

BeeGFS is crafted with %s by contributors worldwide.
Thank you for using BeeGFS and supporting its ongoing development! %s
		`, header, strings.Repeat("=", len(header)), heart, bee)
}

// Main entry point of the tool
func Execute() int {
	// The root command. Long is set by the help func below.
	cmd := &cobra.Command{
		Use:           BinaryName,
		Short:         "The BeeGFS command line control tool",
		SilenceUsage:  true,
		SilenceErrors: true,
		// These are inherited by ALL commands even if they also define there own PersistentPreRunE
		// or PersistentPostRunE. See attachPersistentPreRunE() for more details.
		PersistentPreRunE: func(c *cobra.Command, args []string) error {
			return globalPersistentPreRunE(c)
		},
		// Note PersistentPostRunE functions are not executed if a command returns an error.
		PersistentPostRunE: func(c *cobra.Command, args []string) error {
			return globalPersistentPostRunE(c)
		},
	}

	// Normalize flags to lowercase - makes the program accept case insensitive flags
	cmd.SetGlobalNormalizationFunc(func(f *pflag.FlagSet, name string) pflag.NormalizedName {
		lowercaseFlagName := strings.ToLower(name)
		return pflag.NormalizedName(lowercaseFlagName)
	})

	// Initialize global config that can be later accessed through Viper.
	cmdConfig.InitGlobalFlags(cmd)
	defer cmdConfig.Cleanup()
	// WARNING: Configuration in Viper is not set at this point based on user provided flags. This
	// does not happen until after a command is executed and all configuration is merged together.
	// To add functionality that should run before all commands that depends on global configuration
	// this must be added elsewhere, typically globalPersistentPreRunE().

	// Add subcommands
	cmd.AddCommand(versionCmd)
	cmd.AddCommand(license.NewCmd())
	cmd.AddCommand(node.NewCmd())
	cmd.AddCommand(target.NewCmd())
	cmd.AddCommand(pool.NewCmd())
	cmd.AddCommand(buddygroup.NewCmd())
	cmd.AddCommand(stats.NewCmd())
	cmd.AddCommand(rst.NewRSTCmd())
	cmd.AddCommand(entry.NewEntryCmd())
	cmd.AddCommand(quota.NewCmd())
	cmd.AddCommand(health.NewHealthCmd())
	cmd.AddCommand(benchmark.NewBenchmarkCmd())
	cmd.AddCommand(index.NewCmd())
	cmd.AddCommand(copy.NewCopyCmd())
	cmd.AddCommand(debug.NewCmd())

	// This must run AFTER all commands are added.
	wrapAllCommands(cmd)

	// Override the help template to allow the output to be customized including skipping printing
	// persistent (global) flags so they are only printed for the root "beegfs" command and wrapping
	// long help text and arguments automatically.
	cobra.AddTemplateFunc("wrapFlagUsages", wrapFlagUsages)
	cobra.AddTemplateFunc("wrapHelpText", wrapHelpText)
	cmd.SetHelpTemplate(helpTemplate)
	// Subcommands inherit this help func, ensure only the root command gets the rootLongHelp().
	defaultHelpFunc := cmd.HelpFunc()
	cmd.SetHelpFunc(func(c *cobra.Command, args []string) {
		if c == cmd {
			c.Long = rootLongHelp()
		}
		defaultHelpFunc(c, args)
	})

	// By default there is no explicit signal handler and the Go runtime will immediately terminate
	// on a interrupt signal (Ctrl+C). To allow for more graceful handling/cleanup including the
	// opportunity for additional logging and errors to be returned, setup the context passed to all
	// commands to be cancelled by an interrupt and automatically cancel when the program exits.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	// Parse the given parameters and execute the selected command
	err := cmd.ExecuteContext(ctx)
	if err != nil {
		// SilenceErrors is set on the root command so we can add custom context to errors.
		if errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "Error: command execution was interrupted: %s\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "Error: %s\n", err)
		}
		// If the command returned a util.CtlError with an included exit code, use this to exit the
		// program
		ctlError, ok := err.(util.CtlError)
		if ok {
			return ctlError.GetExitCode()
		}

		return 1
	}

	return 0
}

// wrapAllCommands applies any customizations that should be made to all commands. Notably
// customizing error handling around positional arguments and executing any extra functionality that
// should run before all commands.
func wrapAllCommands(cmd *cobra.Command) {
	if cmd.Args != nil {
		origArgs := cmd.Args
		cmd.Args = attachCustomArgsErr(origArgs)
	}
	attachPersistentPreRunE(cmd)
	attachPersistentPostRunE(cmd)
	for _, subCmd := range cmd.Commands() {
		wrapAllCommands(subCmd) // Recursively wrap subcommands
	}
}

// attachCustomArgsErr prints the usage text along with the error when the positional arguments are
// specified incorrectly. For example if required positional arguments are omitted Cobra prints a
// generic error "requires at least N arg(s), only received N" which does not make it obvious what
// went wrong and how to fix the issue.
func attachCustomArgsErr(argsFn cobra.PositionalArgs) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if err := argsFn(cmd, args); err != nil {
			return fmt.Errorf("%w\nUsage: %s --help", err, cmd.Use)
		}
		return nil
	}
}

// attachPersistentPreRunE ensures checkCommand() is executed before running all commands. It is not
// sufficient to simply set checkCommand as the PersistentPreRunE of the root command, because it
// would be overridden if a command defined its own PersistentPreRunE. This approach ensures the
// globalPersistentPreRunE always runs before the PersistentPreRunE defined by any sub-command.
//
// Note technically we don't need to do this and could set `cobra.EnableTraverseRunHooks = true`
// instead. However these functions were created before realizing that was an option, and they have
// the added bonus of allowing other commands to define hooks that aren't inherited by sub-commands.
func attachPersistentPreRunE(cmd *cobra.Command) {
	// Do not wrap the root command. It already calls globalPersistentPreRunE and wrapping it would
	// invoke the global handler twice when executing the root command or any command that inherits
	// its PersistentPreRunE.
	if cmd.Parent() == nil {
		return
	}
	if cmd.PersistentPreRunE != nil {
		origFunc := cmd.PersistentPreRunE
		newFunc := func(c *cobra.Command, args []string) error {
			if err := globalPersistentPreRunE(c); err != nil {
				return err
			}
			return origFunc(c, args)
		}
		cmd.PersistentPreRunE = newFunc
	}
	// Commands with a nil PersistentPreRunE will inherit their parent's commands PersistentPreRunE
	// (if any) via Cobra's lazy inheritance. We do not assign a new function to these commands to
	// preserve that behavior, otherwise sub-commands of a command with a PersistentPreRunE defined
	// would only use the globalPersistentPreRunE, not their parents wrapped PersistentPreRunE func.
}

// attachPersistentPostRunE does the same as attachPersistentPreRunE for PersistentPostRunE.
func attachPersistentPostRunE(cmd *cobra.Command) {
	if cmd.Parent() == nil {
		return
	}
	if cmd.PersistentPostRunE != nil {
		origFunc := cmd.PersistentPostRunE
		newFunc := func(c *cobra.Command, args []string) error {
			if err := globalPersistentPostRunE(c); err != nil {
				return err
			}
			return origFunc(c, args)
		}
		cmd.PersistentPostRunE = newFunc
	}
}

// pprofStarted ensures pprof only starts once as globalPersistentPreRunE is executed for all
// defined commands (not just the one that is executed).
var pprofStarted bool

// globalPersistentPreRunE() implements any functionality that should run before all commands after
// all configuration is known and the only thing remaining is to execute the command.
func globalPersistentPreRunE(cmd *cobra.Command) error {
	if err := isCommandAuthorized(cmd); err != nil {
		return err
	}
	// Enable performance profiling via pprof if requested. Only root may. isCommandAuthorized()
	// rejects the flag for other users, but it lets generated commands such as help run before that
	// check, so check root here as well.
	if viper.GetString(config.PprofAddress) != "" && !pprofStarted && syscall.Geteuid() == 0 {
		pprofStarted = true
		log, _ := config.GetLogger()
		log.Debug("starting pprof")
		go func() {
			err := http.ListenAndServe(viper.GetString(config.PprofAddress), nil)
			if err != nil {
				panic("unable to setup pprof HTTP server: " + err.Error())
			}
		}()
	}
	// Global configuration checks:
	if viper.GetInt(config.NumWorkersKey) < 1 {
		return fmt.Errorf("the number of workers must be at least 1")
	}
	return nil
}

func globalPersistentPostRunE(cmd *cobra.Command) error {
	// Generated commands never run the health checks. They shouldn't ever require license checks
	// (otherwise we would require TLS configuration to generate packages). The hidden completion
	// command must also print nothing but completions, because the shell reads its output.
	if isGeneratedCommand(cmd) {
		return nil
	}

	// Printing health alerts on some commands results in redundant output. There are also some
	// commands we want to skip remote communication as it would be unexpected (i.e., version).
	if _, ok := cmd.Annotations["health.SkipAlerts"]; !ok {
		log, _ := config.GetLogger()
		log.Debug("executing quick health checks")
		if required, dismissible, err := health.QuickChecks(cmd.Context()); err != nil {
			log.Debug("unable to execute quick health checks (ignoring)", zap.Error(err))
		} else {
			// These return empty strings so nothing is printed if there are no alerts of that type.
			cmdfmt.Printf("%s", required)
			cmdfmt.Printf("%s", dismissible)
		}
	}

	return nil
}

// isGeneratedCommand reports whether cobra generated cmd, so it cannot carry our annotations. These
// commands are:
//   - the top-level help command.
//   - the children of the top-level completion command, which print the completion scripts.
//   - the hidden top-level __complete command. Those scripts call it on every Tab press. Its alias
//     __completeNoDesc has the same name.
//
// A command we add later with one of these names, deeper in the tree, does not count.
func isGeneratedCommand(cmd *cobra.Command) bool {
	parent := cmd.Parent()
	if parent == nil {
		return false
	}
	switch {
	case cmd.Name() == "help" && parent.Name() == BinaryName:
		return true
	case cmd.Name() == cobra.ShellCompRequestCmd && parent.Name() == BinaryName:
		return true
	case parent.Name() == "completion" && parent.Parent() != nil && parent.Parent().Name() == BinaryName:
		return true
	}
	return false
}

// rootOnlyFlagError is meant to only be called from isCommandAuthorized() for users other than root
// and is a freestanding function for tests. It returns an error when the user set the root-only
// global flag key, and nil when the user did not. instead says what the user can do instead, or is
// "" when nothing applies.
//
// viper takes a global flag from the command line or from its BEEGFS_* environment variable.
// viper.IsSet() is true for either source. It is false for the flag's default and for an empty
// variable. The error names the source the value came from, because the user may not know a
// variable is set:
//   - A typed flag is named as the flag.
//   - A variable is named as the variable. A shell profile such as /etc/profile may set it for
//     every user on the machine, often so that root's runs through sudo get it. The error says to
//     unset it, or to run the command with sudo.
//
// Nothing else sets these keys before a command runs. A value from neither source returns an error
// that says so, instead of a guess at the source.
func rootOnlyFlagError(cmd *cobra.Command, key string, instead string) error {
	if !viper.IsSet(key) {
		return nil
	}
	if instead != "" {
		instead = " (" + instead + ")"
	}
	envVar := cmdConfig.EnvVarName(key)
	switch {
	case cmd.Flags().Changed(key):
		return fmt.Errorf("only root is allowed to set --%s%s", key, instead)
	case os.Getenv(envVar) != "":
		return fmt.Errorf("only root is allowed to set %s, which is set in the environment: unset it, or run the command as root%s", envVar, instead)
	}
	return fmt.Errorf("only root is allowed to set --%s, but it was set neither on the command line nor in %s (this is likely a bug)", key, envVar)
}

// isCommandAuthorized enforces "opt-out" user authorization requiring commands to explicitly
// declare using an annotation they can be run by users that do not have root privileges.
func isCommandAuthorized(cmd *cobra.Command) error {
	// Generated commands are runnable by all users. They return before the checks of root-only
	// flags below on purpose. A user whose environment sets a root-only variable can still read the
	// help and complete commands.
	if isGeneratedCommand(cmd) {
		return nil
	}

	euid := syscall.Geteuid()
	if euid != 0 {
		// The global flags only root may set. instead is what a non-root user can do instead, or ""
		// when nothing applies.
		for _, f := range []struct{ key, instead string }{
			// Only allow non-root users to interact with filesystems mounted by their
			// administrator.
			{config.ManagementAddrKey, "non-root users use the management node of a mounted filesystem, select one with --" + config.BeeGFSMountPointKey + " if several are mounted"},
			{config.AllowUnverifiedMountKey, ""},
			// Disallow setting any flags that might cause a non-root user to break their
			// environment.
			{config.UseProxyKey, ""},
			// Non-root users cannot use Remote commands.
			{config.BeeRemoteAddrKey, ""},
			// Non-root users using pprof should be harmless, but a future change might allow it to
			// leak unintended information about internal state.
			{config.PprofAddress, ""},
		} {
			if err := rootOnlyFlagError(cmd, f.key, f.instead); err != nil {
				return err
			}
		}
	}

	if _, ok := cmd.Annotations["authorization.AllowAllUsers"]; ok {
		if mount := viper.GetString(config.BeeGFSMountPointKey); mount == config.BeeGFSMountPointNone && euid != 0 {
			// By forcing non-root users to interact with BeeGFS through a mount point Linux will
			// handle verifying users have permissions for the entries they want to interact with.
			// Otherwise users could guess file names and use CTL to see if those files exist.
			return fmt.Errorf("only root can interact with an unmounted filesystem")
		}
		return nil
	}
	if euid != 0 {
		return fmt.Errorf("only root can use this command")
	}
	return nil
}

// Cobra does not directly support automatically wrapping flags with long descriptions but instead
// recommends this approach: https://github.com/spf13/cobra/issues/1805#issuecomment-1246192724
// https://github.com/vmware-tanzu/community-edition/blob/138acbf49d492815d7f72055db0186c43888ae15/cli/cmd/plugin/unmanaged-cluster/cmd/utils.go#L74-L113
// We follow a similar approach defining our own custom template functions so we can control the
// width of flags and other text in the help output of each command.
var helpTemplate = fmt.Sprintf(`{{with (or .Long .Short)}}{{wrapHelpText . | trimTrailingWhitespaces}}{{end}}

Usage:{{if .Runnable}}
  {{.UseLine}}{{end}}{{if .HasAvailableSubCommands}}
  {{.CommandPath}} [command]{{end}}{{if gt (len .Aliases) 0}}

Aliases:
  {{.NameAndAliases}}{{end}}{{if .HasExample}}

Examples:
{{.Example}}{{end}}{{if .HasAvailableSubCommands}}{{$cmds := .Commands}}{{if eq (len .Groups) 0}}

Available Commands:{{range $cmds}}{{if (or .IsAvailableCommand (eq .Name "help"))}}
  {{rpad .Name .NamePadding }} {{.Short}}{{end}}{{end}}{{else}}{{range $group := .Groups}}

{{.Title}}{{range $cmds}}{{if (and (eq .GroupID $group.ID) (or .IsAvailableCommand (eq .Name "help")))}}
  {{rpad .Name .NamePadding }} {{.Short}}{{end}}{{end}}{{end}}{{if not .AllChildCommandsHaveGroup}}

Additional Commands:{{range $cmds}}{{if (and (eq .GroupID "") (or .IsAvailableCommand (eq .Name "help")))}}
  {{rpad .Name .NamePadding }} {{.Short}}{{end}}{{end}}{{end}}{{end}}{{end}}{{if .HasAvailableLocalFlags}}

{{if (eq .Name "beegfs")}}
Global Flags:
{{ else }}
Flags:
{{end}}{{wrapFlagUsages .LocalFlags | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableInheritedFlags}}{{end}}
{{if (eq .Name "beegfs")}}
%s

Exit Codes:

  %d - %s
  %d - %s
  %d - %s
  %d - %s
{{ else }}
See "beegfs --help" for a list of global flags that also apply to this command.
{{end}}
`, envVarHelp(), util.Success, util.Success, util.GeneralError, util.GeneralError, util.PartialSuccess, util.PartialSuccess, util.NodesUnreachable, util.NodesUnreachable)

// envVarHelp is the part of the root help that explains environment variables. Each example selects
// the filesystem to manage. Root sets --mgmtd-addr. Other users may not set that flag, and the help
// hides it from them, so they set --mount, the one way they can select a filesystem. A pinned
// --mount also reads a path outside the mount as relative to the BeeGFS root, instead of rejecting
// it, so their example says so. Root's example also reaches sudoers, who read it through sudo. A
// sudoer who follows it gets an error from every command they run without sudo, because
// isCommandAuthorized() rejects the variable, so root's example says so. It runs once, when the
// package is initialized, before main() lowers the setgid group. The group does not affect the
// effective uid it checks.
func envVarHelp() string {
	intro := `Global flags apply to all commands and can all be set persistently using environment variables.
To specify configuration using environment variables specify BEEGFS_KEY=VALUE where KEY is the
flag name you want to specify in all capitals replacing hyphens (-) with an underscore (_).`
	if syscall.Geteuid() == 0 {
		return intro + `
For example to set the --mgmtd-addr persistently for this shell session run:

  export BEEGFS_MGMTD_ADDR=hostname:port

To persist configuration across sessions/reboots set it in your .bashrc file or similar.
For security reasons only root can set some configuration such as BEEGFS_MGMTD_ADDR.
If you use sudo to elevate privileges, be aware additional configuration is required for
user environment variables to transfer to the sudo environment.`
	}
	return intro + `
For example if more than one BeeGFS is mounted, to select one for this shell session run:

  export BEEGFS_MOUNT=/mnt/beegfs

Note: With BEEGFS_MOUNT set a path outside that mount is then read as relative to the BeeGFS root directory.

To persist configuration across sessions/reboots set it in your .bashrc file or similar.
Flags that only root may set are not listed here.`
}

// getTermWidthForHelp attempts to determine the width of the terminal, falling back to
// helpMinTermWidth if there is an error (i.e., stdout is not a terminal). It also enforces a
// helpMaxTermWidth and helpMinTermWidth to ensure readability.
func getTermWidthForHelp() int {
	termWidth, _, err := term.GetSize(int(os.Stdout.Fd()))
	if err != nil {
		return helpMinTermWidth
	}
	if termWidth > helpMaxTermWidth {
		return helpMaxTermWidth
	} else if termWidth < helpMinTermWidth {
		return helpMinTermWidth
	}
	return termWidth
}

// getParagraphsForHelp() allows help text to be defined using markdown like formatting where line
// breaks can be inserted anywhere to help code readability that are ignored when rendering. It
// preserve line breaks when typically desired, for example when items are specified as a list, or
// for indented example that should be rendered exactly as specified. See below for details.
func getParagraphsForHelp(input string) []string {
	paragraphs := paragraphRegex.Split(input, -1)
	for i, paragraph := range paragraphs {

		lines := strings.Split(paragraph, "\n")
		for i := range lines {
			// We don't want to trim leading spaces as they are needed to preserve indentation.
			// However trailing spaces should not need to be preserved and make the result ugly.
			lines[i] = strings.TrimRight(lines[i], " ")
		}

		if helpBulletRegex.MatchString(strings.TrimSpace(lines[0])) {
			// Handle bullet blocks:
			paragraphs[i] = mergeBulletsForHelp(lines)
		} else if strings.HasSuffix(lines[0], ":") {
			// Handle header blocks.
			var adjustedLines []string
			// Keep the header:
			adjustedLines = append(adjustedLines, lines[0])
			if len(lines) > 1 {
				if helpBulletRegex.MatchString(strings.TrimSpace(lines[1])) {
					// If its a bullet block merge each bullet maintaining newlines between bullets.
					// Handle if this is a bullet block:
					bulletParagraph := mergeBulletsForHelp(lines[1:])
					adjustedLines = append(adjustedLines, bulletParagraph)
				} else {
					// Handle if its a normal paragraph block, placing it right after the header:
					adjustedLines = append(adjustedLines, strings.Join(lines[1:], " "))
				}
			}
			paragraphs[i] = strings.Join(adjustedLines, "\n")
		} else if strings.HasPrefix(lines[0], " ") {
			// Handle code/example blocks indicated by indentation:
			paragraphs[i] = strings.Join(lines, "\n")
		} else if before, ok := strings.CutSuffix(lines[0], "\\"); ok {
			// Handle preserving line breaks when lines end in a backslash:
			lines[0] = before
			paragraphs[i] = strings.Join(lines, "\n")
		} else {
			// Otherwise collapse the block into a single line with spaces:
			paragraphs[i] = strings.Join(lines, " ")
		}
	}
	return paragraphs
}

// mergeBulletsForHelp allows bullets to be specified using line breaks for readability that are
// merged while maintaining new line between each bullet.
func mergeBulletsForHelp(lines []string) string {
	var bulletLines []string
	var currentBullet string

	for _, line := range lines {
		if helpBulletRegex.MatchString(strings.TrimSpace(line)) {
			// If we were collecting a previous bullet, add it to the list
			if currentBullet != "" {
				bulletLines = append(bulletLines, currentBullet)
			}
			// Start a new bullet, keeping its original indentation
			currentBullet = line
		} else {
			// If this line is NOT a new bullet, append it to the current bullet
			currentBullet += " " + strings.TrimSpace(line)
		}
	}
	// Add the last bullet to the list (if one exists)
	if currentBullet != "" {
		bulletLines = append(bulletLines, currentBullet)
	}
	// Join bullets together maintaining newlines between bullets.
	return strings.Join(bulletLines, "\n")
}

// wrapFlagUsages allows flag usage to be defined using markdown like formatting where line breaks
// and tabs can be inserted anywhere to help code readability that are then ignored when rendering.
// Ignoring tabs is helpful so help text can be defined without having to unindent the second line
// to the left column to avoid insertion of a tab:
//
//	cmd.Flags().BoolVar(&someFlag, "some-flag", false, `Some very long help text
//	that should wrap on another line for readability.`)
//
// The resulting text will gracefully wrap at the terminal width, or at the defined min/max widths.
func wrapFlagUsages(cmd *pflag.FlagSet) string {
	cmd.VisitAll(func(flag *pflag.Flag) {
		usage := strings.Join(getParagraphsForHelp(flag.Usage), "\n\n")
		usage = strings.Replace(usage, "\t", "", -1)
		flag.Usage = usage
	})
	return cmd.FlagUsagesWrapped(getTermWidthForHelp() - 1)
}

// wrapFlagUsages allows flag usage to be defined using markdown like formatting where line breaks
// and tabs can be inserted anywhere to help code readability that are ignored when rendering.
//
// The resulting text will gracefully wrap at the terminal width, or at the defined min/max widths.
func wrapHelpText(input string) string {
	paragraphs := getParagraphsForHelp(input)
	width := getTermWidthForHelp()
	lines := strings.Split(strings.Join(paragraphs, "\n\n"), "\n")
	var wrappedLines []string
	for _, line := range lines {
		// Get leading spaces for indentation
		trimmed := strings.TrimLeft(line, " ")
		// Calculate indentation length.
		indent := len(line) - len(trimmed)
		// Wrap the line at the prescribed width, accounting for indentation. Subtract 1 from the
		// available width to prevent edge-case wrapping issues where text might exceed the terminal
		// width by one character. This helps avoid quirks in terminal rendering and ensures more
		// consistent wrapping behavior. This is a fancy way of saying ¯\_(ツ)_/¯ but FWIW I also
		// see this done in other implementations that auto-wrap text based on the terminal width.
		wrapped := wordwrap.WrapString(trimmed, uint(width-indent-1))

		// Re-add indentation to wrapped lines
		for i, wrappedLine := range strings.Split(wrapped, "\n") {
			// If the line is a bullet then account for the bullet when indenting wrapped lines.
			if i > 0 && helpBulletRegex.MatchString(line) {
				// This approach allows for variable width bullets but will indent like this:
				//
				// 1. long
				//    line
				// 12. long
				//     line
				//
				// It seems unlikely we'll have lists this large anyway, but if needed we could
				// align these lists differently but this was the most straightforward approach.
				wrappedLines = append(wrappedLines, strings.Repeat(" ", len(helpBulletRegex.FindString(line)))+wrappedLine)
			} else {
				wrappedLines = append(wrappedLines, strings.Repeat(" ", indent)+wrappedLine)
			}
		}
	}
	return strings.Join(wrappedLines, "\n")
}
