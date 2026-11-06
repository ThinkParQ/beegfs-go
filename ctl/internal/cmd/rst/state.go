package rst

import (
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	cRst "github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmdfmt"
	"github.com/thinkparq/beegfs-go/ctl/pkg/ctl/rst"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
)

const (
	stateAvailable   = "available"
	stateUnavailable = "unavailable"
)

// unavailable returns why shown may not take work, or nil when it may.
//   - A target's effective configuration carries its state, including a state its backend passes
//     on, and a reason Remote computed because the target cannot be set up.
//   - A backend's state comes from cRst.BackendUnavailable, the rule Remote applies to it.
//
// common/rst/availability.go holds the rules for when a target is unavailable.
func (s shownTarget) unavailable() *flex.RSTUnavailable {
	if !s.isBackend {
		return s.effective.GetUnavailable()
	}
	reason, unavailable := cRst.BackendUnavailable(s.effective)
	if !unavailable {
		return nil
	}
	return &flex.RSTUnavailable{Message: reason, Since: s.effective.GetUnavailable().GetSince()}
}

// stateText returns "available" or "unavailable".
func (s shownTarget) stateText() string {
	if s.unavailable() != nil {
		return stateUnavailable
	}
	return stateAvailable
}

// stateMessage returns why shown is unavailable, or "-".
func (s shownTarget) stateMessage() string {
	return orDash(s.unavailable().GetMessage())
}

// stateView returns the state of shown for JSON output: nil when it is available, otherwise its
// message and, when known, since when, in RFC 3339.
func (s shownTarget) stateView() any {
	unavailable := s.unavailable()
	if unavailable == nil {
		return nil
	}
	view := map[string]any{"message": unavailable.GetMessage()}
	if unavailable.HasSince() {
		view["since"] = unavailable.GetSince().AsTime().Format(time.RFC3339)
	}
	return view
}

// stateDetail returns the state line of the detail view, such as "unavailable: maintenance (since
// 2026-11-24T10:00:00Z)".
func (s shownTarget) stateDetail() string {
	unavailable := s.unavailable()
	if unavailable == nil {
		return stateAvailable
	}
	text := stateUnavailable + ": " + unavailable.GetMessage()
	if unavailable.HasSince() {
		text += " (since " + unavailable.GetSince().AsTime().Format(time.RFC3339) + ")"
	}
	return text
}

// allowUnavailableHelp returns the help of the --allow-unavailable flag of create and modify. noun
// is "target" or "backend".
func allowUnavailableHelp(noun string) string {
	return fmt.Sprintf("Store the change even when Remote cannot verify it. The %[1]s is then unavailable, with the reason, until 'set-state <%[1]s> available' verifies it.", noun)
}

// verifyOutcome is the outcome of the verify Remote runs before it stores a change. The response
// to every create, modify and set-state carries one.
type verifyOutcome interface {
	// GetVerifyNote returns the note of a verify that passed, or "".
	GetVerifyNote() string
	// GetVerifyError returns the error of a verify that failed although the change was stored.
	GetVerifyError() string
}

// changeOutput is the output of a command that changes one target or backend: create, modify and
// set-state. Each command fills it from Remote's response, and print writes it in the output mode.
type changeOutput struct {
	shown shownTarget
	// json is the JSON output. print adds the outcome of Remote's verify to it as "verify".
	json map[string]any
	// verify is Remote's response, which carries the outcome of its verify.
	verify verifyOutcome
	// apply says how the change reached each sync node. It is nil for a new backend. No target
	// names a new backend yet, so Remote sends it to no node.
	apply *beeremote.ApplyResult
	// lines report the change in the table mode, such as "Modified remote target 3 (archive).". An
	// empty line is skipped.
	lines []string
	// state is the change set-state makes, and nil for every other command.
	state *rst.UnavailableChange
}

// print writes o in the output mode. It returns applyError, so a rejected change fails the command
// in every mode. The rules:
//   - Remote verifies every change but one that marks a target or backend unavailable, which never
//     contacts its store. Only a verified change prints the outcome of the verify.
//   - In the table mode, create and modify print the detail view after lines. set-state prints no
//     detail. It warns when shown was marked available but is still unavailable, because Remote
//     cannot set it up. The admin then has to fix it, not just mark it.
func (o changeOutput) print() error {
	verified := o.state == nil || !o.state.Unavailable
	if jsonOutput() {
		if verified {
			o.json["verify"] = changeVerifyView(o.verify)
		}
		if err := cmdfmt.PrintJSON(o.json); err != nil {
			return err
		}
		return applyError(o.apply)
	}
	if verified {
		printVerifyOutcome(o.verify, o.shown)
	}
	for _, line := range o.lines {
		if line != "" {
			fmt.Println(line)
		}
	}
	if o.state == nil {
		printTargetDetail(o.shown, false)
	} else if verified && o.shown.unavailable() != nil {
		fmt.Fprintf(os.Stderr, "Warning: %s is still unavailable: %s\n", o.shown.title(), o.shown.stateMessage())
	}
	if o.apply == nil {
		return nil
	}
	return printApplyResult(o.apply)
}

// changeVerifyView returns the outcome of Remote's verify for JSON output.
func changeVerifyView(verify verifyOutcome) map[string]any {
	if verify.GetVerifyError() != "" {
		return map[string]any{"remote": "failed", "message": verify.GetVerifyError()}
	}
	return map[string]any{"remote": "ok", "message": verify.GetVerifyNote()}
}

// printVerifyOutcome prints the outcome of Remote's verify of a change to shown, in the table mode.
// A failed verify of a change that was stored anyway is a warning on stderr. The warning names the
// set-state command that brings shown back.
func printVerifyOutcome(verify verifyOutcome, shown shownTarget) {
	switch {
	case verify.GetVerifyError() != "":
		fmt.Fprintf(os.Stderr, "Warning: remote %[1]s %[2]s was stored, but is unavailable, because Remote could not verify it: %[3]s (hint: fix it, then run 'beegfs remote %[1]s set-state %[2]s available')\n", shown.noun(), shown.ref(), verify.GetVerifyError())
	case verify.GetVerifyNote() != "":
		fmt.Printf("Verified from Remote: %s.\n", verify.GetVerifyNote())
	default:
		fmt.Println("Verified from Remote.")
	}
}

// stateChange parses the arguments of set-state into the change it makes. message is only allowed
// with unavailable, because an available target has nothing to explain.
func stateChange(cmd *cobra.Command, state string, message string) (*rst.UnavailableChange, error) {
	switch state {
	case stateAvailable:
		if cmd.Flags().Changed("message") {
			return nil, fmt.Errorf("--message only applies to unavailable")
		}
		return &rst.UnavailableChange{Unavailable: false}, nil
	case stateUnavailable:
		return &rst.UnavailableChange{Unavailable: true, Message: message}, nil
	}
	return nil, fmt.Errorf("unknown state %q (valid: %s, %s)", state, stateAvailable, stateUnavailable)
}

// setStateLong is the shared part of the help of both set-state commands. what is "target" or
// "backend".
func setStateLong(what string) string {
	return fmt.Sprintf(`Mark a %[1]s unavailable, for example while its store is under maintenance, or available again.

While a target is unavailable:
  - New jobs for it are refused with the message. An automatic upload after a file is closed is retried later.
  - Work that has not started fails.
  - Work that is transferring finishes the part it is on, then fails. The failed job keeps its finished parts and holds its file, so nothing else changes the file meanwhile. To start over, cancel the failed job once the target is available, then run it again. The cancel discards the finished parts.

Marking a %[1]s unavailable never contacts its store, so it works while the store is down. Marking it available first verifies it, as create and modify do. When that fails, nothing changes and the %[1]s stays unavailable.

A target is also unavailable when Remote cannot set it up, such as when it lacks a required setting. The reason then replaces the message, and stays until the target is fixed, whatever its state.`, what)
}

func newTargetSetStateCmd() *cobra.Command {
	var message string
	cmd := &cobra.Command{
		Use:   "set-state <id> <available|unavailable>",
		Short: "Mark a Remote Storage Target available or unavailable",
		Long: setStateLong("target") + `

A target without a state of its own takes its backend's state.`,
		Example: `  # Take target 3 out of service during maintenance of its store
  beegfs remote target set-state 3 unavailable --message "store maintenance until 18:00"

  # Return it to service once the store is back
  beegfs remote target set-state 3 available`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := parseTargetID(args[0])
			if err != nil {
				return err
			}
			change, err := stateChange(cmd, args[1], message)
			if err != nil {
				return err
			}
			return runTargetUpdate(cmd, id, rst.TargetChanges{Unavailable: change}, false, false, "Marked")
		},
	}
	cmd.Flags().StringVar(&message, "message", "", "Why the target is unavailable. Refused jobs and failed work report it.")
	return cmd
}

func newBackendSetStateCmd() *cobra.Command {
	var message string
	cmd := &cobra.Command{
		Use:   "set-state <name> <available|unavailable>",
		Short: "Mark a backend, and every target that names it, available or unavailable",
		Long: setStateLong("backend") + `

Every target that names the backend takes its state, unless the target has a state of its own. The message of such a target starts with "backend <name>: ".`,
		Example: `  # Take every target of the backend out of service
  beegfs remote backend set-state site unavailable --message "store maintenance until 18:00"

  # Return them to service
  beegfs remote backend set-state site available`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			change, err := stateChange(cmd, args[1], message)
			if err != nil {
				return err
			}
			return runBackendUpdate(cmd, args[0], rst.TargetChanges{Unavailable: change}, false, false, "Marked")
		},
	}
	cmd.Flags().StringVar(&message, "message", "", "Why the backend is unavailable. Refused jobs and failed work of its targets report it.")
	return cmd
}
