package auth

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/thinkparq/beegfs-crypto/go/beecrypt"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmdfmt"
	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
)

func newMgmtdCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "mgmtd",
		Short: "Manage the stored key pair IDs of management nodes",
		Args:  cobra.NoArgs,
	}

	cmd.AddCommand(newMgmtdForgetCmd())
	return cmd
}

func newMgmtdForgetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "forget <address>",
		Short: "Remove the stored key pair ID of a management node",
		Long: `Remove the stored key pair ID of a management node.

Runs locally without contacting the management. Without --mgmtd-id, the key pair ID of a
management node is confirmed once on a terminal and stored in ~/.config/beegfs/known_mgmtd. Use
this command after the key pair of the management was replaced. The next connection then asks
again. The address is given as <host>:<port>, as stored in the file.`,
		Args: cobra.ExactArgs(1),
		Annotations: map[string]string{
			"authorization.AllowAllUsers": "",
			"health.SkipAlerts":           "",
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			removed, err := config.ForgetMgmtdID(args[0])
			if err != nil {
				return err
			}
			if !removed {
				return fmt.Errorf("no key pair ID stored for %s", args[0])
			}

			cmdfmt.Printf("Removed the stored key pair ID of %s\n", args[0])
			return nil
		},
	}
}

func ConfirmMgmtdID(addr string, id beecrypt.KeyPairID) error {
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("the key pair ID of the management at %s is unknown and there is no terminal to confirm it, set --%s", addr, config.MgmtdIdKey)
	}
	defer tty.Close()

	fmt.Fprintf(tty, `The management at %s is not known yet. Its key pair ID is:

  %s

Compare it with the management's log at startup, or run "beegfs auth key print-id <key file>"
with the management's key file on its host.
Store it and continue (yes/no/[key pair ID])? `, addr, id)

	answer, err := bufio.NewReader(tty).ReadString('\n')
	if err != nil {
		return fmt.Errorf("reading the answer: %w", err)
	}
	answer = strings.TrimSpace(answer)

	if answer == "yes" {
		return nil
	} else if answer == "no" {
		return errors.New("ID declined. Aborted, nothing was stored.")
	} else if answer == id.String() {
		return nil
	} else {
		parsedId, err := beecrypt.ParseKeyPairID(answer)
		if err != nil {
			return errors.New("Expected yes, no or a key pair ID. Aborted, nothing was stored.")
		}
		if parsedId != id {
			return fmt.Errorf("Input ID (%s) doesn't match the expected ID (%s). Aborted, nothing was stored.", parsedId, id)
		}

		return nil
	}
}
