package config

import (
	"github.com/spf13/cobra"
	"github.com/thinkparq/beegfs-go/ctl/internal/cmdfmt"
	"github.com/thinkparq/beegfs-go/ctl/pkg/ctl/config"
)

func NewCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Read and change the runtime configuration stored by the management",
		Long: `Read and change the runtime configuration stored by the management.

These settings are kept in the management database and take effect immediately. Both commands
require an admin identity.

Keys:
  register-client-mode  How new client identities (client nodes, ctl, fsck) are accepted:
                        auto, token, approval, both or disabled. [default: both]
  register-server-mode  How new server identities (meta, storage, mon) are accepted:
                        auto, approval or disabled. [default: approval]`,
		Args: cobra.NoArgs,
	}

	cmd.AddCommand(
		newGetCmd(),
		newSetCmd(),
	)
	return cmd
}

func newGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get [<key>...]",
		Short: "Print the given config entries, or all of them",
		RunE: func(cmd *cobra.Command, args []string) error {
			entries, err := config.Get(cmd.Context(), args)
			if err != nil {
				return err
			}

			columns := []string{"key", "value"}
			tbl := cmdfmt.NewPrintomatic(columns, columns)
			defer tbl.PrintRemaining()
			for _, e := range entries {
				tbl.AddItem(e.Key, e.Value)
			}
			return nil
		},
	}
}

func newSetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "set <key>=<value>...",
		Short: "Change one or more config entries",
		Long: `Change one or more config entries.

All entries are checked first and then written together. If one key or value is invalid, nothing
is changed.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			entries, err := config.ParseAssignments(args)
			if err != nil {
				return err
			}

			entries, err = config.Set(cmd.Context(), entries)
			if err != nil {
				return err
			}

			for _, e := range entries {
				cmdfmt.Printf("Set %s to %s\n", e.Key, e.Value)
			}
			return nil
		},
	}
}
