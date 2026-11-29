package cli

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

func newValidateCmd() *cobra.Command {
	var offline bool

	cmd := &cobra.Command{
		Use:   "validate <config>",
		Short: "Parse the config and check the Postgres setup",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}

			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "config ok: %d sink(s), %d route(s), %d table(s)\n",
				len(cfg.Sinks), len(cfg.Routes), len(cfg.Source.Postgres.Tables))
			if offline {
				return nil
			}

			ctx := cmd.Context()
			client, err := postgres.Connect(ctx, postgresConfig(cfg))
			if err != nil {
				return err
			}
			defer client.Close(ctx)

			checks, err := client.Preflight(ctx)
			if err != nil {
				return err
			}
			printChecks(out, checks)
			if postgres.Failed(checks) {
				return errors.New("preflight failed")
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&offline, "offline", false, "skip the Postgres checks")
	return cmd
}
