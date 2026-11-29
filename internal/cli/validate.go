package cli

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/source"
)

func newValidateCmd() *cobra.Command {
	var offline bool

	cmd := &cobra.Command{
		Use:   "validate <config>",
		Short: "Parse the config and check the source database setup",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(args[0])
			if err != nil {
				return err
			}

			out := cmd.OutOrStdout()
			kind, _, _ := cfg.Source.Kind()
			fmt.Fprintf(out, "config ok: %s source, %d sink(s), %d route(s)\n", kind, len(cfg.Sinks), len(cfg.Routes))
			if offline {
				return nil
			}

			ctx := cmd.Context()
			src, err := newSource(ctx, cfg, nil)
			if err != nil {
				return err
			}
			defer closeSource(ctx, src)

			checks, err := src.Preflight(ctx)
			if err != nil {
				return err
			}
			printChecks(out, checks)
			if source.Failed(checks) {
				return errors.New("preflight failed")
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&offline, "offline", false, "skip the Postgres checks")
	return cmd
}
