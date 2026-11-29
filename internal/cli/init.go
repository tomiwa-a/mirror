package cli

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/source"
)

func newInitCmd() *cobra.Command {
	var dsn, configPath, kind string
	var force bool

	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the outbox table and a starter config",
		RunE: func(cmd *cobra.Command, args []string) error {
			if dsn == "" {
				return errors.New("--dsn is required")
			}
			reg, err := source.Lookup(kind)
			if err != nil {
				return err
			}

			if _, err := os.Stat(configPath); err == nil && !force {
				return fmt.Errorf("%s already exists; pass --force to overwrite", configPath)
			} else if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}

			result, err := reg.Init(cmd.Context(), dsn)
			if err != nil {
				return err
			}
			if err := os.WriteFile(configPath, []byte(result.Config), 0o600); err != nil {
				return err
			}

			out := cmd.OutOrStdout()
			for _, line := range result.Summary {
				fmt.Fprintln(out, line)
			}
			fmt.Fprintf(out, "wrote %s\n\n", configPath)
			fmt.Fprintf(out, "next:\n  export DATABASE_URL=... NATS_URL=...\n  mirror validate %s\n  mirror run --config %s --dry-run\n",
				configPath, configPath)
			return nil
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "connection string with rights to create the outbox")
	cmd.Flags().StringVar(&kind, "type", "postgres", "source type")
	cmd.Flags().StringVar(&configPath, "config", "mirror.yaml", "config file to write")
	cmd.Flags().BoolVar(&force, "force", false, "overwrite an existing config")
	return cmd
}
