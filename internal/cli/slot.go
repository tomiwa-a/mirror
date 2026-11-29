package cli

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

// slot is Postgres-specific: other sources have no replication slot to manage.
func newSlotCmd() *cobra.Command {
	var configPath string
	var drop, force bool

	cmd := &cobra.Command{
		Use:   "slot",
		Short: "Inspect or drop the Postgres replication slot",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()

			src, err := newSource(ctx, cfg, nil)
			if err != nil {
				return err
			}
			defer closeSource(ctx, src)

			pg, ok := src.(*postgres.Source)
			if !ok {
				return fmt.Errorf("mirror slot only applies to Postgres; this source is %s", src.Kind())
			}

			stats, err := pg.Stats(ctx)
			if err != nil {
				return err
			}
			printStats(out, pg.Kind(), stats)
			if !drop {
				return nil
			}
			if !stats.Started {
				return errors.New("nothing to drop")
			}

			fmt.Fprintf(out, "\ndropping discards the confirmed position %s and %s of unconsumed WAL.\n"+
				"Events committed since then will never be delivered; the next run starts at the current position.\n",
				stats.Confirmed, humanBytes(stats.RetainedBytes))
			if !force {
				return errors.New("pass --force to drop the slot")
			}
			if err := pg.DropSlot(ctx); err != nil {
				return err
			}
			fmt.Fprintln(out, "slot dropped")
			return nil
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().BoolVar(&drop, "drop", false, "drop the slot")
	cmd.Flags().BoolVar(&force, "force", false, "confirm dropping the slot")
	return cmd
}
