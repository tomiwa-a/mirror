package cli

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

func newSlotCmd() *cobra.Command {
	var configPath string
	var drop, force bool

	cmd := &cobra.Command{
		Use:   "slot",
		Short: "Inspect or drop the replication slot",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(configPath)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()

			client, err := postgres.Connect(ctx, postgresConfig(cfg))
			if err != nil {
				return err
			}
			defer client.Close(ctx)

			stats, err := client.SlotStats(ctx)
			if err != nil {
				return err
			}
			printSlot(out, cfg.Source.Postgres.Slot, stats)
			if !drop {
				return nil
			}
			if !stats.Exists {
				return errors.New("nothing to drop")
			}

			fmt.Fprintf(out, "\ndropping discards the confirmed position %s and %s of unconsumed WAL.\n"+
				"Events committed since then will never be delivered; the next run starts at the current position.\n",
				stats.ConfirmedFlush, humanBytes(stats.RetainedBytes))
			if !force {
				return errors.New("pass --force to drop the slot")
			}
			if err := client.DropSlot(ctx); err != nil {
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
