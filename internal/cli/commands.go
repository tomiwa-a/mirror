package cli

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
)

func newInitCmd() *cobra.Command {
	var dsn string
	var force bool

	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the outbox table and a starter config",
		RunE: func(cmd *cobra.Command, args []string) error {
			return pending("init", 2)
		},
	}
	cmd.Flags().StringVar(&dsn, "dsn", "", "Postgres DSN")
	cmd.Flags().BoolVar(&force, "force", false, "overwrite an existing config")
	return cmd
}

func newValidateCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "validate <config>",
		Short: "Parse the config and check required fields",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "ok: %d sink(s), %d route(s), %d table(s)\n",
				len(cfg.Sinks), len(cfg.Routes), len(cfg.Source.Postgres.Tables))
			return nil
		},
	}
}

func newRunCmd() *cobra.Command {
	var configPath string
	var dryRun bool

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Stream changes and deliver them",
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := config.Load(configPath); err != nil {
				return err
			}
			return pending("run", 2)
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print events instead of delivering them")
	return cmd
}

func newStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show lag, throughput, and dead-letter depth",
		RunE: func(cmd *cobra.Command, args []string) error {
			return pending("status", 4)
		},
	}
}

func newReplayCmd() *cobra.Command {
	var sink string
	var eventID string
	var all bool

	cmd := &cobra.Command{
		Use:   "replay",
		Short: "Re-send events from the dead-letter store",
		RunE: func(cmd *cobra.Command, args []string) error {
			return pending("replay", 4)
		},
	}
	cmd.Flags().StringVar(&sink, "sink", "", "only replay events for this sink")
	cmd.Flags().StringVar(&eventID, "event-id", "", "only replay this event")
	cmd.Flags().BoolVar(&all, "all", false, "replay every dead-lettered event")
	return cmd
}

func newSlotCmd() *cobra.Command {
	var drop bool
	var force bool

	cmd := &cobra.Command{
		Use:   "slot",
		Short: "Inspect or drop the replication slot",
		RunE: func(cmd *cobra.Command, args []string) error {
			return pending("slot", 4)
		},
	}
	cmd.Flags().BoolVar(&drop, "drop", false, "drop the slot")
	cmd.Flags().BoolVar(&force, "force", false, "confirm dropping the slot")
	return cmd
}
