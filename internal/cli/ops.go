package cli

import "github.com/spf13/cobra"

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
