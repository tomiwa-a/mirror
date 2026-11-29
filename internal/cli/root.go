package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var version = "dev"

func Execute() int {
	if err := newRoot().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

func newRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "mirror",
		Short:         "Reliable events from Postgres, with one INSERT",
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(
		newInitCmd(),
		newValidateCmd(),
		newRunCmd(),
		newStatusCmd(),
		newReplayCmd(),
		newSlotCmd(),
	)
	return root
}

func pending(name string, phase int) error {
	return fmt.Errorf("%s is not implemented yet (phase %d)", name, phase)
}
