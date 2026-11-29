package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

func newRunCmd() *cobra.Command {
	var configPath string
	var dryRun bool

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Stream changes and deliver them",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(configPath)
			if err != nil {
				return err
			}
			if !dryRun {
				return errors.New("live delivery is not implemented yet (phase 4); use --dry-run")
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			client, err := postgres.Connect(ctx, postgresConfig(cfg))
			if err != nil {
				return err
			}
			defer func() {
				closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				_ = client.Close(closeCtx)
			}()

			logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())

			checks, err := client.Preflight(ctx)
			if err != nil {
				return err
			}
			printChecks(cmd.ErrOrStderr(), checks)
			if postgres.Failed(checks) {
				return errors.New("preflight failed; run mirror init or fix the checks above")
			}

			start, err := client.EnsureSlot(ctx)
			if err != nil {
				return err
			}

			decoder := postgres.NewDecoder(postgresConfig(cfg), logger)
			reader := postgres.NewReader(client, decoder, logger)

			out := json.NewEncoder(cmd.OutOrStdout())
			out.SetEscapeHTML(false)

			return reader.Stream(ctx, start, func(ev event.Event) error {
				return out.Encode(ev)
			})
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print events instead of delivering them")
	return cmd
}
