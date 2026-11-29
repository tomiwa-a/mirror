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
	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/pipeline"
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

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			if dryRun {
				return runDry(ctx, cmd, cfg)
			}
			return runLive(ctx, cmd, cfg)
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print events instead of delivering them")
	return cmd
}

// openSource connects, runs preflight, and creates the slot if it is absent.
func openSource(ctx context.Context, cmd *cobra.Command, cfg *config.Config) (*postgres.Client, uint64, error) {
	client, err := postgres.Connect(ctx, postgresConfig(cfg))
	if err != nil {
		return nil, 0, err
	}

	checks, err := client.Preflight(ctx)
	if err != nil {
		closeClient(ctx, client)
		return nil, 0, err
	}
	printChecks(cmd.ErrOrStderr(), checks)
	if postgres.Failed(checks) {
		closeClient(ctx, client)
		return nil, 0, errors.New("preflight failed; run mirror init or fix the checks above")
	}

	start, err := client.EnsureSlot(ctx)
	if err != nil {
		closeClient(ctx, client)
		return nil, 0, err
	}
	return client, uint64(start), nil
}

func closeClient(ctx context.Context, client *postgres.Client) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = client.Close(closeCtx)
}

func runDry(ctx context.Context, cmd *cobra.Command, cfg *config.Config) error {
	client, start, err := openSource(ctx, cmd, cfg)
	if err != nil {
		return err
	}
	defer closeClient(ctx, client)

	logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())
	reader := postgres.NewReader(client, postgres.NewDecoder(postgresConfig(cfg), logger), logger)

	out := json.NewEncoder(cmd.OutOrStdout())
	out.SetEscapeHTML(false)
	return reader.Stream(ctx, lsn(start), &printer{out: out})
}

func runLive(ctx context.Context, cmd *cobra.Command, cfg *config.Config) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())

	store, err := dlq.Open(cfg.DLQ.Path)
	if err != nil {
		return err
	}
	defer store.Close()

	targets, closeSinks, err := buildSinks(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer closeSinks()

	rt, err := buildRouter(cfg)
	if err != nil {
		return err
	}

	metrics := observability.NewMetrics()
	p := pipeline.New(pipeline.Options{Workers: cfg.Workers}, rt, targets, store, metrics)
	p.Start(ctx)
	defer p.Stop()

	client, start, err := openSource(ctx, cmd, cfg)
	if err != nil {
		return err
	}
	defer closeClient(ctx, client)

	mon := &monitor{client: client, store: store, metrics: metrics, targets: targets, logger: logger}
	go mon.run(ctx)

	status := func() any {
		return map[string]any{
			"ready":    mon.Ready(),
			"sinks":    metrics.Counts(),
			"lanes":    p.Lanes(),
			"buffered": p.Buffered(),
			"unrouted": p.Unrouted(),
		}
	}
	go func() {
		handler := observability.NewHandler(metrics, mon.Ready, status)
		if err := observability.Serve(ctx, cfg.Metrics.Listen, handler); err != nil {
			logger.Error("metrics server stopped", "error", err)
			cancel()
		}
	}()

	reader := postgres.NewReader(client, postgres.NewDecoder(postgresConfig(cfg), logger), logger)
	if err := reader.Stream(ctx, lsn(start), p); err != nil {
		return err
	}
	return p.Err()
}

// printer is the dry-run handler: printing counts as delivery, so the ack
// follows each commit immediately.
type printer struct {
	out *json.Encoder
	ack uint64
}

func (p *printer) Submit(_ context.Context, ev event.Event) error { return p.out.Encode(ev) }
func (p *printer) Commit(lsn uint64)                              { p.ack = lsn }
func (p *printer) Ack() uint64                                    { return p.ack }
