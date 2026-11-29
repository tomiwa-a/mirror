package cli

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pglogrepl"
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
	var dryRun, understand bool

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
				return runDry(ctx, cmd, cfg, understand)
			}
			return runLive(ctx, cmd, cfg, understand)
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print events instead of delivering them")
	cmd.Flags().BoolVar(&understand, "i-understand", false,
		"create the slot even though the outbox already has rows (they will never be published)")
	return cmd
}

// openSource connects, runs preflight, and creates the slot if it is absent.
func openSource(ctx context.Context, cmd *cobra.Command, cfg *config.Config, understand bool) (*postgres.Client, uint64, error) {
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

	if err := guardExistingRows(ctx, client, understand); err != nil {
		closeClient(ctx, client)
		return nil, 0, err
	}

	start, err := client.EnsureSlot(ctx)
	if err != nil {
		closeClient(ctx, client)
		return nil, 0, err
	}
	return client, uint64(start), nil
}

// guardExistingRows refuses to create a slot over a non-empty outbox without
// explicit consent, because those rows would be silently skipped.
func guardExistingRows(ctx context.Context, client *postgres.Client, understand bool) error {
	if _, exists, err := client.SlotLSN(ctx); err != nil || exists || understand {
		return err
	}
	has, err := client.OutboxHasRows(ctx)
	if err != nil {
		return err
	}
	if has {
		return errors.New("the outbox already has rows and no slot exists: rows committed before the slot is created " +
			"are never published (there is no snapshot in v0.1); pass --i-understand to continue")
	}
	return nil
}

func closeClient(ctx context.Context, client *postgres.Client) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = client.Close(closeCtx)
}

func runDry(ctx context.Context, cmd *cobra.Command, cfg *config.Config, understand bool) error {
	client, start, err := openSource(ctx, cmd, cfg, understand)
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

func runLive(ctx context.Context, cmd *cobra.Command, cfg *config.Config, understand bool) error {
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

	client, start, err := openSource(ctx, cmd, cfg, understand)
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
	return streamWithReconnect(ctx, client, reader, p, logger, start)
}

// streamWithReconnect keeps the stream alive across connection loss, resuming
// from the slot's confirmed position. Events in flight at the time are replayed,
// which at-least-once delivery allows. Decode failures are not retried.
func streamWithReconnect(ctx context.Context, client *postgres.Client, reader *postgres.Reader,
	p *pipeline.Pipeline, logger *slog.Logger, start uint64) error {
	for {
		err := reader.Stream(ctx, lsn(start), p)
		switch {
		case p.Err() != nil:
			return p.Err()
		case ctx.Err() != nil || err == nil:
			return nil
		case errors.Is(err, postgres.ErrDecode):
			return err
		}

		logger.Warn("stream lost; reconnecting", "error", err)
		var rerr error
		if start, rerr = reconnect(ctx, client, logger); rerr != nil {
			return rerr
		}
	}
}

func reconnect(ctx context.Context, client *postgres.Client, logger *slog.Logger) (uint64, error) {
	backoff := time.Second
	for {
		timer := time.NewTimer(backoff/2 + rand.N(backoff/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, nil
		case <-timer.C:
		}

		client.ResetReplication(ctx)
		err := client.ReconnectDB(ctx)
		if err == nil {
			var pos pglogrepl.LSN
			var exists bool
			if pos, exists, err = client.SlotLSN(ctx); err == nil {
				if !exists {
					return 0, errors.New("replication slot disappeared; run mirror validate")
				}
				logger.Info("reconnected", "lsn", pos.String())
				return uint64(pos), nil
			}
		}
		logger.Warn("reconnect failed", "error", err, "retry_in", backoff.String())
		backoff = min(backoff*2, 30*time.Second)
	}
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
