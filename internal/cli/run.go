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

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/pipeline"
	"github.com/tomiwa-a/mirror/internal/source"
)

func newRunCmd() *cobra.Command {
	var configPath string
	var dryRun, understand bool

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Stream changes and deliver them",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(configPath)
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
		"start even though the outbox already has rows (they will never be published)")
	return cmd
}

// openSource connects, runs preflight, and prepares where to start reading.
func openSource(ctx context.Context, cmd *cobra.Command, cfg *config.Config, logger *slog.Logger, understand bool) (source.Source, source.Position, error) {
	src, err := newSource(ctx, cfg, logger)
	if err != nil {
		return nil, "", err
	}

	checks, err := src.Preflight(ctx)
	if err != nil {
		closeSource(ctx, src)
		return nil, "", err
	}
	printChecks(cmd.ErrOrStderr(), checks)
	if source.Failed(checks) {
		closeSource(ctx, src)
		return nil, "", errors.New("preflight failed; run mirror init or fix the checks above")
	}

	start, err := src.Start(ctx, source.StartOptions{Understand: understand})
	if err != nil {
		closeSource(ctx, src)
		return nil, "", err
	}
	return src, start, nil
}

func closeSource(ctx context.Context, src source.Source) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = src.Close(closeCtx)
}

func runDry(ctx context.Context, cmd *cobra.Command, cfg *config.Config, understand bool) error {
	logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())
	src, start, err := openSource(ctx, cmd, cfg, logger, understand)
	if err != nil {
		return err
	}
	defer closeSource(ctx, src)

	out := json.NewEncoder(cmd.OutOrStdout())
	out.SetEscapeHTML(false)
	return src.Stream(ctx, start, &printer{out: out})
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

	src, start, err := openSource(ctx, cmd, cfg, logger, understand)
	if err != nil {
		return err
	}
	defer closeSource(ctx, src)

	mon := &monitor{src: src, store: store, metrics: metrics, targets: targets, logger: logger}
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

	return streamWithReconnect(ctx, src, p, logger, start)
}

// streamWithReconnect resumes from the source's own position after a lost
// connection. In-flight events are replayed, which at-least-once allows.
// Fatal source errors are not retried.
func streamWithReconnect(ctx context.Context, src source.Source, p *pipeline.Pipeline, logger *slog.Logger, start source.Position) error {
	for {
		err := src.Stream(ctx, start, p)
		switch {
		case p.Err() != nil:
			return p.Err()
		case ctx.Err() != nil || err == nil:
			return nil
		case errors.Is(err, source.ErrFatal):
			return err
		}

		logger.Warn("stream lost; reconnecting", "error", err)
		var rerr error
		if start, rerr = reconnect(ctx, src, logger); rerr != nil {
			return rerr
		}
	}
}

func reconnect(ctx context.Context, src source.Source, logger *slog.Logger) (source.Position, error) {
	backoff := time.Second
	for {
		timer := time.NewTimer(backoff/2 + rand.N(backoff/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", nil
		case <-timer.C:
		}

		pos, err := src.Reconnect(ctx)
		if err == nil {
			logger.Info("reconnected", "position", string(pos))
			return pos, nil
		}
		if errors.Is(err, source.ErrFatal) {
			return "", err
		}
		logger.Warn("reconnect failed", "error", err, "retry_in", backoff.String())
		backoff = min(backoff*2, 30*time.Second)
	}
}

// printer is the dry-run handler: printing counts as delivery, so the ack
// follows each commit immediately.
type printer struct {
	out *json.Encoder
	ack source.Position
}

func (p *printer) Submit(_ context.Context, ev event.Event) error { return p.out.Encode(ev) }
func (p *printer) Commit(pos source.Position)                     { p.ack = pos }
func (p *printer) Ack() source.Position                           { return p.ack }
