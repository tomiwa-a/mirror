package cli

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/tomiwa-a/mirror/internal/config"
	_ "github.com/tomiwa-a/mirror/internal/connectors"
	"github.com/tomiwa-a/mirror/internal/pipeline"
	"github.com/tomiwa-a/mirror/internal/router"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/source"
)

func loadConfig(path string) (*config.Config, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return nil, err
	}

	kind, _, _ := cfg.Source.Kind()
	reg, err := source.Lookup(kind)
	if err != nil {
		return nil, fmt.Errorf("%s: source: %w", path, err)
	}
	if err := reg.Validate(sourceSpec(cfg, nil)); err != nil {
		return nil, fmt.Errorf("%s: source (%s): %w", path, kind, err)
	}
	for name, sc := range cfg.Sinks {
		reg, err := sink.Lookup(sc.Type)
		if err != nil {
			return nil, fmt.Errorf("%s: sinks.%s: %w", path, name, err)
		}
		if (sc.BatchSize > 0 || sc.FlushEvery != "") && !reg.Batching {
			return nil, fmt.Errorf("%s: sinks.%s (%s): batch_size and flush_interval are not supported by this sink", path, name, sc.Type)
		}
		if err := reg.Validate(specFor(name, sc, nil)); err != nil {
			return nil, fmt.Errorf("%s: sinks.%s (%s): %w", path, name, sc.Type, err)
		}
	}
	return cfg, nil
}

func sourceSpec(cfg *config.Config, logger *slog.Logger) source.Spec {
	_, settings, _ := cfg.Source.Kind()
	interval, _ := time.ParseDuration(cfg.Checkpoint.Interval)
	return source.Spec{
		Settings:   settings,
		Outbox:     source.Outbox{Table: cfg.Source.Outbox.Table, Columns: cfg.Source.Outbox.Columns},
		Checkpoint: source.Checkpoint{Path: cfg.Checkpoint.Path, Interval: interval},
		Logger:     logger,
	}
}

func newSource(ctx context.Context, cfg *config.Config, logger *slog.Logger) (source.Source, error) {
	kind, _, _ := cfg.Source.Kind()
	reg, err := source.Lookup(kind)
	if err != nil {
		return nil, err
	}
	return reg.New(ctx, sourceSpec(cfg, logger))
}

func specFor(name string, sc config.Sink, logger *slog.Logger) sink.Spec {
	return sink.Spec{Name: name, Settings: sc.Settings, Logger: logger}
}

func buildRouter(cfg *config.Config) (*router.Router, error) {
	routes := make([]router.Route, len(cfg.Routes))
	for i, r := range cfg.Routes {
		routes[i] = router.Route{Pattern: r.Match.EventType, Sink: r.Sink}
	}
	return router.New(routes)
}

func retryFor(reg sink.Registration, sc config.Sink) (sink.Retry, int) {
	retry, concurrency := reg.Retry, reg.Concurrency
	if sc.MaxAttempts > 0 {
		retry.MaxAttempts = sc.MaxAttempts
	}
	if d, err := time.ParseDuration(sc.BackoffBase); err == nil {
		retry.Base = d
	}
	if d, err := time.ParseDuration(sc.BackoffMax); err == nil {
		retry.Max = d
	}
	if sc.Concurrency > 0 {
		concurrency = sc.Concurrency
	}
	return retry, concurrency
}

func buildSinks(ctx context.Context, cfg *config.Config, logger *slog.Logger) (map[string]pipeline.Target, func(), error) {
	targets := make(map[string]pipeline.Target, len(cfg.Sinks))
	var built []sink.Sink
	closeAll := func() {
		for _, s := range built {
			if c, ok := s.(sink.Closer); ok {
				c.Close()
			}
		}
	}

	for name, sc := range cfg.Sinks {
		reg, err := sink.Lookup(sc.Type)
		if err != nil {
			closeAll()
			return nil, nil, fmt.Errorf("sink %s: %w", name, err)
		}
		s, err := reg.New(ctx, specFor(name, sc, logger))
		if err != nil {
			closeAll()
			return nil, nil, fmt.Errorf("sink %s: %w", name, err)
		}
		built = append(built, s)

		retry, concurrency := retryFor(reg, sc)
		target := pipeline.Target{Sink: sink.Limit(s, concurrency), Retry: retry}
		if _, ok := s.(sink.BatchSender); ok {
			target.Batch = batchFor(sc)
		}
		targets[name] = target
	}
	return targets, closeAll, nil
}

const (
	defaultBatchSize  = 1000
	defaultFlushEvery = time.Second
)

func batchFor(sc config.Sink) *pipeline.Batch {
	b := &pipeline.Batch{Size: defaultBatchSize, Interval: defaultFlushEvery}
	if sc.BatchSize > 0 {
		b.Size = sc.BatchSize
	}
	if d, err := time.ParseDuration(sc.FlushEvery); err == nil {
		b.Interval = d
	}
	return b
}
