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
)

// loadConfig parses the file, then lets every sink validate its own settings.
func loadConfig(path string) (*config.Config, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return nil, err
	}
	for name, sc := range cfg.Sinks {
		reg, err := sink.Lookup(sc.Type)
		if err != nil {
			return nil, fmt.Errorf("%s: sinks.%s: %w", path, name, err)
		}
		if err := reg.Validate(specFor(name, sc, nil)); err != nil {
			return nil, fmt.Errorf("%s: sinks.%s (%s): %w", path, name, sc.Type, err)
		}
	}
	return cfg, nil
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

// retryFor starts from the sink type's defaults and applies the config's overrides.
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

// buildSinks connects every configured sink. The returned func releases them.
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
		targets[name] = pipeline.Target{Sink: sink.Limit(s, concurrency), Retry: retry}
	}
	return targets, closeAll, nil
}
