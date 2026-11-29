package cli

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/pipeline"
	"github.com/tomiwa-a/mirror/internal/router"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/nats"
	"github.com/tomiwa-a/mirror/internal/sink/webhook"
)

func buildRouter(cfg *config.Config) (*router.Router, error) {
	routes := make([]router.Route, len(cfg.Routes))
	for i, r := range cfg.Routes {
		routes[i] = router.Route{Pattern: r.Match.EventType, Sink: r.Sink}
	}
	return router.New(routes)
}

// buildSinks connects every configured sink. The returned func releases them.
func buildSinks(ctx context.Context, cfg *config.Config, logger *slog.Logger) (map[string]pipeline.Target, func(), error) {
	targets := make(map[string]pipeline.Target, len(cfg.Sinks))
	var closers []func()
	closeAll := func() {
		for _, c := range closers {
			c()
		}
	}

	for name, sc := range cfg.Sinks {
		switch sc.Type {
		case "nats":
			window, _ := time.ParseDuration(sc.DuplicateWindow)
			s, err := nats.New(ctx, nats.Config{
				Name: name, URL: sc.URL, User: sc.User, Password: sc.Password, NKeySeed: sc.NKeySeed,
				Stream: sc.Stream, SubjectPrefix: sc.SubjectPrefix, DuplicateWindow: window,
			}, logger)
			if err != nil {
				closeAll()
				return nil, nil, fmt.Errorf("sink %s: %w", name, err)
			}
			closers = append(closers, s.Close)
			targets[name] = pipeline.Target{
				Sink:  s,
				Retry: sink.Retry{MaxAttempts: 5, Base: 200 * time.Millisecond, Max: 5 * time.Second},
			}

		case "webhook":
			timeout, _ := time.ParseDuration(sc.Timeout)
			targets[name] = pipeline.Target{
				Sink: webhook.New(webhook.Config{
					Name: name, URL: sc.URL, Secret: sc.Secret, Timeout: timeout, Concurrency: sc.Concurrency,
				}),
				Retry: sink.Retry{MaxAttempts: sc.MaxAttempts, Base: time.Second, Max: time.Minute},
			}
		}
	}
	return targets, closeAll, nil
}
