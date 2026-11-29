package config

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

func (c *Config) Validate() error {
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if c.Version != "1" {
		fail("version: must be \"1\"")
	}

	if len(c.Source.Types) != 1 {
		fail("source: exactly one source type is required, found %d", len(c.Source.Types))
	}
	for role, column := range c.Source.Outbox.Columns {
		if strings.TrimSpace(column) == "" {
			fail("source.outbox.columns.%s: must not be empty", role)
		}
	}

	if len(c.Sinks) == 0 {
		fail("sinks: at least one sink is required")
	}
	for name, sink := range c.Sinks {
		if sink.Type == "" {
			fail("sinks.%s.type: required", name)
		}
		if sink.MaxAttempts < 0 || sink.Concurrency < 0 || sink.BatchSize < 0 {
			fail("sinks.%s: max_attempts, concurrency and batch_size must not be negative", name)
		}
		for key, value := range map[string]string{"backoff_base": sink.BackoffBase, "backoff_max": sink.BackoffMax, "flush_interval": sink.FlushEvery} {
			if value == "" {
				continue
			}
			if err := positiveDuration(value); err != nil {
				fail("sinks.%s.%s: %v", name, key, err)
			}
		}
	}

	if len(c.Routes) == 0 {
		fail("routes: at least one route is required")
	}
	for i, route := range c.Routes {
		if route.Match.EventType == "" {
			fail("routes[%d].match.event_type: required", i)
		} else if _, err := path.Match(route.Match.EventType, ""); err != nil {
			fail("routes[%d].match.event_type: invalid pattern %q", i, route.Match.EventType)
		}
		if route.Sink == "" {
			fail("routes[%d].sink: required", i)
		} else if _, ok := c.Sinks[route.Sink]; !ok {
			fail("routes[%d].sink: unknown sink %q", i, route.Sink)
		}
	}

	if c.Workers < 1 || c.Workers > 1024 {
		fail("workers: must be between 1 and 1024")
	}
	if err := positiveDuration(c.Checkpoint.Interval); err != nil {
		fail("checkpoint.interval: %v", err)
	}
	if c.DLQ.Path == "" {
		fail("dlq.path: required")
	}
	if c.Metrics.Listen == "" {
		fail("metrics.listen: required")
	}
	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		fail("log.level: must be debug, info, warn, or error")
	}
	switch c.Log.Format {
	case "json", "text":
	default:
		fail("log.format: must be json or text")
	}

	return errors.Join(errs...)
}

func positiveDuration(s string) error {
	d, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q", s)
	}
	if d <= 0 {
		return errors.New("must be positive")
	}
	return nil
}
