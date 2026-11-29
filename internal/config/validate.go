package config

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
)

var lsnPattern = regexp.MustCompile(`^lsn:[0-9A-Fa-f]+/[0-9A-Fa-f]+$`)

func (c *Config) Validate() error {
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if c.Version != "1" {
		fail("version: must be \"1\"")
	}

	pg := c.Source.Postgres
	if pg.DSN == "" {
		fail("source.postgres.dsn: required")
	}
	if pg.Slot == "" {
		fail("source.postgres.slot: required")
	}
	if pg.Publication == "" {
		fail("source.postgres.publication: required")
	}
	if len(pg.Tables) == 0 {
		fail("source.postgres.tables: at least one table is required")
	}
	if pg.StartAt != "now" && !lsnPattern.MatchString(pg.StartAt) {
		fail(`source.postgres.start_at: must be "now" or "lsn:<hex>/<hex>"`)
	}
	if c.Source.Outbox.Table == "" {
		fail("source.outbox.table: required")
	} else if len(pg.Tables) > 0 && !slices.Contains(pg.Tables, c.Source.Outbox.Table) {
		fail("source.postgres.tables: must include the outbox table %s", c.Source.Outbox.Table)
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
		switch sink.Type {
		case "nats":
			if sink.URL == "" {
				fail("sinks.%s.url: required for nats", name)
			}
			if sink.Stream == "" {
				fail("sinks.%s.stream: required for nats", name)
			}
			if sink.DuplicateWindow != "" {
				if err := positiveDuration(sink.DuplicateWindow); err != nil {
					fail("sinks.%s.duplicate_window: %v", name, err)
				}
			}
		case "webhook":
			if sink.URL == "" {
				fail("sinks.%s.url: required for webhook", name)
			}
			if sink.Secret == "" {
				fail("sinks.%s.secret: required for webhook", name)
			}
			if sink.Timeout != "" {
				if err := positiveDuration(sink.Timeout); err != nil {
					fail("sinks.%s.timeout: %v", name, err)
				}
			}
		default:
			fail("sinks.%s.type: must be \"nats\" or \"webhook\", got %q", name, sink.Type)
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
