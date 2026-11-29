package clickhouse

import (
	"context"
	"errors"
	"time"

	"github.com/tomiwa-a/mirror/internal/sink"
)

type settings struct {
	DSN             string `yaml:"dsn"`               // clickhouse://user:pass@host:9000/database
	Table           string `yaml:"table"`             // default mirror_events
	MaxPayloadBytes int    `yaml:"max_payload_bytes"` // larger events are dead-lettered; default 1 MiB
}

func parse(spec sink.Spec) (settings, error) {
	s := settings{Table: "mirror_events", MaxPayloadBytes: 1 << 20}
	if err := spec.Decode(&s); err != nil {
		return s, err
	}
	if s.DSN == "" {
		return s, errors.New("dsn is required")
	}
	if s.Table == "" {
		return s, errors.New("table must not be empty")
	}
	if s.MaxPayloadBytes <= 0 {
		return s, errors.New("max_payload_bytes must be positive")
	}
	return s, nil
}

func init() {
	sink.Register("clickhouse", sink.Registration{
		Validate: func(spec sink.Spec) error {
			_, err := parse(spec)
			return err
		},
		New: func(ctx context.Context, spec sink.Spec) (sink.Sink, error) {
			s, err := parse(spec)
			if err != nil {
				return nil, err
			}
			return newSink(ctx, spec.Name, s)
		},
		Retry:    sink.Retry{MaxAttempts: 5, Base: 500 * time.Millisecond, Max: 15 * time.Second},
		Batching: true,
	})
}
