package nats

import (
	"context"
	"errors"
	"time"

	"github.com/tomiwa-a/mirror/internal/sink"
)

type settings struct {
	URL             string        `yaml:"url"`
	User            string        `yaml:"user"`
	Password        string        `yaml:"password"`
	NKeySeed        string        `yaml:"nkey_seed"`
	Stream          string        `yaml:"stream"`
	SubjectPrefix   string        `yaml:"subject_prefix"`
	DuplicateWindow time.Duration `yaml:"duplicate_window"`
}

func parse(spec sink.Spec) (settings, error) {
	s := settings{SubjectPrefix: "events", DuplicateWindow: time.Hour}
	if err := spec.Decode(&s); err != nil {
		return s, err
	}
	switch {
	case s.URL == "":
		return s, errors.New("url is required")
	case s.Stream == "":
		return s, errors.New("stream is required")
	case s.DuplicateWindow < 100*time.Millisecond:
		return s, errors.New("duplicate_window must be at least 100ms (a JetStream limit)")
	}
	return s, nil
}

func init() {
	sink.Register("nats", sink.Registration{
		Validate: func(spec sink.Spec) error {
			_, err := parse(spec)
			return err
		},
		New: func(ctx context.Context, spec sink.Spec) (sink.Sink, error) {
			s, err := parse(spec)
			if err != nil {
				return nil, err
			}
			return New(ctx, Config{
				Name: spec.Name, URL: s.URL, User: s.User, Password: s.Password, NKeySeed: s.NKeySeed,
				Stream: s.Stream, SubjectPrefix: s.SubjectPrefix, DuplicateWindow: s.DuplicateWindow,
			}, spec.Logger)
		},
		Retry: sink.Retry{MaxAttempts: 5, Base: 200 * time.Millisecond, Max: 5 * time.Second},
	})
}
