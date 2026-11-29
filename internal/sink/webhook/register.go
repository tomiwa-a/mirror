package webhook

import (
	"context"
	"errors"
	"time"

	"github.com/tomiwa-a/mirror/internal/sink"
)

type settings struct {
	URL     string        `yaml:"url"`
	Secret  string        `yaml:"secret"`
	Timeout time.Duration `yaml:"timeout"`
}

func parse(spec sink.Spec) (settings, error) {
	s := settings{Timeout: 10 * time.Second}
	if err := spec.Decode(&s); err != nil {
		return s, err
	}
	switch {
	case s.URL == "":
		return s, errors.New("url is required")
	case s.Secret == "":
		return s, errors.New("secret is required")
	case s.Timeout <= 0:
		return s, errors.New("timeout must be positive")
	}
	return s, nil
}

func init() {
	sink.Register("webhook", sink.Registration{
		Validate: func(spec sink.Spec) error {
			_, err := parse(spec)
			return err
		},
		New: func(_ context.Context, spec sink.Spec) (sink.Sink, error) {
			s, err := parse(spec)
			if err != nil {
				return nil, err
			}
			return New(Config{Name: spec.Name, URL: s.URL, Secret: s.Secret, Timeout: s.Timeout}), nil
		},
		Retry:       sink.Retry{MaxAttempts: 8, Base: time.Second, Max: time.Minute},
		Concurrency: 4, // per endpoint: one slow customer must not hold every worker
	})
}
