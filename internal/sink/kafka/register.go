package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tomiwa-a/mirror/internal/sink"
)

type settings struct {
	Brokers  []string      `yaml:"brokers"`
	Topic    string        `yaml:"topic"`
	ClientID string        `yaml:"client_id"`
	Timeout  time.Duration `yaml:"timeout"`
	TLS      tlsSettings   `yaml:"tls"`
	SASL     saslSettings  `yaml:"sasl"`
}

type tlsSettings struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"ca_file"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
}

type saslSettings struct {
	Mechanism string `yaml:"mechanism"`
	User      string `yaml:"user"`
	Password  string `yaml:"password"`
}

func parse(spec sink.Spec) (settings, error) {
	s := settings{ClientID: "mirror", Timeout: 10 * time.Second}
	if err := spec.Decode(&s); err != nil {
		return s, err
	}
	switch {
	case len(s.Brokers) == 0:
		return s, errors.New("brokers is required")
	case s.Topic == "":
		return s, errors.New("topic is required")
	case s.Timeout <= 0:
		return s, errors.New("timeout must be positive")
	}
	if _, err := s.SASL.mechanism(); err != nil {
		return s, err
	}
	if s.SASL.Mechanism != "" && (s.SASL.User == "" || s.SASL.Password == "") {
		return s, fmt.Errorf("sasl.user and sasl.password are required for %s", s.SASL.Mechanism)
	}
	return s, nil
}

func init() {
	sink.Register("kafka", sink.Registration{
		Validate: func(spec sink.Spec) error {
			_, err := parse(spec)
			return err
		},
		New: func(_ context.Context, spec sink.Spec) (sink.Sink, error) {
			s, err := parse(spec)
			if err != nil {
				return nil, err
			}
			return newSink(spec.Name, s)
		},
		Retry: sink.Retry{MaxAttempts: 5, Base: 500 * time.Millisecond, Max: 10 * time.Second},
	})
}
