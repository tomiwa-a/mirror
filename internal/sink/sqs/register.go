package sqs

import (
	"context"
	"errors"
	"time"

	"github.com/tomiwa-a/mirror/internal/sink"
)

type settings struct {
	QueueURL string `yaml:"queue_url"` // a name ending in .fifo selects FIFO behaviour
	Region   string `yaml:"region"`
	Endpoint string `yaml:"endpoint"` // for LocalStack and other emulators
}

func parse(spec sink.Spec) (settings, error) {
	var s settings
	if err := spec.Decode(&s); err != nil {
		return s, err
	}
	if s.QueueURL == "" {
		return s, errors.New("queue_url is required")
	}
	return s, nil
}

func init() {
	sink.Register("sqs", sink.Registration{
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
		Retry: sink.Retry{MaxAttempts: 5, Base: 200 * time.Millisecond, Max: 10 * time.Second},
	})
}
