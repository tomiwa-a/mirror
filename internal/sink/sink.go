package sink

import (
	"context"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
)

type Sink interface {
	Name() string
	Send(ctx context.Context, ev event.Event) error
}

// Checker is implemented by sinks that can report whether they are reachable.
type Checker interface {
	Check(ctx context.Context) error
}

type Result struct {
	Attempts int
	Took     time.Duration // duration of the final attempt
}

// Deliver sends ev, retrying transient failures according to r.
func Deliver(ctx context.Context, s Sink, r Retry, ev event.Event) (Result, error) {
	for attempt := 1; ; attempt++ {
		started := time.Now()
		err := s.Send(ctx, ev)
		res := Result{Attempts: attempt, Took: time.Since(started)}
		if err == nil || IsPermanent(err) || attempt >= r.MaxAttempts {
			return res, err
		}

		timer := time.NewTimer(r.Backoff(attempt))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return res, ctx.Err()
		}
	}
}
