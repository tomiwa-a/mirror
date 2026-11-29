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

// BatchSender is implemented by sinks that take a group of events in one call.
// The pipeline then collects events per sink instead of per aggregate, so
// per-key ordering is not preserved for these sinks. SendBatch must either
// accept the whole group or return an error; a Permanent error makes the
// pipeline split the group to find the event that cannot be accepted.
type BatchSender interface {
	SendBatch(ctx context.Context, evs []event.Event) error
}

// Setuper is implemented by sinks that can prepare their destination, such as
// creating a table. It must be safe to run twice.
type Setuper interface {
	Setup(ctx context.Context) (statement string, err error)
}

type Checker interface {
	Check(ctx context.Context) error
}

type Result struct {
	Attempts int
	Took     time.Duration // duration of the final attempt
}

func Deliver(ctx context.Context, s Sink, r Retry, ev event.Event) (Result, error) {
	return deliver(ctx, r, func() error { return s.Send(ctx, ev) })
}

func deliver(ctx context.Context, r Retry, send func() error) (Result, error) {
	for attempt := 1; ; attempt++ {
		started := time.Now()
		err := send()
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

func DeliverBatch(ctx context.Context, s BatchSender, r Retry, evs []event.Event) (Result, error) {
	return deliver(ctx, r, func() error { return s.SendBatch(ctx, evs) })
}
