// Package sinktest is the conformance suite every sink must pass. It checks
// the sink contract in docs/writing-a-sink.md, so a connector written by
// someone else behaves the way the pipeline assumes.
package sinktest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

// Fixture connects the suite to one sink and its destination.
type Fixture struct {
	// New returns a sink wired to a fresh, empty destination. Register any
	// cleanup with t.Cleanup.
	New func(t *testing.T) sink.Sink

	// Received returns every event the destination holds, in arrival order.
	Received func(t *testing.T) []event.Event

	// OrderNotObservable skips the ordering check, with this reason, when the
	// destination (not the sink) cannot be read back in send order.
	OrderNotObservable string

	// The hooks below are optional; a nil hook skips the check that needs it.

	// Down makes the destination unreachable or unhealthy (a retryable fault)
	// until restore is called.
	Down func(t *testing.T) (restore func())
	// Reject makes the destination refuse every message for good, like a 400.
	Reject func(t *testing.T) (restore func())
	// Poison is an event the destination can never accept, such as an oversize one.
	Poison *event.Event
}

func Run(t *testing.T, f Fixture) {
	runBatch(t, f)
	t.Run("delivers an event intact", func(t *testing.T) {
		s := f.New(t)
		ev := newEvent("a", 1)
		mustSend(t, s, ev)

		got := waitFor(t, f, ev.ID)
		if got.Type != ev.Type || got.Key != ev.Key || got.AggregateID != ev.AggregateID {
			t.Errorf("event changed in transit: sent %+v, got %+v", ev, got)
		}
		if !sameJSON(got.Payload, ev.Payload) {
			t.Errorf("payload changed: sent %s, got %s", ev.Payload, got.Payload)
		}
	})

	t.Run("keeps order within a key", func(t *testing.T) {
		if f.OrderNotObservable != "" {
			t.Skip(f.OrderNotObservable)
		}
		s := f.New(t)
		var ids []string
		for i := range 25 {
			ev := newEvent("ordered", i)
			ids = append(ids, ev.ID)
			mustSend(t, s, ev)
		}

		waitFor(t, f, ids[len(ids)-1])
		var got []string
		for _, ev := range f.Received(t) {
			if ev.Key == "loan:ordered" {
				got = append(got, ev.ID)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(ids) {
			t.Errorf("order changed:\n sent %v\n got  %v", ids, got)
		}
	})

	t.Run("is safe for concurrent use", func(t *testing.T) {
		s := f.New(t)
		const n = 40
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- s.Send(context.Background(), newEvent(fmt.Sprintf("c%d", i), i))
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Send failed: %v", err)
			}
		}

		eventually(t, "every concurrent event", func() bool {
			seen := map[string]bool{}
			for _, ev := range f.Received(t) {
				seen[ev.ID] = true
			}
			return len(seen) >= n
		})
	})

	t.Run("honours a cancelled context", func(t *testing.T) {
		s := f.New(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		done := make(chan error, 1)
		go func() { done <- s.Send(ctx, newEvent("cancelled", 1)) }()
		select {
		case err := <-done:
			if err == nil {
				t.Error("Send succeeded with a cancelled context")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Send ignored context cancellation")
		}
	})

	t.Run("redelivery is accepted and keeps the id", func(t *testing.T) {
		s := f.New(t)
		ev := newEvent("again", 1)
		mustSend(t, s, ev)
		mustSend(t, s, ev)
		waitFor(t, f, ev.ID)
	})

	t.Run("reports health when it can", func(t *testing.T) {
		s := f.New(t)
		if c, ok := s.(sink.Checker); ok {
			if err := c.Check(context.Background()); err != nil {
				t.Fatalf("Check on a healthy destination: %v", err)
			}
		}
	})

	if f.Down != nil {
		t.Run("an unhealthy destination is a retryable error", func(t *testing.T) {
			s := f.New(t)
			restore := f.Down(t)
			err := s.Send(context.Background(), newEvent("down", 1))
			if err == nil {
				t.Fatal("Send succeeded against an unhealthy destination")
			}
			if sink.IsPermanent(err) {
				t.Fatalf("outage classified as permanent, so the event would be dead-lettered: %v", err)
			}

			restore()
			ev := newEvent("recovered", 1)
			eventually(t, "the sink to recover", func() bool { return s.Send(context.Background(), ev) == nil })
		})
	}

	if f.Reject != nil {
		t.Run("a permanent rejection is a permanent error", func(t *testing.T) {
			s := f.New(t)
			restore := f.Reject(t)
			defer restore()

			err := s.Send(context.Background(), newEvent("rejected", 1))
			if err == nil || !sink.IsPermanent(err) {
				t.Fatalf("err = %v, want a permanent error", err)
			}
		})
	}

	if f.Poison != nil {
		t.Run("an event that can never be accepted is permanent", func(t *testing.T) {
			s := f.New(t)
			err := s.Send(context.Background(), *f.Poison)
			if err == nil || !sink.IsPermanent(err) {
				t.Fatalf("err = %v, want a permanent error", err)
			}
		})
	}
}

// runBatch holds batch sinks to the extra part of the contract. It runs only
// for sinks that implement sink.BatchSender.
func runBatch(t *testing.T, f Fixture) {
	if _, ok := f.New(t).(sink.BatchSender); !ok {
		return
	}
	batchOf := func(name string, n int) []event.Event {
		evs := make([]event.Event, n)
		for i := range evs {
			evs[i] = newEvent(fmt.Sprintf("%s%d", name, i), i)
		}
		return evs
	}

	t.Run("batch: delivers every event of a group", func(t *testing.T) {
		s := f.New(t).(sink.BatchSender)
		evs := batchOf("g", 50)
		if err := s.SendBatch(context.Background(), evs); err != nil {
			t.Fatalf("SendBatch: %v", err)
		}
		for _, ev := range evs {
			got := waitFor(t, f, ev.ID)
			if got.Key != ev.Key || !sameJSON(got.Payload, ev.Payload) {
				t.Fatalf("event changed in transit: sent %+v, got %+v", ev, got)
			}
		}
	})

	t.Run("batch: redelivering a group is accepted", func(t *testing.T) {
		s := f.New(t).(sink.BatchSender)
		evs := batchOf("again", 5)
		for range 2 {
			if err := s.SendBatch(context.Background(), evs); err != nil {
				t.Fatalf("SendBatch: %v", err)
			}
		}
		waitFor(t, f, evs[4].ID)
	})

	t.Run("batch: honours a cancelled context", func(t *testing.T) {
		s := f.New(t).(sink.BatchSender)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := s.SendBatch(ctx, batchOf("cancelled", 3)); err == nil {
			t.Error("SendBatch succeeded with a cancelled context")
		}
	})

	if f.Down != nil {
		t.Run("batch: an unhealthy destination is a retryable error", func(t *testing.T) {
			s := f.New(t).(sink.BatchSender)
			restore := f.Down(t)
			err := s.SendBatch(context.Background(), batchOf("down", 3))
			if err == nil || sink.IsPermanent(err) {
				t.Fatalf("err = %v, want a retryable error", err)
			}
			restore()
		})
	}

	if f.Poison != nil {
		t.Run("batch: a group with an unacceptable event is permanent", func(t *testing.T) {
			s := f.New(t).(sink.BatchSender)
			evs := append(batchOf("mixed", 3), *f.Poison)
			if err := s.SendBatch(context.Background(), evs); err == nil || !sink.IsPermanent(err) {
				t.Fatalf("err = %v, want a permanent error", err)
			}
			// The pipeline resends the group without it, which must work.
			if err := s.SendBatch(context.Background(), evs[:3]); err != nil {
				t.Fatalf("resending the good events: %v", err)
			}
		})
	}
}

func newEvent(aggregate string, n int) event.Event {
	return event.Event{
		ID:          fmt.Sprintf("evt-%s-%d-%d", aggregate, n, time.Now().UnixNano()),
		Version:     event.Version,
		Source:      "postgres",
		Table:       "public.mirror_outbox",
		Op:          event.OpInsert,
		Key:         event.Key("loan", aggregate),
		Aggregate:   "loan",
		AggregateID: aggregate,
		Type:        "loan.updated",
		Payload:     json.RawMessage(fmt.Sprintf(`{"n":%d}`, n)),
		OccurredAt:  time.Now().UTC().Truncate(time.Millisecond),
		LSN:         "0/16B3748",
	}
}

func mustSend(t *testing.T, s sink.Sink, ev event.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.Send(ctx, ev); err != nil {
		t.Fatalf("Send: %v", err)
	}
}

func waitFor(t *testing.T, f Fixture, id string) event.Event {
	t.Helper()
	var found event.Event
	eventually(t, "event "+id, func() bool {
		for _, ev := range f.Received(t) {
			if ev.ID == id {
				found = ev
				return true
			}
		}
		return false
	})
	return found
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func sameJSON(a, b []byte) bool {
	var x, y bytes.Buffer
	if json.Compact(&x, a) != nil || json.Compact(&y, b) != nil {
		return false
	}
	return x.String() == y.String()
}
