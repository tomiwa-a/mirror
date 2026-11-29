package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/router"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/memory"
)

type memStore struct {
	mu      sync.Mutex
	entries []dlq.Entry
	err     error
}

func (s *memStore) Put(_ context.Context, e dlq.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.entries = append(s.entries, e)
	return nil
}

func (s *memStore) List(context.Context, string) ([]dlq.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]dlq.Entry(nil), s.entries...), nil
}

func (s *memStore) Depth(context.Context) (map[string]int, error) { return nil, nil }

func (s *memStore) Delete(context.Context, string, string) error { return nil }

var fastRetry = sink.Retry{MaxAttempts: 3, Base: time.Millisecond, Max: 4 * time.Millisecond}

func start(t *testing.T, opts Options, pattern string, s *memory.Sink, store dlq.Store) *Pipeline {
	t.Helper()
	r, err := router.New([]router.Route{{Pattern: pattern, Sink: "mem"}})
	if err != nil {
		t.Fatal(err)
	}
	p := New(opts, r, map[string]Target{"mem": {Sink: s, Retry: fastRetry}}, store, nil)
	p.Start(context.Background())
	t.Cleanup(p.Stop)
	return p
}

func ev(aggregate string, n int) event.Event {
	return event.Event{
		ID:          fmt.Sprintf("%s-%d", aggregate, n),
		Type:        "loan.updated",
		Aggregate:   "loan",
		AggregateID: aggregate,
		Key:         event.Key("loan", aggregate),
		TxID:        uint32(n),
	}
}

func submit(t *testing.T, p *Pipeline, evs ...event.Event) {
	t.Helper()
	for _, e := range evs {
		if err := p.Submit(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFailedAggregateDoesNotBlockOthers(t *testing.T) {
	s := memory.New("mem", func(e event.Event, _ int) error {
		if e.AggregateID == "a3" {
			return sink.Permanent(errors.New("rejected"))
		}
		return nil
	})
	store := &memStore{}
	p := start(t, Options{}, "*", s, store)

	for i := range 100 {
		submit(t, p, ev(fmt.Sprintf("a%d", i%10), i))
	}
	p.Commit(1000)
	waitFor(t, "watermark", func() bool { return p.Ack() == 1000 })

	entries, _ := store.List(context.Background(), "")
	if len(entries) != 10 {
		t.Fatalf("dead-lettered %d events, want 10", len(entries))
	}
	for _, e := range entries {
		if e.Event.AggregateID != "a3" || e.Sink != "mem" || e.Attempts != 1 {
			t.Fatalf("unexpected entry %+v", e)
		}
	}

	delivered := s.Delivered()
	if len(delivered) != 90 {
		t.Fatalf("delivered %d events, want 90", len(delivered))
	}
	last := map[string]uint32{}
	for _, e := range delivered {
		if prev, seen := last[e.Key]; seen && e.TxID <= prev {
			t.Fatalf("%s delivered out of order: %d after %d", e.Key, e.TxID, prev)
		}
		last[e.Key] = e.TxID
	}
}

func TestRetries(t *testing.T) {
	tests := []struct {
		name         string
		failFirst    int
		wantDLQ      int
		wantAttempts int
	}{
		{"succeeds after transient failures", 2, 0, 3},
		{"exhausts attempts then dead-letters", 99, 1, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := memory.New("mem", func(_ event.Event, attempt int) error {
				if attempt <= tt.failFirst {
					return errors.New("unavailable")
				}
				return nil
			})
			store := &memStore{}
			p := start(t, Options{}, "*", s, store)

			e := ev("a1", 1)
			submit(t, p, e)
			p.Commit(10)
			waitFor(t, "watermark", func() bool { return p.Ack() == 10 })

			if got := s.Attempts(e.ID); got != tt.wantAttempts {
				t.Errorf("attempts = %d, want %d", got, tt.wantAttempts)
			}
			if entries, _ := store.List(context.Background(), ""); len(entries) != tt.wantDLQ {
				t.Errorf("dead letters = %d, want %d", len(entries), tt.wantDLQ)
			}
		})
	}
}

func TestBackpressure(t *testing.T) {
	tests := []struct {
		name string
		opts Options
		evs  []event.Event
	}{
		{"global cap", Options{Workers: 1, MaxBuffered: 2}, []event.Event{ev("a", 1), ev("b", 2), ev("c", 3)}},
		{"lane cap", Options{Workers: 1, QueueSize: 1}, []event.Event{ev("a", 1), ev("a", 2), ev("a", 3)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate := make(chan struct{})
			s := memory.New("mem", func(event.Event, int) error { <-gate; return nil })
			p := start(t, tt.opts, "*", s, &memStore{})

			submit(t, p, tt.evs[:2]...)

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			if err := p.Submit(ctx, tt.evs[2]); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Submit on a full buffer returned %v, want deadline exceeded", err)
			}

			close(gate)
			submit(t, p, tt.evs[2])
			p.Commit(10)
			waitFor(t, "drain", func() bool { return p.Ack() == 10 })
		})
	}
}

func TestUnroutedEventsAreDeadLettered(t *testing.T) {
	s := memory.New("mem", nil)
	store := &memStore{}
	p := start(t, Options{}, "invoice.*", s, store)

	submit(t, p, ev("a1", 1))
	p.Commit(5)

	if got := p.Ack(); got != 5 {
		t.Fatalf("ack = %d, want 5", got)
	}
	entries, _ := store.List(context.Background(), "")
	if len(entries) != 1 || entries[0].Sink != Unrouted || p.Unrouted() != 1 {
		t.Fatalf("entries %+v, unrouted %d", entries, p.Unrouted())
	}
	if len(s.Delivered()) != 0 {
		t.Fatal("unrouted event reached a sink")
	}
}

func TestDeadLetterFailureHaltsWithoutAdvancing(t *testing.T) {
	s := memory.New("mem", func(event.Event, int) error { return sink.Permanent(errors.New("rejected")) })
	store := &memStore{err: errors.New("disk full")}
	p := start(t, Options{}, "*", s, store)

	submit(t, p, ev("a1", 1))
	p.Commit(10)
	waitFor(t, "failure", func() bool { return p.Err() != nil })

	if got := p.Ack(); got != 0 {
		t.Fatalf("ack = %d, want 0: an event was lost", got)
	}
	if err := p.Submit(context.Background(), ev("a2", 2)); err == nil {
		t.Fatal("Submit succeeded after a fatal error")
	}
}

func TestIdleLanesAreEvicted(t *testing.T) {
	s := memory.New("mem", nil)
	p := start(t, Options{}, "*", s, &memStore{})

	for i := range 50 {
		submit(t, p, ev(fmt.Sprintf("a%d", i), i))
	}
	p.Commit(10)
	waitFor(t, "drain", func() bool { return p.Ack() == 10 })

	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.lanes) != 0 {
		t.Fatalf("%d idle lanes left", len(p.lanes))
	}
}

func TestSinkPanicHaltsWithoutAdvancing(t *testing.T) {
	s := memory.New("mem", func(event.Event, int) error { panic("boom") })
	p := start(t, Options{}, "*", s, &memStore{})

	submit(t, p, ev("a1", 1))
	p.Commit(10)
	waitFor(t, "failure", func() bool { return p.Err() != nil })

	if got := p.Ack(); got != 0 {
		t.Fatalf("ack = %d, want 0: the panicking event must stay pending", got)
	}
}

// TestFanOutDeadLettersOnlyTheFailingSink routes one event to two sinks, one of
// which rejects it. The other still delivers and the watermark still advances.
func TestFanOutDeadLettersOnlyTheFailingSink(t *testing.T) {
	good := memory.New("good", nil)
	bad := memory.New("bad", func(event.Event, int) error { return sink.Permanent(errors.New("rejected")) })
	store := &memStore{}

	r, err := router.New([]router.Route{{Pattern: "*", Sink: "good"}, {Pattern: "loan.*", Sink: "bad"}})
	if err != nil {
		t.Fatal(err)
	}
	p := New(Options{}, r, map[string]Target{
		"good": {Sink: good, Retry: fastRetry},
		"bad":  {Sink: bad, Retry: fastRetry},
	}, store, nil)
	p.Start(context.Background())
	t.Cleanup(p.Stop)

	submit(t, p, ev("a1", 1), ev("a2", 2))
	p.Commit(10)
	waitFor(t, "watermark", func() bool { return p.Ack() == 10 })

	if got := len(good.Delivered()); got != 2 {
		t.Errorf("good sink delivered %d events, want 2", got)
	}
	entries, _ := store.List(context.Background(), "")
	if len(entries) != 2 {
		t.Fatalf("dead-lettered %d, want 2", len(entries))
	}
	for _, e := range entries {
		if e.Sink != "bad" {
			t.Errorf("dead-lettered for %q, want bad", e.Sink)
		}
	}
}

func TestWatermarkWaitsForEveryFanOutDelivery(t *testing.T) {
	gate := make(chan struct{})
	fast := memory.New("fast", nil)
	slow := memory.New("slow", func(event.Event, int) error { <-gate; return nil })

	r, _ := router.New([]router.Route{{Pattern: "*", Sink: "fast"}, {Pattern: "*", Sink: "slow"}})
	p := New(Options{}, r, map[string]Target{
		"fast": {Sink: fast, Retry: fastRetry},
		"slow": {Sink: slow, Retry: fastRetry},
	}, &memStore{}, nil)
	p.Start(context.Background())
	t.Cleanup(p.Stop)

	submit(t, p, ev("a1", 1))
	p.Commit(10)
	waitFor(t, "fast delivery", func() bool { return len(fast.Delivered()) == 1 })

	if got := p.Ack(); got != 0 {
		t.Fatalf("ack = %d while the slow sink is still holding the event", got)
	}
	close(gate)
	waitFor(t, "watermark", func() bool { return p.Ack() == 10 })
}
