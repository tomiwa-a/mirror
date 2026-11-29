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
)

type batchSink struct {
	mu      sync.Mutex
	batches [][]string
	reject  func([]event.Event) error
}

func (b *batchSink) Name() string                            { return "mem" }
func (b *batchSink) Send(context.Context, event.Event) error { return errors.New("batch sink") }

func (b *batchSink) SendBatch(_ context.Context, evs []event.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reject != nil {
		if err := b.reject(evs); err != nil {
			return err
		}
	}
	ids := make([]string, len(evs))
	for i, e := range evs {
		ids[i] = e.ID
	}
	b.batches = append(b.batches, ids)
	return nil
}

func (b *batchSink) sent() (batches, events int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ids := range b.batches {
		events += len(ids)
	}
	return len(b.batches), events
}

func startBatch(t *testing.T, s *batchSink, batch Batch, store dlq.Store) *Pipeline {
	t.Helper()
	r, _ := router.New([]router.Route{{Pattern: "*", Sink: "mem"}})
	p := New(Options{}, r, map[string]Target{"mem": {Sink: s, Retry: fastRetry, Batch: &batch}}, store, nil)
	p.Start(context.Background())
	t.Cleanup(p.Stop)
	return p
}

func TestBatchFlushesAtSize(t *testing.T) {
	s := &batchSink{}
	p := startBatch(t, s, Batch{Size: 10, Interval: time.Hour}, &memStore{})

	for i := range 25 {
		submit(t, p, ev(fmt.Sprintf("a%d", i), i))
	}
	waitFor(t, "two full batches", func() bool { b, _ := s.sent(); return b == 2 })

	if _, n := s.sent(); n != 20 {
		t.Fatalf("sent %d events, want 20; the last 5 wait for the interval", n)
	}
}

func TestBatchFlushesAtInterval(t *testing.T) {
	s := &batchSink{}
	p := startBatch(t, s, Batch{Size: 1000, Interval: 20 * time.Millisecond}, &memStore{})

	submit(t, p, ev("a", 1), ev("b", 2), ev("c", 3))
	waitFor(t, "the interval flush", func() bool { _, n := s.sent(); return n == 3 })
}

func TestBatchWatermarkWaitsForTheBatch(t *testing.T) {
	s := &batchSink{}
	p := startBatch(t, s, Batch{Size: 1000, Interval: 50 * time.Millisecond}, &memStore{})

	submit(t, p, ev("a", 1), ev("b", 2))
	p.Commit("100")
	if got := p.Ack(); got != "" {
		t.Fatalf("acked %q before the batch was confirmed", got)
	}
	waitFor(t, "watermark", func() bool { return p.Ack() == "100" })
}

func TestBatchIsolatesPoisonEvent(t *testing.T) {
	s := &batchSink{reject: func(evs []event.Event) error {
		for _, e := range evs {
			if e.ID == "bad-7" {
				return sink.Permanent(errors.New("cannot be stored"))
			}
		}
		return nil
	}}
	store := &memStore{}
	p := startBatch(t, s, Batch{Size: 16, Interval: time.Hour}, store)

	for i := range 16 {
		id := fmt.Sprintf("good-%d", i)
		if i == 7 {
			id = "bad-7"
		}
		e := ev("x", i)
		e.ID = id
		submit(t, p, e)
	}
	p.Commit("16")
	waitFor(t, "watermark", func() bool { return p.Ack() == "16" })

	entries, _ := store.List(context.Background(), "")
	if len(entries) != 1 || entries[0].Event.ID != "bad-7" {
		t.Fatalf("dead letters = %+v, want only bad-7", entries)
	}
	if _, n := s.sent(); n != 15 {
		t.Fatalf("%d good events landed, want 15", n)
	}
}

func TestBatchRetriesWholeOnTransientFailure(t *testing.T) {
	failures := 2
	s := &batchSink{reject: func([]event.Event) error {
		if failures > 0 {
			failures--
			return errors.New("temporarily down")
		}
		return nil
	}}
	store := &memStore{}
	p := startBatch(t, s, Batch{Size: 5, Interval: time.Hour}, store)

	for i := range 5 {
		submit(t, p, ev("a", i))
	}
	p.Commit("5")
	waitFor(t, "watermark", func() bool { return p.Ack() == "5" })

	if b, n := s.sent(); b != 1 || n != 5 {
		t.Fatalf("%d batches with %d events, want one batch of 5", b, n)
	}
	if entries, _ := store.List(context.Background(), ""); len(entries) != 0 {
		t.Fatalf("dead-lettered %d events after a recoverable failure", len(entries))
	}
}
