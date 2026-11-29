package bench

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/pipeline"
	"github.com/tomiwa-a/mirror/internal/router"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/source"
)

type noopSink struct{ delivered atomic.Int64 }

func (*noopSink) Name() string { return "noop" }
func (s *noopSink) Send(context.Context, event.Event) error {
	s.delivered.Add(1)
	return nil
}

type nullStore struct{}

func (nullStore) Put(context.Context, dlq.Entry) error              { return nil }
func (nullStore) List(context.Context, string) ([]dlq.Entry, error) { return nil, nil }
func (nullStore) Delete(context.Context, string, string) error      { return nil }
func (nullStore) Depth(context.Context) (map[string]int, error)     { return nil, nil }

// run pushes b.N events spread across the given number of lanes through the
// whole pipeline (routing, lanes, workers, watermark) into a no-op sink.
func run(b *testing.B, lanes int) {
	s := &noopSink{}
	r, err := router.New([]router.Route{{Pattern: "*", Sink: "noop"}})
	if err != nil {
		b.Fatal(err)
	}
	p := pipeline.New(pipeline.Options{}, r,
		map[string]pipeline.Target{"noop": {Sink: s, Retry: sink.Retry{MaxAttempts: 1}}}, nullStore{}, nil)
	p.Start(context.Background())
	defer p.Stop()

	keys := make([]string, lanes)
	for i := range keys {
		keys[i] = fmt.Sprintf("loan:%d", i)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ev := event.Event{ID: "e", Type: "loan.updated", Key: keys[i%lanes]}
		if err := p.Submit(ctx, ev); err != nil {
			b.Fatal(err)
		}
		if i%100 == 99 {
			p.Commit(source.Position(strconv.Itoa(i + 1)))
		}
	}
	p.Commit(source.Position(strconv.Itoa(b.N)))
	for s.delivered.Load() < int64(b.N) {
		time.Sleep(50 * time.Microsecond)
	}
}

func BenchmarkPipeline1Lane(b *testing.B)    { run(b, 1) }
func BenchmarkPipeline1kLanes(b *testing.B)  { run(b, 1_000) }
func BenchmarkPipeline10kLanes(b *testing.B) { run(b, 10_000) }
