package memory_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/memory"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

// The memory sink runs the suite too, which proves the suite itself is sound.
func TestConformance(t *testing.T) {
	const (
		healthy = iota
		down
		rejecting
	)
	var mode atomic.Int32
	var current *memory.Sink
	poison := event.Event{ID: "poison", Type: "poison"}

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			mode.Store(healthy)
			current = memory.New("memory", func(ev event.Event, _ int) error {
				switch {
				case ev.Type == "poison":
					return sink.Permanent(errors.New("too large"))
				case mode.Load() == down:
					return errors.New("unavailable")
				case mode.Load() == rejecting:
					return sink.Permanent(errors.New("rejected"))
				}
				return nil
			})
			return current
		},
		Received: func(t *testing.T) []event.Event { return current.Delivered() },
		Down: func(t *testing.T) func() {
			mode.Store(down)
			return func() { mode.Store(healthy) }
		},
		Reject: func(t *testing.T) func() {
			mode.Store(rejecting)
			return func() { mode.Store(healthy) }
		},
		Poison: &poison,
	})
}
