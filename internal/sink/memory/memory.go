// Package memory is a sink for tests with scriptable failures.
package memory

import (
	"context"
	"sync"

	"github.com/tomiwa-a/mirror/internal/event"
)

// Fail decides the outcome of an attempt; a nil return delivers the event.
type Fail func(ev event.Event, attempt int) error

type Sink struct {
	name string
	fail Fail

	mu        sync.Mutex
	delivered []event.Event
	attempts  map[string]int
}

func New(name string, fail Fail) *Sink {
	return &Sink{name: name, fail: fail, attempts: map[string]int{}}
}

func (s *Sink) Name() string { return s.name }

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.attempts[ev.ID]++
	attempt := s.attempts[ev.ID]
	s.mu.Unlock()

	if s.fail != nil {
		if err := s.fail(ev, attempt); err != nil {
			return err
		}
	}

	s.mu.Lock()
	s.delivered = append(s.delivered, ev)
	s.mu.Unlock()
	return nil
}

func (s *Sink) Delivered() []event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]event.Event(nil), s.delivered...)
}

func (s *Sink) Attempts(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[id]
}
