package dlq

import (
	"context"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
)

type Entry struct {
	Event    event.Event
	Sink     string
	Error    string
	Attempts int
	FailedAt time.Time
}

type Store interface {
	Put(ctx context.Context, entry Entry) error
	List(ctx context.Context, sink string) ([]Entry, error)
	Delete(ctx context.Context, eventID, sink string) error
	// Depth returns the number of dead-lettered events per sink.
	Depth(ctx context.Context) (map[string]int, error)
}
