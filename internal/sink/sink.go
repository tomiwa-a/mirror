package sink

import (
	"context"

	"github.com/tomiwa-a/mirror/internal/event"
)

type Sink interface {
	Name() string
	Send(ctx context.Context, ev event.Event) error
}
