package sink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"

	"gopkg.in/yaml.v3"

	"github.com/tomiwa-a/mirror/internal/event"
)

// Spec is one configured sink: its name and its own settings, with the keys
// every sink shares (type, retry options) already removed.
type Spec struct {
	Name     string
	Settings map[string]any
	Logger   *slog.Logger
}

// Decode fills v from the sink's settings and rejects keys v does not know,
// so a typo in a sink's config fails at startup, not silently.
func (s Spec) Decode(v any) error {
	raw, err := yaml.Marshal(s.Settings)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

type Registration struct {
	Validate    func(Spec) error
	New         func(ctx context.Context, spec Spec) (Sink, error)
	Retry       Retry
	Concurrency int // simultaneous sends; 0 means unlimited
}

// Filled by package init functions, like database/sql drivers, and read-only
// after startup.
var registry = map[string]Registration{}

func Register(typ string, r Registration) {
	if _, dup := registry[typ]; dup {
		panic("sink: duplicate registration for " + typ)
	}
	registry[typ] = r
}

func Lookup(typ string) (Registration, error) {
	if r, ok := registry[typ]; ok {
		return r, nil
	}
	return Registration{}, fmt.Errorf("unknown sink type %q (available: %v)", typ, Types())
}

func Types() []string {
	types := make([]string, 0, len(registry))
	for t := range registry {
		types = append(types, t)
	}
	slices.Sort(types)
	return types
}

type Closer interface{ Close() }

func Limit(s Sink, n int) Sink {
	if n <= 0 {
		return s
	}
	return &limited{Sink: s, slots: make(chan struct{}, n)}
}

type limited struct {
	Sink
	slots chan struct{}
}

func (l *limited) Send(ctx context.Context, ev event.Event) error {
	select {
	case l.slots <- struct{}{}:
		defer func() { <-l.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return l.Sink.Send(ctx, ev)
}

func (l *limited) Check(ctx context.Context) error {
	if c, ok := l.Sink.(Checker); ok {
		return c.Check(ctx)
	}
	return nil
}

func (l *limited) Close() {
	if c, ok := l.Sink.(Closer); ok {
		c.Close()
	}
}
