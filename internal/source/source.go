// Package source is the port a database adapter implements: Postgres and MySQL
// each read their own change log and report it through the same interface.
package source

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/strictyaml"
)

// Position marks a place in a source's change log. Only the source that made
// it can interpret it; everyone else just hands it back.
type Position string

// ErrFatal marks a failure reconnecting cannot fix, such as a malformed
// message. Sources wrap it so the runner stops instead of retrying forever.
var ErrFatal = errors.New("unrecoverable source error")

type Check struct {
	Name   string
	OK     bool
	Warn   bool
	Detail string
}

func Failed(checks []Check) bool {
	for _, c := range checks {
		if !c.OK && !c.Warn {
			return true
		}
	}
	return false
}

// Handler receives decoded events. Commit marks a transaction boundary and Ack
// reports the latest position that is safe to confirm to the source.
type Handler interface {
	Submit(ctx context.Context, ev event.Event) error
	Commit(pos Position)
	Ack() Position
}

type StartOptions struct {
	// Understand lets a first run begin over an outbox that already has rows,
	// which will never be published.
	Understand bool
}

type Stats struct {
	Started        bool // resume state exists: a replication slot, a saved checkpoint
	Streaming      bool
	StreamingKnown bool // false when asked from a process that is not streaming
	Confirmed      Position
	Latest         Position
	BehindBytes    int64 // -1 when unknown
	RetainedBytes  int64 // log the source holds back for us; -1 when unknown
	PurgeHeadroom  int64 // files left before our position is purged; -1 when not applicable
	Detail         map[string]string
}

type Source interface {
	Kind() string
	Preflight(ctx context.Context) ([]Check, error)
	// Start prepares resume state on a first run and returns where to read from.
	Start(ctx context.Context, opts StartOptions) (Position, error)
	// Stream delivers events to h until ctx ends or the stream fails. The source
	// owns its checkpoint: it persists h.Ack() however its database requires.
	Stream(ctx context.Context, from Position, h Handler) error
	// Reconnect re-establishes the connections after a failure and returns the
	// position to resume from. Callers retry it with backoff.
	Reconnect(ctx context.Context) (Position, error)
	Stats(ctx context.Context) (Stats, error)
	Close(ctx context.Context) error
}

type Outbox struct {
	Table   string // empty means the source's default
	Columns map[string]string
}

type Checkpoint struct {
	Path     string
	Interval time.Duration
}

// Spec is one configured source: its own settings plus what every source shares.
type Spec struct {
	Settings   map[string]any
	Outbox     Outbox
	Checkpoint Checkpoint
	Logger     *slog.Logger
}

func (s Spec) Decode(v any) error { return strictyaml.Decode(s.Settings, v) }

type InitResult struct {
	Config  string // a starter config file
	Summary []string
}

type Registration struct {
	Validate func(Spec) error
	New      func(ctx context.Context, spec Spec) (Source, error)
	// Init creates the outbox (and whatever else the source needs) using an
	// administrative connection, and returns a starter config.
	Init func(ctx context.Context, dsn string) (InitResult, error)
}

// Filled by package init functions, like database/sql drivers, and read-only
// after startup.
var registry = map[string]Registration{}

func Register(kind string, r Registration) {
	if _, dup := registry[kind]; dup {
		panic("source: duplicate registration for " + kind)
	}
	registry[kind] = r
}

func Lookup(kind string) (Registration, error) {
	if r, ok := registry[kind]; ok {
		return r, nil
	}
	return Registration{}, fmt.Errorf("unknown source type %q (available: %v)", kind, Kinds())
}

func Kinds() []string {
	kinds := make([]string, 0, len(registry))
	for k := range registry {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	return kinds
}
