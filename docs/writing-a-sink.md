# Writing a sink

A sink delivers events to one kind of destination. Mirror's core owns everything that makes delivery trustworthy: per-aggregate ordering, retries with backoff, the dead-letter store, the watermark that decides when Postgres may be told "done", metrics, and graceful shutdown. A sink owns only the conversation with one system.

```go
type Sink interface {
    Name() string
    Send(ctx context.Context, ev event.Event) error
}
```

Everything else is optional: `Check(ctx) error` (can we reach the destination?) and `Close()`.

## The contract

The pipeline's guarantees only hold if every sink keeps these rules. The conformance suite checks them.

1. **Block until the destination confirms.** `Send` returns nil only once the destination has durably accepted the event. Fire-and-forget breaks at-least-once: Mirror would tell Postgres an event is safe when it is not.
2. **Return a permanent error for anything that can never succeed.** Wrap it with `sink.Permanent(err)`: an oversize message, an invalid destination name, refused credentials. Permanent errors go straight to the dead-letter store instead of being retried. Everything else (timeouts, throttling, outages) is returned as a plain error and retried.
3. **Never hide an error.** Returning nil for an event you dropped loses it silently.
4. **Honour the context.** Return promptly when `ctx` is cancelled. Shutdown depends on it.
5. **Be safe for concurrent use.** Several lanes call `Send` at once. The core can cap this per sink with the `concurrency` option.
6. **Carry the identity through.** Deliver the whole event as JSON. Put `ev.ID` where the destination can deduplicate on it, and use `ev.Key` as the ordering key if the destination has one. Mirror sends the events of one key one at a time, in order, so you do not need to reorder anything.

Duplicates are expected after a crash. Do not try to prevent them in the sink; make the id available so consumers can.

## Steps

1. **Create a package** under `internal/sink/<name>`.
2. **Define your settings** as a struct and parse them with `spec.Decode`, which rejects unknown keys so typos fail at startup. Check required fields in the same function.
3. **Implement `Send`** following the contract.
4. **Register** in an `init` function with `sink.Register`. Provide `Validate` (checks settings without connecting) and `New` (connects), plus default retry options.
5. **Add one import line** to `internal/connectors/optional.go`. Nothing else in the core changes.
6. **Run the conformance suite** against your sink (see below).
7. **Add a page** to `docs/sinks/` with the delivery semantics and gotchas, and a compose service if the destination can run locally.

If adding a sink needs a change to the pipeline, router, watermark or dead-letter store, the interface is wrong. Open an issue instead.

## A complete example

This sink appends one JSON line per event to a file. It passes the full conformance suite.

```go
package linesink

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

type settings struct {
	Path string `yaml:"path"`
}

func parse(spec sink.Spec) (settings, error) {
	var s settings
	if err := spec.Decode(&s); err != nil {
		return s, err
	}
	if s.Path == "" {
		return s, errors.New("path is required")
	}
	return s, nil
}

type Sink struct {
	name string
	mu   sync.Mutex
	file *os.File
}

func (s *Sink) Name() string { return s.name }
func (s *Sink) Close()       { s.file.Close() }

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return sink.Permanent(err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.file.Write(append(line, '\n')); err != nil {
		return err
	}
	return s.file.Sync()
}

func init() {
	sink.Register("lines", sink.Registration{
		Validate: func(spec sink.Spec) error {
			_, err := parse(spec)
			return err
		},
		New: func(_ context.Context, spec sink.Spec) (sink.Sink, error) {
			s, err := parse(spec)
			if err != nil {
				return nil, err
			}
			f, err := os.OpenFile(s.Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
			if err != nil {
				return nil, err
			}
			return &Sink{name: spec.Name, file: f}, nil
		},
		Retry: sink.Retry{MaxAttempts: 3, Base: 100 * time.Millisecond, Max: time.Second},
	})
}
```

## Conformance suite

```go
func TestConformance(t *testing.T) {
    sinktest.Run(t, sinktest.Fixture{
        New:      func(t *testing.T) sink.Sink { /* a sink wired to a fresh, empty destination */ },
        Received: func(t *testing.T) []event.Event { /* everything the destination holds, in order */ },
    })
}
```

It checks that an event arrives intact, that order within a key is kept, that concurrent sends are safe, that a cancelled context is honoured, and that redelivery is accepted. Add the optional hooks to check more:

| Hook | Checks |
|---|---|
| `Down` | an unhealthy destination returns a retryable error, and the sink recovers |
| `Reject` | a refusal that will never succeed returns a permanent error |
| `Poison` | an event the destination can never accept returns a permanent error |

Tests that need a real destination should skip when its environment variable is unset, so `go test ./...` still works without it. See `internal/sink/kafka/conformance_test.go` for a real-broker example.

## Trying it

```bash
mirror validate mirror.yaml          # your settings are validated offline
mirror sink test <name>              # connects and checks the destination, publishes nothing
mirror sink test <name> --send       # also sends one marked probe event (type mirror.probe)
```
