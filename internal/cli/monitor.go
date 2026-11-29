package cli

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/pipeline"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

const pollInterval = 2 * time.Second

// monitor samples the slot, the dead-letter store, and sink health. Ready only
// when the slot has a consumer attached and every sink is reachable.
type monitor struct {
	client  *postgres.Client
	store   dlq.Store
	metrics *observability.Metrics
	targets map[string]pipeline.Target
	logger  *slog.Logger
	ready   atomic.Bool
}

func (m *monitor) Ready() bool { return m.ready.Load() }

func (m *monitor) run(ctx context.Context) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		m.poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *monitor) poll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	ready := false
	if stats, err := m.client.SlotStats(ctx); err != nil {
		m.logger.Warn("slot stats failed; reconnecting", "error", err)
		if rerr := m.client.ReconnectDB(ctx); rerr != nil {
			m.logger.Warn("reconnect failed", "error", rerr)
		}
	} else {
		m.metrics.SetSlot(stats.RetainedBytes, uint64(stats.ConfirmedFlush))
		ready = stats.Active
	}

	if depth, err := m.store.Depth(ctx); err != nil {
		m.logger.Warn("dead-letter depth failed", "error", err)
	} else {
		m.metrics.SetDLQDepth(depth)
	}

	for name, t := range m.targets {
		if c, ok := t.Sink.(sink.Checker); ok {
			if err := c.Check(ctx); err != nil {
				m.logger.Warn("sink unhealthy", "sink", name, "error", err)
				ready = false
			}
		}
	}
	m.ready.Store(ready)
}
