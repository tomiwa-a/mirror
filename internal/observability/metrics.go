package observability

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tomiwa-a/mirror/internal/event"
)

type SinkCounts struct {
	Published int64 `json:"published"`
	Failed    int64 `json:"failed"`
}

type Metrics struct {
	registry   *prometheus.Registry
	published  *prometheus.CounterVec
	failed     *prometheus.CounterVec
	latency    *prometheus.HistogramVec
	lag        *prometheus.GaugeVec
	dlqDepth   *prometheus.GaugeVec
	retained   prometheus.Gauge
	checkpoint prometheus.Gauge

	mu     sync.Mutex
	counts map[string]SinkCounts
}

func NewMetrics() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		counts:   map[string]SinkCounts{},
		published: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mirror_events_published_total", Help: "Events delivered to a sink.",
		}, []string{"sink", "type"}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mirror_events_failed_total", Help: "Events moved to the dead-letter store.",
		}, []string{"sink", "type", "reason"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "mirror_sink_latency_seconds", Help: "Duration of the final delivery attempt.",
			Buckets: prometheus.DefBuckets,
		}, []string{"sink"}),
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "mirror_lag_seconds", Help: "Now minus occurred_at of the last delivered event.",
		}, []string{"aggregate"}),
		dlqDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "mirror_dlq_depth", Help: "Dead-lettered events waiting for replay.",
		}, []string{"sink"}),
		retained: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "mirror_slot_retained_bytes", Help: "WAL the replication slot is holding back.",
		}),
		checkpoint: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "mirror_checkpoint_lsn", Help: "Last LSN confirmed to Postgres, as a number.",
		}),
	}
	m.registry.MustRegister(m.published, m.failed, m.latency, m.lag, m.dlqDepth, m.retained, m.checkpoint)
	return m
}

func (m *Metrics) Sent(sink string, ev event.Event, took time.Duration) {
	m.published.WithLabelValues(sink, ev.Type).Inc()
	m.latency.WithLabelValues(sink).Observe(took.Seconds())
	if !ev.OccurredAt.IsZero() {
		m.lag.WithLabelValues(ev.Aggregate).Set(time.Since(ev.OccurredAt).Seconds())
	}
	m.count(sink, func(c *SinkCounts) { c.Published++ })
}

func (m *Metrics) DeadLettered(sink string, ev event.Event, reason string) {
	m.failed.WithLabelValues(sink, ev.Type, reason).Inc()
	m.count(sink, func(c *SinkCounts) { c.Failed++ })
}

func (m *Metrics) count(sink string, update func(*SinkCounts)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counts[sink]
	update(&c)
	m.counts[sink] = c
}

func (m *Metrics) SetDLQDepth(depth map[string]int) {
	m.dlqDepth.Reset()
	for sink, n := range depth {
		m.dlqDepth.WithLabelValues(sink).Set(float64(n))
	}
}

func (m *Metrics) SetSlot(retainedBytes int64, confirmedLSN uint64) {
	m.retained.Set(float64(retainedBytes))
	m.checkpoint.Set(float64(confirmedLSN))
}

func (m *Metrics) Counts() map[string]SinkCounts {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]SinkCounts, len(m.counts))
	for k, v := range m.counts {
		out[k] = v
	}
	return out
}
