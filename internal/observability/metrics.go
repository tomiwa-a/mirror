package observability

import (
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/source"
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
	batchSize  *prometheus.HistogramVec
	flushes    *prometheus.CounterVec
	lag        *prometheus.GaugeVec
	dlqDepth   *prometheus.GaugeVec
	retained   prometheus.Gauge
	checkpoint prometheus.Gauge

	sourceRetained prometheus.Gauge
	sourceBehind   prometheus.Gauge
	purgeHeadroom  prometheus.Gauge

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
		batchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "mirror_batch_size", Help: "Events in each batch sent to a batching sink.",
			Buckets: prometheus.ExponentialBuckets(1, 4, 8),
		}, []string{"sink"}),
		flushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mirror_batch_flushes_total", Help: "Batches sent, by whether the size limit or the flush interval ended them.",
		}, []string{"sink", "reason"}),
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
	m.sourceRetained = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "mirror_source_retained_bytes", Help: "Change log the source holds back for Mirror.",
	})
	m.sourceBehind = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "mirror_source_behind_bytes", Help: "Bytes between Mirror's position and the end of the source's log.",
	})
	m.purgeHeadroom = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "mirror_source_purge_headroom_files", Help: "Log files that could still be purged before Mirror's position is lost (MySQL).",
	})
	m.registry.MustRegister(m.batchSize, m.flushes, m.sourceRetained, m.sourceBehind, m.purgeHeadroom, m.published, m.failed, m.latency, m.lag, m.dlqDepth, m.retained, m.checkpoint)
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

func (m *Metrics) Batch(sink string, size int, full bool, _ time.Duration) {
	reason := "interval"
	if full {
		reason = "size"
	}
	m.batchSize.WithLabelValues(sink).Observe(float64(size))
	m.flushes.WithLabelValues(sink, reason).Inc()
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

// SetSource publishes the source's own view. The Postgres-specific names stay
// so existing dashboards and alerts keep working.
func (m *Metrics) SetSource(kind string, st source.Stats) {
	if st.RetainedBytes >= 0 {
		m.sourceRetained.Set(float64(st.RetainedBytes))
	}
	if st.BehindBytes >= 0 {
		m.sourceBehind.Set(float64(st.BehindBytes))
	}
	if st.PurgeHeadroom >= 0 {
		m.purgeHeadroom.Set(float64(st.PurgeHeadroom))
	}
	if kind == "postgres" {
		m.retained.Set(float64(max(st.RetainedBytes, 0)))
		m.checkpoint.Set(float64(lsnNumber(string(st.Confirmed))))
	}
}

// lsnNumber turns a Postgres "X/Y" position into the number Postgres compares.
func lsnNumber(pos string) uint64 {
	hi, lo, ok := strings.Cut(pos, "/")
	if !ok {
		return 0
	}
	h, err1 := strconv.ParseUint(hi, 16, 32)
	l, err2 := strconv.ParseUint(lo, 16, 32)
	if err1 != nil || err2 != nil {
		return 0
	}
	return h<<32 | l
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
