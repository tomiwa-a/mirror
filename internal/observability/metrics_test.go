package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/source"
)

func get(h http.Handler, path string) (int, string) {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code, rec.Body.String()
}

func TestReadyz(t *testing.T) {
	ready := false
	h := NewHandler(NewMetrics(), func() bool { return ready }, func() any { return nil })

	if code, _ := get(h, "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("not ready: code = %d", code)
	}
	ready = true
	if code, _ := get(h, "/readyz"); code != http.StatusOK {
		t.Fatalf("ready: code = %d", code)
	}
	if code, body := get(h, "/healthz"); code != http.StatusOK || !strings.Contains(body, `"ok"`) {
		t.Fatalf("healthz: %d %s", code, body)
	}
}

func TestMetricsExposition(t *testing.T) {
	m := NewMetrics()
	ev := event.Event{Type: "loan.approved", Aggregate: "loan", OccurredAt: time.Now().Add(-2 * time.Second)}
	m.Sent("events", ev, 5*time.Millisecond)
	m.DeadLettered("hooks", ev, "exhausted")
	m.SetDLQDepth(map[string]int{"hooks": 3})
	m.SetSource("postgres", source.Stats{RetainedBytes: 1024, BehindBytes: 7, PurgeHeadroom: -1, Confirmed: "0/2A"})

	_, body := get(NewHandler(m, func() bool { return true }, func() any { return nil }), "/metrics")
	for _, want := range []string{
		`mirror_events_published_total{sink="events",type="loan.approved"} 1`,
		`mirror_events_failed_total{reason="exhausted",sink="hooks",type="loan.approved"} 1`,
		`mirror_dlq_depth{sink="hooks"} 3`,
		`mirror_slot_retained_bytes 1024`,
		`mirror_checkpoint_lsn 42`,
		`mirror_source_retained_bytes 1024`,
		`mirror_source_behind_bytes 7`,
		`mirror_sink_latency_seconds_count{sink="events"} 1`,
		`mirror_lag_seconds{aggregate="loan"}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}

	counts := m.Counts()
	if counts["events"].Published != 1 || counts["hooks"].Failed != 1 {
		t.Errorf("counts = %+v", counts)
	}
}

func TestLSNNumber(t *testing.T) {
	tests := map[string]uint64{"0/2A": 42, "1/0": 1 << 32, "0/19BEF88": 0x19BEF88, "garbage": 0, "": 0}
	for in, want := range tests {
		if got := lsnNumber(in); got != want {
			t.Errorf("lsnNumber(%q) = %d, want %d", in, got, want)
		}
	}
}
