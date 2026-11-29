package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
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
	m.SetSlot(1024, 42)

	_, body := get(NewHandler(m, func() bool { return true }, func() any { return nil }), "/metrics")
	for _, want := range []string{
		`mirror_events_published_total{sink="events",type="loan.approved"} 1`,
		`mirror_events_failed_total{reason="exhausted",sink="hooks",type="loan.approved"} 1`,
		`mirror_dlq_depth{sink="hooks"} 3`,
		`mirror_slot_retained_bytes 1024`,
		`mirror_checkpoint_lsn 42`,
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
