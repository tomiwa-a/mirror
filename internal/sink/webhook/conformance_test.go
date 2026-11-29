package webhook

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

func TestConformance(t *testing.T) {
	var status atomic.Int32 // 0 means healthy
	var mu sync.Mutex
	var received []event.Event

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			status.Store(0)
			mu.Lock()
			received = nil
			mu.Unlock()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if code := status.Load(); code != 0 {
					w.WriteHeader(int(code))
					return
				}
				var ev event.Event
				if json.NewDecoder(r.Body).Decode(&ev) == nil {
					mu.Lock()
					received = append(received, ev)
					mu.Unlock()
				}
			}))
			t.Cleanup(srv.Close)
			return New(Config{Name: "hooks", URL: srv.URL, Secret: "s", Timeout: 2 * time.Second})
		},
		Received: func(t *testing.T) []event.Event {
			mu.Lock()
			defer mu.Unlock()
			return append([]event.Event(nil), received...)
		},
		Down: func(t *testing.T) func() {
			status.Store(http.StatusServiceUnavailable)
			return func() { status.Store(0) }
		},
		Reject: func(t *testing.T) func() {
			status.Store(http.StatusBadRequest)
			return func() { status.Store(0) }
		},
	})
}
