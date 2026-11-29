package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

var testEvent = event.Event{ID: "evt-1", Type: "invoice.paid", Payload: []byte(`{"a":1}`)}

func newSink(url string) *Sink {
	s := New(Config{Name: "hooks", URL: url, Secret: "s3cret", Timeout: time.Second})
	s.now = func() time.Time { return time.Unix(1700000000, 0) }
	return s
}

func TestSendSignsRequest(t *testing.T) {
	var got *http.Request
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		body = make([]byte, r.ContentLength)
		r.Body.Read(body)
	}))
	defer srv.Close()

	if err := newSink(srv.URL).Send(context.Background(), testEvent); err != nil {
		t.Fatal(err)
	}

	if got.Header.Get("X-Mirror-Event-Id") != "evt-1" || got.Header.Get("X-Mirror-Event-Type") != "invoice.paid" {
		t.Errorf("headers: %v", got.Header)
	}
	ts := got.Header.Get("X-Mirror-Timestamp")
	if ts != "1700000000" {
		t.Errorf("timestamp = %q", ts)
	}
	if want := Sign("s3cret", ts, body); got.Header.Get("X-Mirror-Signature") != want {
		t.Errorf("signature = %q, want %q", got.Header.Get("X-Mirror-Signature"), want)
	}
	if Sign("other", ts, body) == Sign("s3cret", ts, body) {
		t.Error("signature does not depend on the secret")
	}
}

func TestStatusClassification(t *testing.T) {
	tests := []struct {
		status        int
		wantErr       bool
		wantPermanent bool
	}{
		{200, false, false},
		{204, false, false},
		{500, true, false},
		{503, true, false},
		{429, true, false},
		{408, true, false},
		{400, true, true},
		{404, true, true},
		{302, true, true},
	}
	for _, tt := range tests {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tt.status == 302 {
				w.Header().Set("Location", "/elsewhere")
			}
			w.WriteHeader(tt.status)
		}))
		err := newSink(srv.URL).Send(context.Background(), testEvent)
		srv.Close()

		if (err != nil) != tt.wantErr || sink.IsPermanent(err) != tt.wantPermanent {
			t.Errorf("status %d: err=%v permanent=%v", tt.status, err, sink.IsPermanent(err))
		}
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer target.Close()
	redirector := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
	defer redirector.Close()

	if err := newSink(redirector.URL).Send(context.Background(), testEvent); err == nil {
		t.Fatal("redirect was treated as success")
	}
	if hits.Load() != 0 {
		t.Fatal("redirect target was contacted")
	}
}

func TestTimeoutIsRetryable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(200 * time.Millisecond)
	}))
	defer srv.Close()

	s := newSink(srv.URL)
	s.client.Timeout = 20 * time.Millisecond
	err := s.Send(context.Background(), testEvent)
	if err == nil || sink.IsPermanent(err) {
		t.Fatalf("err = %v, want a retryable error", err)
	}
}

func TestConcurrencyIsLimited(t *testing.T) {
	var mu sync.Mutex
	var active, peak int
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		active++
		peak = max(peak, active)
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
	}))
	defer srv.Close()

	s := New(Config{Name: "hooks", URL: srv.URL, Secret: "x", Timeout: time.Second, Concurrency: 2})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Send(context.Background(), testEvent)
		}()
	}
	wg.Wait()

	if peak > 2 {
		t.Fatalf("peak concurrency = %d, want <= 2", peak)
	}
}
