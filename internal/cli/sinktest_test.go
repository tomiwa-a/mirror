package cli

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func webhookConfig(url string) string {
	return fmt.Sprintf(`
version: "1"
source:
  postgres:
    dsn: postgres://mirror:secret@localhost:5432/mirror
    slot: mirror_slot
    publication: mirror_pub
    tables: [public.mirror_outbox]
sinks:
  hooks:
    type: webhook
    url: %q
    secret: s
    max_attempts: 1
routes:
  - match: { event_type: "*" }
    sink: hooks
dlq:
  path: ./dlq.db
`, url)
}

func runCapture(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd := newRoot()
	cmd.SetArgs(args)
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	err := cmd.Execute()
	return out.String(), err
}

func TestSinkTestDoesNotPublishByDefault(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()

	out, err := runCapture(t, "sink", "test", "hooks", "-c", writeConfig(t, webhookConfig(srv.URL)))
	if err != nil {
		t.Fatalf("sink test: %v\n%s", err, out)
	}
	if hits.Load() != 0 {
		t.Fatal("sink test published without --send")
	}
	if !strings.Contains(out, "no connectivity check") {
		t.Fatalf("output should say the webhook has no check:\n%s", out)
	}
}

func TestSinkTestSendDeliversAMarkedProbe(t *testing.T) {
	var eventType atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		eventType.Store(r.Header.Get("X-Mirror-Event-Type"))
	}))
	defer srv.Close()

	out, err := runCapture(t, "sink", "test", "hooks", "--send", "-c", writeConfig(t, webhookConfig(srv.URL)))
	if err != nil {
		t.Fatalf("sink test --send: %v\n%s", err, out)
	}
	if got := eventType.Load(); got != "mirror.probe" {
		t.Fatalf("probe event type = %v", got)
	}
}

func TestSinkTestReportsARejectedProbe(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	if _, err := runCapture(t, "sink", "test", "hooks", "--send", "-c", writeConfig(t, webhookConfig(srv.URL))); err == nil {
		t.Fatal("a rejected probe must fail the command")
	}
}

func TestSinkTestUnknownSink(t *testing.T) {
	_, err := runCapture(t, "sink", "test", "nope", "-c", writeConfig(t, webhookConfig("http://x")))
	if err == nil || !strings.Contains(err.Error(), `no sink named "nope"`) {
		t.Fatalf("err = %v", err)
	}
}
