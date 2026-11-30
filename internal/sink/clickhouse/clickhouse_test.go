package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"

	ch "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

func TestParse(t *testing.T) {
	s, err := parse(sink.Spec{Settings: map[string]any{"dsn": "clickhouse://h:9000/db"}})
	if err != nil || s.Table != "mirror_events" {
		t.Fatalf("defaults: %+v, %v", s, err)
	}
	if _, err := parse(sink.Spec{}); err == nil || !strings.Contains(err.Error(), "dsn") {
		t.Errorf("missing dsn: %v", err)
	}
	if _, err := parse(sink.Spec{Settings: map[string]any{"dsn": "x", "tabel": "y"}}); err == nil {
		t.Error("a typo in a setting was accepted")
	}
}

func TestClassify(t *testing.T) {
	retry := []error{
		errors.New("connection refused"),
		&ch.Exception{Code: 60, Message: "unknown table"},
		&ch.Exception{Code: 516, Message: "authentication failed"},
		&ch.Exception{Code: 202, Message: "too many simultaneous queries"},
	}
	for _, err := range retry {
		if sink.IsPermanent(classify(err)) {
			t.Errorf("%v should be retried", err)
		}
	}
	if !sink.IsPermanent(classify(&ch.Exception{Code: 53, Message: "type mismatch"})) {
		t.Error("a rejected row should be permanent")
	}
	if classify(nil) != nil {
		t.Error("nil stays nil")
	}
}

func TestTokenIsStableAndOrderSensitive(t *testing.T) {
	a := []event.Event{{ID: "1"}, {ID: "2"}}
	b := []event.Event{{ID: "2"}, {ID: "1"}}
	if token(a) != token([]event.Event{{ID: "1"}, {ID: "2"}}) {
		t.Error("the same events must give the same token")
	}
	if token(a) == token(b) || token(a) == token(a[:1]) {
		t.Error("different batches must give different tokens")
	}
}

func TestOversizeEventIsPermanent(t *testing.T) {
	s := &Sink{max: 10}
	err := s.SendBatch(context.Background(), []event.Event{{ID: "x", Payload: []byte(strings.Repeat("a", 11))}})
	if !sink.IsPermanent(err) {
		t.Fatalf("err = %v, want permanent", err)
	}
}
