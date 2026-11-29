package nats

import (
	"encoding/json"
	"testing"

	"github.com/tomiwa-a/mirror/internal/event"
)

func TestMessage(t *testing.T) {
	ev := event.Event{ID: "evt-1", Type: "loan.approved", Key: "loan:8f2a1c", Payload: []byte(`{"a":1}`)}

	msg, err := message("events", ev)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Subject != "events.loan.approved" {
		t.Errorf("subject = %q", msg.Subject)
	}
	if msg.Header.Get("Nats-Msg-Id") != "evt-1" {
		t.Errorf("msg id = %q", msg.Header.Get("Nats-Msg-Id"))
	}
	if msg.Header.Get("X-Mirror-Key") != "loan:8f2a1c" {
		t.Errorf("key = %q", msg.Header.Get("X-Mirror-Key"))
	}

	var got event.Event
	if err := json.Unmarshal(msg.Data, &got); err != nil || got.ID != "evt-1" {
		t.Errorf("body round trip: %+v, %v", got, err)
	}
}

func TestMessageRejectsBadSubjects(t *testing.T) {
	for _, typ := range []string{"", "loan approved", "loan.*", "loan.>", "loan..x", ".loan", "loan."} {
		if _, err := message("events", event.Event{ID: "x", Type: typ}); err == nil {
			t.Errorf("type %q accepted", typ)
		}
	}
}
