package sqs

import (
	"strings"
	"testing"

	"github.com/tomiwa-a/mirror/internal/sink"
)

func TestParse(t *testing.T) {
	if _, err := parse(sink.Spec{Settings: map[string]any{"queue_url": "https://q"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := parse(sink.Spec{}); err == nil || !strings.Contains(err.Error(), "queue_url") {
		t.Errorf("missing queue_url: %v", err)
	}
	if _, err := parse(sink.Spec{Settings: map[string]any{"queue_url": "q", "regoin": "x"}}); err == nil {
		t.Error("a typo in a setting was accepted")
	}
}
