package router

import "testing"

func TestMatchFirstWins(t *testing.T) {
	r, err := New([]Route{
		{Pattern: "loan.*", Sink: "events"},
		{Pattern: "loan.approved", Sink: "hooks"},
		{Pattern: "*", Sink: "fallback"},
	})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		eventType string
		want      string
	}{
		{"loan.approved", "events"},
		{"order.placed", "fallback"},
	}
	for _, tt := range tests {
		got, ok := r.Match(tt.eventType)
		if !ok || got != tt.want {
			t.Errorf("Match(%q) = %q, %v; want %q, true", tt.eventType, got, ok, tt.want)
		}
	}
}

func TestMatchNone(t *testing.T) {
	r, err := New([]Route{{Pattern: "loan.*", Sink: "events"}})
	if err != nil {
		t.Fatal(err)
	}
	if sink, ok := r.Match("order.placed"); ok {
		t.Fatalf("unexpected match: %q", sink)
	}
}

func TestNewRejectsBadPattern(t *testing.T) {
	if _, err := New([]Route{{Pattern: "[", Sink: "events"}}); err == nil {
		t.Fatal("expected error for malformed pattern")
	}
}
