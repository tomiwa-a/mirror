package router

import (
	"slices"
	"testing"
)

func TestMatchFansOutInConfigOrder(t *testing.T) {
	r, err := New([]Route{
		{Pattern: "loan.*", Sink: "events"},
		{Pattern: "loan.approved", Sink: "hooks"},
		{Pattern: "*", Sink: "audit"},
		{Pattern: "loan.*", Sink: "events"},
	})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		eventType string
		want      []string
	}{
		{"loan.approved", []string{"events", "hooks", "audit"}},
		{"loan.created", []string{"events", "audit"}},
		{"order.placed", []string{"audit"}},
	}
	for _, tt := range tests {
		if got := r.Match(tt.eventType); !slices.Equal(got, tt.want) {
			t.Errorf("Match(%q) = %v, want %v", tt.eventType, got, tt.want)
		}
	}
}

func TestMatchNone(t *testing.T) {
	r, err := New([]Route{{Pattern: "loan.*", Sink: "events"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Match("order.placed"); len(got) != 0 {
		t.Fatalf("unexpected match: %v", got)
	}
}

func TestNewRejectsBadPattern(t *testing.T) {
	if _, err := New([]Route{{Pattern: "[", Sink: "events"}}); err == nil {
		t.Fatal("expected error for malformed pattern")
	}
}
