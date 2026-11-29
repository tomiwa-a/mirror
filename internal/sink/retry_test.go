package sink

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestBackoffIsBounded(t *testing.T) {
	r := Retry{MaxAttempts: 8, Base: 10 * time.Millisecond, Max: 100 * time.Millisecond}
	for attempt := 1; attempt <= 12; attempt++ {
		limit := min(r.Base<<(attempt-1), r.Max)
		for range 50 {
			if d := r.Backoff(attempt); d <= 0 || d > limit {
				t.Fatalf("attempt %d: delay %s outside (0, %s]", attempt, d, limit)
			}
		}
	}
}

func TestPermanent(t *testing.T) {
	base := errors.New("rejected")
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"plain", base, false},
		{"permanent", Permanent(base), true},
		{"wrapped", fmt.Errorf("send: %w", Permanent(base)), true},
	}
	for _, tt := range tests {
		if got := IsPermanent(tt.err); got != tt.want {
			t.Errorf("%s: IsPermanent = %v, want %v", tt.name, got, tt.want)
		}
	}
	if !errors.Is(Permanent(base), base) {
		t.Error("Permanent must unwrap to the original error")
	}
}
