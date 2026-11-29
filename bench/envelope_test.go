package bench

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
)

func BenchmarkEnvelopeMarshal(b *testing.B) {
	ev := event.Event{
		ID:          "0f3c9b1e-6a4d-4c1e-9f2a-7d5e8c1b3a90",
		Version:     event.Version,
		Source:      "postgres",
		Table:       "public.mirror_outbox",
		Op:          event.OpInsert,
		Key:         "loan:8f2a1c",
		Aggregate:   "loan",
		AggregateID: "8f2a1c",
		Type:        "loan.approved",
		Payload:     json.RawMessage(`{"amount_cents":250000,"currency":"NGN"}`),
		OccurredAt:  time.Date(2026, 11, 29, 10, 12, 3, 412000000, time.UTC),
		LSN:         "0/16B3748",
		TxID:        48213,
	}

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := json.Marshal(ev); err != nil {
			b.Fatal(err)
		}
	}
}
