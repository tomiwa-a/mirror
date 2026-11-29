package bench

import (
	"io"
	"log/slog"
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
	"github.com/tomiwa-a/mirror/test/fixtures"
)

func BenchmarkDecodeInsert(b *testing.B) {
	d := postgres.NewDecoder(postgres.Config{
		Tables:  []string{"public.mirror_outbox"},
		Columns: config.DefaultColumns(),
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	relation := fixtures.Relation(1, "public", "mirror_outbox",
		fixtures.Column{Name: "id", OID: 2950, Key: true},
		fixtures.Column{Name: "aggregate", OID: 25},
		fixtures.Column{Name: "aggregate_id", OID: 25},
		fixtures.Column{Name: "event_type", OID: 25},
		fixtures.Column{Name: "payload", OID: 3802},
		fixtures.Column{Name: "created_at", OID: 1184},
	)
	insert := fixtures.Insert(1,
		fixtures.Text("0f3c9b1e-6a4d-4c1e-9f2a-7d5e8c1b3a90"),
		fixtures.Text("loan"),
		fixtures.Text("8f2a1c"),
		fixtures.Text("loan.approved"),
		fixtures.Text(`{"amount_cents":250000,"currency":"NGN"}`),
		fixtures.Text("2026-11-29 10:12:03.412+00"),
	)

	if _, err := d.Decode(relation, 1); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(insert)))
	for b.Loop() {
		if _, err := d.Decode(insert, pglogrepl.LSN(0x16B3748)); err != nil {
			b.Fatal(err)
		}
	}
}
