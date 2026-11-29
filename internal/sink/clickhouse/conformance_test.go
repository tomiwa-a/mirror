package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

// Needs ClickHouse: CLICKHOUSE_DSN=clickhouse://mirror:mirror@localhost:9002/mirror
// (docker compose --profile clickhouse up -d --wait clickhouse).
func TestConformance(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_DSN to run the ClickHouse conformance suite")
	}
	ctx := context.Background()
	poison := event.Event{ID: "poison", Type: "loan.updated", Payload: json.RawMessage(`"` + strings.Repeat("x", 2<<20) + `"`)}

	var table string
	var admin *Sink

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			table = fmt.Sprintf("conformance_%d", time.Now().UnixNano())
			s, err := newSink(ctx, "clickhouse", settings{DSN: dsn, Table: table, MaxPayloadBytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Setup(ctx); err != nil {
				t.Fatal(err)
			}
			admin = s
			t.Cleanup(func() {
				_ = s.conn.Exec(ctx, "DROP TABLE IF EXISTS "+quote(table))
				s.Close()
			})
			return s
		},
		Received:           func(t *testing.T) []event.Event { return readAll(t, admin, table) },
		OrderNotObservable: "a batching sink does not keep per-key order",
		Poison:             &poison,
	})
}

func readAll(t *testing.T, s *Sink, table string) []event.Event {
	t.Helper()
	rows, err := s.conn.Query(context.Background(),
		"SELECT id, version, source, `table`, op, key, aggregate, aggregate_id, type, payload, occurred_at, lsn, txid FROM "+quote(table)+" FINAL")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var out []event.Event
	for rows.Next() {
		var ev event.Event
		var version uint8
		var op, payload string
		if err := rows.Scan(&ev.ID, &version, &ev.Source, &ev.Table, &op, &ev.Key, &ev.Aggregate, &ev.AggregateID,
			&ev.Type, &payload, &ev.OccurredAt, &ev.LSN, &ev.TxID); err != nil {
			t.Fatal(err)
		}
		ev.Version, ev.Op, ev.Payload = int(version), event.Op(op), json.RawMessage(payload)
		out = append(out, ev)
	}
	return out
}
