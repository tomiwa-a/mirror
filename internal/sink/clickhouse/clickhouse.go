// Package clickhouse inserts events into a ClickHouse table in batches.
//
// Delivery is at-least-once. The table is a ReplacingMergeTree keyed by event
// id, so a replayed event collapses into one row; each insert also carries a
// deduplication token derived from its event ids, which drops an exact retry
// of the same batch before it is even written.
package clickhouse

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

type Sink struct {
	name  string
	conn  driver.Conn
	table string
	max   int
}

func newSink(ctx context.Context, name string, s settings) (*Sink, error) {
	opts, err := ch.ParseDSN(s.DSN)
	if err != nil {
		return nil, fmt.Errorf("dsn: %w", err)
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, err
	}
	return &Sink{name: name, conn: conn, table: s.Table, max: s.MaxPayloadBytes}, nil
}

const columns = "id, version, source, `table`, op, key, aggregate, aggregate_id, type, payload, occurred_at, lsn, txid"

func (s *Sink) Name() string { return s.name }

func (s *Sink) Close() { _ = s.conn.Close() }

func (s *Sink) Check(ctx context.Context) error {
	if err := s.conn.Ping(ctx); err != nil {
		return err
	}
	var n uint64
	query := "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = ?"
	if err := s.conn.QueryRow(ctx, query, s.table).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("table %s does not exist: run `mirror sink setup %s`", s.table, s.name)
	}
	return nil
}

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	return s.SendBatch(ctx, []event.Event{ev})
}

func (s *Sink) SendBatch(ctx context.Context, evs []event.Event) error {
	for _, ev := range evs {
		if len(ev.Payload) > s.max {
			return sink.Permanent(fmt.Errorf("event %s: payload is %d bytes, over max_payload_bytes (%d)", ev.ID, len(ev.Payload), s.max))
		}
	}

	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"insert_deduplication_token": token(evs)}))
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO "+quote(s.table)+" ("+columns+")")
	if err != nil {
		return classify(err)
	}
	for _, ev := range evs {
		err := batch.Append(
			ev.ID, uint8(ev.Version), ev.Source, ev.Table, string(ev.Op), ev.Key,
			ev.Aggregate, ev.AggregateID, ev.Type, string(ev.Payload),
			ev.OccurredAt.UTC(), ev.LSN, ev.TxID,
		)
		if err != nil {
			_ = batch.Abort()
			return classify(err)
		}
	}
	return classify(batch.Send())
}

// token is the same for the same group of events, so ClickHouse can recognise
// a retried insert. A group that is cut differently after a restart gets a
// different token and is collapsed by the table instead.
func token(evs []event.Event) string {
	h := sha256.New()
	for _, ev := range evs {
		h.Write([]byte(ev.ID))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// classify separates what retrying can fix from what it cannot. A missing
// table or a wrong password is the operator's to fix, so those are retried
// rather than dead-lettering a whole stream; only a rejected row is permanent.
func classify(err error) error {
	if err == nil {
		return nil
	}
	var exc *ch.Exception
	if !errors.As(err, &exc) {
		return err
	}
	if rejectsData[exc.Code] {
		return sink.Permanent(err)
	}
	return err
}

// Codes meaning the server read the data and refused it.
var rejectsData = map[int32]bool{
	6:   true, // CANNOT_PARSE_TEXT
	26:  true, // CANNOT_PARSE_QUOTED_STRING
	27:  true, // CANNOT_PARSE_INPUT_ASSERTION_FAILED
	41:  true, // CANNOT_PARSE_DATETIME
	53:  true, // TYPE_MISMATCH
	69:  true, // ARGUMENT_OUT_OF_BOUND
	117: true, // INCORRECT_DATA
	321: true, // VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
	473: true, // CANNOT_PARSE_UUID
}

func quote(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

// Setup creates the table if it does not exist and returns the statement it ran.
func (s *Sink) Setup(ctx context.Context) (string, error) {
	ddl := createTable(s.table)
	return ddl, s.conn.Exec(ctx, ddl)
}

// ReplacingMergeTree keeps one row per id, so replays and duplicates collapse
// at merge time; reads that need exact counts before a merge add FINAL.
// Partitioning by month keeps merges small; a replay has the same occurred_at,
// so a duplicate always lands in the same partition as its original.
func createTable(table string) string {
	return "CREATE TABLE IF NOT EXISTS " + quote(table) + ` (
    id String,
    version UInt8,
    source LowCardinality(String),
    ` + "`table`" + ` String,
    op LowCardinality(String),
    key String,
    aggregate LowCardinality(String),
    aggregate_id String,
    type LowCardinality(String),
    payload String,
    occurred_at DateTime64(6, 'UTC'),
    lsn String,
    txid UInt32,
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY id
SETTINGS non_replicated_deduplication_window = 1000`
}
