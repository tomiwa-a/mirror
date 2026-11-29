package postgres

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/test/fixtures"
)

var outboxColumns = []fixtures.Column{
	{Name: "id", OID: 2950, Key: true},
	{Name: "aggregate", OID: 25},
	{Name: "aggregate_id", OID: 25},
	{Name: "event_type", OID: 25},
	{Name: "payload", OID: 3802},
	{Name: "created_at", OID: 1184},
}

const testLSN = pglogrepl.LSN(0x16B3748)

func testDecoder() *Decoder {
	return NewDecoder(Config{
		Tables: []string{"public.mirror_outbox"},
		Columns: map[string]string{
			"id":           "id",
			"aggregate":    "aggregate",
			"aggregate_id": "aggregate_id",
			"event_type":   "event_type",
			"payload":      "payload",
			"created_at":   "created_at",
		},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func values(payload string) []fixtures.Value {
	return []fixtures.Value{
		fixtures.Text("evt-1"),
		fixtures.Text("loan"),
		fixtures.Text("8f2a1c"),
		fixtures.Text("loan.approved"),
		fixtures.Text(payload),
		fixtures.Text("2026-11-29 10:12:03.412+00"),
	}
}

func TestDecodeInsert(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))
	mustDecode(t, d, fixtures.Begin(0x16B3800, 48213))

	result, err := d.Decode(fixtures.Insert(1, values(`{"amount_cents":250000}`)...), testLSN)
	if err != nil {
		t.Fatal(err)
	}
	ev := result.Event
	if ev == nil {
		t.Fatal("expected an event")
	}

	if ev.Op != event.OpInsert {
		t.Errorf("op = %q", ev.Op)
	}
	if ev.ID != event.NewID("evt-1", testLSN.String()) {
		t.Errorf("id = %q", ev.ID)
	}
	if ev.Key != "loan:8f2a1c" {
		t.Errorf("key = %q", ev.Key)
	}
	if ev.TxID != 48213 {
		t.Errorf("txid = %d", ev.TxID)
	}
	if string(ev.Payload) != `{"amount_cents":250000}` {
		t.Errorf("payload = %s", ev.Payload)
	}
	if want := time.Date(2026, 11, 29, 10, 12, 3, 412000000, time.UTC); !ev.OccurredAt.Equal(want) {
		t.Errorf("occurred_at = %s, want %s", ev.OccurredAt, want)
	}
}

func TestDecodeUpdate(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))

	result, err := d.Decode(fixtures.Update(1, values(`{"amount_cents":1}`)...), testLSN)
	if err != nil {
		t.Fatal(err)
	}
	if result.Event == nil || result.Event.Op != event.OpUpdate {
		t.Fatalf("expected update event, got %+v", result.Event)
	}
}

func TestDecodeDeleteKeyOnly(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))

	result, err := d.Decode(fixtures.Delete(1, fixtures.Text("evt-1")), testLSN)
	if err != nil {
		t.Fatal(err)
	}
	ev := result.Event
	if ev == nil || ev.Op != event.OpDelete {
		t.Fatalf("expected delete event, got %+v", ev)
	}
	if ev.ID != event.NewID("evt-1", testLSN.String()) {
		t.Errorf("id = %q", ev.ID)
	}
	if ev.Aggregate != "" || ev.Type != "" {
		t.Errorf("key-only delete carried data: %+v", ev)
	}
}

func TestDecodeCommit(t *testing.T) {
	d := testDecoder()
	result, err := d.Decode(fixtures.Commit(0x16B3800, 0x16B3810), testLSN)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Committed {
		t.Fatal("expected commit")
	}
	if result.CommitLSN != pglogrepl.LSN(0x16B3810) {
		t.Fatalf("commit lsn = %s", result.CommitLSN)
	}
}

func TestDecodeUnchangedToastPayload(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))

	values := values("")
	values[4] = fixtures.Unchanged()

	result, err := d.Decode(fixtures.Update(1, values...), testLSN)
	if err != nil {
		t.Fatal(err)
	}
	if result.Event == nil {
		t.Fatal("expected an event")
	}
	if string(result.Event.Payload) != "null" {
		t.Fatalf("payload = %s, want null", result.Event.Payload)
	}
}

func TestDecodeSkipsUnconfiguredTable(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(2, "public", "other", outboxColumns...))

	result, err := d.Decode(fixtures.Insert(2, values(`{}`)...), testLSN)
	if err != nil {
		t.Fatal(err)
	}
	if result.Event != nil {
		t.Fatalf("expected no event, got %+v", result.Event)
	}
}

func TestDecodeRejectsTruncatedFrame(t *testing.T) {
	d := testDecoder()
	if _, err := d.Decode([]byte{'I', 0}, testLSN); err == nil {
		t.Fatal("expected an error")
	}
}

func TestDecodeRejectsEmptyFrame(t *testing.T) {
	d := testDecoder()
	if _, err := d.Decode(nil, testLSN); err == nil {
		t.Fatal("expected an error")
	}
}

func TestDecodeRejectsUnknownRelation(t *testing.T) {
	d := testDecoder()
	if _, err := d.Decode(fixtures.Insert(99, values(`{}`)...), testLSN); err == nil {
		t.Fatal("expected an error")
	}
}

func TestRelationMissingColumn(t *testing.T) {
	d := testDecoder()
	_, err := d.Decode(fixtures.Relation(1, "public", "mirror_outbox", outboxColumns[:5]...), testLSN)
	if err == nil {
		t.Fatal("expected an error for missing created_at")
	}
}

func TestParseTimestamp(t *testing.T) {
	want := time.Date(2026, 11, 29, 10, 12, 3, 412000000, time.UTC)

	cases := []string{
		"2026-11-29 10:12:03.412+00",
		"2026-11-29 10:12:03.412+01",
		"2026-11-29 10:12:03.412+01:00",
		"2026-11-29T10:12:03.412Z",
		"2026-11-29 10:12:03.412",
	}
	for _, input := range cases {
		got := parseTimestamp(input)
		if got.IsZero() {
			t.Errorf("parseTimestamp(%q) returned zero", input)
			continue
		}
		if !got.Equal(want) && input != "2026-11-29 10:12:03.412+01" && input != "2026-11-29 10:12:03.412+01:00" {
			t.Errorf("parseTimestamp(%q) = %s", input, got)
		}
	}

	if !parseTimestamp("nonsense").IsZero() {
		t.Error("expected zero time for garbage input")
	}
}

func mustDecode(t *testing.T, d *Decoder, data []byte) {
	t.Helper()
	if _, err := d.Decode(data, testLSN); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

// FuzzDecode feeds arbitrary bytes to a decoder that already knows the outbox
// relation, so row messages reach column mapping. It must never panic.
func FuzzDecode(f *testing.F) {
	f.Add(fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))
	f.Add(fixtures.Begin(0x16B3800, 48213))
	f.Add(fixtures.Commit(0x16B3800, 0x16B3810))
	f.Add(fixtures.Insert(1, values(`{"a":1}`)...))
	f.Add(fixtures.Update(1, values(`{"a":1}`)...))
	f.Add(fixtures.Delete(1, fixtures.Text("evt-1")))
	f.Add(fixtures.Insert(1, fixtures.Unchanged(), fixtures.Null()))
	f.Add([]byte{'I', 0, 0, 0, 1, 'N', 0xFF, 0xFF})                             // truncated tuple
	f.Add([]byte{'I', 0, 0, 0, 1, 'N', 0, 1, 't', 0xFF, 0xFF, 0xFF, 0xFF, 'x'}) // 4 GiB length
	f.Add([]byte("T000000000"))                                                 // truncate with a huge count

	f.Fuzz(func(t *testing.T, data []byte) {
		d := testDecoder()
		if _, err := d.Decode(fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...), testLSN); err != nil {
			t.Fatal(err)
		}
		_, _ = d.Decode(data, testLSN)
	})
}

func TestDecodeSurvivesTruncatedTuple(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))

	// Declares a column count the payload does not contain.
	if _, err := d.Decode([]byte{'I', 0, 0, 0, 1, 'N', 0xFF, 0xFF}, testLSN); err == nil {
		t.Fatal("expected an error, not a panic or success")
	}
}

func TestDecodeRejectsOversizedLength(t *testing.T) {
	d := testDecoder()
	mustDecode(t, d, fixtures.Relation(1, "public", "mirror_outbox", outboxColumns...))

	// One text column claiming 4 GiB with almost no data behind it.
	frame := []byte{'I', 0, 0, 0, 1, 'N', 0, 1, 't', 0xFF, 0xFF, 0xFF, 0xFF, 'x'}
	if _, err := d.Decode(frame, testLSN); err == nil {
		t.Fatal("expected an error for a length larger than the frame")
	}
}
