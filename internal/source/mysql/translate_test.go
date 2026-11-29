package mysql

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/event"
)

var outboxNames = []string{"id", "aggregate", "aggregate_id", "event_type", "payload", "created_at"}

func newTranslator(t *testing.T) *translator {
	t.Helper()
	cols, err := resolveColumns(config.DefaultColumns())
	if err != nil {
		t.Fatal(err)
	}
	return &translator{
		tables: map[string]bool{"app.mirror_outbox": true},
		cols:   cols,
		names: func(string, string, int) ([]string, error) {
			return outboxNames, nil
		},
	}
}

func row(payload any, created any) []any {
	return []any{"evt-1", "loan", "8f2a1c", "loan.approved", payload, created}
}

func change(op event.Op, r []any) rowChange {
	return rowChange{Schema: "app", Table: "mirror_outbox", Op: op, Names: outboxNames, Row: r}
}

func TestTranslateInsert(t *testing.T) {
	tr := newTranslator(t)
	ev, err := tr.translate(change(event.OpInsert, row([]byte(`{"amount_cents":250000}`), "2026-11-29 10:12:03.412000")), "gtid-1#0")
	if err != nil || ev == nil {
		t.Fatalf("translate: %v, %v", ev, err)
	}

	if ev.Source != "mysql" || ev.Table != "app.mirror_outbox" || ev.Op != event.OpInsert {
		t.Errorf("identity fields: %+v", ev)
	}
	if ev.Key != "loan:8f2a1c" || ev.Type != "loan.approved" || ev.LSN != "gtid-1#0" {
		t.Errorf("routing fields: %+v", ev)
	}
	if ev.ID != event.NewID("evt-1", "gtid-1#0") {
		t.Errorf("id = %q", ev.ID)
	}
	if string(ev.Payload) != `{"amount_cents":250000}` {
		t.Errorf("payload = %s", ev.Payload)
	}
	if want := time.Date(2026, 11, 29, 10, 12, 3, 412000000, time.UTC); !ev.OccurredAt.Equal(want) {
		t.Errorf("occurred_at = %s, want %s", ev.OccurredAt, want)
	}
}

func TestTranslateIDIsStableAcrossReplays(t *testing.T) {
	tr := newTranslator(t)
	a, _ := tr.translate(change(event.OpInsert, row(`{}`, "2026-01-01 00:00:00")), "p")
	b, _ := tr.translate(change(event.OpInsert, row(`{}`, "2026-01-01 00:00:00")), "p")
	c, _ := tr.translate(change(event.OpInsert, row(`{}`, "2026-01-01 00:00:00")), "q")
	if a.ID != b.ID || a.ID == c.ID {
		t.Fatalf("ids: replay %q vs %q, other position %q", a.ID, b.ID, c.ID)
	}
}

func TestTranslateSkipsUnwatchedTables(t *testing.T) {
	tr := newTranslator(t)
	c := change(event.OpInsert, row(`{}`, ""))
	c.Table = "other"
	if ev, err := tr.translate(c, "p"); ev != nil || err != nil {
		t.Fatalf("unwatched table produced %v, %v", ev, err)
	}
}

func TestTranslateFallsBackToLookedUpColumnNames(t *testing.T) {
	tr := newTranslator(t)
	c := change(event.OpInsert, row(`{}`, ""))
	c.Names = nil // the server did not send binlog_row_metadata
	if ev, err := tr.translate(c, "p"); err != nil || ev == nil || ev.Type != "loan.approved" {
		t.Fatalf("lookup fallback: %v, %v", ev, err)
	}

	tr.names = func(string, string, int) ([]string, error) { return nil, errors.New("table dropped") }
	if _, err := tr.translate(c, "p"); err == nil {
		t.Fatal("a failed lookup must surface as an error")
	}
}

func TestTranslateRequiresAnID(t *testing.T) {
	tr := newTranslator(t)
	r := row(`{}`, "")
	r[0] = nil
	if _, err := tr.translate(change(event.OpInsert, r), "p"); err == nil || !strings.Contains(err.Error(), "no id") {
		t.Fatalf("err = %v", err)
	}
}

func TestPayloadForms(t *testing.T) {
	tests := []struct {
		name string
		in   any
		want string
	}{
		{"bytes", []byte(`{"a":1}`), `{"a":1}`},
		{"string", `[1,2]`, `[1,2]`},
		{"null column", nil, `null`},
		{"not json", "plain text", `"plain text"`},
		{"decoded object", map[string]any{"a": 1}, `{"a":1}`},
	}
	for _, tt := range tests {
		if got := string(payload(tt.in)); got != tt.want {
			t.Errorf("%s: payload = %s, want %s", tt.name, got, tt.want)
		}
	}
}

func TestTimestampForms(t *testing.T) {
	want := time.Date(2026, 11, 29, 10, 12, 3, 412000000, time.UTC)
	for _, in := range []any{
		"2026-11-29 10:12:03.412",
		"2026-11-29 10:12:03.412000",
		[]byte("2026-11-29 10:12:03.412"),
		"2026-11-29T10:12:03.412Z",
		want,
		want.In(time.FixedZone("x", 3600)),
	} {
		if got := timestamp(in); !got.Equal(want) {
			t.Errorf("timestamp(%v) = %s, want %s", in, got, want)
		}
	}
	if !timestamp("garbage").IsZero() || !timestamp(nil).IsZero() {
		t.Error("unreadable timestamps must be zero, not an error")
	}
	if got := timestamp(int64(1700000000)); got.Unix() != 1700000000 {
		t.Errorf("epoch seconds = %s", got)
	}
}

func TestResolveColumnsRejectsMissingRoles(t *testing.T) {
	roles := config.DefaultColumns()
	delete(roles, "payload")
	if _, err := resolveColumns(roles); err == nil {
		t.Fatal("a missing role was accepted")
	}
}

func FuzzTranslate(f *testing.F) {
	f.Add("evt", "loan", "1", "loan.approved", `{"a":1}`, "2026-11-29 10:12:03")
	f.Add("", "", "", "", "", "")
	f.Add("e", "a", "b", "c", "not json {", "0000-00-00 00:00:00")
	f.Add("e", "a", "b", "c", `"\ud800"`, "1e999")

	tr := &translator{
		tables: map[string]bool{"app.mirror_outbox": true},
		names:  func(string, string, int) ([]string, error) { return outboxNames, nil },
	}
	tr.cols, _ = resolveColumns(config.DefaultColumns())

	f.Fuzz(func(t *testing.T, id, agg, aggID, typ, payloadText, created string) {
		ev, err := tr.translate(change(event.OpInsert, []any{id, agg, aggID, typ, payloadText, created}), "p")
		if err != nil || ev == nil {
			return
		}
		if _, err := ev.Payload.MarshalJSON(); err != nil {
			t.Fatalf("payload is not valid JSON: %q", ev.Payload)
		}
	})
}
