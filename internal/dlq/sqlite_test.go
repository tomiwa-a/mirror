package dlq

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/tomiwa-a/mirror/internal/event"
)

func open(t *testing.T) *SQLite {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "dlq.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func entry(id, sink string, attempts int) Entry {
	return Entry{
		Event:    event.Event{ID: id, Type: "loan.approved", Payload: []byte(`{"a":1}`)},
		Sink:     sink,
		Error:    "boom",
		Attempts: attempts,
	}
}

func TestPutListDelete(t *testing.T) {
	ctx := context.Background()
	s := open(t)

	for _, e := range []Entry{entry("e1", "hooks", 8), entry("e2", "hooks", 8), entry("e1", "events", 3)} {
		if err := s.Put(ctx, e); err != nil {
			t.Fatal(err)
		}
	}

	tests := []struct {
		sink string
		want int
	}{{"", 3}, {"hooks", 2}, {"events", 1}, {"none", 0}}
	for _, tt := range tests {
		got, err := s.List(ctx, tt.sink)
		if err != nil || len(got) != tt.want {
			t.Errorf("List(%q) = %d entries, err %v; want %d", tt.sink, len(got), err, tt.want)
		}
	}

	if err := s.Delete(ctx, "e1", "hooks"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.List(ctx, "hooks"); len(got) != 1 || got[0].Event.ID != "e2" {
		t.Fatalf("after delete: %+v", got)
	}
}

func TestPutUpserts(t *testing.T) {
	ctx := context.Background()
	s := open(t)

	s.Put(ctx, entry("e1", "hooks", 3))
	s.Put(ctx, entry("e1", "hooks", 8))

	got, err := s.List(ctx, "hooks")
	if err != nil || len(got) != 1 || got[0].Attempts != 8 {
		t.Fatalf("got %+v, err %v", got, err)
	}
	if string(got[0].Event.Payload) != `{"a":1}` {
		t.Fatalf("payload round trip: %s", got[0].Event.Payload)
	}
}

func TestSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dlq.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	s.Put(context.Background(), entry("e1", "hooks", 8))
	s.Close()

	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got, _ := s.List(context.Background(), ""); len(got) != 1 {
		t.Fatalf("entries after reopen = %d", len(got))
	}
}

func TestDepth(t *testing.T) {
	ctx := context.Background()
	s := open(t)
	s.Put(ctx, entry("e1", "hooks", 8))
	s.Put(ctx, entry("e2", "hooks", 8))
	s.Put(ctx, entry("e1", "events", 3))

	got, err := s.Depth(ctx)
	if err != nil || got["hooks"] != 2 || got["events"] != 1 {
		t.Fatalf("depth = %v, err %v", got, err)
	}
}
