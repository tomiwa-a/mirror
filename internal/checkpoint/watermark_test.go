package checkpoint

import "testing"

func TestAckWaitsForEarlierEvents(t *testing.T) {
	w := New[uint64]()
	a, b, c := w.Begin(), w.Begin(), w.Begin()
	w.Commit(100)

	w.Done(b)
	w.Done(c)
	if got := w.Ack(); got != 0 {
		t.Fatalf("ack = %d with event a outstanding", got)
	}

	w.Done(a)
	if got := w.Ack(); got != 100 {
		t.Fatalf("ack = %d, want 100", got)
	}
}

func TestAckStopsAtFirstUnfinishedTransaction(t *testing.T) {
	w := New[uint64]()
	a := w.Begin()
	w.Commit(100)
	b := w.Begin()
	w.Commit(200)

	w.Done(b)
	if got := w.Ack(); got != 0 {
		t.Fatalf("ack = %d, want 0", got)
	}
	w.Done(a)
	if got := w.Ack(); got != 200 {
		t.Fatalf("ack = %d, want 200", got)
	}
}

func TestCommitWithoutEventsAdvances(t *testing.T) {
	w := New[uint64]()
	w.Commit(50)
	if got := w.Ack(); got != 50 {
		t.Fatalf("ack = %d, want 50", got)
	}
}

func TestAckNeverMovesBackwards(t *testing.T) {
	w := New[uint64]()
	w.Commit(50)
	w.Ack()
	w.Begin()
	if got := w.Ack(); got != 50 {
		t.Fatalf("ack = %d, want 50", got)
	}
}
