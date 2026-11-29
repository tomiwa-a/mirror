package event

import (
	"testing"

	"github.com/google/uuid"
)

func TestNewIDIsStable(t *testing.T) {
	a := NewID("row-1", "0/16B3748")
	if a != NewID("row-1", "0/16B3748") {
		t.Fatal("id changed for identical input")
	}
	if a == NewID("row-1", "0/16B3749") {
		t.Fatal("id did not change with lsn")
	}
	if a == NewID("row-2", "0/16B3748") {
		t.Fatal("id did not change with row id")
	}
	if _, err := uuid.Parse(a); err != nil {
		t.Fatalf("not a uuid: %v", err)
	}
}

func TestKey(t *testing.T) {
	if got := Key("loan", "123"); got != "loan:123" {
		t.Fatalf("key = %q, want loan:123", got)
	}
}
