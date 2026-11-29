package source

import (
	"context"
	"strings"
	"testing"
)

func TestFailedIgnoresWarnings(t *testing.T) {
	if Failed([]Check{{OK: true}, {Warn: true}}) {
		t.Error("a warning must not fail preflight")
	}
	if !Failed([]Check{{OK: true}, {OK: false}}) {
		t.Error("a failed check must fail preflight")
	}
}

func TestLookupListsWhatIsAvailable(t *testing.T) {
	Register("zz-probe", Registration{New: func(context.Context, Spec) (Source, error) { return nil, nil }})
	defer delete(registry, "zz-probe")

	if _, err := Lookup("zz-probe"); err != nil {
		t.Fatal(err)
	}
	if _, err := Lookup("nope"); err == nil || !strings.Contains(err.Error(), "zz-probe") {
		t.Fatalf("error should list available kinds: %v", err)
	}
}

func TestRegisterRejectsDuplicates(t *testing.T) {
	Register("zz-dup", Registration{})
	defer delete(registry, "zz-dup")
	defer func() {
		if recover() == nil {
			t.Fatal("duplicate registration did not panic")
		}
	}()
	Register("zz-dup", Registration{})
}
