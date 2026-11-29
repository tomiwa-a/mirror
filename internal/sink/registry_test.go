package sink

import (
	"context"
	"strings"
	"testing"
)

type probe struct {
	URL   string `yaml:"url"`
	Count int    `yaml:"count"`
}

func TestSpecDecodeIsStrict(t *testing.T) {
	var p probe
	if err := (Spec{Settings: map[string]any{"url": "x", "count": 2}}).Decode(&p); err != nil || p.URL != "x" || p.Count != 2 {
		t.Fatalf("decode = %+v, %v", p, err)
	}

	err := Spec{Settings: map[string]any{"url": "x", "typo": 1}}.Decode(&p)
	if err == nil || !strings.Contains(err.Error(), "typo") {
		t.Fatalf("unknown key accepted: %v", err)
	}
}

func TestSpecDecodeKeepsDefaultsWhenEmpty(t *testing.T) {
	p := probe{URL: "default"}
	if err := (Spec{}).Decode(&p); err != nil || p.URL != "default" {
		t.Fatalf("decode = %+v, %v", p, err)
	}
}

func TestLookupListsWhatIsAvailable(t *testing.T) {
	Register("zz-probe", Registration{New: func(context.Context, Spec) (Sink, error) { return nil, nil }})
	defer delete(registry, "zz-probe")

	if _, err := Lookup("zz-probe"); err != nil {
		t.Fatal(err)
	}
	_, err := Lookup("nope")
	if err == nil || !strings.Contains(err.Error(), "zz-probe") {
		t.Fatalf("error should list available types: %v", err)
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

func TestLimitCapsConcurrency(t *testing.T) {
	// Covered end to end by the webhook test; here only the passthrough rule.
	var s Sink
	if Limit(s, 0) != s {
		t.Fatal("Limit(s, 0) must return s unchanged")
	}
}
