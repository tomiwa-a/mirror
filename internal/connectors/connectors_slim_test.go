//go:build slim

package connectors_test

import (
	"slices"
	"testing"

	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/source"
)

func TestSlimBuildExcludesOptionalSinks(t *testing.T) {
	for _, unwanted := range []string{"kafka", "sqs", "sns"} {
		if slices.Contains(sink.Types(), unwanted) {
			t.Errorf("%s leaked into the slim build", unwanted)
		}
	}
}

func TestSlimBuildHasOnlyPostgres(t *testing.T) {
	if got := source.Kinds(); len(got) != 1 || got[0] != "postgres" {
		t.Errorf("slim build sources = %v, want [postgres]", got)
	}
}
