//go:build slim

package connectors_test

import (
	"slices"
	"testing"

	"github.com/tomiwa-a/mirror/internal/sink"
)

func TestSlimBuildExcludesOptionalSinks(t *testing.T) {
	for _, unwanted := range []string{"kafka", "sqs", "sns"} {
		if slices.Contains(sink.Types(), unwanted) {
			t.Errorf("%s leaked into the slim build", unwanted)
		}
	}
}
