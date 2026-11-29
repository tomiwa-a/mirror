//go:build !slim

package connectors_test

import (
	"slices"
	"testing"

	"github.com/tomiwa-a/mirror/internal/sink"
)

func TestDefaultBuildIncludesOptionalSinks(t *testing.T) {
	for _, want := range []string{"kafka", "sqs", "sns"} {
		if !slices.Contains(sink.Types(), want) {
			t.Errorf("%s missing from the default build", want)
		}
	}
}
