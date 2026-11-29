//go:build !slim

package connectors_test

import (
	"slices"
	"testing"

	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/source"
)

func TestDefaultBuildIncludesOptionalSinks(t *testing.T) {
	for _, want := range []string{"kafka", "sqs", "sns"} {
		if !slices.Contains(sink.Types(), want) {
			t.Errorf("%s missing from the default build", want)
		}
	}
}

func TestDefaultBuildIncludesOptionalSources(t *testing.T) {
	if !slices.Contains(source.Kinds(), "mysql") {
		t.Errorf("mysql missing from the default build: %v", source.Kinds())
	}
}
