package connectors_test

import (
	"slices"
	"testing"

	_ "github.com/tomiwa-a/mirror/internal/connectors"
	"github.com/tomiwa-a/mirror/internal/sink"
)

// The core sinks are always built in. Optional ones come and go with the slim tag,
// which connectors_default_test.go and connectors_slim_test.go pin down.
func TestCoreSinksAreAlwaysRegistered(t *testing.T) {
	types := sink.Types()
	for _, want := range []string{"nats", "webhook"} {
		if !slices.Contains(types, want) {
			t.Errorf("%s is not registered: %v", want, types)
		}
	}
}
