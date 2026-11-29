package sns

import (
	"strings"
	"testing"

	"github.com/tomiwa-a/mirror/internal/sink"
)

func TestParse(t *testing.T) {
	if _, err := parse(sink.Spec{Settings: map[string]any{"topic_arn": "arn:aws:sns:eu-west-1:1:t"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := parse(sink.Spec{}); err == nil || !strings.Contains(err.Error(), "topic_arn") {
		t.Errorf("missing topic_arn: %v", err)
	}
}
