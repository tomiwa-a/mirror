package awsutil

import (
	"errors"
	"strings"
	"testing"

	"github.com/aws/smithy-go"

	"github.com/tomiwa-a/mirror/internal/sink"
)

func apiError(code string) error {
	return &smithy.GenericAPIError{Code: code, Message: "x"}
}

func TestClassify(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantPermanent bool
	}{
		{"queue missing", apiError("AWS.SimpleQueueService.NonExistentQueue"), true},
		{"access denied", apiError("AccessDenied"), true},
		{"bad credentials", apiError("InvalidClientTokenId"), true},
		{"invalid message", apiError("InvalidMessageContents"), true},
		{"throttled", apiError("Throttling"), false},
		{"service unavailable", apiError("ServiceUnavailable"), false},
		{"network", errors.New("connection reset"), false},
	}
	for _, tt := range tests {
		err := Classify(tt.err)
		if err == nil {
			t.Errorf("%s: error was swallowed", tt.name)
			continue
		}
		if sink.IsPermanent(err) != tt.wantPermanent {
			t.Errorf("%s: permanent = %v, want %v", tt.name, sink.IsPermanent(err), tt.wantPermanent)
		}
	}
	if Classify(nil) != nil {
		t.Error("Classify(nil) must be nil")
	}
}

func TestGroupIDStaysWithinTheLimitAndStaysStable(t *testing.T) {
	short := "loan:123"
	if GroupID(short) != short {
		t.Errorf("short keys must pass through unchanged")
	}

	long := "loan:" + strings.Repeat("x", 300)
	id := GroupID(long)
	if len(id) > 128 {
		t.Errorf("group id is %d characters, over the 128 limit", len(id))
	}
	if GroupID(long) != id || GroupID(long+"y") == id {
		t.Error("hashed group ids must be stable and distinct per key")
	}
}

func TestTooLarge(t *testing.T) {
	if TooLarge(MaxMessageBytes) != nil {
		t.Error("a message at the limit is allowed")
	}
	if err := TooLarge(MaxMessageBytes + 1); err == nil || !sink.IsPermanent(err) {
		t.Errorf("oversize = %v, want a permanent error", err)
	}
}

func TestFIFO(t *testing.T) {
	if !FIFO("https://sqs.eu-west-1.amazonaws.com/1/orders.fifo") || FIFO("https://sqs.eu-west-1.amazonaws.com/1/orders") {
		t.Error("FIFO detection by suffix is wrong")
	}
}
