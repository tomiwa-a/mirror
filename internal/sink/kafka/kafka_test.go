package kafka

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/tomiwa-a/mirror/internal/sink"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantErr       bool
		wantPermanent bool
	}{
		{"success", nil, false, false},
		{"too large", fmt.Errorf("record: %w", kerr.MessageTooLarge), true, true},
		{"not authorised", kerr.TopicAuthorizationFailed, true, true},
		{"invalid topic", kerr.InvalidTopicException, true, true},
		{"unknown topic can be created later", kerr.UnknownTopicOrPartition, true, false},
		{"broker outage", errors.New("dial tcp: connection refused"), true, false},
	}
	for _, tt := range tests {
		err := classify(tt.err)
		if (err != nil) != tt.wantErr || sink.IsPermanent(err) != tt.wantPermanent {
			t.Errorf("%s: err=%v permanent=%v", tt.name, err, sink.IsPermanent(err))
		}
	}
}

func TestParse(t *testing.T) {
	tests := []struct {
		name     string
		settings map[string]any
		wantErr  string
	}{
		{"minimal", map[string]any{"brokers": []string{"a:9092"}, "topic": "t"}, ""},
		{"no brokers", map[string]any{"topic": "t"}, "brokers is required"},
		{"no topic", map[string]any{"brokers": []string{"a:9092"}}, "topic is required"},
		{"typo", map[string]any{"brokers": []string{"a:9092"}, "topic": "t", "topik": "x"}, "topik"},
		{"unknown mechanism", map[string]any{"brokers": []string{"a"}, "topic": "t", "sasl": map[string]any{"mechanism": "kerberos"}}, "not supported"},
		{"sasl without credentials", map[string]any{"brokers": []string{"a"}, "topic": "t", "sasl": map[string]any{"mechanism": "plain"}}, "sasl.user"},
		{"scram", map[string]any{"brokers": []string{"a"}, "topic": "t", "sasl": map[string]any{"mechanism": "scram-sha-512", "user": "u", "password": "p"}}, ""},
	}
	for _, tt := range tests {
		_, err := parse(sink.Spec{Settings: tt.settings})
		switch {
		case tt.wantErr == "" && err != nil:
			t.Errorf("%s: %v", tt.name, err)
		case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
			t.Errorf("%s: err = %v, want it to mention %q", tt.name, err, tt.wantErr)
		}
	}
}
