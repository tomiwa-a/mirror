package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

// Needs a Kafka-compatible broker: set KAFKA_BROKERS, for example
// localhost:19092 from `docker compose --profile kafka up -d redpanda`.
func TestConformance(t *testing.T) {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("set KAFKA_BROKERS to run the Kafka conformance suite")
	}
	seeds := strings.Split(brokers, ",")

	var topic string
	poison := event.Event{ID: "poison", Type: "loan.updated", Payload: json.RawMessage(`"` + strings.Repeat("x", 3<<20) + `"`)}

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			topic = fmt.Sprintf("mirror-conformance-%d", time.Now().UnixNano())
			admin, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close()
			// One partition, so "order within a key" is observable end to end.
			if _, err := kadm.NewClient(admin).CreateTopic(context.Background(), 1, 1, nil, topic); err != nil {
				t.Fatal(err)
			}

			s, err := newSink("kafka", settings{Brokers: seeds, Topic: topic, ClientID: "mirror-test", Timeout: 10 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			return s
		},
		Received: func(t *testing.T) []event.Event { return readTopic(t, seeds, topic) },
		Poison:   &poison,
	})
}

func TestCheckFindsMissingTopic(t *testing.T) {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("set KAFKA_BROKERS")
	}
	s, err := newSink("kafka", settings{Brokers: strings.Split(brokers, ","), Topic: "no-such-topic-" + fmt.Sprint(time.Now().UnixNano()), ClientID: "t", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Check(ctx); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("Check = %v, want a missing-topic error", err)
	}
}

func readTopic(t *testing.T, seeds []string, topic string) []event.Event {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	var out []event.Event
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		fetches := cl.PollFetches(ctx)
		cancel()

		n := 0
		fetches.EachRecord(func(r *kgo.Record) {
			var ev event.Event
			if json.Unmarshal(r.Value, &ev) == nil {
				out = append(out, ev)
				n++
			}
		})
		if n == 0 {
			return out
		}
	}
}
