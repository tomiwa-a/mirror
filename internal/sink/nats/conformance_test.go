package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

// Needs a NATS server with JetStream: set NATS_URL (make up provides one).
func TestConformance(t *testing.T) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		t.Skip("set NATS_URL to run the NATS conformance suite")
	}

	var stream string
	poison := event.Event{ID: "poison", Type: "not a valid subject"}

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			stream = fmt.Sprintf("C%d", time.Now().UnixNano())
			s, err := New(context.Background(), Config{
				Name: "nats", URL: url, Stream: stream, SubjectPrefix: strings.ToLower(stream),
				DuplicateWindow: time.Hour,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if nc, err := natsgo.Connect(url); err == nil {
					js, _ := jetstream.New(nc)
					_ = js.DeleteStream(context.Background(), stream)
					nc.Close()
				}
				s.Close()
			})
			return s
		},
		Received: func(t *testing.T) []event.Event { return readStream(t, url, stream) },
		Poison:   &poison,
	})
}

func readStream(t *testing.T, url, stream string) []event.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	nc, err := natsgo.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)

	st, err := js.Stream(ctx, stream)
	if err != nil {
		return nil
	}
	info, err := st.Info(ctx)
	if err != nil || info.State.Msgs == 0 {
		return nil
	}
	cons, err := st.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := cons.Fetch(int(info.State.Msgs), jetstream.FetchMaxWait(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}

	var out []event.Event
	for msg := range batch.Messages() {
		var ev event.Event
		if json.Unmarshal(msg.Data(), &ev) == nil {
			out = append(out, ev)
		}
	}
	return out
}
