package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink/awsutil"
)

// Destination is where a node delivers: the sink config for it, and a way to
// read back everything it has received.
type Destination interface {
	SinkYAML() string
	Delivered() []event.Event
}

type natsDest struct {
	t      *testing.T
	url    string
	stream string
	prefix string
}

func (e *Env) NATS(t *testing.T) Destination {
	t.Helper()
	d := &natsDest{t: t, url: e.NATSURL, stream: "S" + randomName(), prefix: "p" + randomName()}
	t.Cleanup(func() {
		if nc, err := nats.Connect(d.url); err == nil {
			if js, err := jetstream.New(nc); err == nil {
				_ = js.DeleteStream(context.Background(), d.stream)
			}
			nc.Close()
		}
	})
	return d
}

// The 100ms dedupe window is NATS's minimum, so redeliveries stay visible.
func (d *natsDest) SinkYAML() string {
	return fmt.Sprintf(`  out:
    type: nats
    url: %q
    stream: %s
    subject_prefix: %s
    duplicate_window: 100ms`, d.url, d.stream, d.prefix)
}

func (d *natsDest) Delivered() []event.Event {
	d.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	nc, err := nats.Connect(d.url)
	if err != nil {
		d.t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)

	stream, err := js.Stream(ctx, d.stream)
	if err != nil {
		return nil
	}
	info, err := stream.Info(ctx)
	if err != nil || info.State.Msgs == 0 {
		return nil
	}
	cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		d.t.Fatal(err)
	}
	batch, err := cons.Fetch(int(info.State.Msgs), jetstream.FetchMaxWait(5*time.Second))
	if err != nil {
		d.t.Fatal(err)
	}

	var out []event.Event
	for msg := range batch.Messages() {
		var ev event.Event
		if err := json.Unmarshal(msg.Data(), &ev); err != nil {
			d.t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

type kafkaDest struct {
	t       *testing.T
	brokers []string
	topic   string
}

// Kafka skips the test unless KAFKA_BROKERS is set.
func (e *Env) Kafka(t *testing.T) Destination {
	t.Helper()
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("set KAFKA_BROKERS (docker compose --profile kafka up -d redpanda)")
	}
	d := &kafkaDest{t: t, brokers: strings.Split(brokers, ","), topic: "mirror-" + randomName()}

	admin, err := kgo.NewClient(kgo.SeedBrokers(d.brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	if _, err := kadm.NewClient(admin).CreateTopic(context.Background(), 1, 1, nil, d.topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = kadm.NewClient(admin).DeleteTopics(context.Background(), d.topic) })
	return d
}

func (d *kafkaDest) SinkYAML() string {
	return fmt.Sprintf(`  out:
    type: kafka
    brokers: [%q]
    topic: %s`, strings.Join(d.brokers, ","), d.topic)
}

func (d *kafkaDest) Delivered() []event.Event {
	d.t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(d.brokers...),
		kgo.ConsumeTopics(d.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		d.t.Fatal(err)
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

type sqsDest struct {
	t        *testing.T
	client   *awssqs.Client
	queueURL string
	received []event.Event
}

// SQS skips the test unless AWS_ENDPOINT_URL is set. The queue is standard, so
// redeliveries stay visible instead of being absorbed by FIFO deduplication.
func (e *Env) SQS(t *testing.T) Destination {
	t.Helper()
	if os.Getenv("AWS_ENDPOINT_URL") == "" {
		t.Skip("set AWS_ENDPOINT_URL (docker compose --profile aws up -d localstack)")
	}
	ctx := context.Background()
	cfg, err := awsutil.Load(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	client := awssqs.NewFromConfig(cfg)

	q, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("mirror-" + randomName())})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = client.DeleteQueue(ctx, &awssqs.DeleteQueueInput{QueueUrl: q.QueueUrl}) })
	return &sqsDest{t: t, client: client, queueURL: aws.ToString(q.QueueUrl)}
}

func (d *sqsDest) SinkYAML() string {
	return fmt.Sprintf(`  out:
    type: sqs
    queue_url: %q`, d.queueURL)
}

// Delivered drains the queue into a running total, because SQS reads delete.
func (d *sqsDest) Delivered() []event.Event {
	d.t.Helper()
	for {
		resp, err := d.client.ReceiveMessage(context.Background(), &awssqs.ReceiveMessageInput{
			QueueUrl: aws.String(d.queueURL), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
		})
		if err != nil || len(resp.Messages) == 0 {
			return d.received
		}
		for _, m := range resp.Messages {
			var ev event.Event
			if json.Unmarshal([]byte(aws.ToString(m.Body)), &ev) == nil {
				d.received = append(d.received, ev)
			}
			_, _ = d.client.DeleteMessage(context.Background(), &awssqs.DeleteMessageInput{
				QueueUrl: aws.String(d.queueURL), ReceiptHandle: m.ReceiptHandle,
			})
		}
	}
}
