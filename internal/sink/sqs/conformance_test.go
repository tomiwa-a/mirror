package sqs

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

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/awsutil"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

// Needs an SQS-compatible endpoint: set AWS_ENDPOINT_URL (LocalStack serves
// http://localhost:4566; see `docker compose --profile aws up -d localstack`)
// and AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY.
func TestConformance(t *testing.T) {
	if os.Getenv("AWS_ENDPOINT_URL") == "" {
		t.Skip("set AWS_ENDPOINT_URL to run the SQS conformance suite")
	}
	ctx := context.Background()
	cfg, err := awsutil.Load(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	admin := awssqs.NewFromConfig(cfg)

	var queueURL string
	var received []event.Event
	poison := event.Event{ID: "poison", Type: "loan.updated", Payload: json.RawMessage(`"` + strings.Repeat("x", 300<<10) + `"`)}

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			// FIFO, so order within a key is observable end to end.
			out, err := admin.CreateQueue(ctx, &awssqs.CreateQueueInput{
				QueueName:  aws.String(fmt.Sprintf("mirror-%d.fifo", time.Now().UnixNano())),
				Attributes: map[string]string{"FifoQueue": "true"},
			})
			if err != nil {
				t.Fatal(err)
			}
			queueURL, received = aws.ToString(out.QueueUrl), nil
			t.Cleanup(func() { _, _ = admin.DeleteQueue(ctx, &awssqs.DeleteQueueInput{QueueUrl: aws.String(queueURL)}) })

			s, err := newSink(ctx, "sqs", settings{QueueURL: queueURL})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
		Received: func(t *testing.T) []event.Event {
			received = append(received, drain(t, admin, queueURL)...)
			return received
		},
		Reject: func(t *testing.T) func() {
			// A queue that no longer exists is refused for good.
			if _, err := admin.DeleteQueue(ctx, &awssqs.DeleteQueueInput{QueueUrl: aws.String(queueURL)}); err != nil {
				t.Fatal(err)
			}
			return func() {}
		},
		Poison: &poison,
	})
}

func drain(t *testing.T, c *awssqs.Client, queueURL string) []event.Event {
	t.Helper()
	var out []event.Event
	for {
		resp, err := c.ReceiveMessage(context.Background(), &awssqs.ReceiveMessageInput{
			QueueUrl: aws.String(queueURL), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
		})
		if err != nil || len(resp.Messages) == 0 {
			return out
		}
		for _, m := range resp.Messages {
			var ev event.Event
			if json.Unmarshal([]byte(aws.ToString(m.Body)), &ev) == nil {
				out = append(out, ev)
			}
			_, _ = c.DeleteMessage(context.Background(), &awssqs.DeleteMessageInput{
				QueueUrl: aws.String(queueURL), ReceiptHandle: m.ReceiptHandle,
			})
		}
	}
}
