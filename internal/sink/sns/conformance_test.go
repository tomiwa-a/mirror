package sns

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/awsutil"
	"github.com/tomiwa-a/mirror/internal/sink/sinktest"
)

// Same environment as the SQS suite. Each run publishes to a FIFO topic that
// fans out to a FIFO queue, which is where Received reads from.
func TestConformance(t *testing.T) {
	if os.Getenv("AWS_ENDPOINT_URL") == "" {
		t.Skip("set AWS_ENDPOINT_URL to run the SNS conformance suite")
	}
	ctx := context.Background()
	cfg, err := awsutil.Load(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	topics, queues := awssns.NewFromConfig(cfg), awssqs.NewFromConfig(cfg)

	var topicARN, queueURL string
	var received []event.Event
	poison := event.Event{ID: "poison", Type: "loan.updated", Payload: json.RawMessage(`"` + strings.Repeat("x", 300<<10) + `"`)}

	sinktest.Run(t, sinktest.Fixture{
		New: func(t *testing.T) sink.Sink {
			name := fmt.Sprintf("mirror-%d.fifo", time.Now().UnixNano())

			topic, err := topics.CreateTopic(ctx, &awssns.CreateTopicInput{
				Name: aws.String(name), Attributes: map[string]string{"FifoTopic": "true"},
			})
			if err != nil {
				t.Fatal(err)
			}
			q, err := queues.CreateQueue(ctx, &awssqs.CreateQueueInput{
				QueueName: aws.String(name), Attributes: map[string]string{"FifoQueue": "true"},
			})
			if err != nil {
				t.Fatal(err)
			}
			attrs, err := queues.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
				QueueUrl: q.QueueUrl, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := topics.Subscribe(ctx, &awssns.SubscribeInput{
				TopicArn: topic.TopicArn, Protocol: aws.String("sqs"),
				Endpoint:   aws.String(attrs.Attributes["QueueArn"]),
				Attributes: map[string]string{"RawMessageDelivery": "true"},
			}); err != nil {
				t.Fatal(err)
			}

			topicARN, queueURL, received = aws.ToString(topic.TopicArn), aws.ToString(q.QueueUrl), nil
			t.Cleanup(func() {
				_, _ = topics.DeleteTopic(ctx, &awssns.DeleteTopicInput{TopicArn: aws.String(topicARN)})
				_, _ = queues.DeleteQueue(ctx, &awssqs.DeleteQueueInput{QueueUrl: aws.String(queueURL)})
			})

			s, err := newSink(ctx, "sns", settings{TopicARN: topicARN})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
		Received: func(t *testing.T) []event.Event {
			received = append(received, drain(queues, queueURL)...)
			return received
		},
		Reject: func(t *testing.T) func() {
			if _, err := topics.DeleteTopic(ctx, &awssns.DeleteTopicInput{TopicArn: aws.String(topicARN)}); err != nil {
				t.Fatal(err)
			}
			return func() {}
		},
		Poison: &poison,
		// Raw SDK calls show SNS assigning increasing sequence numbers in send
		// order, yet LocalStack's fan-out into the queue sometimes swaps adjacent
		// messages. AWS documents FIFO topics as ordered within a message group.
		OrderNotObservable: "LocalStack reorders SNS FIFO fan-out; the sink publishes in order",
	})
}

func drain(c *awssqs.Client, queueURL string) []event.Event {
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
