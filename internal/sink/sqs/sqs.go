package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/awsutil"
)

const sendTimeout = 15 * time.Second

type Sink struct {
	name   string
	queue  string
	fifo   bool
	client *awssqs.Client
}

func (s *Sink) Name() string { return s.name }

func (s *Sink) Check(ctx context.Context) error {
	_, err := s.client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(s.queue),
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
	})
	return err
}

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return sink.Permanent(err)
	}
	if err := awsutil.TooLarge(len(body)); err != nil {
		return err
	}

	in := &awssqs.SendMessageInput{
		QueueUrl:    aws.String(s.queue),
		MessageBody: aws.String(string(body)),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"event_id":   {DataType: aws.String("String"), StringValue: aws.String(ev.ID)},
			"event_type": {DataType: aws.String("String"), StringValue: aws.String(ev.Type)},
		},
	}
	if s.fifo {
		// The group id is the ordering lane. The dedup id is the event id, so
		// a redelivery inside SQS's 5-minute dedupe window is dropped.
		in.MessageGroupId = aws.String(awsutil.GroupID(ev.Key))
		in.MessageDeduplicationId = aws.String(ev.ID)
	}

	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	_, err = s.client.SendMessage(ctx, in)
	return awsutil.Classify(err)
}

var _ sink.Checker = (*Sink)(nil)

func newSink(ctx context.Context, name string, cfg settings) (*Sink, error) {
	awsCfg, err := awsutil.Load(ctx, cfg.Region, cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if cfg.QueueURL == "" {
		return nil, errors.New("queue_url is required")
	}
	return &Sink{name: name, queue: cfg.QueueURL, fifo: awsutil.FIFO(cfg.QueueURL), client: awssqs.NewFromConfig(awsCfg)}, nil
}
