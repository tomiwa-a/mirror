package sns

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/sink/awsutil"
)

const publishTimeout = 15 * time.Second

type Sink struct {
	name   string
	topic  string
	fifo   bool
	client *awssns.Client
}

func (s *Sink) Name() string { return s.name }

func (s *Sink) Check(ctx context.Context) error {
	_, err := s.client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(s.topic)})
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

	in := &awssns.PublishInput{
		TopicArn: aws.String(s.topic),
		Message:  aws.String(string(body)),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"event_id":   {DataType: aws.String("String"), StringValue: aws.String(ev.ID)},
			"event_type": {DataType: aws.String("String"), StringValue: aws.String(ev.Type)},
		},
	}
	if s.fifo {
		in.MessageGroupId = aws.String(awsutil.GroupID(ev.Key))
		in.MessageDeduplicationId = aws.String(ev.ID)
	}

	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	_, err = s.client.Publish(ctx, in)
	return awsutil.Classify(err)
}

var _ sink.Checker = (*Sink)(nil)

func newSink(ctx context.Context, name string, cfg settings) (*Sink, error) {
	awsCfg, err := awsutil.Load(ctx, cfg.Region, cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if cfg.TopicARN == "" {
		return nil, errors.New("topic_arn is required")
	}
	return &Sink{name: name, topic: cfg.TopicARN, fifo: awsutil.FIFO(cfg.TopicARN), client: awssns.NewFromConfig(awsCfg)}, nil
}
