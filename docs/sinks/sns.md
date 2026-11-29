# sns

Publishes to an AWS SNS topic, standard or FIFO.

```yaml
sinks:
  fanout:
    type: sns
    topic_arn: arn:aws:sns:eu-west-1:123456789012:orders.fifo
    region: eu-west-1               # optional if AWS_REGION is set
    endpoint: http://localhost:4566 # optional: LocalStack and other emulators
```

Credentials come from the default AWS chain.

## Semantics

- A topic ARN ending in `.fifo` selects FIFO behaviour, with the event key as the message group id and the event `id` as the deduplication id. FIFO topics can only deliver to FIFO queues.
- Message attributes carry `event_id` and `event_type`. Subscribers using raw message delivery receive the event JSON as the body.
- A message over 256 KiB, a missing topic, or refused credentials is a permanent error.

## Gotchas

- SNS delivers to each subscriber on its own. A subscriber failing does not make Mirror's send fail, so watch the subscription's own dead-letter queue.
- The IAM role needs `sns:Publish`, plus `sns:GetTopicAttributes` for `mirror sink test`.
