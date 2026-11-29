# sqs

Sends to an AWS SQS queue, standard or FIFO.

```yaml
sinks:
  jobs:
    type: sqs
    queue_url: https://sqs.eu-west-1.amazonaws.com/123456789012/orders.fifo
    region: eu-west-1               # optional if AWS_REGION is set
    endpoint: http://localhost:4566 # optional: LocalStack and other emulators
```

Credentials come from the default AWS chain (environment, shared config, IAM role). Nothing secret goes in the config file.

## Semantics

- A queue URL ending in `.fifo` selects FIFO behaviour: the message group id is the event key (hashed if over 128 characters) and the deduplication id is the event `id`, so SQS drops a repeat inside its 5-minute window.
- A standard queue is at-least-once with no ordering guarantee. Use FIFO if order matters.
- Message attributes carry `event_id` and `event_type`.
- A message over 256 KiB, a missing queue, or refused credentials is a permanent error. Throttling and outages are retried.

## Gotchas

- FIFO deduplication lasts 5 minutes, shorter than most outages. Consumers still dedupe on the `id`.
- FIFO queues have lower throughput limits than standard queues.
- The IAM role needs `sqs:SendMessage`, plus `sqs:GetQueueAttributes` for `mirror sink test`.
