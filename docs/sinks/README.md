# Sinks

| Sink | Ordering | Redelivery | Size limit | Credentials |
|---|---|---|---|---|
| [`nats`](nats.md) | per subject, one lane at a time | dropped inside the stream's `duplicate_window` | server-configured | user/password, nkey seed, or none |
| [`webhook`](webhook.md) | one lane at a time | receiver dedupes on `X-Mirror-Event-Id` | receiver-defined | HMAC secret you share |
| [`kafka`](kafka.md) | per key, via partitioning | consumers dedupe on `id` | broker `max.message.bytes` | SASL, TLS |
| [`sqs`](sqs.md) | FIFO queues only, per group | FIFO drops repeats for 5 minutes; standard queues do not | 256 KiB | AWS default chain |
| [`sns`](sns.md) | FIFO topics only, per group | FIFO drops repeats for 5 minutes | 256 KiB | AWS default chain |

Mirror delivers **at least once**. Whatever the sink does about redelivery, consumers must treat the event `id` as the deduplication key.

Every sink accepts these shared options next to its own settings:

```yaml
sinks:
  out:
    type: kafka
    max_attempts: 5        # attempts before the event is dead-lettered
    backoff_base: 500ms    # exponential with jitter ...
    backoff_max: 10s       # ... capped here
    concurrency: 8         # simultaneous sends; 0 means unlimited
```

Check a sink before going live:

```bash
mirror sink test out            # connects and checks the destination, publishes nothing
mirror sink test out --send     # also sends one marked probe event (type mirror.probe)
```

Routes are all-match: an event goes to every sink whose route matches its type, and each delivery succeeds, retries or dead-letters on its own.

To add a sink, see [writing-a-sink.md](../writing-a-sink.md).
