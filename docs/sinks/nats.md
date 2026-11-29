# nats

Publishes to a JetStream stream.

```yaml
sinks:
  events:
    type: nats
    url: "${NATS_URL}"              # tls:// works
    stream: EVENTS
    subject_prefix: events          # default; subject is <prefix>.<event_type>
    duplicate_window: 1h            # default; at least 100ms
    user: "${NATS_USER}"            # optional
    password: "${NATS_PASSWORD}"
    # nkey_seed: "${NATS_NKEY_SEED}"
```

## Semantics

- Each message carries `Nats-Msg-Id` set to the event `id`, and an `X-Mirror-Key` header. A redelivery inside the stream's `duplicate_window` is dropped by the server.
- The stream is created on first start if it does not exist (file storage, subjects `<prefix>.>`). An existing stream is never rewritten.
- An event type that is not a valid subject (spaces, `*`, `>`, empty tokens) is a permanent error.

## Gotchas

- **Set `duplicate_window` longer than your worst-case downtime.** After a long outage the broker will accept a repeat once the window has passed. Mirror warns at startup if an existing stream's window is shorter than configured.
- JetStream's minimum window is 100ms.
