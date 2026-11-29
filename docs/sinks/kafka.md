# kafka

Publishes to a Kafka topic. It speaks the Kafka protocol, so it covers Apache Kafka, Confluent, Redpanda, AWS MSK and Azure Event Hubs (through its Kafka endpoint).

```yaml
sinks:
  stream:
    type: kafka
    brokers: ["broker-1:9092", "broker-2:9092"]
    topic: mirror.events            # must already exist
    client_id: mirror               # default
    timeout: 10s                    # default, per event
    tls:
      enabled: true
      ca_file: /etc/ssl/kafka-ca.pem
    sasl:
      mechanism: scram-sha-512      # plain, scram-sha-256 or scram-sha-512
      user: "${KAFKA_USER}"
      password: "${KAFKA_PASSWORD}"
```

## Semantics

- The record key is `aggregate:aggregate_id`, so one entity always lands on one partition and keeps its order. Headers carry `event-id` and `event-type`.
- `acks=all` with the idempotent producer: a send returns once every in-sync replica has the record, and retries inside a session neither duplicate nor reorder.
- Topics are never created automatically. A missing topic is retried until the timeout, and `mirror sink test` reports it.
- A record over the broker's size limit, or refused by ACLs, is a permanent error.

## Gotchas

- Idempotence only covers one producer session. After a crash and restart an event can arrive twice, so consumers dedupe on the `id`.
- Ordering holds per key only while the topic's partition count is unchanged. Adding partitions remaps keys.
- Azure Event Hubs: use `sasl.mechanism: plain`, user `$ConnectionString`, and the connection string as the password.
