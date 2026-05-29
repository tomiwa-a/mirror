# Mirror — The Outbox Relay

A lightweight **WAL-to-queue bridge**. A single Go binary that reads database row changes and publishes them to a message queue. No Kafka cluster required. No JVM. No polling.

---

## The Problem

Event-driven systems need the **outbox pattern**: write to DB, emit an event. Today's options are all painful:

| Approach | Pain |
|---|---|
| **Polling the outbox table** | DB load, latency, must build and maintain the poller |
| **Debezium + Kafka** | Requires Kafka cluster + Kafka Connect (JVM). 2+ hours setup. Overkill for simple outbox needs |
| **Application dual-write** | Write to DB + queue in same transaction — needs 2PC, fragile, error-prone |

**Mirror removes the pain.** Write to your outbox table normally. Mirror picks up the change from the database's native change stream and publishes it to your queue. Zero app changes, zero polling, zero Kafka infra.

---

## One Sentence

> Mirror watches your outbox table and puts every new row onto a message queue.

---

## How It Works

```
                   Mirror (single Go binary)
                        ┌──────────────┐
 Your DB                │              │             Message Queue
┌───────────┐           │ ┌──────────┐ │           ┌──────────┐
│ outbox    │──WAL──────┼─┤Reader    ├─┼──────────>│ Kafka    │
│ ┌────────┐│   binlog  │ └────┬─────┘ │    or     │ RabbitMQ │
│ │ event1 ││  changest │      │       │    or     │ NATS     │
│ │ event2 ││   ream    │ ┌────▼─────┐ │    or     │ Webhook  │
│ │ event3 ││           │ │Publisher │ │           └──────────┘
│ └────────┘│           │ └──────────┘ │
└───────────┘           │ ┌──────────┐ │
                        │ │Checkpoint│ │
                        │ │ Store    │ │
                        │ └──────────┘ │
                        └──────────────┘
                                │
                     On crash: replay from
                     last checkpoint (idempotent)
```

### Step by Step:

1. **Your app** inserts a row into `outbox` table (part of your normal transaction)
2. **Your DB** writes the change to its internal log (Postgres WAL, MySQL binlog, Mongo change stream, etc.)
3. **Mirror** reads the change via the database's native CDC protocol
4. **Mirror** publishes the row as a message to your configured queue
5. **Mirror** saves a checkpoint so it knows where to resume if it crashes
6. **Your consumer** receives the message from the queue and processes it

---

## Supported Sources

| Source | Protocol | v0.1 | Future |
|---|---|---|---|
| **PostgreSQL 12+** | WAL logical replication (pgoutput) | ✅ | — |
| **MySQL 5.7+ / 8.0** | Binary log (binlog) | ✅ | — |
| **MongoDB 4.0+** | Change Streams | — | ✅ |
| **SQL Server** | CDC tables / change tracking | — | ✅ |

---

## Configuration

```yaml
# mirror.yaml
version: "1"

pipelines:
  - name: outbox-relay
    source:
      type: postgres
      dsn: "${DATABASE_DSN}"
      slot: mirror_outbox_slot
      publication: mirror_outbox_pub
      tables:
        - public.outbox
      # or watch all tables:
      # tables: ["public.*"]
    sink:
      type: kafka          # kafka | rabbitmq | nats | webhook
      brokers: ["localhost:9092"]
      topic: "db.outbox.events"
      key_column: id       # message key = value of this column
    mode: continuous
    checkpoint:
      store: source_db     # store checkpoint in source DB
      interval: 5s
```

MySQL variant:

```yaml
  - name: mysql-outbox
    source:
      type: mysql
      dsn: "${MYSQL_DSN}"
      server_id: 1001
      tables:
        - mydb.outbox
    sink:
      type: kafka
      brokers: ["localhost:9092"]
      topic: "mysql.outbox.events"
      key_column: id
```

---

## CLI

```bash
# Run the outbox relay
mirror run --config mirror.yaml

# Validate config
mirror validate mirror.yaml

# Show status
mirror status

# Pause / resume
mirror pause outbox-relay
mirror resume outbox-relay

# Dry run (print events to stdout, don't publish)
mirror run --dry-run --pipeline outbox-relay
```

---

## Recovery & Exactly-Once

| Scenario | What happens |
|---|---|
| **Mirror crashes** after publishing but before checkpoint | On restart, re-reads from last checkpoint. Queue gets duplicate messages. **Consumers must be idempotent** (dedup by message ID). |
| **Mirror crashes** before publishing | Checkpoint didn't advance. Restart re-sends. No data loss. |
| **Database restarts** | Mirror reconnects and resumes from last checkpoint. |
| **Queue is down** | Mirror retries with backoff. Checkpoint does not advance. Events are not lost. |

Mirror guarantees **at-least-once delivery**. Consumers should be idempotent for exactly-once semantics — this is standard practice for outbox patterns.

---

## Sinks (v0.1)

| Sink | Status |
|---|---|
| **Kafka** | v0.1 — primary target |
| **RabbitMQ** | Planned |
| **NATS** | Planned |
| **Webhook (HTTP POST)** | Planned |

---

## Non-Goals (v0.1)

- Transform engine (joins, computed fields, filtering)
- Analytics sinks (BigQuery, ClickHouse, S3)
- Web dashboard
- Schema evolution
- HA / leader election

These can come later. v0.1 is laser-focused on one thing: **outbox table → message queue**.

---

## Why Not Debezium?

| | Debezium | Mirror |
|---|---|---|
| Infra needed | Kafka cluster + Connect cluster (3+ VMs) | The binary only |
| Language | Java (JVM) | Go |
| Setup time | 2+ hours | 5 minutes |
| Memory | 4GB+ per component | ~50MB |
| Best for | Complex event pipelines, many consumers | Simple outbox relay, 1-5 queues |
| You need | Dedicated ops team to manage Kafka | A `systemd` unit file |

Debezium is overkill when you just want "write to outbox → see message in queue." Mirror is purpose-built for this single job.

---

## How It's Built (Go)

| Component | Library |
|---|---|
| PostgreSQL WAL | `pgx` + `pglogrepl` |
| MySQL binlog | `go-mysql-org/go-mysql` |
| Kafka producer | `segmentio/kafka-go` |
| CLI | `cobra` |
| Config parsing | `viper` + `yaml.v3` |
| Logging | `slog` (stdlib) |
| Metrics (future) | `prometheus/client_golang` |
