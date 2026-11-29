# Mirror

**Reliable events from Postgres, with one INSERT.**

Mirror is a single Go binary that reads your outbox table from the Postgres WAL and publishes each row to NATS JetStream, Kafka, SQS or SNS, or an HTTP webhook. At-least-once delivery, per-aggregate ordering, signed webhooks, dead-letter replay. You do not need a Kafka cluster, a poller, or an app framework.

This file is the single source of truth for the project. It replaces the two earlier specs.

---

## Status

v0.1, implemented. Every decision below is pinned; changes require editing this file. Build order and exit criteria are in `phases.md`; measured numbers are in `docs/benchmarks.md`.

---

## The problem

An application has to save state and announce it. Doing both reliably is the hard part:

- **Dual write** (DB then queue) has no atomicity. One succeeds, the other doesn't.
- **Polling an outbox table** works, but every team rebuilds the same poller, and it loads the primary.
- **Debezium + Kafka** requires a cluster, Kafka Connect, and a JVM. Overkill for "put my row on a queue."

The outbox pattern is the correct answer. Mirror makes it a product instead of a per-team chore.

---

## The one INSERT

```go
tx, err := db.Begin(ctx)
// ... business write ...
_, err = tx.Exec(ctx, `
  INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
  VALUES ($1, $2, $3, $4)`,
  "loan", loanID, "loan.approved", payload)
err = tx.Commit(ctx)
```

Both rows commit or neither does. Mirror handles everything after the commit.

That is the entire integration. "Zero app code" is false — it is **one INSERT and no extra infrastructure**. Say it that way.

---

## Outbox table

`mirror init` provisions this for greenfield projects. Existing outbox tables are supported through column mapping (see config), so adoption does not require a schema change.

```sql
CREATE TABLE mirror_outbox (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  aggregate    text        NOT NULL,   -- e.g. 'loan'
  aggregate_id text        NOT NULL,   -- ordering key, required
  event_type   text        NOT NULL,   -- e.g. 'loan.approved'
  payload      jsonb       NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX ON mirror_outbox (created_at);
```

Rules:

- `aggregate_id` is required and defines the ordering domain. Events that share a value share a lane and are delivered strictly in order, so use the smallest entity whose events must never be reordered. A constant value serialises everything.
- **Mirror never deletes outbox rows.** The application owns retention (a TTL job or a periodic delete). This keeps the table as the replayable system of record and removes a write path from Mirror's credentials.
- Rows are immutable. An update to an outbox row is a new event, not a correction.

---

## Event envelope

This is the public API of the product. Consumers depend on it; it is versioned.

```json
{
  "id": "0f3c9b1e-6a4d-4c1e-9f2a-7d5e8c1b3a90",
  "version": 1,
  "source": "postgres",
  "table": "public.mirror_outbox",
  "op": "insert",
  "key": "loan:8f2a1c",
  "aggregate": "loan",
  "aggregate_id": "8f2a1c",
  "type": "loan.approved",
  "payload": { "amount_cents": 250000, "currency": "NGN" },
  "occurred_at": "2026-11-29T10:12:03.412Z",
  "lsn": "0/16B3748",
  "txid": 48213
}
```

- `id` is the dedupe key. It is stable across retries and replays. It is **not** the outbox primary key — it is derived from `(outbox.id, lsn)` so a replayed WAL record produces the same `id` and an update produces a new one.
- `key` is `"<aggregate>:<aggregate_id>"`. It is the ordering lane and is sent as the `X-Mirror-Key` NATS header. Webhook receivers dedupe on `X-Mirror-Event-Id`.
- `version` bumps only on a breaking envelope change.
- `occurred_at` comes from `created_at` of the outbox row, not from publish time.

NATS subject: `<subject_prefix>.<aggregate>.<event_type>` → `events.loan.loan.approved` is ugly, so the default is `<subject_prefix>.<event_type>` → `events.loan.approved`. Configurable.

Webhook headers:

```
X-Mirror-Event-Id:    <id>
X-Mirror-Event-Type:  <type>
X-Mirror-Timestamp:   <unix seconds>
X-Mirror-Signature:   v1=<hex hmac_sha256(secret, timestamp + "." + raw_body)>
```

Receivers reject timestamps older than 5 minutes and dedupe on `X-Mirror-Event-Id`.

---

## Architecture

```
 Your app                     Mirror (one Go binary)                  Destinations
┌────────────┐   WAL    ┌───────────────────────────────────┐    ┌────────────────┐
│ Postgres   │ ───────> │ 1 Reader    (pglogrepl/pgoutput)  │    │ NATS JetStream │
│            │          │ 2 Decoder   (pgoutput -> Event)   │ ─> │ Webhook (HTTP) │
│ outbox tbl │          │ 3 Router    (type -> sink)        │    │ (later: Kafka, │
└────────────┘          │ 4 Sinks     (retry, sign, DLQ)    │    │  ClickHouse)   │
      ▲                 │ 5 Checkpoint(watermark -> LSN ack)│    └────────────────┘
      │ ack LSN only    └───────────────────────────────────┘
      └──────────────── after every sink acks or DLQs
```

| Component | Responsibility |
|---|---|
| **Reader** | Opens a logical replication slot, consumes `pgoutput`, handles reconnects. |
| **Decoder** | Converts `BEGIN`/`INSERT`/`UPDATE`/`DELETE`/`COMMIT` into `Event` values. |
| **Router** | Maps `event_type` globs to sinks. Unrouted events increment a counter and go to the DLQ — never silently dropped. |
| **Sinks** | Implement `Send(ctx, Event) error`. Own retries, signing, and DLQ writes. |
| **Checkpoint** | Tracks the highest LSN that is fully acknowledged and reports it to Postgres. |

---

## Delivery semantics

**At-least-once.** Never at-most-once, never exactly-once.

The guarantee holds because the LSN is acknowledged only after every sink has either delivered the event or durably written it to the dead-letter store. A crash replays from the last acknowledged LSN.

| Crash point | On restart |
|---|---|
| Before publish | Event re-read from WAL, delivered once. |
| After publish, before ack | Event re-read, delivered twice. Consumer dedupes on `id`. |
| After ack, before LSN report | Event re-read, delivered twice. Consumer dedupes on `id`. |
| Mid-transaction | Only events from uncommitted transactions are absent; committed rows are replayed. |

**No cross-row transaction atomicity.** Each outbox row is an independent event. A transaction that inserts two outbox rows may be observed partially after a crash. If a set of changes must land together, write one outbox row containing all of them.

**Dedupe is the consumer's job, and it is contractually specified.** `id` is stable across retries. NATS JetStream dedupes within `duplicate_window`; webhook receivers must dedupe on `X-Mirror-Event-Id`. Both are documented in the integration guide.

---

## Ordering

Ordering is guaranteed **per `(aggregate_id, sink)`**, and nowhere else.

- Each aggregate gets a bounded in-memory queue (default 1,000 events) and a worker.
- A failing event blocks only its own aggregate queue, up to `max_attempts`, then moves to the DLQ and the queue advances.
- Different aggregates proceed independently.
- With two sinks, each `(aggregate, sink)` pair is ordered independently; a dead webhook for aggregate A does not stall NATS for aggregate A.
- Global ordering is explicitly not provided. If you need it, you need one aggregate or one sink.

---

## Checkpointing

**The replication slot is the only checkpoint.** There is no checkpoint table and Mirror needs no write access to the source database.

- A watermark LSN is maintained in memory: the highest LSN for which all events are acked or DLQ'd.
- Every `checkpoint.interval` (default 1s) Mirror sends a standby status update with that LSN.
- Postgres durably stores it as `pg_replication_slots.confirmed_flush_lsn`.
- On restart, Mirror resumes from `confirmed_flush_lsn`. Nothing else is consulted.

This removes the split-brain between a checkpoint table and the slot, and it keeps the replication role read-only.

---

## Failure policy

| Failure | Behaviour | Data risk |
|---|---|---|
| Sink unreachable | Per-sink retry with exponential backoff and jitter, up to `max_attempts`. | None. |
| `max_attempts` exhausted | Event written to DLQ, watermark advances. `mirror replay` re-sends later. | None. |
| Mirror crash | Replay from `confirmed_flush_lsn`. | Duplicates possible; no loss. |
| Postgres restarts | Reconnect with backoff, resume from LSN. | None. |
| Postgres down / slot stalled | WAL accumulates in the slot. Lag and retained-bytes metrics rise. | Source disk fills if unaddressed. |
| Slot invalidated (`wal_status = lost`) | Refuse to start. Operator must resnapshot or accept the gap. | Events between last ack and invalidation are lost. |
| DLQ volume lost | DLQ contents lost. Outbox rows remain in the source. | Recoverable manually by re-publishing from the table. |
| JetStream dedupe window exceeded | Broker may deliver duplicates. | Consumer must dedupe on `id`. |

**Queue-down policy: retry, alert, never auto-drop the slot.** Mirror will not silently discard position to save disk. The operator chooses between raising `max_slot_wal_keep_size`, restoring the sink, or dropping the slot and accepting a gap. `docs/runbook.md` has the exact commands for each.

---

## Slot management

- The slot is created on first `run`, **not** on `init`. Creating a slot and not consuming it pins WAL from that moment.
- `mirror init` creates the outbox table and the publication, and writes a starter config.
- Preflight checks, printed as a table at startup:
  - `wal_level = logical`
  - the publication exists and covers every configured table
  - the role has `REPLICATION`
  - `max_replication_slots` has headroom
  - `max_slot_wal_keep_size` is set (warn loudly if `-1`)
- Metrics expose `confirmed_flush_lsn`, lag in seconds, and retained WAL bytes. Alert at 10 GB or 15 minutes of lag, whichever first.
- Managed Postgres (RDS, Aurora, Cloud SQL, Supabase, Neon) needs a parameter-group change and usually a reboot for `wal_level=logical`. This belongs in the first paragraph of the quickstart, not in a troubleshooting appendix.

---

## Configuration

```yaml
version: "1"

source:
  postgres:
    dsn: ${DATABASE_URL}
    slot: mirror_slot
    publication: mirror_pub
    tables: [public.mirror_outbox]
    start_at: now                 # now | lsn:0/16B3748
  outbox:
    table: public.mirror_outbox
    columns:
      id: id
      aggregate: aggregate
      aggregate_id: aggregate_id
      event_type: event_type
      payload: payload
      created_at: created_at

sinks:
  events:
    type: nats
    url: ${NATS_URL}
    stream: EVENTS
    subject_prefix: events
    duplicate_window: 1h          # JetStream dedupe window; must exceed worst-case downtime
  customer_hooks:
    type: webhook
    url: ${HOOK_URL}
    secret: ${HOOK_SECRET}
    timeout: 10s
    max_attempts: 8
    backoff_base: 1s              # exponential with jitter, capped at backoff_max
    backoff_max: 1m

routes:
  - match: { event_type: "loan.*" }
    sink: events
  - match: { event_type: "invoice.*" }
    sink: customer_hooks

checkpoint:
  interval: 1s

dlq:
  path: /var/lib/mirror/dlq.db     # SQLite; requires a persistent volume

metrics:
  listen: :9090

log:
  level: info
  format: json
```

`start_at: now` is the default and is the only supported bootstrap in v0.1. There is no snapshot. Adopting Mirror with a non-empty outbox table requires `start_at: lsn:<value>` and accepts that earlier rows are never published — the CLI says so explicitly and requires `--i-understand` for non-empty tables.

---

## CLI

```
mirror init       # create the outbox table, validate privileges, write a starter config
mirror validate   # parse config, run preflight checks, exit non-zero on problems
mirror run        # create the slot if absent, stream, publish
mirror status     # LSN, lag, per-sink throughput, DLQ depth
mirror replay     # re-send DLQ events: --sink, --event-id, --all
mirror slot       # inspect / drop the slot (drop requires --force)
```

---

## Observability

Minimum for v0.1 — a CDC relay fails silently, so these are not optional:

```
mirror_lag_seconds{aggregate}                now - occurred_at of the last published event
mirror_events_published_total{sink,type}
mirror_events_failed_total{sink,type,reason}
mirror_dlq_depth{sink}
mirror_slot_retained_bytes
mirror_checkpoint_lsn
mirror_sink_latency_seconds{sink}
```

`GET /healthz` returns `{"status":"ok"}`. `GET /readyz` returns 503 until the slot has a consumer attached and every sink is reachable, then 200. `GET /status` returns the live counters used by `mirror status`. Both bind to `metrics.listen`.

---

## Security

- The Postgres role is **read-only** plus `REPLICATION`. No `INSERT`, `UPDATE`, or `DELETE` on the source. This is why the slot is the only checkpoint.
- `mirror validate`, logs, and metrics redact the DSN. Redaction is a tested function, not a convention.
- Webhook secrets should come from the environment (`secret: "${HOOK_SECRET}"`), not be written into the config file. Signatures are HMAC-SHA256 over `timestamp.body` with a 5-minute replay window.
- NATS supports `tls://` and credentials (`user`/`password` or `nkey_seed`); the config schema includes them from day one so it does not need a breaking change later.
- Outbound webhook URLs are operator-configured, but the sink enforces a timeout, a response-size cap, and no redirects, so a misconfigured endpoint cannot hang the pipeline.

---

## Testing

The at-least-once claim is only as good as the crash test.

- **Crash harness**: a `kill -9` injection at four points — before publish, after publish before ack, after DLQ write before LSN report, and mid-transaction. Each run asserts zero lost events and documents the duplicate count.
- **Integration**: the real binary against Postgres (`wal_level=logical`) and NATS JetStream from the compose stack. Tests skip unless `DATABASE_URL` and `NATS_URL` are set.
- **Webhook simulator**: a local receiver that verifies signatures, with `/fail`, `/ok`, and `/slow` toggles, so the DLQ and replay paths are demoable.
- **Ordering test**: random interleaved inserts across N aggregates, asserting per-aggregate order at the consumer and no gaps.
- **Fuzz**: the pgoutput decoder is fuzzed (`make fuzz`); it found and fixed two allocation bugs in how frames are validated.

---

## Connectors

Sinks are plugins behind a small interface; the core owns ordering, retries, the dead-letter store and the watermark. See [docs/sinks](docs/sinks/README.md) for each one's delivery semantics, and [docs/writing-a-sink.md](docs/writing-a-sink.md) to add your own.

| Source | Notes |
|---|---|
| Postgres | always |
| MySQL | default build; see [docs/sources/mysql.md](docs/sources/mysql.md) |

| Sink | Build |
|---|---|
| NATS JetStream, webhook | always |
| Kafka (and Redpanda, MSK, Confluent, Event Hubs), SQS, SNS, ClickHouse | default build; left out of `go build -tags slim` |

```
mirror sink test <name>          # check connection and credentials, publish nothing
mirror sink test <name> --send   # also send one marked probe event
```

An event goes to **every** sink whose route matches its type.

---

## Scope

### v0.1 — in

- Postgres source, logical replication, `pgoutput`.
- Outbox mode only.
- NATS JetStream and HTTP webhook sinks.
- Per-aggregate ordering, bounded queues, DLQ with replay.
- Slot management, preflight validation, reconnects, graceful shutdown.
- `init`, `validate`, `run`, `status`, `replay`, `slot`.
- Prometheus metrics, `/healthz`, `/readyz`.
- Docker image and a `docker-compose` demo (Postgres + NATS + failing webhook receiver).

### v0.1 — out

- MongoDB source.
- Snapshot / backfill / `full_load_then_continuous`.
- Table-to-table sync, transforms, joins, schema evolution.
- Kafka and ClickHouse sinks.
- Web UI, HA, leader election.

Those are v0.2+ and none of them may leak into the v0.1 code path. `phases.md` schedules the connectors (Kafka, SQS, MySQL, ClickHouse and more) as Phases 6–9.

---

## Decisions

| # | Decision | Rationale |
|---|---|---|
| 1 | This file is the only spec. | The two prior docs described two different products. |
| 2 | Postgres outbox only. | Narrowest useful scope; avoids snapshot and cross-DB type mapping. |
| 3 | At-least-once, consumer dedupes on `id`. | Exactly-once across a DB and a broker is not achievable without distributed transactions. |
| 4 | Per-row events, no cross-row atomicity. | Documented and testable; multi-row atomicity is the app's job. |
| 5 | Slot LSN is the only checkpoint. | Removes split-brain, keeps the source role read-only. |
| 6 | Ordering per `(aggregate_id, sink)`. | Global ordering caps throughput and is not what outbox consumers need. |
| 7 | DLQ after `max_attempts`; watermark advances. | One dead endpoint must not stall every other aggregate or fill the source disk. |
| 8 | `start_at: now` only; no snapshot in v0.1. | Greenfield is the honest v0.1 story. |
| 9 | Mirror never deletes outbox rows. | Keeps the table replayable and the source role read-only. |
| 10 | JetStream dedupe window is explicit config. | The 2-minute default silently duplicates after a longer outage. |
| 11 | A route match fires every matching sink, not just the first. | An event can fan out to several destinations; each delivery retries and dead-letters on its own. |
