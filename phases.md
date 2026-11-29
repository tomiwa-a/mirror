# Phases

Build order. Phases 1–5 delivered v0.1; phases 6–9 add connectors. Finish one before starting the next.

`README.md` is the spec. This file is the order of work.

---

## Ground rules

Apply to every phase.

- **stdlib first.** Add a dependency only when stdlib genuinely can't do it.
- **Small interfaces at the consumer.** `Sink` has two methods, not ten.
- **Errors:** wrap with `%w`, and classify retryable vs permanent. The retry policy depends on that distinction.
- **`context.Context` on every I/O call.** No exceptions.
- **No global state.** Everything hangs off a `Pipeline` or an `App` struct.
- **Comments explain *why*.** Never restate the function name, never narrate the code. If a block needs a paragraph, rename things instead.
- **Tests are table-driven** where there's more than one case.
- **One binary, no cgo.** Cross-compiles cleanly.
- **No premature packages.** A package appears when it has a reason to exist, not to look organised.
- **The plugin rule.** A connector adds files only inside its own package plus one registration line (see Phases 6–9).

### Dependencies

| Purpose | Package |
|---|---|
| CLI | `spf13/cobra` |
| Config | `gopkg.in/yaml.v3` (no viper) |
| Postgres | `jackc/pgx/v5`, `jackc/pglogrepl` |
| NATS | `nats-io/nats.go` |
| DLQ | `modernc.org/sqlite` (pure Go, no cgo) |
| Metrics | `prometheus/client_golang` |
| IDs | `google/uuid` |
| Tests | `testcontainers/testcontainers-go` (test-only) |

No ORM, no DI framework, no zap, no viper.

Phases 6–9 add one client library per connector (franz-go, AWS SDK v2, go-mysql, clickhouse-go, amqp091-go, the Pub/Sub client, go-redis). Each is imported only by its own package.

### Definition of done for a phase

A phase is done when its exit criteria pass **from a clean checkout** — `make build && make test` on a machine that has never run the project.

---

## Phase 1 — Scaffold

**Goal:** an empty but real project. Everything compiles, nothing pretends to work.

**Deliverable:** `mirror --help`, `mirror validate mirror.example.yaml`, and `docker compose up` all work.

### Layout

```
mirror/
├── cmd/mirror/main.go          # thin: parse, run, exit
├── internal/
│   ├── cli/                    # cobra commands
│   ├── config/                 # YAML, ${ENV} expansion, strict validation
│   ├── event/                  # envelope, deterministic ID
│   ├── source/postgres/        # slot, reader, pgoutput decoder
│   ├── outbox/                 # DDL, column mapping
│   ├── router/                 # event_type glob → sink
│   ├── pipeline/               # lanes, queues, dispatcher, workers
│   ├── checkpoint/             # watermark, standby status updates
│   ├── sink/                   # Sink interface, retry policy
│   │   ├── nats/
│   │   └── webhook/
│   ├── dlq/                    # SQLite store, replay
│   └── observability/          # metrics, health, slog setup, redaction
├── test/
│   ├── integration/            # testcontainers
│   ├── crash/                  # kill -9 harness
│   └── fixtures/               # captured pgoutput bytes, sample configs
├── bench/                      # throughput and latency harness
├── deploy/                     # docker-compose, Dockerfile
├── docs/                       # quickstart, envelope, runbook
├── Makefile
└── go.mod
```

`test/` and `bench/` exist from day one and are wired into `make test` and `make bench`, even while empty.

### Work

- [x] `go mod init github.com/tomiwa-a/mirror`, Go 1.24.
- [x] All packages exist with their public types declared and `TODO` bodies that compile.
- [x] CLI: `init`, `validate`, `run`, `status`, `replay`, `slot`, `--version`.
- [x] Config: parse YAML, expand `${ENV}`, reject unknown fields, validate required fields, produce readable errors with line numbers.
- [x] `mirror.example.yaml` matching the README.
- [x] Logging: `slog` JSON, level from config, DSN redaction as a tested function.
- [x] `deploy/docker-compose.yml`: Postgres 16 (`wal_level=logical`), NATS 2.10 (`-js`), and a webhook receiver with `/fail` and `/slow` toggles.
- [x] `Makefile`: `build`, `test`, `lint`, `bench`, `up`, `down`, `clean`.
- [x] `.gitignore`, `.golangci.yml`, GitHub Actions running `vet`, `test`, `build`.
- [x] `docs/` stubs for quickstart, envelope, runbook.

### Exit criteria

- [x] `make build` produces `bin/mirror`.
- [x] `mirror validate mirror.example.yaml` exits 0; a bad config exits non-zero with a useful message.
- [x] `docker compose up -d` is healthy; `psql` connects; `nats` stream API responds.
- [x] `go test ./...` and `go vet ./...` pass.
- [ ] CI is green on a fresh clone. *(pending the first push)*

**Size:** S.

---

## Phase 2 — Read the WAL

**Goal:** connect to Postgres, decode changes, print correct events. No sinks yet.

**Deliverable:** `mirror run --dry-run` prints one JSON line per outbox insert within a second.

### Work

- [x] `mirror init`: create `mirror_outbox` if absent, write a starter config, refuse to overwrite without `--force`.
- [x] Preflight: `wal_level`, publication coverage, `REPLICATION` privilege, `max_replication_slots` headroom, `max_slot_wal_keep_size` warning. Print as a table.
- [x] Slot creation on first `run` only, never on `init`.
- [x] `pglogrepl` reader: connect, identify system, start replication at `confirmed_flush_lsn` or `start_at`.
- [x] Decoder: `BEGIN`, `COMMIT`, `RELATION`, `INSERT`, `UPDATE`, `DELETE`, text format only.
- [x] Unchanged TOAST columns: decode as absent, never as empty. Log once per table.
- [x] Envelope construction: stable `id` derived from `(outbox.id, lsn)`, `occurred_at` from `created_at`.
- [x] Outbox column mapping from config.
- [x] `--dry-run` prints the envelope as JSON to stdout.
- [x] Graceful shutdown on SIGINT/SIGTERM: stop reading, flush, exit 0.
- [x] Unit tests for the decoder using captured byte fixtures in `test/fixtures/`.

### Exit criteria

- [x] `psql -c "INSERT INTO mirror_outbox ..."` produces the correct JSON on stdout within one second.
- [x] `UPDATE` and `DELETE` on a test table decode correctly (outbox itself is insert-only).
- [x] Ctrl-C exits cleanly and the slot is left intact.
- [x] Restart resumes from the right position — no duplicates, no gaps, in dry-run.
- [x] Decoder tests cover every message type plus a truncated frame.

**Size:** M. This is the learning-heavy phase. Budget for it.

---

## Phase 3 — Delivery engine

**Goal:** turn events into ordered, retried, checkpointed deliveries. Sinks are still fake.

**Deliverable:** a run where one aggregate fails permanently and everything else completes, with the watermark advancing correctly.

### Work

- [x] Lane map: `aggregate:aggregate_id` → bounded queue, created on demand.
- [x] Global buffered-event cap and idle lane eviction. Per-lane limits alone are not enough.
- [x] Dispatcher: hands lanes with pending work and nothing in flight to free workers.
- [x] Worker pool: `workers` config, default 8.
- [x] Backpressure: reader blocks when a lane is full. Document that this surfaces as WAL growth.
- [x] Retry policy: exponential backoff with jitter, `max_attempts`, retryable vs permanent classification.
- [x] Watermark: min across in-flight events; advance only when every sink has acked or DLQ'd.
- [x] Standby status update on `checkpoint.interval`.
- [x] DLQ: SQLite schema keyed by `(event_id, sink)`, write-before-advance, upsert on replay.
- [x] In-memory sink for tests, with scriptable failures.
- [x] Router: glob match on `event_type`; unrouted events go to DLQ and increment a counter.

### Exit criteria

- [x] 100 events across 10 aggregates with one permanently failing aggregate: the other 9 finish, the failed one lands in the DLQ, the watermark advances.
- [x] Per-aggregate order is asserted at the sink in every test.
- [x] A full lane blocks the reader and does not grow memory past the global cap.
- [x] `kill -9` mid-stream, restart: no loss. (Manual check here; automated in Phase 5.)
- [x] `go test -race ./internal/pipeline/...` passes.

**Size:** L. The hardest correctness work in the project.

---

## Phase 4 — Sinks and operations

**Goal:** real destinations and the commands needed to run it.

**Deliverable:** the `docker compose` demo works end to end, including DLQ replay.

### Work

- [x] NATS sink: connect, ensure the stream exists, publish with `Nats-Msg-Id`, honour `duplicate_window`, handle ack timeouts.
- [x] Webhook sink: HMAC-SHA256 over `timestamp.body`, `X-Mirror-*` headers, timeout, no redirects, response size cap, per-endpoint concurrency limit.
- [x] `mirror status`: LSN, lag, per-sink throughput, DLQ depth, per-lane queue depth.
- [x] `mirror replay`: `--sink`, `--event-id`, `--all`, with a confirmation prompt for `--all`.
- [x] `mirror slot`: inspect; `drop` requires `--force` and prints what is lost.
- [x] Metrics: `lag_seconds`, `events_published_total`, `events_failed_total`, `dlq_depth`, `slot_retained_bytes`, `checkpoint_lsn`, `sink_latency_seconds`.
- [x] `/healthz` and `/readyz`.
- [x] Dockerfile: static, distroless, non-root, ~20MB.
- [x] Docs: quickstart, envelope reference, failure runbook (slot filling, invalidated slot, DLQ replay, resnapshot).

### Exit criteria

- [x] Insert a row → a NATS subscriber prints the event.
- [x] Insert a row → the webhook receiver verifies the signature and prints it.
- [x] Toggle `/fail` → events land in the DLQ, other aggregates keep flowing, `mirror status` shows it.
- [x] `mirror replay --sink customer_hooks --all` re-delivers with the same `id`.
- [x] `/readyz` returns 503 when the slot is not streaming, 200 when it is.
- [x] The full demo runs from `docker compose up` with no manual setup.

**Size:** M–L.

---

## Phase 5 — Test, benchmark, harden, ship

**Goal:** prove the guarantee and make the thing boring to operate.

**Deliverable:** a tagged release with published numbers and a runbook.

### Work

- [x] **Crash harness** (`test/crash/`): `kill -9` at four points — before publish, after publish before ack, after DLQ write before LSN report, mid-transaction. Each run asserts zero loss and records the duplicate count.
- [x] **Integration tests** (`test/integration/`): testcontainers for Postgres and NATS, covering slot creation, invalid slot, reconnect, and JetStream dedupe window expiry. *(real binary against the compose stack, not testcontainers; an invalidated slot is rejected by preflight but not integration-tested)*
- [x] **Fuzz test** the pgoutput decoder. It parses a binary protocol; fuzzing is cheap and finds real bugs. *(found and fixed two unbounded-allocation bugs)*
- [x] **Race detector** across the whole suite in CI. *(CI runs it; first push pending)*
- [x] **Benchmarks** (`bench/`): decoder throughput, envelope encoding, dispatcher under 1k/10k lanes, end-to-end with a no-op sink. Record real numbers in `docs/benchmarks.md`. No invented targets.
- [x] **Hardening:** connection loss, slot invalidation (`wal_status = lost`), DLQ disk full, context cancellation, panic recovery per worker.
- [x] **Cleanup:** delete dead code and `TODO`s, run `staticcheck` and `govulncheck`, verify every README claim against the code, keep godoc only on exported API.
- [ ] **Release:** goreleaser, version stamping, checksums, Docker image, quickstart verified from scratch in under five minutes. *(goreleaser config validates but has not cut a release; quickstart not yet timed by a newcomer)*

### Exit criteria

- [x] Crash harness passes at all four injection points, repeatedly.
- [ ] `go test -race ./...` green; integration suite green in CI. *(green locally; CI not run yet, nothing is pushed)*
- [x] `go test -fuzz` runs clean for the committed corpus.
- [x] Benchmark numbers published, with the hardware they were measured on.
- [ ] A person who has never seen the project goes from zero to a delivered event in under five minutes using only `docs/quickstart.md`.
- [x] `README.md` contains no claim the code does not satisfy. *(audited claim by claim; several were wrong and are fixed)*

**Size:** M.

---

## Phases 6–9 — Connectors

Phases 1–5 delivered v0.1: Postgres in, NATS and webhooks out. Phases 6–9 widen what Mirror connects to, without touching its guarantees. Order: destinations first (most reach for least effort), then a second source, then analytics, then the long tail of brokers.

### The plugin rule

A connector is a plugin behind a small interface (hexagonal / ports-and-adapters). The core owns ordering, retries, the watermark, the dead-letter store and metrics. A connector owns talking to one system.

> A new connector adds files **only inside its own package**, plus **one registration line**. If adding one means editing the pipeline, router, watermark or DLQ, the interface is wrong: fix the interface first.

A connector is done only when it has all of: it passes the shared conformance suite, it has a docs page, it has a compose demo, it passes the crash harness, and the README connector table is true.

### Decisions pinned for Phases 6–9

These were defaults proposed during planning. Change them here, in this file, before the phase that depends on them starts.

| # | Decision | Applies to |
|---|---|---|
| 11 | Routing becomes **all-match**: every matching route fires. Today it is first-match, so overlapping patterns will start delivering to more than one sink. | Phase 6 |
| 12 | **MySQL keeps its own checkpoint** in a local SQLite file, written after the sink ack. This replaces "the slot is the only checkpoint" for MySQL only. | Phase 7 |
| 13 | **MariaDB is best-effort**: run in CI, not a supported-and-guaranteed target. | Phase 7 |
| 14 | **Snapshot / existing-table adoption stays unscheduled.** It is the biggest remaining adoption blocker and the prerequisite for table sync; revisit after Phase 7. | Later |
| 15 | **Optional connectors are build-tagged.** Each registers from its own file marked `!slim`; `-tags slim` builds the core only (Postgres, NATS, webhook). The default release includes every connector except Pub/Sub, which measured at +10 MB alone and +23 MB in a full build (it pulls in gRPC and protobuf); Pub/Sub is added with `-tags pubsub`, and Phase 9 confirms that with real numbers. Sizes are recorded every phase. | All |

---

## Phase 6 — Sink plugin foundation, Kafka, SQS

**Goal:** turn "add a destination" into a clean, tested recipe, then use it for the two biggest destinations.

**Deliverable:** the demo delivers to a Kafka topic and an SQS queue, and a newcomer can write a sink by following one document.

### Work

**Foundation**

- [x] **Sink registry.** Each sink package registers itself (`sink.Register("kafka", factory)`); the `switch` in `cli/build.go` goes away.
- [x] **Per-sink config.** Each sink defines and strictly validates its own settings; the single flat config struct with every sink's fields goes away. Unknown fields are still rejected.
- [x] **Common sink options** every sink gets for free: `max_attempts`, backoff, concurrency.
- [x] **The sink contract**, written in `docs/writing-a-sink.md`: block until the destination confirms; return a *permanent* error for anything that can never succeed; set the event id and ordering key; honour context cancellation; be safe to call concurrently.
- [x] **Conformance suite** (`sinktest`): delivery, retryable vs permanent classification, cancellation, concurrency, oversize messages. A sink that fails it does not ship.
- [x] **Sink template** and a worked example, so a new sink is roughly 50 lines.
- [x] **Build tags** (decision 15): optional connectors register from `!slim` files, so `go build -tags slim` produces a core-only binary. CI builds both variants, runs the tests that apply to each, and prints their sizes.
- [x] **`mirror sink test <name>`**: by default checks connection, credentials and that the topic or queue exists. `--send` sends a clearly marked probe event, so nobody's production consumers are surprised.

**Fan-out**

- [x] One event can reach several sinks (decision 11). The watermark waits for every delivery of an event; a failing sink dead-letters while the others still deliver.
- [x] Document the first-match to all-match change.

**Connectors**

- [x] **Kafka** (franz-go): key `aggregate:id`, `acks=all`, idempotent producer, event id in a header, SASL and TLS, topic must already exist (`sink test` checks), oversize is permanent. Covers Apache Kafka, Confluent, Redpanda, MSK and Azure Event Hubs.
- [x] **AWS SQS and SNS**, standard and FIFO: default credential chain (IAM roles work, no keys in config), FIFO group id = key and dedup id = event id, over 256 KB is permanent. Document FIFO's 5-minute dedupe window next to JetStream's.
- [x] Compose profiles for Redpanda and LocalStack. *(LocalStack is pinned to 3.8.1: newer releases refuse to start without an account token.)*
- [x] A docs page per sink with its delivery semantics and gotchas.
- [x] **Crash harness made sink-agnostic**, so the four `kill -9` points run against NATS, Kafka and SQS.

### Exit criteria

- [x] The conformance suite passes for every sink, including webhook and NATS. *(The SNS ordering check is skipped with a stated reason: LocalStack reorders SNS FIFO fan-out even though SNS assigns increasing sequence numbers to our publishes in order.)*
- [x] The crash harness passes for NATS, Kafka and SQS: no loss, duplicates recorded. *(Three delivery points run against each destination. The after-dead-letter point runs once, against a rejecting webhook, because the dead-letter path does not depend on the destination.)*
- [x] One event routed to two sinks with one failing: the failing one is dead-lettered, the other delivers, the watermark advances.
- [x] `mirror sink test` catches a missing topic, a missing queue and an unreachable broker. *(Wrong credentials are not exercised: the local emulators accept any.)*
- [x] Following only `docs/writing-a-sink.md`, a new sink is added by changing only its own package and one registration line. *(Kafka, SQS and SNS needed no core logic changes, and the doc's example sink passes the suite. An outsider following the doc is Phase 9's test.)*
- [x] The slim and default builds both pass the suites that apply to them, and their sizes are recorded. *(`make size`: 23.2 MB default, 17.2 MB slim on darwin/arm64.)*

**Size:** L.

---

## Phase 7 — Source plugin foundation and MySQL

**Goal:** let Mirror read from more than one kind of database, then add MySQL.

**Deliverable:** the same demo works against a MySQL outbox, and Postgres behaves exactly as before.

The phase has two halves of roughly equal weight: 7a is a refactor, 7b is MySQL itself.

### Work

**7a. The source abstraction (Postgres must stay green)**

- [x] A **`Source` interface**: preflight, stream, checkpoint, stats, close. Postgres becomes the first adapter.
- [x] **Opaque position.** The watermark never compares positions, only the order of commits, so the position becomes an opaque token instead of a `uint64`.
- [x] A **source registry**, with config that keeps existing `source.postgres:` files valid. *(Sources parse their own settings like sinks do, so the config knows no Postgres field.)*
- [x] `status` becomes source-neutral; `slot` stays Postgres-specific. Metrics become source-neutral, with the old names kept for Postgres.
- [x] **Gate:** before any MySQL code is written, the full Postgres unit, integration and crash suites pass unchanged. *(Run with NATS as the destination; the Kafka and SQS crash runs were not repeated for this refactor.)*

**7b. MySQL**

- [x] Binlog reader (go-mysql) as a replica with its own `server_id`. Insert, update and delete rows map to the same events; the `XID` event is the commit boundary.
- [x] **GTID** when enabled, file plus offset otherwise.
- [x] **Column names:** require `binlog_row_metadata=FULL` on MySQL 8; fall back to an information-schema lookup, best-effort, where it does not exist.
- [x] **Types:** JSON, DECIMAL, DATETIME and time zones, BLOB, each with tests.
- [x] **`mirror init` for MySQL:** outbox table (`CHAR(36)` id, `JSON` payload, `DATETIME(6)`). There is no publication.
- [x] **Preflight:** `binlog_format=ROW`, row image, privileges (`REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT`), and a warning when binlog retention is short.
- [x] **Own checkpoint** (decision 12): a local SQLite file, written after the sink ack. Recorded as a new decision beside decision 5.
- [x] **Purge-aware failure policy.** MySQL deletes old binlogs on a timer, so a long outage loses position instead of filling the disk. Refuse to start if the saved position was purged; expose a metric for how close the position is to being purged.
- [x] `start_at: earliest` (replay all retained binlog, duplicates are fine) alongside `now`.
- [x] Envelope stays at version 1: `source` is `mysql` and `lsn` carries the position string. Documented.
- [x] Managed-service docs: RDS and Aurora (binlog retention procedure), Cloud SQL; PlanetScale listed as unsupported (no binlog access).
- [x] MySQL 8 in compose and CI. *(MariaDB best-effort from decision 13 is not done: untested and documented as unsupported.)*
- [x] Fuzz the translation layer. *(One 20s run, 3.2M executions, clean; not repeated in CI.)*

### Exit criteria

- [x] The Postgres suites pass unchanged after 7a.
- [x] The demo runs end to end on MySQL. *(Run by hand and by the integration tests with NATS; there is no MySQL compose demo config yet.)*
- [x] The crash harness passes at all four points on MySQL. *(NATS destination only; Kafka and SQS skipped when not running.)*
- [x] Restarting after a purged position refuses to start with a clear message.
- [x] Losing the checkpoint file and restarting with `start_at: earliest` recovers with duplicates and no loss. *(With NATS the replayed events carry the same ids and are dropped by its dedupe window, so the test sees exactly five messages.)*
- [x] Adding MySQL changed no core file except registering the new source. *(Plus the generic harness and config plumbing done in 7a.)*

**Size:** L (two halves, each roughly M).

---

## Phase 8 — Batching and ClickHouse

**Goal:** ClickHouse wants events in big groups, not one at a time. Add that capability, then connect ClickHouse.

**Deliverable:** business events land in ClickHouse, and a documented query answers "total approved per day".

ClickHouse receives events and does the adding-up itself with SQL. Mirror does not aggregate. Copying whole tables is a different product and stays on the later list.

### Work

**Batching foundation**

- [x] **Optional batch interface**: a sink can accept a group of events in one call.
- [x] **A batching lane per sink**: events collect until `batch_size` or `flush_interval`, with ordering switched off for that sink (analytics does not need it).
- [x] **A failed batch is retried whole.** A permanent failure **splits the batch to isolate the bad event**, so one poison event does not dead-letter a thousand good ones.
- [x] The watermark holds every event until its batch is confirmed; the global buffer cap still applies.
- [x] Batch-size and flush metrics.
- [x] Conformance suite extended for batch sinks. *(Proved on the memory sink; ClickHouse will be the first real one.)*

**ClickHouse**

- [x] Batch insert over the native protocol.
- [x] **Table setup:** `ReplacingMergeTree` keyed by event id, which absorbs duplicates; a setup command creates it.
- [x] A deterministic dedupe token per batch.
- [x] Docs with copy-pasteable queries, including the `FINAL` caveat for exact counts.
- [x] Compose demo with a sample "approved value per day" query and a materialized-view example. *(A compose profile for ClickHouse plus `deploy/mirror.clickhouse.yaml` and queries in the docs, all run by hand; Mirror itself is not a compose service for this demo. The view counts distinct ids; a running sum would double-count after a re-cut batch, which the docs say.)*

**Stretch, on the same foundation**

- [ ] S3/Parquet: the object key derives from the batch range, so a retried upload overwrites the same object.
- [ ] BigQuery.

### Exit criteria

- [x] The crash harness passes for ClickHouse: no loss, and duplicates collapse under the documented query. *(Three source-side points, on Postgres and MySQL; the after-DLQ point needs a failing sink, so it is covered by the poison test instead.)*
- [x] A poison event inside a batch is isolated and dead-lettered while the rest of the batch lands.
- [x] A 1,000-event batch is a single insert, verified from ClickHouse's own insert log.
- [x] The conformance suite passes, including the batch extension. *(No outage or rejection hooks: ClickHouse retries those by design, covered by unit tests; per-key order is skipped because batches do not keep it.)*
- [x] Adding ClickHouse changed no core file except what the batching foundation required. *(That meant a `Setuper` interface and a `sink setup` command, both generic.)*

**Size:** L.

---

## Phase 9 — More destinations

**Goal:** add the remaining common brokers, and prove the plugin design works for someone who is not us.

**Deliverable:** four more sinks, each added with only its own package.

### Work

- [ ] **RabbitMQ:** exchange plus routing key, publisher confirms, persistent messages, reconnect on channel loss.
- [ ] **Google Pub/Sub:** ordering keys, tested against the emulator.
- [ ] **Redis Streams:** `XADD` with the event id as a field, no unsafe trimming by default, TLS and ACL.
- [ ] **stdout and file sink** (JSON lines) for local development.
- [ ] **`exec` sink**: pipe each event as a JSON line to a command's stdin; exit 0 means delivered. An escape hatch for anything we do not ship, with a concurrency limit and a timeout.
- [ ] **Only if there is demand:** Kinesis, EventBridge, Azure Service Bus.
- [ ] README connector table and a "choosing a sink" comparison.

### Exit criteria

- [ ] Every new sink passes the conformance suite and the sink-agnostic crash harness.
- [ ] Each sink's addition touches only its own package and one registration line, checked from the git diff.
- [ ] Each sink has a compose demo and a docs page.
- [ ] Someone who did not write the project follows `docs/writing-a-sink.md` and delivers a working sink, or the document is fixed until they can.
- [ ] Binary size is re-measured; Pub/Sub stays behind `-tags pubsub` unless the real numbers say otherwise.

**Size:** M for four sinks, because the foundation does the hard work.

---

## Later, not scheduled

- **Snapshot and existing-table adoption** (decision 14).
- **Trigger helper** that writes row changes into the outbox.
- **Table sync** into a warehouse.
- **MongoDB and SQL Server** as sources.
- **Custom builder** (`mirror build --with <module>`): compiles community connectors that live in other repositories into one binary. The registry already makes this possible; the builder is a thin wrapper over `go build`.
- **Out-of-process plugins** over gRPC or stdio, so non-Go connectors can be installed without rebuilding. Deferred because the acknowledgement guarantee has to survive a process boundary; revisit once someone needs it.

---

## Demo at each phase

| Phase | What you can show |
|---|---|
| 1 | `mirror --help`, a validated config, a running Postgres + NATS |
| 2 | A row inserted in `psql` appears as JSON on stdout |
| 3 | Ordered delivery, a DLQ entry, a watermark that advances |
| 4 | A real NATS subscriber and a signed webhook, then a replay |
| 5 | Crash tests, benchmarks, and a five-minute install |
| 6 | Events reach a Kafka topic and an SQS queue; `mirror sink test` catches bad credentials |
| 7 | The same demo on MySQL, with Postgres unchanged |
| 8 | Events land in ClickHouse and a query shows approved value per day |
| 9 | RabbitMQ, Pub/Sub and Redis Streams, and an outsider adds a sink from the docs |

---

## Out of scope

Everything in `README.md` under **v0.1 — out** is out until a phase above schedules it. Phases 6–9 schedule MySQL, Kafka, SQS, ClickHouse and the other brokers. Everything under **Later, not scheduled** stays out. No UI, no HA. If a phase starts pulling in something not listed for it, stop and re-read this file.
