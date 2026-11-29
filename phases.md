# Phases

v0.1 build order. Five phases. Finish one before starting the next.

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

## Demo at each phase

| Phase | What you can show |
|---|---|
| 1 | `mirror --help`, a validated config, a running Postgres + NATS |
| 2 | A row inserted in `psql` appears as JSON on stdout |
| 3 | Ordered delivery, a DLQ entry, a watermark that advances |
| 4 | A real NATS subscriber and a signed webhook, then a replay |
| 5 | Crash tests, benchmarks, and a five-minute install |

---

## Out of scope

Everything in `README.md` under **v0.1 — out** stays out. No snapshot, no MySQL, no ClickHouse, no UI, no HA. If a phase starts pulling one of those in, stop and re-read the spec.
