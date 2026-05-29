# Mirror — CDC-Based Multi-DB Sync Engine

A lightweight change data capture (CDC) engine that replicates data between different database types in near-real-time. Single Go binary. Declarative YAML pipelines. No Kafka, no Zookeeper, no JVM.

## The Problem

Data teams waste enormous time on ETL. Setting up Debezium requires Kafka, Zookeeper, and a PhD. Fivetran costs $100K+/year. Most teams just want "keep this analytics table in sync with my production DB." Mirror does exactly that.

### Existing Tools & Their Friction

| Tool | Friction |
|---|---|
| **Debezium** | Requires Kafka + Zookeeper + Kafka Connect cluster. JVM-heavy. Complex config for sink connectors. |
| **Fivetran** | Expensive ($100K+ for moderate volume). Closed source. Limited sink customization. |
| **Airbyte** | Heavy (requires Docker + scheduler). Batch-oriented, not real-time CDC. Schema evolution is fragile. |
| **pg_chameleon** | MySQL → Postgres only. Single-direction. No active maintenance. |
| **Custom scripts** | Fragile, no checkpointing, no schema evolution handling, no observability. |

**Mirror's niche:** Real-time CDC for teams that find Debezium overkill and Fivetran too expensive. Single binary, declarative YAML, exactly-once semantics, Go-native.

---

## Core Philosophy

1. **Single binary, zero ceremony.** Download and run. No cluster to manage.
2. **Declarative over imperative.** Pipelines defined in YAML, synced from Git.
3. **Work with what you have.** Connect to your existing Postgres/MySQL/Mongo. No special setup beyond enabling logical replication.
4. **Handle failure gracefully.** Automatic reconnection, checkpoint replay, dead letter queues, lag alerts.
5. **Observable by default.** Prometheus metrics, structured logs, OpenTelemetry traces, web dashboard.

---

## Architecture Overview

```
┌──────────────┐     WAL/Binlog/ChangeStream      ┌────────────────┐
│              │ ────────────────────────────────> │                │
│  Source DB   │                                   │    Mirror      │
│  (Postgres,  │                                   │                │
│   MySQL,     │     ┌──────────┐  ┌──────────┐   │  ┌──────────┐  │
│   MongoDB)   │     │ Snapshot │  │   CDC    │   │  │Transform │  │
│              │     │  Worker  │  │  Worker  │   │  │  Engine  │  │
└──────────────┘     └──────────┘  └──────────┘   │  └──────────┘  │
                                                    │       │        │
                 ┌────────────┐                     │  ┌────▼─────┐  │
                 │ Checkpoint │◄────────────────────┤  │  Sink    │  │
                 │   Store    │                     │  │ Router   │  │
                 └────────────┘                     │  └────┬─────┘  │
                                                    └───────┼────────┘
                                                            │
                                   ┌────────────────────────┼──────────────┐
                                   │                        │              │
                                   ▼                        ▼              ▼
                            ┌──────────┐            ┌──────────┐    ┌──────────┐
                            │ BigQuery │            │ClickHouse│    │   S3 /   │
                            │          │            │          │    │ Parquet  │
                            └──────────┘            └──────────┘    └──────────┘
```

### Components

- **Source Connectors** — Read change events from source databases using native CDC protocols
- **Snapshot Worker** — Initial full-table dump for backfill
- **CDC Worker** — Streams real-time changes after snapshot
- **Transform Engine** — Column mapping, type casting, computed fields, filtering
- **Sink Router** — Fan-out changes to one or more target systems
- **Checkpoint Store** — Durable WAL position tracking for exactly-once delivery

---

## Pipeline Definition (YAML)

```yaml
# mirror.yaml
version: "1"

pipelines:
  - name: orders-to-analytics
    source:
      type: postgres
      dsn: "${POSTGRES_DSN}"
      slot: mirror_orders_slot
      publication: mirror_orders_pub
      tables:
        - public.orders
        - public.order_items
        - public.customers
    sink:
      type: bigquery
      project: my-analytics-project
      dataset: production
      table_prefix: mirror_
      write_mode: streaming  # streaming | batch | merge
    transform:
      - field: orders.total_cents
        to: total_dollars
        expr: "total_cents / 100.0"
      - field: customers.email
        to: email_hash
        expr: "sha256(email)"
    mode: continuous  # full_load | continuous | full_load_then_continuous
    checkpoint:
      store: source_db  # source_db | postgres | s3
      interval: 10s
    error_handling:
      dead_letter: true
      max_retries: 5
      backoff: exponential
    schema_evolution:
      on_new_column: add_to_sink    # add_to_sink | ignore | stop_pipeline
      on_dropped_column: null_fill  # null_fill | ignore | stop_pipeline
      on_type_change: try_cast     # try_cast | null_fill | stop_pipeline

  - name: realtime-search-sync
    source:
      type: mysql
      dsn: "${MYSQL_DSN}"
      server_id: 1001
      tables:
        - shop.products
        - shop.categories
    sink:
      type: elasticsearch
      urls:
        - http://es-node1:9200
        - http://es-node2:9200
      index: products_search
      id_field: product_id
    mode: continuous
```

---

## Case Scenarios

### 1. Real-Time Analytics Pipeline

**Situation:** Ops DB is Postgres (OLTP). Analytics team needs data in BigQuery (OLAP) for dashboards and reports.

**Mirror setup:**
```yaml
source: postgres (orders, customers, payments)
sink: bigquery (streaming inserts)
mode: full_load_then_continuous
transform: orders.total_cents → total_dollars (/ 100)
```

**Result:** <5 second lag. No Kafka. No ETL scripts. Analytics dashboards are near-real-time.

---

### 2. Customer-Facing Dashboard via ClickHouse

**Situation:** MySQL app DB handles transactions. Product team wants a customer-facing analytics dashboard that queries at sub-50ms.

**Mirror setup:**
```yaml
source: mysql (orders, customers, order_items)
sink: clickhouse (MergeTree engine, partitioned by month)
mode: continuous
```

**Result:** ClickHouse stays in sync via MySQL binlog. Dashboard queries are blazing fast. MySQL is untouched.

---

### 3. Full-Text Search Index Sync

**Situation:** Products are managed in Postgres. Customer search queries hit Elasticsearch. ES index must stay current with product changes.

**Mirror setup:**
```yaml
source: postgres (products, categories, product_attributes)
sink: elasticsearch (denormalized product document)
transform:
  - join products + categories → single ES document
  - products.price_cents → price (float, / 100)
mode: continuous
```

**Result:** Product updates appear in search results within 1 second. No polling. No cron jobs. No stale search.

---

### 4. Zero-Downtime Migration (Mongo → Postgres)

**Situation:** Company is migrating from MongoDB to Postgres. Migration will take 3 months. Both DBs must stay in sync during cutover.

**Phase 1 — Backfill:**
```yaml
source: mongo (all collections)
sink: postgres (schema-mapped tables)
mode: full_load_then_continuous
```

**Phase 2 — Dual-write validation:**
- Mirror runs in continuous mode, syncing Mongo change streams → Postgres
- Application writes to both Mongo and Postgres (temporary)
- Mirror reconciles any discrepancies
- Dashboard shows sync lag: 0ms → confirms cutover readiness

**Phase 3 — Cutover:**
- Teams switch readers one service at a time
- Mirror continues syncing for any stragglers
- Once all readers are on Postgres, Mirror pipeline is decommissioned

**Result:** Zero downtime. Zero data loss. Reversible at any point.

---

### 5. Multi-Region Read Replica

**Situation:** Primary Postgres in us-east-1. EU users need low-latency reads. Need a read replica in eu-west-1.

**Mirror setup:**
```yaml
source:
  type: postgres
  dsn: postgres://primary.us-east-1.rds.amazonaws.com/db
sink:
  type: postgres
  dsn: postgres://replica.eu-west-1.rds.amazonaws.com/db
mode: full_load_then_continuous
```

**Result:** Read replica stays in sync via logical replication. Application routes EU reads to local replica. Writes go to primary.

---

### 6. Data Lake Export (Postgres → S3/Parquet)

**Situation:** Data engineering team wants raw data in S3 as Parquet files for Spark/Athena/Trino batch processing.

**Mirror setup:**
```yaml
source: postgres (orders, events, user_sessions)
sink:
  type: s3
  bucket: data-lake-bucket
  prefix: raw/postgres/
  format: parquet
  partition: [year, month, day]
  batch_interval: 5m   # write every 5 minutes
mode: full_load_then_continuous
```

**Result:** Data lake stays current within 5-minute windows. Columnar Parquet format for efficient querying.

---

## Source Connectors

| Source | Protocol | Requirements |
|---|---|---|
| **PostgreSQL 12+** | WAL logical replication (pgoutput) | `wal_level = logical`, replication slot, publication |
| **MySQL 5.7+ / 8.0** | Binary log (binlog) replication | `binlog_format = ROW`, `binlog_row_image = FULL`, replication client |
| **MongoDB 4.0+** | Change Streams | Replica set or sharded cluster |

### Planned
- **CockroachDB** — changefeeds
- **DynamoDB** — DynamoDB Streams
- **Kafka** — consume from topics as a source

---

## Sink Connectors

| Sink | Write Mode | Notes |
|---|---|---|
| **PostgreSQL** | Row-by-row, Batch INSERT, COPY (bulk) | Handles schema creation/evolution |
| **MySQL** | Row-by-row, Batch INSERT | Schemas auto-created |
| **BigQuery** | Streaming inserts, Batch load (GCS → BigQuery) | Schema auto-inferred or explicit |
| **ClickHouse** | Native protocol, async inserts | MergeTree engine recommended |
| **Snowflake** | Snowpipe streaming, Stage + COPY | |
| **Elasticsearch** | Bulk index API | Configurable refresh interval |
| **MongoDB** | insertOne, insertMany, bulkWrite | Upsert mode for idempotent replay |
| **S3 / GCS** | Parquet, JSON Lines, CSV | Hive-partitioned output |
| **Kafka** | Produce to topics | Avro/Protobuf/JSON serialization |

### Planned
- **Redis** — cache warming / materialized views
- **DynamoDB**
- **TimescaleDB** — hypertable optimization

---

## Transformations

Mirror supports lightweight, per-column transformations defined in pipeline YAML.

### Built-in Transforms

```yaml
transform:
  - field: source_column
    to: destination_column    # optional rename (defaults to source name)
    expr: "expression"        # Go template expression
    type: destination_type    # optional cast
```

**Expression functions:**
- Arithmetic: `+`, `-`, `*`, `/`, `%`
- String: `upper`, `lower`, `trim`, `substr`, `concat`, `replace`
- Hashing: `md5`, `sha256`, `sha512`
- Date/Time: `format_time(layout)`, `parse_time(layout)`, `now`, `age`
- Conditional: `if(cond, true_val, false_val)`, `coalesce(a, b)`
- Math: `round`, `ceil`, `floor`, `abs`
- JSON: `json_get(key)`, `json_set(key, val)`
- Null handling: `default(val)`, `required`

### Filtering

```yaml
transform:
  - filter: "deleted_at == nil && status != 'archived'"
```

### Row-Level Denormalization (Joins)

```yaml
transform:
  join:
    table: categories
    on: "products.category_id == categories.id"
    fields: [categories.name, categories.slug]
```

---

## Schema Evolution

Schema changes in the source database are inevitable. Mirror handles them with configurable policies.

| Source Event | Policies |
|---|---|
| **ADD COLUMN** | `add_to_sink` (auto-add to target), `ignore` (skip column), `stop_pipeline` (halt with alert) |
| **DROP COLUMN** | `null_fill` (write NULLs for remaining rows), `ignore`, `stop_pipeline` |
| **ALTER COLUMN TYPE** | `try_cast` (attempt casting, DLQ on failure), `null_fill`, `stop_pipeline` |
| **ADD TABLE** | `auto_add` (auto-start syncing new table), `ignore`, `stop_pipeline` |
| **DROP TABLE** | `ignore` (stop syncing that table), `stop_pipeline` |

Schema events are logged, alerted, and visible in the dashboard.

---

## Exactly-Once Semantics

Mirror guarantees at-least-once delivery with idempotent replay for effectively exactly-once.

### Checkpointing

- **Postgres source:** Checkpoint stored in `mirror_checkpoint` table in source DB (same transaction as reads). On restart, reads from last committed LSN.
- **MySQL source:** Checkpoint stored in `mirror_checkpoint` table with binlog filename + position.
- **MongoDB source:** Checkpoint stores resume token.

### Idempotent Writes

- **Upsert mode:** Sinks use INSERT ... ON CONFLICT / REPLACE / upsert patterns.
- **Primary key required:** Every pipeline must identify a primary key for deduplication.
- **Transaction boundaries:** Checkpoint advances only after sink confirms the batch.

---

## Resilience

| Failure | Behavior |
|---|---|
| **Source DB down** | Exponential backoff reconnection. Lag metric increases. Alert fires. |
| **Sink DB down** | Checkpoint holds. Events buffer (configurable memory/disk). Retry with backoff. Dead letter after exhaustion. |
| **Network partition** | Reconnection loop with jitter. Partial batch rolled back to last checkpoint. |
| **Transform error** | Row diverted to dead letter queue. Pipeline continues. Alert with error count. |
| **Schema conflict** | Based on schema evolution policy. Alert. Dashboard shows blocked pipeline. |
| **Mirror crash** | On restart: reads checkpoint, replays from last committed position. No data loss. |
| **Replication slot full** | Monitors `pg_replication_slots`. Alerts at 80%. Auto-pauses if sink can't keep up. |

---

## Observability

### Prometheus Metrics

```
mirror_pipeline_lag_seconds{pipeline="orders-to-analytics"}
mirror_events_processed_total{pipeline, source_table, operation}
mirror_events_failed_total{pipeline, source_table, error_type}
mirror_checkpoint_lsn{pipeline, slot}
mirror_sink_latency_seconds{pipeline, sink_type}
mirror_dead_letter_size{pipeline}
mirror_schema_events_total{pipeline, event_type}
```

### OpenTelemetry Tracing

Every event traced from source WAL position through transform to sink write. Trace context propagated across pipeline.

### Structured Logging

JSON logs with `pipeline`, `table`, `lsn`, `trace_id` fields. Queryable in your log aggregator.

### Health Endpoints

```
GET /health          → {"status": "ok"}
GET /health/ready    → {"status": "ready", "pipelines": 3, "pipelines_healthy": 3}
GET /health/lag      → {"pipelines": [{"name": "orders", "lag_seconds": 1.2}, ...]}
```

---

## Web Dashboard

- **Pipeline overview** — Status, throughput, lag per pipeline
- **Live event stream** — Tail of recent CDC events with transform preview
- **Lag visualization** — Time-series chart, alert thresholds
- **Schema events log** — ADD/DROP/ALTER timeline
- **Dead letter browser** — Inspect, filter, retry, or discard failed rows
- **Pipeline management** — Pause / Resume / Restart / Delete
- **Config editor** — Edit YAML pipelines in-browser, validate, apply

---

## CLI

```bash
# Run all pipelines
mirror run --config mirror.yaml

# Run a specific pipeline
mirror run --pipeline orders-to-analytics

# Validate config without running
mirror validate mirror.yaml

# Show pipeline status
mirror status

# Show lag for all pipelines
mirror lag

# Pause/resume a pipeline
mirror pause orders-to-analytics
mirror resume orders-to-analytics

# Backfill from a specific LSN or timestamp
mirror backfill orders-to-analytics --from-lsn 0/16B3748

# Retry dead letter items
mirror dead-letter list orders-to-analytics
mirror dead-letter retry orders-to-analytics --id 42
mirror dead-letter purge orders-to-analytics

# Dry run: stream changes without writing to sink
mirror run --dry-run --pipeline orders-to-analytics
```

---

## Deployment

### Single Binary (Local / Staging)

```bash
# macOS / Linux
curl -L https://github.com/user/mirror/releases/latest/download/mirror_linux_amd64
chmod +x mirror
mirror run --config mirror.yaml
```

### Docker

```bash
docker run -d \
  -v $(pwd)/mirror.yaml:/etc/mirror/mirror.yaml \
  -e POSTGRES_DSN=postgres://... \
  -p 8080:8080 \
  ghcr.io/user/mirror:latest
```

### Docker Compose (Full Stack)

```yaml
services:
  mirror:
    image: ghcr.io/user/mirror:latest
    volumes:
      - ./mirror.yaml:/etc/mirror/mirror.yaml
    environment:
      - MIRROR_CONFIG=/etc/mirror/mirror.yaml
      - POSTGRES_DSN=postgres://source:5432/db
      - MIRROR_METRICS_PORT=9090
    ports:
      - "8080:8080"
      - "9090:9090"
    restart: unless-stopped
```

### Kubernetes (Helm)

```bash
helm repo add mirror https://charts.mirror.dev
helm install mirror mirror/mirror --set config.mount=mirror-config
```

### High Availability

- **Leader election** via PostgreSQL advisory locks, Kubernetes Lease, or etcd
- **Active/standby** — only one Mirror instance processes each pipeline
- **Failover** — standby takes over within 5 seconds
- **Horizontal scaling** — different pipelines assigned to different instances

---

## Security

- **TLS everywhere** — Source and sink connections use TLS 1.3 by default
- **mTLS support** — Client certificates for mutual authentication
- **DSN in environment variables** — `${POSTGRES_DSN}` template resolution
- **Secret manager integration** — Vault, AWS Secrets Manager, GCP Secret Manager
- **No logging of credentials** — DSN redacted in logs, errors, and dashboard
- **RBAC for API** — API token with pipeline-scoped permissions
- **Audit log** — All pipeline operations (pause, resume, delete, config change) logged with identity

---

## Performance Targets

| Metric | Target |
|---|---|
| **Throughput** | 100K events/sec per pipeline (single instance) |
| **Lag** | <1 second under normal load |
| **Startup time** | <5 seconds (including snapshot backfill for 1GB table) |
| **Memory** | <256MB baseline + buffer per pipeline |
| **Binary size** | <25MB (Go, stripped) |
| **CPU** | <1 core per pipeline under normal throughput |

---

## Comparison with Alternatives

| Feature | Mirror | Debezium | Fivetran | Airbyte |
|---|---|---|---|---|
| Architecture | Single binary | Kafka + Connect + ZK | Cloud SaaS | Docker + Scheduler |
| CDC sources | PG, MySQL, Mongo | PG, MySQL, Mongo, SQL Server, Oracle | 300+ connectors | 300+ connectors |
| Sinks | 10 (PG, MySQL, BQ, CH, SF, ES, Mongo, S3, Kafka) | JDBC-compliant | Many | Many |
| Schema evolution | Configurable per event | Basic | Good | Basic |
| Exactly-once | Checkpoint + upsert | Kafka transactions | Yes | Batch |
| Observability | Prom, OTel, Web UI | JMX, Kafka metrics | SaaS dashboard | Basic |
| Self-hosted | Yes | Yes | No | Yes |
| Setup time | 2 minutes | 2+ hours | 15 minutes | 30 minutes |
| Infrastructure cost | $0 (OSS) | Kafka cluster cost | $100K+/year | Docker host cost |
| Language | Go | Java/Various | Closed | Java/Python |

---

## Development Phases

### Phase 1: Foundation — Single Source, Single Sink
- Go project scaffolding, CLI framework (cobra), config parsing
- PostgreSQL WAL reader (pgx + pglogrepl)
- Checkpoint store (Postgres table)
- Single sink: Postgres COPY + INSERT
- YAML pipeline definition

**Goal:** `mirror run` can stream from one Postgres table to another Postgres instance.

### Phase 2: Snapshot + Resilience
- Full table snapshot worker (initial load)
- `full_load_then_continuous` mode
- Reconnection with exponential backoff
- Dead letter queue (SQLite)
- Schema evolution: ADD COLUMN, DROP COLUMN

### Phase 3: MySQL + MongoDB
- MySQL binlog source connector
- MongoDB change stream source connector
- Cross-source pipeline testing

### Phase 4: More Sinks
- BigQuery streaming sink
- ClickHouse native protocol sink
- Elasticsearch bulk sink
- S3/Parquet sink

### Phase 5: Transforms + Web Dashboard
- Transform engine (Go template expressions)
- Web dashboard (HTMX + small JS)
- Prometheus metrics
- Health endpoints

### Phase 6: Production Hardening
- HA (leader election)
- mTLS, secret manager integration
- Helm chart, Docker Compose
- Performance testing (100K events/sec)
- Documentation site

---

## Learning Opportunities

This project is a deep dive into:

1. **PostgreSQL internals** — WAL protocol, logical replication slots, pgoutput plugin, LSN tracking, snapshot modes
2. **MySQL internals** — Binary log format, binlog checksums, GTID-based positioning, replication protocol
3. **MongoDB change streams** — Resume tokens, aggregation pipeline filtering, replica set mechanics
4. **Exactly-once semantics** — Checkpoint strategies, idempotent writes, transaction boundaries
5. **Schema evolution** — Handling DDL changes from CDC streams, type mapping across databases
6. **Streaming systems** — Backpressure, buffering, batching, dead letter patterns
7. **Go concurrency** — Goroutine-per-pipeline, errgroup for sub-workers, context propagation
8. **Database drivers at depth** — pgx, go-mysql, mongo-go-driver advanced usage
9. **BigQuery/ClickHouse columnar internals** — Streaming vs. batch write trade-offs
10. **Observability** — OpenTelemetry, structured logging at scale, Prometheus metric design

---

## Why This Project?

- **Real problem.** Every data team struggles with this. You'll build something you'd use yourself.
- **Deep engineering.** Database wire protocols, distributed systems patterns, streaming architecture.
- **Go-native.** Leverages Go's concurrency model beautifully. No JVM. No Kafka cluster.
- **Manageable scope.** Single binary with well-defined boundaries. Can ship v0.1 in a few weeks.
- **OSS with SaaS path.** Open-source core with a hosted cloud version as a revenue path.
- **Natural extension of your skills.** Combines your backend infrastructure experience (Shard, Gatekeeper, Relay) with new depth in database internals.
