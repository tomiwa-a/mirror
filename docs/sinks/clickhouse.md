# clickhouse

Inserts events into a ClickHouse table, in batches, over the native protocol. ClickHouse does the adding-up with SQL; Mirror only delivers.

```yaml
sinks:
  analytics:
    type: clickhouse
    dsn: clickhouse://mirror:secret@clickhouse.internal:9000/analytics
    table: mirror_events          # default
    batch_size: 1000              # default: send when this many events are waiting ...
    flush_interval: 1s            # ... or this long after the first one arrived
    max_payload_bytes: 1048576    # default; bigger events are dead-lettered
```

Create the table once, then check the connection:

```bash
mirror sink setup analytics    # runs CREATE TABLE IF NOT EXISTS and prints it
mirror sink test analytics
```

## The table

One row per event. `ReplacingMergeTree` keeps a single row per `id`, so a replayed event collapses into the original when ClickHouse merges parts.

| Column | Type |
|---|---|
| `id` | `String` (the dedupe key, also the sort key) |
| `version`, `txid` | `UInt8`, `UInt32` |
| `source`, `op`, `aggregate`, `type` | `LowCardinality(String)` |
| `table`, `key`, `aggregate_id`, `lsn` | `String` |
| `payload` | `String`, the payload as JSON text |
| `occurred_at` | `DateTime64(6, 'UTC')` |
| `inserted_at` | `DateTime`, set by ClickHouse |

Partitioned by month of `occurred_at`. A duplicate carries the same `occurred_at`, so it always lands in its original's partition, which is what lets the merge collapse it.

## Semantics

- **Batches.** Events are collected per sink, not per aggregate, so **order is not kept** across events. Analytics does not need it; keep `occurred_at` in your queries.
- **Retries.** A failed insert is retried whole. If ClickHouse says one row can never be stored, Mirror splits the batch in half, again and again, until the bad event is alone, then dead-letters only that one. An event over `max_payload_bytes` is treated this way.
- **Duplicates.** Each insert carries a deduplication token made from its event ids, so a retry of the exact same batch is dropped by ClickHouse. After a crash the batches may be cut differently; those duplicates are removed by the table at merge time, and by `FINAL` in queries.
- **Outages and mistakes.** A missing table or a wrong password is retried, not dead-lettered, so fixing it lets delivery continue without a replay.

## Queries

Merges happen in the background, so a read right after a crash can still see a duplicate. Use `FINAL` whenever a count or sum must be exact:

```sql
-- Total approved per day
SELECT toDate(occurred_at) AS day,
       count()                                   AS approved,
       sum(JSONExtractInt(payload, 'amount_cents')) / 100 AS approved_value
FROM mirror_events FINAL
WHERE type = 'loan.approved'
GROUP BY day ORDER BY day;
```

`FINAL` reads more data. For a count that never needs it, count distinct ids: `uniqExact(id)`.

### A materialized view

A view keeps the daily numbers up to date as events arrive, without scanning the table.

```sql
CREATE TABLE approved_per_day (
    day Date,
    approved AggregateFunction(uniqExact, String)
) ENGINE = AggregatingMergeTree ORDER BY day;

CREATE MATERIALIZED VIEW approved_per_day_mv TO approved_per_day AS
SELECT toDate(occurred_at) AS day, uniqExactState(id) AS approved
FROM mirror_events WHERE type = 'loan.approved' GROUP BY day;

SELECT day, uniqExactMerge(approved) AS approved FROM approved_per_day GROUP BY day;
```

Counting distinct ids makes the view immune to duplicates. A running **sum** is not: a view adds up every block inserted, so a batch re-cut after a crash counts twice. Use the `FINAL` query above for money you must get exactly right, and the view for dashboards that can be off by a retry.

## Gotchas

- Mirror inserts by column name, so you may add columns to the table later; they take their defaults.
- Version 24.8 and newer are tested. The user needs `INSERT` on the table, and `SELECT` on `system.tables` for `mirror sink test`.
- `batch_size` and `flush_interval` are the lever for latency: a lower `flush_interval` delivers sooner and makes more, smaller inserts. ClickHouse prefers a few large ones.
