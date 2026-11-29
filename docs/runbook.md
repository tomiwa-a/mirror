# Runbook

`mirror status` shows the slot, dead-letter depth per sink, and live counters in one view.

## Slot filling the disk

A slot pins WAL until Mirror confirms it. If retained WAL keeps growing, a sink is failing or Mirror is down.

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
FROM pg_replication_slots;
```

Metric: `mirror_slot_retained_bytes`. Alert at 10 GB or 15 minutes of lag.

Options, in order of preference:

1. Restore the failing sink. Retries drain the backlog; events that exhaust `max_attempts` move to the dead-letter store and the slot advances.
2. Cap the damage on the server: `ALTER SYSTEM SET max_slot_wal_keep_size = '20GB'; SELECT pg_reload_conf();`. When exceeded, Postgres invalidates the slot (see below).
3. Drop the slot and accept a gap: `mirror slot --drop --force`.

Mirror never drops the slot on its own.

## Slot invalidated

`wal_status = 'lost'` means Postgres discarded WAL the slot still needed. `mirror validate` and `mirror run` refuse to start. Events committed between the last confirmed position and the invalidation were not delivered. Because Mirror never deletes outbox rows, they are still in the table: drop the slot (`mirror slot --drop --force`), then re-publish the missing rows manually by re-inserting them as new outbox rows. Mirror has no snapshot in v0.1.

## Dead-letter replay

```bash
mirror status
mirror replay --sink customer_hooks --all          # prompts; --yes skips it
mirror replay --event-id 0f3c9b1e-...              # one event
```

Replayed events keep their original `id`, so consumers dedupe. Events that fail again stay in the store. Events dead-lettered as `(unrouted)` are re-routed against the current config.

## Sink down

Mirror retries with backoff, then dead-letters. Other aggregates keep flowing, but a lane that fills its queue (default 1,000 events) blocks the reader until retries exhaust, and WAL grows meanwhile. Check `mirror_events_failed_total` and `mirror_dlq_depth`.

## Duplicates after a long outage

JetStream deduplicates on `Nats-Msg-Id` only inside the stream's `duplicate_window`. If Mirror was down longer than the window, replayed events can be delivered twice. Consumers must dedupe on `id`. Mirror warns at startup if an existing stream's window is shorter than configured.

## DLQ volume lost

Dead-letter contents are gone, but outbox rows remain in Postgres. Re-insert the affected events as new outbox rows.

## Resnapshot

Not supported in v0.1. Drop the slot and restart with `start_at: now`.
