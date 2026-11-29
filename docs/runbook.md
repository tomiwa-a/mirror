# Runbook

## Slot filling the disk

Check retained WAL:

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS retained
FROM pg_replication_slots;
```

If retained WAL keeps growing, the sink is not acknowledging. Fix the sink or let the DLQ drain the lane. Dropping the slot is a data-loss decision.

## Slot invalidated

`wal_status = 'lost'` means Postgres discarded WAL the slot still needed. Mirror refuses to start. Resnapshot or accept the gap, then drop and recreate the slot.

## Dead-letter replay

```bash
./bin/mirror status
./bin/mirror replay --sink customer_hooks --all
```

Replayed events keep their original `id`, so consumers can dedupe.

## Queue down

Mirror retries and holds the LSN. WAL grows on the source. Alert at 10 GB or 15 minutes of lag. Do not drop the slot automatically.

## Resnapshot

Not supported in v0.1. Drop the slot, truncate the destination state, and restart with `start_at: now`.
