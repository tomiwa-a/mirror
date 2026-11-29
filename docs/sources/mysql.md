# MySQL source

Mirror reads the MySQL binary log as if it were a replica, and delivers every row written to the outbox table.

```yaml
source:
  mysql:
    dsn: "mirror:secret@tcp(db.internal:3306)/app"
    server_id: 1001      # unique among everything replicating from this server
    start_at: now        # first run only: now | earliest
  outbox:
    table: mirror_outbox
```

`mirror init --type mysql` creates the outbox table and a starter config. `mirror validate` runs the preflight checks below.

## What the server needs

| Setting | Required | Why |
|---|---|---|
| `log_bin` | on | There is nothing to read without a binary log. |
| `binlog_format` | `ROW` | Statement logs carry SQL, not rows. |
| `binlog_row_image` | `FULL` | Updates carry every column. |
| `binlog_row_metadata` | `FULL` (MySQL 8) | Column names arrive with the rows. |
| `gtid_mode` | `ON` recommended | Positions survive failover. Without it, file and offset are used. |
| Grants | `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT` | Read the log, see its position, read the outbox schema. |
| Binlog retention | at least 24h recommended | See the next section. |

## The position and the checkpoint

MySQL keeps no per-reader bookmark, so Mirror writes its own: a SQLite file (`checkpoint.path`, default `./mirror-checkpoint.db`), saved every `checkpoint.interval` after the sink has acknowledged. Keep it on a persistent volume.

The position is a GTID set (`gtid:<set>`) when GTID is on, otherwise `file:<name>:<offset>`. It appears in the envelope as `lsn`.

## Purged logs: the one thing to watch

Postgres fills its disk when Mirror falls behind. MySQL does the opposite: it deletes old binlogs on a timer, and Mirror's position can disappear. That is silent loss, so Mirror refuses to guess:

- If the saved position has been purged, Mirror **will not start** and says so.
- `mirror_source_purge_headroom_files` shows how many log files remain before the saved position would be purged. Alert when it nears zero.
- Keep retention longer than your longest plausible outage.

To recover after a purge or a lost checkpoint, set `start_at: earliest` and start with `--i-understand`. Mirror replays everything still retained. Events already delivered arrive again with the **same ids**, so a deduplicating consumer ignores them.

## First start on a table that already has rows

Rows written before Mirror existed are not in the stream. With `start_at: now` and a non-empty outbox, Mirror refuses to start until you pass `--i-understand`, so unsent history is a decision rather than a surprise.

## Envelope

The envelope stays at version 1. For MySQL, `source` is `mysql`, `lsn` carries the position string, and `txid` is `0`. Timestamps are UTC. `JSON` payloads keep MySQL's key order, which is not the order you inserted.

## Managed services

- **Amazon RDS and Aurora:** automated backups must be on to get a binary log, and retention is set with `CALL mysql.rds_set_configuration('binlog retention hours', 48);`. Set the parameter group to `binlog_format=ROW`. Use a user with `REPLICATION SLAVE` and `REPLICATION CLIENT`.
- **Google Cloud SQL:** enable point-in-time recovery to turn on the binary log, then set `binlog_row_image=FULL` through database flags.
- **PlanetScale:** not supported. It does not expose the binary log.
- **MariaDB:** the protocol is close but not identical, and GTIDs use a different format. It is not tested yet and should be treated as unsupported.

## Local testing

```
docker compose -f deploy/docker-compose.yml --profile mysql up -d --wait mysql
export MYSQL_DSN='mirror:mirror@tcp(localhost:3307)/mirror'
export MYSQL_ROOT_DSN='root:mirror@tcp(localhost:3307)/mirror'
```

Without those variables the MySQL tests skip.
