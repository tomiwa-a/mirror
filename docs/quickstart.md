# Quickstart

Managed Postgres (RDS, Aurora, Cloud SQL, Supabase, Neon) needs a parameter-group change and usually a reboot to set `wal_level=logical`. Do that first; the local stack below already has it.

## Demo: one command

Requires Docker with Compose.

```bash
make up
```

This starts Postgres (host port `5433`), NATS with JetStream, a webhook receiver that verifies signatures, a NATS subscriber, and Mirror itself. A one-shot `init` container creates the outbox table and publication before Mirror starts.

Insert an event:

```bash
docker compose -f deploy/docker-compose.yml exec postgres psql -U mirror -d mirror -c \
  "INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
   VALUES ('loan', 'L1', 'loan.approved', '{\"amount_cents\": 250000}')"
docker compose -f deploy/docker-compose.yml logs subscriber        # NATS delivery

docker compose -f deploy/docker-compose.yml exec postgres psql -U mirror -d mirror -c \
  "INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
   VALUES ('invoice', 'I1', 'invoice.paid', '{\"amount_cents\": 100}')"
docker compose -f deploy/docker-compose.yml logs webhook           # verified webhook
```

Break the webhook, watch events land in the dead-letter store, then replay:

```bash
curl -X POST localhost:8081/fail
# insert another invoice.* row, wait a few seconds
docker compose -f deploy/docker-compose.yml exec mirror /mirror status -c /etc/mirror/mirror.yaml
curl -X POST localhost:8081/ok
docker compose -f deploy/docker-compose.yml exec mirror /mirror replay -c /etc/mirror/mirror.yaml --sink customer_hooks --all --yes
```

`curl localhost:9090/readyz` returns `200` while the slot is streaming and sinks are reachable, `503` otherwise. `curl localhost:9090/metrics` serves Prometheus metrics.

Stop and wipe everything with `make down`.

## Other destinations

Kafka (Redpanda) and SQS/SNS (LocalStack) are optional compose profiles:

```bash
docker compose -f deploy/docker-compose.yml --profile kafka --profile aws up -d redpanda localstack
docker compose -f deploy/docker-compose.yml --profile kafka exec redpanda rpk topic create mirror-events
curl -s "http://localhost:4566/?Action=CreateQueue&QueueName=mirror-events"

export DATABASE_URL=postgres://mirror:mirror@localhost:5433/mirror
export AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
./bin/mirror sink test stream -c deploy/mirror.connectors.yaml     # topic and credentials OK?
./bin/mirror sink test jobs -c deploy/mirror.connectors.yaml
./bin/mirror run -c deploy/mirror.connectors.yaml                  # one event, both destinations
```

`deploy/mirror.connectors.yaml` routes every `loan.*` event to both sinks. See [sinks](sinks/README.md) for each connector.

## Your own database

```bash
make build
./bin/mirror init --dsn "$ADMIN_DATABASE_URL"     # outbox table, publication, mirror.yaml
export DATABASE_URL=... NATS_URL=... HOOK_URL=... HOOK_SECRET=...
./bin/mirror validate mirror.yaml                 # preflight checks
./bin/mirror run --config mirror.yaml             # or --dry-run to print events
```

The app writes one row per event, in the same transaction as its business change:

```sql
INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
VALUES ('loan', $1, 'loan.approved', $2);
```
