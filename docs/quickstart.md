# Quickstart

## Requirements

- Go 1.25+
- Docker with Compose

## 1. Start the local stack

```bash
make up
```

Postgres listens on host port `5433` (container `5432`, avoids clashing with a local Postgres) (`mirror`/`mirror`/`mirror`, `wal_level=logical`), NATS on `4222`, and the webhook receiver on `8081`.

## 2. Build

```bash
make build
```

## 3. Configure

```bash
export DATABASE_URL=postgres://mirror:mirror@localhost:5433/mirror
export NATS_URL=nats://localhost:4222
export HOOK_URL=http://localhost:8081/hook
export HOOK_SECRET=dev-secret

cp mirror.example.yaml mirror.yaml
./bin/mirror validate mirror.yaml
```

## 4. Run

```bash
./bin/mirror run --config mirror.yaml
```

Phase 2 adds the WAL reader. Until then `run` exits with a "not implemented" error.

## 5. Stop

```bash
make down
```
