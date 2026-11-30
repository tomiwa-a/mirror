BIN := bin/mirror
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X github.com/tomiwa-a/mirror/internal/cli.version=$(VERSION)

.PHONY: build slim size test integration fuzz lint lint-ci vuln ci bench up down clean

build:
	go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/mirror

# Core only: Postgres source with the NATS and webhook sinks.
slim:
	go build -trimpath -tags slim -ldflags '$(LDFLAGS)' -o bin/mirror-slim ./cmd/mirror

size: build slim
	@ls -l bin/mirror bin/mirror-slim | awk '{printf "%-22s %6.1f MB\n", $$9, $$5/1048576}'

test:
	go test -race ./...
	go test -race -tags slim ./internal/connectors ./internal/cli

# Needs the compose stack: make up, then export DATABASE_URL and NATS_URL; add the mysql and clickhouse profiles for those tests.
integration:
	DATABASE_URL=postgres://mirror:mirror@localhost:5433/mirror NATS_URL=nats://localhost:4222 \
		MYSQL_DSN='mirror:mirror@tcp(localhost:3307)/mirror' MYSQL_ROOT_DSN='root:mirror@tcp(localhost:3307)/mirror' \
		CLICKHOUSE_DSN='clickhouse://mirror:mirror@localhost:9002/mirror' \
		go test -count=1 -race ./test/...

fuzz:
	go test ./internal/source/postgres -run '^$$' -fuzz FuzzDecode -fuzztime 60s

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@latest ./...

# The checks CI runs, minus the integration job; `make integration` covers that.
ci: lint-ci vuln test

lint-ci:
	go vet ./...
	go run honnef.co/go/tools/cmd/staticcheck@latest ./...

lint:
	go vet ./...
	@command -v staticcheck >/dev/null && staticcheck ./... || echo "staticcheck not installed, skipped"

bench:
	go test -run '^$$' -bench . -benchmem ./bench

up:
	docker compose -f deploy/docker-compose.yml up -d --build

down:
	docker compose -f deploy/docker-compose.yml down -v

clean:
	rm -rf bin
