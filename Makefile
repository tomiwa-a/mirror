BIN := bin/mirror
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X github.com/tomiwa-a/mirror/internal/cli.version=$(VERSION)

.PHONY: build test integration fuzz lint vuln bench up down clean

build:
	go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/mirror

test:
	go test -race ./...

# Needs the compose stack: make up, then export DATABASE_URL and NATS_URL.
integration:
	DATABASE_URL=postgres://mirror:mirror@localhost:5433/mirror NATS_URL=nats://localhost:4222 \
		go test -count=1 -race ./test/...

fuzz:
	go test ./internal/source/postgres -run '^$$' -fuzz FuzzDecode -fuzztime 60s

vuln:
	govulncheck ./...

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
