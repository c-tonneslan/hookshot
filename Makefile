DATABASE_URL ?= postgres://hookshot:hookshot@localhost:5432/hookshot?sslmode=disable

.PHONY: build test test-short lint up down load

build:
	go build -o bin/ ./cmd/...

# Needs Postgres (e.g. `docker compose up -d postgres`).
test:
	DATABASE_URL="$(DATABASE_URL)" go test -race -count=1 ./...

# No database: unit tests only, integration tests skip themselves.
test-short:
	go test -short ./...

lint:
	golangci-lint run ./...

up:
	docker compose up -d --build

down:
	docker compose down -v

# One fixed-rate load step against the compose stack (see loadtest/run.sh).
load:
	RATE=$${RATE:-500} DURATION=$${DURATION:-60s} ./loadtest/run.sh
