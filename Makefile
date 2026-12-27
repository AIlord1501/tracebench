# TraceBench development workflow targets.
.PHONY: up down migrate run-api run-worker test

# Start PostgreSQL 16 and Redis 7 containers and wait until both are healthy.
up:
	docker compose up -d --wait

# Stop and remove Compose containers while preserving named data volumes.
down:
	docker compose down

# Apply unapplied SQL files in migrations/ via the API binary's -migrate flag.
migrate:
	go run ./cmd/api -migrate

# Run the HTTP control-plane API server locally.
run-api:
	go run ./cmd/api

# Run the Redis Streams concurrent eval worker locally.
run-worker:
	go run ./cmd/worker

# Run all Go tests with the race detector enabled (requires `make up`).
test:
	go test -v -race ./...
