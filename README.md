# TraceBench

An asynchronous LLM evaluation platform written in Go using **PostgreSQL 16**, **Redis Streams**, and an **OpenAI-compatible streaming LLM client** with exact TTFT, latency, token usage, and cost tracking.

## Architecture

```text
POST /v1/runs (HTTP 202 on new run, 200 on Idempotency-Key replay)
        │
        ▼ (after tx.Commit())
Redis Stream: tracebench:eval_jobs
        │
        ├── XREADGROUP (group: eval-workers, MKSTREAM)
        └── XAUTOCLAIM (reclaim stuck jobs idle > 60s)
        │
        ▼
cmd/worker (bounded concurrency pool, JSON slog, graceful drain)
        │
        ├── Load EvalJobContext from PostgreSQL 16
        ├── internal/llm (OpenAI-compatible SSE client | offline mock mode)
        │     • Render {{key}} placeholders + optional reference_context system prompt
        │     • Measure ttft_ms & total latency_ms, parse usage, compute cost_usd
        │     • Retry transient errors (429/408/5xx/timeouts) with exponential backoff
        └── Commit run_result & finalize run status transactionally -> XACK
```

## Status & Roadmap

- **Milestone 1 (Implemented):** Control plane HTTP API (`cmd/api`), PostgreSQL 16 schema (`migrations/001_init.sql`), API key hashing, transactional dataset ingestion, idempotent run creation.
- **Milestone 2 (Implemented):** Redis Streams producer/consumer (`internal/queue`), concurrent worker pool (`cmd/worker`), OpenAI-compatible streaming client with mock/live modes (`internal/llm`), cost & TTFT tracking.
- **Milestone 3 (Planned):** Tier-1 deterministic & Tier-2 LLM-as-a-Judge graders (`internal/grader`), Redis Pub/Sub live SSE updates.
- **Milestone 4 (Planned):** React + Vite + TypeScript + Tailwind CSS dashboard in `/web`.

## Quick Start

Copy `.env.example` if you want local overrides (defaults match `docker-compose.yml`):

```bash
cp .env.example .env
make up          # Start PostgreSQL 16 and Redis 7 (waits for healthchecks)
make migrate     # Apply migrations/001_init.sql
make run-api     # Start the control plane HTTP API on :8080
```

In a second terminal, start the evaluation worker:

```bash
make run-worker
```

By default `LLM_MODE=mock`, so evaluations run offline with deterministic simulated latency. Set `LLM_MODE=live` and configure `LLM_BASE_URL` (e.g., `http://localhost:11434/v1` for Ollama or an OpenAI-compatible endpoint) and `LLM_API_KEY` to call real models.

## Control Plane API

Protected endpoints accept the project API key via `Authorization: Bearer <key>` or `X-API-Key: <key>`.

| Method & Path | Auth | Behavior |
| :--- | :--- | :--- |
| `GET /health` | None | Pings PostgreSQL and Redis (`200 OK` or `503 Service Unavailable`) |
| `POST /v1/projects` | None | Creates a project, returns a raw `tb_...` API key once, stores SHA-256 hash |
| `POST /v1/datasets` | API Key | Creates a dataset and bulk-inserts `test_cases` in one transaction |
| `POST /v1/runs` | API Key | Requires `Idempotency-Key`; creates `runs` + `run_results` and enqueues jobs (`202` new / `200` replay) |
| `GET /v1/runs/{id}` | API Key | Returns run metadata and ordered `run_results` |

## Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `8080` | Control plane HTTP port |
| `LOG_LEVEL` | `info` | Structured JSON log level |
| `DATABASE_URL` | `postgres://tracebench:tracebench@localhost:5432/tracebench?sslmode=disable` | PostgreSQL connection string |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_PASSWORD` | `""` | Redis password |
| `REDIS_DB` | `0` | Redis database index |
| `LLM_MODE` | `mock` | `mock` (offline deterministic) or `live` |
| `LLM_BASE_URL` | `http://localhost:11434/v1` | OpenAI-compatible API base URL |
| `LLM_API_KEY` | `""` | API key for live cloud providers |
| `WORKER_CONCURRENCY` | `5` | Maximum concurrent eval jobs per worker |

## Running Tests

Integration tests run against PostgreSQL 16 and Redis 7:

```bash
make up
make test
```

To run only offline unit tests without backing services:

```bash
SKIP_INTEGRATION=1 go test -race -v ./...
```

## License

MIT — see [LICENSE](LICENSE).
