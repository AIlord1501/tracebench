# TraceBench — Technical Specification (v1)

## Stack & Constraints
- Backend: Go 1.23+, standard `net/http` (Go 1.22+ method routing), `pgx/v5/pgxpool`, `redis/go-redis/v9`, `log/slog` (JSON logs). No ORMs (raw SQL + numbered `.sql` migration files).
- Storage: PostgreSQL 16 (source of truth), Redis 7 (Streams for job queue, Pub/Sub for SSE live updates).
- Frontend (Milestone 4): React + Vite + TypeScript + Tailwind CSS in `/web`.
- LLM Client (later milestones): OpenAI-compatible HTTP client (configurable `LLM_BASE_URL` so local Ollama works in dev and Groq/OpenAI/Gemini works in prod).

## Repository Layout
```text
tracebench/
├── cmd/
│   ├── api/main.go         # HTTP control plane (+ SSE endpoint in later milestone)
│   └── worker/main.go      # Redis Streams concurrent eval worker (Milestone 2+)
├── internal/
│   ├── config/             # Env parsing
│   ├── db/                 # pgxpool setup, migrations, and SQL queries
│   ├── queue/              # Redis Streams producer/consumer + Pub/Sub (Milestone 2+)
│   ├── llm/                # OpenAI-compatible client (latency, TTFT, tokens) (Milestone 2+)
│   ├── grader/             # Tier-1 deterministic + Tier-2 LLM-as-a-Judge (Milestone 3+)
│   └── api/                # HTTP handlers + middleware (idempotency, auth, logging)
├── migrations/             # Numbered .sql files (001_init.sql, ...)
├── web/                    # React dashboard (Milestone 4)
├── docker-compose.yml      # Postgres 16 + Redis 7
├── .env.example
├── Makefile
└── SPEC.md
```

## PostgreSQL 16 Data Model (`migrations/001_init.sql`)
All primary keys are UUIDs generated via `gen_random_uuid()`.

1. `projects`: `id`, `name`, `api_key_hash` (UNIQUE, SHA-256 hex), `baseline_run_id` (nullable FK -> `runs(id) ON DELETE SET NULL`), `created_at`
2. `datasets`: `id`, `project_id` (FK -> `projects(id) ON DELETE CASCADE`), `name`, `description`, `created_at`
3. `test_cases`: `id`, `dataset_id` (FK -> `datasets(id) ON DELETE CASCADE`), `input_json` (`JSONB`), `reference_context` (`TEXT`), `assertions_json` (`JSONB`), `created_at`
4. `runs`: `id`, `project_id` (FK -> `projects(id)`), `dataset_id` (FK -> `datasets(id)`), `idempotency_key`, `prompt_template`, `model_config_json` (`JSONB`), `status`, `summary_json` (`JSONB`), `git_sha`, `pr_number`, `created_at`, `completed_at`, `UNIQUE (project_id, idempotency_key)`
5. `run_results`: `id`, `run_id` (FK -> `runs(id)`), `test_case_id` (FK -> `test_cases(id)`), `raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd` (`NUMERIC(12, 8)`), `deterministic_pass`, `judge_score`, `judge_reasoning`, `status`, `attempt_count`, `created_at`, `UNIQUE (run_id, test_case_id)`

## Control Plane HTTP API (Milestone 1)
Protected endpoints accept the project API key via `Authorization: Bearer <key>` or `X-API-Key: <key>`.

| Method & Path | Auth | Behavior |
|---|---|---|
| `GET /health` | None | Pings PostgreSQL and Redis. Returns `200 OK` when both are reachable, `503 Service Unavailable` otherwise. |
| `POST /v1/projects` | None | Creates a project, generates a raw API key (`tb_<64 hex chars>`), stores only its SHA-256 hex hash, and returns `201 Created` with project metadata and `api_key`. |
| `POST /v1/datasets` | API Key | Creates a dataset and bulk-inserts all `test_cases` in a single database transaction. Returns `201 Created`. |
| `POST /v1/runs` | API Key | Requires `Idempotency-Key` header. Atomically inserts `runs` (`status = 'queued'`) and pre-creates `run_results` (`status = 'pending'`) for every test case in the dataset inside one transaction. Returns `202 Accepted` on creation or `200 OK` with the existing run when `(project_id, idempotency_key)` already exists. |
| `GET /v1/runs/{id}` | API Key | Returns `200 OK` with run metadata and its ordered `run_results` (scoped to the authenticated project). |

## Milestones
- **Milestone 1 (Implemented):** Go module, Docker Compose (Postgres 16 + Redis 7), `migrations/001_init.sql`, config/db/api packages, `cmd/api/main.go`, `Makefile`, integration tests.
- **Milestone 2 (Upcoming):** Redis Streams producer/consumer, `cmd/worker/main.go`, OpenAI-compatible `internal/llm` client.
- **Milestone 3 (Upcoming):** Tier-1 deterministic & Tier-2 LLM-as-a-Judge graders (`internal/grader`), Redis Pub/Sub SSE live updates.
- **Milestone 4 (Upcoming):** React + Vite + TypeScript + Tailwind CSS dashboard in `/web`.
