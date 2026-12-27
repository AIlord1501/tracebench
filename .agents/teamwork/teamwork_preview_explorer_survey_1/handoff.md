# Milestone 2 Step 0 Survey — Handoff Report

**Summary:** Milestone 1 is a clean, minimal Go 1.26.0 control plane (`pgx/v5 v5.14.1`, `go-redis/v9 v9.24.1`, raw SQL, standard `net/http`) with live Docker PostgreSQL 16 (`001_init.sql` already applied) and Redis 7 (`DBSIZE=0`) running and healthy on localhost. Milestone 2 requires **no SQL schema migrations** and integrates cleanly across 6 existing files plus ~10–12 new files (~2,200–2,900 net LOC across `internal/queue`, `internal/llm`, `cmd/worker`, and tests).

---

## 1. Observation

### 1.1 Repository Inventory & Git State
- **Project root:** `/home/antigravity/AIlord1501/tracebench`
- **Git commit:** `e2acc31 milestone 1 done`; `git status -s` shows clean working tree (`?? .agents/` only).
- **Files in repository (15 tracked/config files):**
  - Root: `go.mod`, `go.sum`, `Makefile`, `SPEC.md`, `docker-compose.yml`, `.env.example`, `.env` (gitignored via `.gitignore:1`), `.gitignore`
  - Migrations: `migrations/001_init.sql`
  - Binaries: `cmd/api/main.go`
  - Packages: `internal/config/config.go`, `internal/db/db.go`, `internal/db/migrate.go`, `internal/db/queries.go`, `internal/api/server.go`, `internal/api/middleware.go`, `internal/api/api_test.go`

### 1.2 Go Toolchain, Module Path, and Dependencies
- **Runtime Go toolchain (`go version`):** `go version go1.26.0 linux/amd64`
- **`go.mod` (lines 1–20):**
  - Module path (`go.mod:1`): `github.com/AIlord1501/tracebench`
  - Go directive (`go.mod:3`): `go 1.26.0`
  - Direct dependencies (`go.mod:5-8`):
    - `github.com/jackc/pgx/v5 v5.14.1` (`go.mod:6`)
    - `github.com/redis/go-redis/v9 v9.24.1` (`go.mod:7`)
  - Indirect dependencies (`go.mod:10-19`): `cespare/xxhash/v2 v2.3.0`, `jackc/pgpassfile v1.0.0`, `jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761`, `jackc/puddle/v2 v2.2.4`, `go.uber.org/atomic v1.12.0`, `golang.org/x/sync v0.22.0`, `golang.org/x/sys v0.50.0`, `golang.org/x/text v0.41.0`.
- **Verified `go-redis/v9 v9.24.1` Streams APIs (`go doc`):**
  - `Client.XGroupCreateMkStream(ctx, stream, group, start string) *StatusCmd`
  - `Client.XReadGroup(ctx, a *XReadGroupArgs) *XStreamSliceCmd` (`Result() ([]XStream, error)`; `XStream{Stream string, Messages []XMessage}`; `XMessage{ID string, Values map[string]interface{}, ...}`)
  - `Client.XAutoClaim(ctx, a *XAutoClaimArgs) *XAutoClaimCmd` (`Result() (messages []XMessage, start string, err error)`)
  - `Client.XAck(ctx, stream, group string, ids ...string) *IntCmd`
  - `Pipeliner` (`Client.Pipeline()`, `pipe.XAdd(ctx, &redis.XAddArgs{Stream, Values})`, `pipe.Exec(ctx)`)
  - `redis.Nil` sentinel (`const Nil = proto.Nil`) returned when `XReadGroup` block times out with no messages.

### 1.3 PostgreSQL 16 Schema (`migrations/001_init.sql` & `internal/db/migrate.go`)

> **Important:** `migrations/001_init.sql` contains **no `CHECK` constraints** on any column (including `runs.status` and `run_results.status`). All tables use `UUID PRIMARY KEY DEFAULT gen_random_uuid()` and `TIMESTAMPTZ NOT NULL DEFAULT NOW()`.

| Table | Lines | Columns (Name, Type, Nullability, Default) | Constraints & Foreign Keys |
|---|---|---|---|
| `projects` | `8–14`, `80–92` | `id UUID PK DEFAULT gen_random_uuid()`, `name TEXT NOT NULL`, `api_key_hash TEXT NOT NULL UNIQUE`, `baseline_run_id UUID` (nullable), `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` | `UNIQUE(api_key_hash)`; deferred `fk_projects_baseline_run` `FOREIGN KEY (baseline_run_id) REFERENCES runs(id) ON DELETE SET NULL` (`88–90`) |
| `datasets` | `17–23` | `id UUID PK DEFAULT gen_random_uuid()`, `project_id UUID NOT NULL`, `name TEXT NOT NULL`, `description TEXT NOT NULL DEFAULT ''`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` | `project_id REFERENCES projects(id) ON DELETE CASCADE` (`19`) |
| `test_cases` | `27–34` | `id UUID PK DEFAULT gen_random_uuid()`, `dataset_id UUID NOT NULL`, `input_json JSONB NOT NULL`, `reference_context TEXT` (nullable), `assertions_json JSONB NOT NULL DEFAULT '[]'::jsonb`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` | `dataset_id REFERENCES datasets(id) ON DELETE CASCADE` (`29`) |
| `runs` | `39–53` | `id UUID PK DEFAULT gen_random_uuid()`, `project_id UUID NOT NULL`, `dataset_id UUID NOT NULL`, `idempotency_key TEXT NOT NULL`, `prompt_template TEXT NOT NULL DEFAULT ''`, `model_config_json JSONB NOT NULL DEFAULT '{}'::jsonb`, `status TEXT NOT NULL DEFAULT 'queued'`, `summary_json JSONB` (nullable), `git_sha TEXT` (nullable), `pr_number INTEGER` (nullable), `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`, `completed_at TIMESTAMPTZ` (nullable) | `project_id REFERENCES projects(id) ON DELETE CASCADE` (`41`); `dataset_id REFERENCES datasets(id) ON DELETE CASCADE` (`42`); `CONSTRAINT uq_runs_project_idempotency UNIQUE (project_id, idempotency_key)` (`52`) |
| `run_results` | `58–75` | `id UUID PK DEFAULT gen_random_uuid()`, `run_id UUID NOT NULL`, `test_case_id UUID NOT NULL`, `raw_output TEXT` (nullable), `latency_ms INTEGER` (nullable), `ttft_ms INTEGER` (nullable), `prompt_tokens INTEGER` (nullable), `completion_tokens INTEGER` (nullable), `cost_usd NUMERIC(12, 8)` (nullable), `deterministic_pass BOOLEAN` (nullable), `judge_score DOUBLE PRECISION` (nullable), `judge_reasoning TEXT` (nullable), `status TEXT NOT NULL DEFAULT 'pending'`, `attempt_count INTEGER NOT NULL DEFAULT 0`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` | `run_id REFERENCES runs(id) ON DELETE CASCADE` (`60`); `test_case_id REFERENCES test_cases(id) ON DELETE CASCADE` (`61`); `CONSTRAINT uq_run_results_run_test_case UNIQUE (run_id, test_case_id)` (`74`) |
| `schema_migrations` | `internal/db/migrate.go:22–26` | `filename TEXT PRIMARY KEY`, `applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` | Created automatically by `db.RunMigrations` |

- **Explicit Non-Unique Indexes (`migrations/001_init.sql:95–100`):**
  - `idx_datasets_project_id` on `datasets(project_id)` (`95`)
  - `idx_test_cases_dataset_id` on `test_cases(dataset_id)` (`96`)
  - `idx_runs_project_id` on `runs(project_id)` (`97`)
  - `idx_runs_dataset_id` on `runs(dataset_id)` (`98`)
  - `idx_runs_status` on `runs(status)` (`99`)
  - `idx_run_results_run_id` on `run_results(run_id)` (`100`)

### 1.4 Existing Go Packages, Structs, Interfaces, Constructors, and Methods

#### `internal/config/config.go` (132 lines)
- **`type Config struct`** (`16–31`):
  - `Port string` (`PORT`, default `"8080"`)
  - `LogLevel string` (`LOG_LEVEL`, default `"info"`)
  - `DatabaseURL string` (`DATABASE_URL`, default `"postgres://tracebench:tracebench@localhost:5432/tracebench?sslmode=disable"`)
  - `RedisAddr string` (`REDIS_ADDR`, default `"localhost:6379"`)
  - `RedisPassword string` (`REDIS_PASSWORD`, default `""`, raw `os.Getenv`)
  - `RedisDB int` (`REDIS_DB`, default `0`, validated `>= 0` at `41–51`)
- **`func Load() (Config, error)`** (`36–63`): calls `loadDotEnv(".env")` (`37`, ignores `os.ErrNotExist`, preserves already-exported env vars via `os.LookupEnv` at `124`), parses/validates `REDIS_DB`, builds `Config`.
- **`func (c Config) SlogLevel() slog.Level`** (`67–78`): maps `debug`, `warn`/`warning`, `error`, default `info`.
- Unexported helpers: `getEnv(key, fallback string) string` (`81–86`), `loadDotEnv(path string) error` (`92–131`).

#### `internal/db/` (`db.go`: 55 lines, `migrate.go`: 101 lines, `queries.go`: 500 lines)
- **`db.go`:**
  - `type Store struct { pool *pgxpool.Pool }` (`14–16`)
  - `func NewPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error)` (`21–38`) — parses config, creates pool, eagerly calls `pool.Ping(ctx)` and closes pool on error.
  - `func NewStore(pool *pgxpool.Pool) *Store` (`41–43`)
  - `func (s *Store) Pool() *pgxpool.Pool` (`47–49`)
  - `func (s *Store) Ping(ctx context.Context) error` (`52–54`)
- **`migrate.go`:**
  - `func RunMigrations(ctx context.Context, pool *pgxpool.Pool, dir string) ([]string, error)` (`21–100`) — ensures `schema_migrations`, applies unapplied top-level `*.sql` in lexicographical order, one transaction per file.
- **`queries.go`:**
  - Sentinel errors: `ErrNotFound` (`18`), `ErrDatasetNotFound` (`21`)
  - Constant: `testCaseInsertBatchSize = 1000` (`27`)
  - Structs:
    - `Project` (`31–36`): `ID`, `Name`, `BaselineRunID *string`, `CreatedAt`
    - `TestCase` (`39–46`): `ID`, `DatasetID`, `InputJSON json.RawMessage`, `ReferenceContext *string`, `AssertionsJSON json.RawMessage`, `CreatedAt`
    - `NewTestCase` (`49–53`): `InputJSON`, `ReferenceContext`, `AssertionsJSON`
    - `Dataset` (`56–64`): `ID`, `ProjectID`, `Name`, `Description`, `TestCaseCount`, `TestCases []TestCase`, `CreatedAt`
    - `RunResult` (`68–84`): `ID`, `RunID`, `TestCaseID`, `RawOutput *string`, `LatencyMs *int`, `TTFTMs *int`, `PromptTokens *int`, `CompletionTokens *int`, `CostUSD *float64` (read via `cost_usd::float8`), `DeterministicPass *bool`, `JudgeScore *float64`, `JudgeReasoning *string`, `Status string`, `AttemptCount int`, `CreatedAt`
    - `Run` (`89–103`): `ID`, `ProjectID`, `DatasetID`, `IdempotencyKey`, `PromptTemplate`, `ModelConfigJSON json.RawMessage`, `Status`, `SummaryJSON json.RawMessage`, `GitSHA *string`, `PRNumber *int`, `CreatedAt`, `CompletedAt *time.Time`, `RunResults []RunResult` (always non-nil slice)
    - `CreateRunParams` (`106–114`): `ProjectID`, `DatasetID`, `IdempotencyKey`, `PromptTemplate`, `ModelConfigJSON`, `GitSHA`, `PRNumber`
  - Methods on `*Store`:
    - `CreateProject(ctx, name, apiKeyHash string) (Project, error)` (`118–135`)
    - `GetProjectByAPIKeyHash(ctx, apiKeyHash string) (Project, error)` (`139–159`)
    - `CreateDatasetWithTestCases(ctx, projectID, name, description string, cases []NewTestCase) (Dataset, error)` (`163–251`)
    - `CreateOrGetRun(ctx, params CreateRunParams) (Run, bool, error)` (`259–403`)
    - `GetRunByID(ctx, projectID, runID string) (Run, error)` (`407–454`)
  - Unexported helpers: `type querier interface { Query(ctx, sql, args...) (pgx.Rows, error) }` (`458–460`), `scanRunResults(ctx, q querier, sql string, args ...any) ([]RunResult, error)` (`464–499`).

#### `internal/api/` (`server.go`: 425 lines, `middleware.go`: 123 lines)
- **`server.go`:**
  - Constant: `maxRequestBodyBytes = 10 << 20` (`26`)
  - `type Server struct { store *db.Store; redis *redis.Client; logger *slog.Logger }` (`29–33`)
  - `func NewServer(store *db.Store, redisClient *redis.Client, logger *slog.Logger) *Server` (`36–45`)
  - `func (s *Server) Routes() http.Handler` (`51–60`) — registers:
    - `GET /health` -> `s.handleHealth` (`53`)
    - `POST /v1/projects` -> `s.handleCreateProject` (`54`)
    - `POST /v1/datasets` -> `s.requireAuth(s.handleCreateDataset)` (`55`)
    - `POST /v1/runs` -> `s.requireAuth(s.handleCreateRun)` (`56`)
    - `GET /v1/runs/{id}` -> `s.requireAuth(s.handleGetRun)` (`57`)
    - Middleware chain (`59`): `s.recoverMiddleware(s.loggingMiddleware(mux))`
  - Handlers: `handleHealth` (`77–103`), `handleCreateProject` (`123–157`), `handleCreateDataset` (`181–255`), `handleCreateRun` (`273–339`), `handleGetRun` (`344–369`).
  - Helpers: `generateAPIKey` (`373–379`), `isValidUUID` (`383–401`), `decodeJSON` (`405–417`), `writeJSON` (`420–424`).
- **`middleware.go`:**
  - `contextKey` (`18`), `projectContextKey` (`20`), `statusRecorder` (`25–34`), `projectFromContext` (`37–40`), `recoverMiddleware` (`44–59`), `loggingMiddleware` (`63–75`), `requireAuth` (`79–102`), `extractAPIKey` (`106–114` — supports `Authorization: Bearer <key>` case-insensitive and `X-API-Key`), `hashAPIKey` (`119–122` — lowercase hex SHA-256).

#### `cmd/api/main.go` (125 lines)
- Flags: `-migrate` (`31`), `-migrations-dir` default `"migrations"` (`32`).
- Startup sequence: `config.Load()` (`35`) -> JSON `slog` (`43–46`) -> `signal.NotifyContext(SIGTERM, SIGINT)` (`49`) -> `db.NewPool` with 10s timeout + `defer pool.Close()` (`52–60`) -> optional `-migrate` via `db.RunMigrations` with 30s timeout (`62–72`) -> `redis.NewClient` + `defer Close()` (`74–83`) -> `db.NewStore(pool)` + `api.NewServer(store, redisClient, logger)` (`85–86`) -> `http.Server` (`ReadHeaderTimeout: 5s`, `ReadTimeout: 15s`, `WriteTimeout: 30s`, `IdleTimeout: 60s`, `88–96`) -> graceful `httpServer.Shutdown` with 15s `context.Background()` timeout (`113–123`).

### 1.5 Detailed Trace of `POST /v1/runs` and `GET /v1/runs/{id}`

#### `POST /v1/runs` (`internal/api/server.go:273–339` + `internal/db/queries.go:259–403`)
1. `requireAuth` attaches `db.Project` to request context (`middleware.go:79–102`).
2. `handleCreateRun` validates `Idempotency-Key` header (`server.go:280–284`), decodes JSON body (`286–290`), checks optional `project_id` match (`292–295`), validates `dataset_id` UUID (`297–301`), resolves `model_config_json` (falling back to `model_config` alias, defaulting empty/`null` to `"{}"`, validating JSON at `303–313`).
3. Calls `run, created, err := s.store.CreateOrGetRun(r.Context(), params)` (`server.go:315–323`).
4. Inside `CreateOrGetRun` (`queries.go:259–403`):
   - Begins transaction `tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})` (`260`) with `defer tx.Rollback(ctx)` (`264–266`).
   - Checks `SELECT project_id FROM datasets WHERE id = $1` (`269–278`), returning `ErrDatasetNotFound` on missing or cross-project dataset.
   - Inserts into `runs` with `status = 'queued'` and `ON CONFLICT (project_id, idempotency_key) DO NOTHING RETURNING ...` (`287–322`).
   - **New run path (`err == nil`, `queries.go:324–349`):**
     - Inserts pending `run_results` in the same tx: `INSERT INTO run_results (run_id, test_case_id, status, attempt_count) SELECT $1, id, 'pending', 0 FROM test_cases WHERE dataset_id = $2 ORDER BY created_at ASC, id ASC RETURNING ...` (`328–339`).
     - Assigns all returned `RunResult` rows (containing each generated `run_result.id`, `run_id`, `test_case_id`, `status="pending"`, `attempt_count=0`) to `run.RunResults` (`343`).
     - Commits transaction: `if err := tx.Commit(ctx); err != nil { ... }` (`345–347`).
     - Returns `(run, true, nil)` (`348`).
   - **Idempotent replay path (`errors.Is(err, pgx.ErrNoRows)`, `queries.go:351–402`):**
     - Selects existing `runs` row (`358–381`) and its ordered `run_results` (`384–397`).
     - Commits transaction (`399–401`).
     - Returns `(run, false, nil)` (`402`).
5. Back in `handleCreateRun` (`server.go:334–338`):
   - If `created == true`: `tx.Commit()` has **already succeeded**, and `run.RunResults` contains every created `run_result_id` (`rr.ID`). Currently writes `202 Accepted` with `run` (`334–337`). **This is the exact insertion point for `EnqueueEvalJobs`.**
   - If `created == false`: writes `200 OK` with `run` (`338`). Never enqueues.

#### `GET /v1/runs/{id}` (`internal/api/server.go:344–369` + `internal/db/queries.go:407–454`)
1. `requireAuth` attaches `db.Project`.
2. Extracts `r.PathValue("id")` (`server.go:351`) and validates UUID syntax (`352–355`, returning `400` on invalid UUID).
3. Calls `s.store.GetRunByID(r.Context(), project.ID, runID)` (`357`):
   - Queries `runs WHERE id = $1 AND project_id = $2` (`queries.go:408–435`), returning `db.ErrNotFound` -> HTTP `404` if missing or owned by another project.
   - Queries `run_results` ordered by `created_at ASC, id ASC` with `cost_usd::float8` cast (`438–451`).
4. Writes `200 OK` with the `db.Run` JSON including `status`, `completed_at`, and all `run_results` execution fields (`raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd`, `status`, `attempt_count`).

### 1.6 Exact Contents of Configuration & Infrastructure Files
- **`Makefile` (23 lines):**
  - `.PHONY: up down migrate run-api test` (`2`)
  - `up`: `docker compose up -d --wait` (`5–6`)
  - `down`: `docker compose down` (`9–10`)
  - `migrate`: `go run ./cmd/api -migrate` (`13–14`)
  - `run-api`: `go run ./cmd/api` (`17–18`)
  - `test`: `go test -v -race ./...` (`21–22`)
- **`.env.example` (24 lines) & `.env` (identical 24 lines, 582 bytes):**
  - `PORT=8080`, `LOG_LEVEL=info` (`5–6`)
  - `POSTGRES_USER=tracebench`, `POSTGRES_PASSWORD=tracebench`, `POSTGRES_DB=tracebench`, `POSTGRES_PORT=5432`, `DATABASE_URL=postgres://tracebench:tracebench@localhost:5432/tracebench?sslmode=disable` (`9–13`)
  - `REDIS_PORT=6379`, `REDIS_ADDR=localhost:6379`, `REDIS_PASSWORD=`, `REDIS_DB=0` (`16–19`)
  - `LLM_BASE_URL=http://localhost:11434/v1`, `LLM_API_KEY=` (`22–23`, under `# LLM Client (used in later milestones)`)
  - Missing for Milestone 2: `LLM_MODE=mock` and `WORKER_CONCURRENCY=5`.
- **`docker-compose.yml` (39 lines):**
  - `postgres`: `postgres:16-alpine`, port `${POSTGRES_PORT:-5432}:5432`, named volume `postgres_data`, `pg_isready` healthcheck (`4–19`).
  - `redis`: `redis:7-alpine`, `command: ["redis-server", "--appendonly", "yes"]` (AOF enabled so Streams survive restarts), port `${REDIS_PORT:-6379}:6379`, named volume `redis_data`, `redis-cli ping` healthcheck (`21–33`).

### 1.7 Existing Tests & Live Environment Inspection (Read-Only)
- **Existing test suite (`go test -list . ./...`):**
  - Only `internal/api/api_test.go` (508 lines, `package api_test`) has tests: `TestMilestone1EndToEnd` with 7 subtests (`health`, `project_stores_sha256_hash_only`, `auth_required`, `datasets_bulk_insert_and_rollback`, `runs_idempotency_and_precreated_results`, `runs_concurrent_idempotency_race`, `get_run_and_project_scoping`).
  - `cmd/api`, `internal/config`, and `internal/db` currently have `[no test files]`.
  - `TestMilestone1EndToEnd` skips when `SKIP_INTEGRATION=1` (`api_test.go:172–174`). Otherwise `setupTestEnv` (`44–100`) loads `config.Load()`, connects to live Postgres & Redis, runs migrations from `../../migrations`, starts `httptest.Server`, and registers `t.Cleanup` to `DELETE FROM projects WHERE id = $1` (cascading cleanup in Postgres only — **no Redis cleanup currently exists**).
  - Note: Existing tests were **not** executed during this survey to avoid modifying DB state.
- **Live host & container environment (read-only checks):**
  - Tools on host: `/usr/local/go/bin/go` (`go1.26.0`), `/usr/bin/docker` (Docker Compose `v5.8.0`), `/usr/bin/make`. (`pg_isready`, `psql`, and `redis-cli` are not installed on the host, only inside the Docker containers.)
  - Running Docker containers (`docker ps -a`):
    - `tracebench-postgres-1` (`postgres:16-alpine`): **Up & healthy**, `0.0.0.0:5432->5432/tcp`.
    - `tracebench-redis-1` (`redis:7-alpine`, `redis-cli 7.4.12`): **Up & healthy**, `0.0.0.0:6379->6379/tcp`.
  - Live DB state (`docker exec tracebench-postgres-1 psql ...`): all 6 tables exist (`projects`, `datasets`, `test_cases`, `runs`, `run_results`, `schema_migrations`), `001_init.sql` already recorded as applied.
  - Live Redis state (`docker exec tracebench-redis-1 redis-cli`): `PING` -> `PONG`, `DBSIZE` -> `0`.

---

## 2. Logic Chain

1. **Zero schema migrations needed (from Observation 1.3):** Every column required by Milestone 2 (`runs.status`, `runs.completed_at`, `runs.prompt_template`, `runs.model_config_json`, `test_cases.input_json`, `test_cases.reference_context`, `run_results.raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd`, `status`, `attempt_count`) already exists in `001_init.sql`, with no restrictive `CHECK` constraints blocking `'running'`, `'completed'`, or `'failed'`, and `idx_run_results_run_id` already indexes `run_results(run_id)` for fast run-completion checks.
2. **Exact post-commit enqueue hook exists naturally (from Observation 1.5):** `Store.CreateOrGetRun` commits `tx.Commit(ctx)` at `queries.go:345` before returning `(run, true, nil)` with `run.RunResults` already populated with every newly created `run_result_id`. Enqueuing inside `api.Server.handleCreateRun` inside `if created { ... }` (`server.go:334`) strictly satisfies *"only when a brand-new run is created (HTTP 202, never on 200 idempotent replays), after `tx.Commit()` succeeds"*.
3. **API Server already owns `*redis.Client` (from Observation 1.4):** `api.NewServer(store, redisClient, logger)` (`server.go:36`) already receives `*redis.Client`. Initializing a `queue.Producer` from `redisClient` inside `NewServer` (backed by an unexported or exported `evalJobEnqueuer` interface for unit tests) avoids breaking `cmd/api/main.go:86` and `internal/api/api_test.go:80` while cleanly delegating stream production to `internal/queue`.
4. **Config defaults must work when `.env` is absent (from Observation 1.4 & 1.7):** Because `go test` runs inside package subdirectories (`internal/api`, `cmd/worker`, etc.), `loadDotEnv(".env")` silently skips missing `.env` files (`config.go:95–97`), and local developer `.env` currently lacks `LLM_MODE` and `WORKER_CONCURRENCY`. Setting code defaults in `config.Load()` to `LLMMode="mock"`, `LLMBaseURL="http://localhost:11434/v1"`, `LLMAPIKey=""`, and `WorkerConcurrency=5` guarantees offline testability and zero-breakage local runs.
5. **Race-free run finalization requires commit ordering (from Observation 1.3 & `ORIGINAL_REQUEST.md:30`):** Under PostgreSQL `READ COMMITTED`, updating a `run_result` and checking remaining `pending`/`running` items inside the *same* uncommitted transaction without locking `runs` causes a lost-finalization race when two workers finish the last two items simultaneously (each sees the other's uncommitted row as still pending). Committing the `run_result` update *first*, then running a separate atomic SQL `WITH stats AS (...) UPDATE runs SET status = CASE WHEN total_count > 0 AND failed_count = total_count THEN 'failed' ELSE 'completed' END, completed_at = NOW() FROM stats WHERE runs.id = $1 AND runs.status IN ('queued', 'running') AND stats.remaining_count = 0` guarantees the last committer always observes `remaining_count = 0` and PostgreSQL row-locking prevents duplicate transitions.
6. **Graceful 15s shutdown requires a detached drain context (from Observation 1.4 & `ORIGINAL_REQUEST.md:32`):** Like `cmd/api/main.go:116`, once `SIGTERM`/`SIGINT` cancels the root `signal.NotifyContext`, worker reader/reclaimer loops must stop pulling new jobs immediately, while in-flight goroutines must finish their LLM call, DB persistence, run finalization, and Redis `XACK` using a separate `context.WithTimeout(context.Background(), 15*time.Second)` drain context (so DB updates and `XACK` do not fail with `context.Canceled`). Using an unbuffered job channel prevents pre-fetching jobs into memory that would stall shutdown.
7. **`SPEC.md` layout compliance (from `SPEC.md:9–28`):** `SPEC.md` defines `internal/queue`, `internal/llm`, and `cmd/worker/main.go` (no `internal/worker` package). Keeping worker pool orchestration in `cmd/worker/` (`main.go`, `worker.go`, `worker_test.go`) stays 100% aligned with `SPEC.md` while remaining fully testable.

---

## 3. Caveats

1. **Placeholder syntax mismatch in Milestone 1 test fixtures:** `internal/api/api_test.go:314` and `392` use Go-template syntax `"Answer clearly: {{.question}}"` and `"Race test: {{.question}}"`, whereas `ORIGINAL_REQUEST.md:20` explicitly specifies `{{key}}` placeholder replacement from `test_cases.input_json`. **Recommendation:** Implement `{{key}}` (with optional whitespace trimming `{{ key }}`) as the primary syntax, and optionally accept a leading dot (`{{.key}}`) when `key` exists in `input_json` (or explicitly document the behavior) so both formats render cleanly without breaking existing conventions.
2. **Dual-write failure mode after `tx.Commit()`:** If Redis `EnqueueEvalJobs` fails after `CreateOrGetRun` commits to PostgreSQL, the run row already exists (`status='queued'`). Returning HTTP 500 alerts the caller, though retrying with the same `Idempotency-Key` will return `200 OK` without re-enqueuing (classic transactional-outbox tradeoff). Document this explicitly; no outbox table is requested in Milestone 2.
3. **Retry count interpretation ("retry ... up to 3 times"):** `ORIGINAL_REQUEST.md:28` states *"retry transient errors (429, 5xx, network/timeout) up to 3 times with exponential backoff + jitter (incrementing attempt_count)"*. Be explicit in code and tests whether this means `maxRetries = 3` (1 initial attempt + up to 3 retries = 4 total attempts) or `maxAttempts = 3` (1 initial + 2 retries). Literally "retry up to 3 times" = 1 initial call + 3 retries (4 max attempts); make the constant explicit and configurable for fast unit tests.
4. **Already-failed vs already-completed idempotency check:** `ORIGINAL_REQUEST.md:28` says *"skip and XACK if already completed"*. If a worker crashed *after* persisting `status = 'failed'` and *before* `XACK`, skipping on any terminal status (`status == "completed" || status == "failed"`) prevents re-executing terminally failed jobs on `XAUTOCLAIM` redelivery.
5. **Empty dataset edge case (`len(run.RunResults) == 0`):** `POST /v1/datasets` currently allows `test_cases: []`. If a run is created against an empty dataset, `EnqueueEvalJobs` should treat an empty `runResultIDs` slice as a no-op (avoiding an empty Redis pipeline).
6. **No `error_message` column on `run_results`:** `migrations/001_init.sql:58–75` does not include an error column. On permanent failure, persist `status = 'failed'`, `attempt_count`, and any measured latency, leave `raw_output` `NULL`, and log the full error via structured `slog`.
7. **`api_test.go` Redis stream side effects:** Once `POST /v1/runs` enqueues to `tracebench:eval_jobs`, `TestMilestone1EndToEnd` will push 6 messages (3 from `idem-seq-001` + 3 from `idem-race-001`) into Redis. `api_test.go` should assert those exact stream entries (verifying 202 enqueues and 200 replays do NOT enqueue) and remove/clean up its test messages (or isolate via stream cleanup in `t.Cleanup`).
8. **Scope boundaries:** Existing integration tests were not executed (read-only mandate). `internal/grader` and `/web` were intentionally excluded.

---

## 4. Conclusion — Milestone 2 Integration Map & Implementation Strategy

### 4.1 Existing Files to Modify (6 files; `cmd/api/main.go` optional/unchanged)

| File | Exact Symbols / Lines to Modify | Concrete Milestone 2 Changes |
|---|---|---|
| `internal/config/config.go` | `Config` (`16–31`), `Load()` (`36–63`) | Add fields `LLMMode string` (`LLM_MODE`, default `"mock"`, validate `"mock"` or `"live"` case-insensitively), `LLMBaseURL string` (`LLM_BASE_URL`, default `"http://localhost:11434/v1"`), `LLMAPIKey string` (`LLM_API_KEY`, default `""`), `WorkerConcurrency int` (`WORKER_CONCURRENCY`, default `5`, validate `>= 1` mirroring `REDIS_DB` check at `41–51`). |
| `internal/db/queries.go` | Append after `GetRunByID` (`454`) | Add structs `EvalJob` (combining `RunResult`, `Run` fields `PromptTemplate`/`ModelConfigJSON`/`Status`, `TestCase` fields `InputJSON`/`ReferenceContext`) and `SaveRunResultParams` (`RunResultID`, `RawOutput *string`, `LatencyMs *int`, `TTFTMs *int`, `PromptTokens *int`, `CompletionTokens *int`, `CostUSD *float64`, `Status string`, `AttemptCount int`). Add `*Store` methods:<br>• `GetEvalJob(ctx, runResultID string) (EvalJob, error)` — `JOIN` `run_results`, `runs`, `test_cases`; returns `ErrNotFound` on `pgx.ErrNoRows`.<br>• `MarkRunRunningIfQueued(ctx, runID string) (bool, error)` — `UPDATE runs SET status = 'running' WHERE id = $1 AND status = 'queued'`.<br>• `MarkRunResultRunning(ctx, runResultID string) (int, error)` (or increment per attempt) — `UPDATE run_results SET status = 'running', attempt_count = attempt_count + 1 WHERE id = $1 AND status NOT IN ('completed', 'failed') RETURNING attempt_count`.<br>• `SaveRunResult(ctx, params SaveRunResultParams) error` — persists `raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd` (cast/formatted for `NUMERIC(12,8)`), `status`, `attempt_count`.<br>• `FinalizeRunIfComplete(ctx, runID string) (finalStatus string, finalized bool, err error)` — atomic CTE `UPDATE runs SET status = CASE WHEN total_count > 0 AND failed_count = total_count THEN 'failed' ELSE 'completed' END, completed_at = NOW() FROM stats WHERE runs.id = $1 AND runs.status IN ('queued', 'running') AND stats.remaining_count = 0 RETURNING runs.status`. |
| `internal/api/server.go` | `Server` (`29–33`), `NewServer` (`36–45`), `handleCreateRun` (`334–338`) | Add `producer evalJobProducer` field (interface `{ EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error }`) initialized via `queue.NewProducer(redisClient)` inside `NewServer` (preserving `NewServer` signature for `cmd/api/main.go:86` and `api_test.go:80`). Inside `handleCreateRun` under `if created` (immediately after `CreateOrGetRun` commits), collect `rr.ID` for all `run.RunResults` and call `s.producer.EnqueueEvalJobs(r.Context(), run.ID, ids)`; log + return `500` on error, else return `202 Accepted`. Never enqueue on `created == false` (`200 OK`). |
| `cmd/api/main.go` | `85–86` (no change needed if `NewServer` wires `queue.NewProducer(redisClient)`) | Keep unchanged unless opting to explicitly construct `queue.NewProducer(redisClient)` in `main.go` and inject into `api.NewServer`. |
| `internal/api/api_test.go` | `setupTestEnv` (`44–100`), `runs_idempotency_and_precreated_results` (`311–386`), `runs_concurrent_idempotency_race` (`388–475`) | Verify `tracebench:eval_jobs` receives exactly `len(run.RunResults)` entries with matching `run_id` and `run_result_id` on `202 Accepted`, zero additional entries on `200 OK` sequential replay, and exactly one run's worth of entries across 10 concurrent duplicate requests. Clean up test stream entries in `t.Cleanup`. |
| `Makefile` | `.PHONY` (`2`), append target after `run-api` (`18`) | Update header comment, add `run-worker` to `.PHONY`, add `run-worker:` target running `go run ./cmd/worker`. |
| `.env.example` | Lines `21–24` | Add `LLM_MODE=mock`, keep `LLM_BASE_URL=http://localhost:11434/v1` and `LLM_API_KEY=`, and add `WORKER_CONCURRENCY=5`. |

### 4.2 New Packages & Files to Create (~10–12 files)

| File | Key Symbols & Responsibilities |
|---|---|
| `internal/queue/streams.go` | Constants `EvalJobsStream = "tracebench:eval_jobs"`, `EvalWorkersGroup = "eval-workers"`, `DefaultClaimMinIdle = 60 * time.Second`. `type EvalJob struct { MessageID, RunID, RunResultID string }`. `Producer` (`NewProducer`, `EnqueueEvalJobs(ctx, runID string, runResultIDs []string) error` using `Pipeline()` + `XAdd`). `Consumer` (`NewConsumer`, `EnsureGroup(ctx) error` via `XGroupCreateMkStream(..., "0")` ignoring `BUSYGROUP`, `ReadGroup(ctx, count int64, block time.Duration) ([]EvalJob, error)` treating `redis.Nil` as empty, `Ack(ctx, messageIDs ...string) error`, `AutoClaim(ctx, minIdle time.Duration, start string, count int64) ([]EvalJob, string, error)` via `XAutoClaim`). |
| `internal/llm/prompt.go` | `RenderPrompt(template string, inputJSON json.RawMessage) (string, error)` replacing `{{key}}` placeholders from `input_json` (plus optional `{{ key }}` / `{{.key}}` handling); `BuildMessages(renderedPrompt string, referenceContext *string) []ChatMessage` adding system message when `reference_context` is non-empty. |
| `internal/llm/pricing.go` | `ModelPricing{InputPer1M, OutputPer1M float64}`, pricing table (`gpt-4o`, `gpt-4o-mini`, `gpt-4.1`, `gpt-4.1-mini`, `gpt-3.5-turbo`, `claude-3-5-sonnet`, `gemini-2.0-flash`, etc.; unknown/local Ollama models default to `0`), `EstimateTokens(text string) int` (~4 chars/token fallback), `CalculateCostUSD(model string, promptTokens, completionTokens int) float64`. |
| `internal/llm/mock.go` | Deterministic offline mock execution (`LLM_MODE=mock`) simulating 100–300ms total latency (respecting `ctx.Done()`, with TTFT < total latency), returning realistic deterministic content incorporating prompt digest/snippet, estimated tokens, and computed `cost_usd`. |
| `internal/llm/client.go` | `ModelConfig` (`Model`, `*Temperature`, `*MaxTokens`, `*TopP`), `CompletionRequest`, `CompletionResult` (`RawOutput`, `LatencyMs`, `TTFTMs`, `PromptTokens`, `CompletionTokens`, `CostUSD`, `Model`), `APIError` (`StatusCode`, `Body`), `IsRetryable(err error) bool` (true for 429, 5xx, network/timeout/unexpected EOF; false for 4xx and `context.Canceled`). `Client` (`NewClient(cfg)`, `Complete(ctx, req)`) posting to `{LLM_BASE_URL}/chat/completions` with `"stream": true`, `"stream_options": {"include_usage": true}`, SSE parser with enlarged scanner buffer, exact `ttft_ms` on first non-empty `delta.content`, total `latency_ms`, usage parsing + ~4 chars/token fallback. |
| `cmd/worker/worker.go` | `Worker` struct (dependency-injected store, consumer, llm client, logger, concurrency, retry config, claim interval/minIdle, shutdown timeout=15s). Bounded worker pool (`WORKER_CONCURRENCY`, default 5), unbuffered job channel, reader loop + periodic `XAUTOCLAIM` loop (reclaiming idle > 60s). `processJob`: load job via `GetEvalJob`, skip+`XACK` if missing or terminal (`completed`/`failed`), `MarkRunRunningIfQueued`, retry loop (up to 3 retries with exponential backoff + jitter on `llm.IsRetryable`, incrementing `attempt_count`), `SaveRunResult`, `FinalizeRunIfComplete`, and `XACK` using drain context on shutdown. |
| `cmd/worker/main.go` | Mirrors `cmd/api/main.go`: `config.Load`, JSON `slog`, `signal.NotifyContext(SIGTERM, SIGINT)`, `db.NewPool`, `redis.NewClient` + ping check, `queue.NewConsumer` + `EnsureGroup`, `llm.NewClient`, `Worker.Run(ctx)` with 15s graceful drain on signal, clean resource close. |
| Tests (4 files) | `internal/config/config_test.go`, `internal/queue/streams_test.go` (live Redis Streams pipeline, `BUSYGROUP`, `XREADGROUP`/`XACK`, `XAUTOCLAIM` with short `minIdle`), `internal/llm/llm_test.go` (prompt rendering, system context, mock mode determinism/latency, live SSE `httptest.Server` TTFT/usage/fallback/pricing/retryable errors), `cmd/worker/worker_test.go` (retries & backoff, already-completed skip+XACK, all-failed vs completed run finalization, concurrent end-to-end API->Redis->Worker->Postgres test, SIGTERM 15s drain). |

### 4.3 Estimated Scope & Sizing for Milestone 2
- **Modified files:** 6 files (~220–300 net LOC added)
- **New production files:** 7 files (~1,100–1,400 LOC)
- **New test files:** 4 files (~900–1,200 LOC)
- **Total estimate:** **17 files touched/created, ~2,200–2,900 net LOC** (~1,300–1,700 production LOC + ~900–1,200 test LOC).

---

## 5. Verification Method

All observations in this report can be independently verified read-only from `/home/antigravity/AIlord1501/tracebench`:

```bash
# 1. Verify Go toolchain, module, dependencies, and test listing
go version
cat go.mod
go test -list . ./...

# 2. Verify schema, config, DB queries, and HTTP handlers
nl -ba migrations/001_init.sql
nl -ba internal/config/config.go
nl -ba internal/db/queries.go
nl -ba internal/api/server.go
nl -ba cmd/api/main.go
cat Makefile .env.example docker-compose.yml

# 3. Verify live Docker Postgres 16 and Redis 7 (read-only)
docker ps -a
docker exec tracebench-postgres-1 psql -U tracebench -d tracebench -c '\dt' -c 'SELECT * FROM schema_migrations;'
docker exec tracebench-redis-1 redis-cli ping
docker exec tracebench-redis-1 redis-cli dbsize

# 4. Verify go-redis/v9 Streams method signatures
go doc github.com/redis/go-redis/v9.Client.XGroupCreateMkStream
go doc github.com/redis/go-redis/v9.Client.XReadGroup
go doc github.com/redis/go-redis/v9.Client.XAutoClaim
go doc github.com/redis/go-redis/v9.XAutoClaimCmd.Result
```

**Post-implementation verification command (for Milestone 2 implementers):**
```bash
make test          # runs: go test -v -race ./... (requires live Postgres & Redis via `make up`)
go build ./cmd/api ./cmd/worker
```

**Invalidation conditions:** Any commit after `e2acc31`, addition of new SQL migration files under `migrations/`, or changes to `docker-compose.yml` / `.env.example` / `go.mod` would require re-surveying the affected sections.
