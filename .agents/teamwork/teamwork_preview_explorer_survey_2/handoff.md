# Milestone 2 Survey: Queue, Worker Pool, and Concurrency/Reliability Architecture

**Executive Summary:** TraceBench Milestone 1 provides a clean PostgreSQL 16 (`pgx/v5` v5.14.1) + Redis 7 (`go-redis/v9` v9.24.1) foundation on Go 1.26.0 whose `CreateOrGetRun` transaction already commits atomically before returning `(run, created, nil)`. Milestone 2 can be built with zero new SQL migrations by adding a pipelined Redis Streams producer/consumer in `internal/queue`, wiring post-commit enqueueing into `internal/api` behind a `JobEnqueuer` interface, adding atomic `FOR UPDATE`-serialized run completion queries in `internal/db`, and implementing a semaphore-gated single-coordinator worker pool in `cmd/worker` with two-context graceful 15s shutdown.

---

## 1. Observation

### 1.1 Existing Repository Layout & Toolchain
Verified via `find_by_name`, `list_dir`, `git log -n 5 --stat`, and `go version`:
- **Go version & module** (`go.mod:1-8`): `module github.com/AIlord1501/tracebench`, `go 1.26.0`, `github.com/jackc/pgx/v5 v5.14.1`, `github.com/redis/go-redis/v9 v9.24.1`.
- **Current files (16 tracked files)**: `cmd/api/main.go`, `internal/api/{server.go,middleware.go,api_test.go}`, `internal/config/config.go`, `internal/db/{db.go,migrate.go,queries.go}`, `migrations/001_init.sql`, `docker-compose.yml`, `Makefile`, `.env.example`, `.gitignore`, `SPEC.md`, `go.mod`, `go.sum`.
- **Backing services & baseline tests**: Running `go test -v -race ./...` passed (`TestMilestone1EndToEnd` and all 7 subtests passed in 0.24s against live local PostgreSQL 16 and Redis 7).
- **Docker Compose** (`docker-compose.yml:4-34`): PostgreSQL `postgres:16-alpine` and Redis `redis:7-alpine` with `--appendonly yes` (AOF persistence enabled for stream durability).

### 1.2 PostgreSQL Schema & `internal/db` Grounding
Verified in `migrations/001_init.sql`:
- `test_cases` (`001_init.sql:27-34`): `id UUID PK`, `dataset_id UUID`, `input_json JSONB NOT NULL`, `reference_context TEXT` (nullable), `assertions_json JSONB NOT NULL DEFAULT '[]'::jsonb`, `created_at TIMESTAMPTZ`.
- `runs` (`001_init.sql:39-53`): `id UUID PK`, `project_id UUID`, `dataset_id UUID`, `idempotency_key TEXT NOT NULL`, `prompt_template TEXT NOT NULL DEFAULT ''`, `model_config_json JSONB NOT NULL DEFAULT '{}'::jsonb`, `status TEXT NOT NULL DEFAULT 'queued'`, `summary_json JSONB`, `git_sha TEXT`, `pr_number INTEGER`, `created_at TIMESTAMPTZ`, `completed_at TIMESTAMPTZ`, `UNIQUE (project_id, idempotency_key)`.
- `run_results` (`001_init.sql:58-75`): `id UUID PK`, `run_id UUID`, `test_case_id UUID`, `raw_output TEXT`, `latency_ms INTEGER`, `ttft_ms INTEGER`, `prompt_tokens INTEGER`, `completion_tokens INTEGER`, `cost_usd NUMERIC(12, 8)`, `deterministic_pass BOOLEAN`, `judge_score DOUBLE PRECISION`, `judge_reasoning TEXT`, `status TEXT NOT NULL DEFAULT 'pending'`, `attempt_count INTEGER NOT NULL DEFAULT 0`, `created_at TIMESTAMPTZ`, `UNIQUE (run_id, test_case_id)`. Note: there is no `error_message` column on `run_results`.
- **Existing indexes** (`001_init.sql:95-100`): `idx_datasets_project_id`, `idx_test_cases_dataset_id`, `idx_runs_project_id`, `idx_runs_dataset_id`, `idx_runs_status`, `idx_run_results_run_id`.
- **Existing `internal/db/queries.go` types & patterns**:
  - Sentinel errors (`queries.go:18-21`): `ErrNotFound`, `ErrDatasetNotFound`.
  - `RunResult` (`queries.go:68-84`): `RawOutput *string`, `LatencyMs *int`, `TTFTMs *int`, `PromptTokens *int`, `CompletionTokens *int`, `CostUSD *float64`, `Status string`, `AttemptCount int`.
  - `CostUSD` scanning (`queries.go:335,386,440`): reads cast `cost_usd::float8` directly into `*float64`.
  - `CreateOrGetRun` (`queries.go:259-403`): uses `INSERT INTO runs ... ON CONFLICT (project_id, idempotency_key) DO NOTHING RETURNING ...`, pre-seeds all `run_results` (`status = 'pending', attempt_count = 0`) in the same transaction, commits at `queries.go:345`, and returns `(run, true, nil)` at `queries.go:348`. On conflict (`pgx.ErrNoRows`), reads the committed run + results and returns `(run, false, nil)` at `queries.go:402`.
  - Verified in `/go/pkg/mod/github.com/jackc/pgx/v5@v5.14.1/pgtype/numeric.go:447-509`: `NumericCodec` encodes `Float64Valuer` (`float64`/`*float64`) directly into PostgreSQL `NUMERIC(12, 8)` in both binary and text formats (mapping `math.NaN`/`Inf` to numeric NaN/Inf, so finite-value validation is warranted before write).

### 1.3 Existing HTTP API, Config, Entrypoint, and Build Files
- `internal/api/server.go:29-45`: `Server` holds `store *db.Store`, `redis *redis.Client`, `logger *slog.Logger`; constructor `NewServer(store *db.Store, redisClient *redis.Client, logger *slog.Logger) *Server`.
- `internal/api/server.go:273-339`: `handleCreateRun` calls `s.store.CreateOrGetRun(...)` (lines 315-323), then checks `if created` (line 334) to return `202 Accepted` (line 335) vs `200 OK` (line 338). Currently performs no Redis enqueue.
- `internal/api/server.go:383-401`: zero-dependency `isValidUUID(s string) bool` helper exists in package `api`.
- `internal/api/api_test.go:44-100`: `setupTestEnv` connects to live Postgres + Redis, runs migrations, starts `httptest.Server`, and registers `t.Cleanup` to `DELETE FROM projects WHERE id = $1` (which cascades to `runs`/`run_results`), with no Redis stream cleanup yet.
- `internal/api/api_test.go:314,392`: Milestone 1 test uses `"prompt_template": "Answer clearly: {{.question}}"` and `"Race test: {{.question}}"` (and lines 390-393 omit `model_config_json`, defaulting to `"{}"`).
- `internal/config/config.go:16-63`: `Config` has `Port`, `LogLevel`, `DatabaseURL`, `RedisAddr`, `RedisPassword`, `RedisDB`. `Load()` loads optional `.env` without overriding process env vars and validates `REDIS_DB >= 0`.
- `cmd/api/main.go:35-124`: Establishes JSON `slog` logger, `signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)`, `db.NewPool`, `redis.NewClient`, and a 15-second graceful shutdown using `context.WithTimeout(context.Background(), 15*time.Second)`.
- `Makefile:2,16-22`: `.PHONY: up down migrate run-api test` — missing `run-worker`.
- `.env.example:21-23`: Has `LLM_BASE_URL=http://localhost:11434/v1` and `LLM_API_KEY=`, missing `LLM_MODE=mock` and `WORKER_CONCURRENCY=5`.

### 1.4 Verified `github.com/redis/go-redis/v9` (v9.24.1) Stream API Signatures
Verified directly via `go doc` and reading `/go/pkg/mod/github.com/redis/go-redis/v9@v9.24.1/{stream_commands.go,redis.go,command.go}`:
- `XAdd(ctx context.Context, a *XAddArgs) *StringCmd` (`stream_commands.go:117`): accepts `Values` as `[]any{"k1", "v1", ...}` (preserves order, zero map alloc) or `map[string]any`. Empty `a.ID` defaults to `"*"`.
- `Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error)` and `Pipeline() Pipeliner` on `redis.Cmdable` (`Pipeliner` embeds `StatefulCmdable` -> `StreamCmdable`).
- `XGroupCreateMkStream(ctx context.Context, stream, group, start string) *StatusCmd` (`stream_commands.go:311`): executes `XGROUP CREATE <stream> <group> <start> MKSTREAM`.
- `XReadGroup(ctx context.Context, a *XReadGroupArgs) *XStreamSliceCmd` (`stream_commands.go:358`):
  - **Crucial `Block` semantics** (`stream_commands.go:375-396`, `redis.go:2420-2429`):
    - `a.Block > 0`: sends `BLOCK <ms>` and calls `cmd.setReadTimeout(a.Block)`, which `baseClient.cmdTimeout` expands to `a.Block + 10s` (prevents spurious client `ReadTimeout` errors).
    - `a.Block == 0`: sends `BLOCK 0` (infinite block!) with `cmdTimeout = 0`.
    - `a.Block < 0`: omits `BLOCK` (non-blocking).
  - When `BLOCK` expires with no entries, Redis returns a null reply decoded as `redis.Nil` (`command.go:3281-3294`).
- `XAck(ctx context.Context, stream, group string, ids ...string) *IntCmd` (`stream_commands.go:405`).
- `XAutoClaim(ctx context.Context, a *XAutoClaimArgs) *XAutoClaimCmd` (`stream_commands.go:520`):
  - `XAutoClaimArgs{Stream, Group, MinIdle time.Duration, Start string, Count int64, Consumer string}`.
  - `XAutoClaimCmd.Result()` returns `(messages []redis.XMessage, start string, err error)` (`command.go:3566-3569`).
  - `XAutoClaimCmd.readReply` (`command.go:3576-3605`) natively handles both Redis 6 (2-element) and Redis 7 (3-element, discarding deleted IDs array while Redis removes deleted entries from PEL).

---

## 2. Logic Chain

### 2.1 `internal/queue` Architecture (Producer & Consumer)

#### Constants & Types (`internal/queue/stream.go`)
```go
const (
    EvalJobsStream         = "tracebench:eval_jobs"
    EvalWorkersGroup       = "eval-workers"
    FieldRunID             = "run_id"
    FieldRunResultID       = "run_result_id"
    DefaultBlockTimeout    = 2 * time.Second
    DefaultReclaimMinIdle  = 60 * time.Second
    DefaultReclaimInterval = 15 * time.Second
    enqueuePipelineBatch   = 1000
)

type EvalJob struct {
    MessageID   string
    RunID       string
    RunResultID string
}
```

#### Producer (`internal/queue/producer.go`)
- **Design**:
  - Define `Producer` wrapping `client redis.Cmdable` and `stream string` (defaulting to `EvalJobsStream`).
  - Provide `NewProducer(client redis.Cmdable) *Producer` and `NewProducerWithStream(client redis.Cmdable, stream string) *Producer` (enables isolated random stream keys in parallel tests without polluting `tracebench:eval_jobs`).
  - Method `func (p *Producer) EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error` plus package-level convenience wrapper `func EnqueueEvalJobs(ctx context.Context, client redis.Cmdable, runID string, runResultIDs []string) error` (so callers can use either the struct method or function directly).
- **Behavior & Edge Cases**:
  - If `len(runResultIDs) == 0`: return `nil` immediately (no empty Redis round-trip; matches `queries.go:88` allowing 0-test-case datasets).
  - Validate `runID != ""` and every `runResultID != ""` up front before opening a pipeline so partial garbage is never pushed.
  - Chunk in batches of `enqueuePipelineBatch` (1,000, matching `internal/db/queries.go:27`) so huge datasets (e.g., 10k test cases) stay well within Redis read/write timeouts; normal datasets use a single pipeline round-trip.
  - Each `XAdd` uses `&redis.XAddArgs{Stream: p.stream, ID: "*", Values: []any{FieldRunID, runID, FieldRunResultID, rrID}}`.
  - Check `if _, err := pipe.Exec(ctx); err != nil` (in `go-redis/v9`, `pipe.Exec` returns the first command or transport error).

#### Consumer (`internal/queue/consumer.go`)
- **Design**:
  - `ConsumerOptions`: `Stream` (default `EvalJobsStream`), `Group` (default `EvalWorkersGroup`), `ConsumerName` (default `worker-<hostname>-<pid>-<4-byte-hex>` so restarts or multi-process workers on the same host never collide), `BlockTimeout` (default `2s` — **explicitly > 0**, never `0` which triggers infinite `BLOCK 0` per Observation 1.4), `ReclaimMinIdle` (default `60s`).
  - `Consumer` wraps `client redis.Cmdable` and resolved options.
- **Methods**:
  1. `EnsureGroup(ctx context.Context) error`:
     - Calls `c.client.XGroupCreateMkStream(ctx, c.stream, c.group, "0").Err()`.
     - **Why `"0"` and NOT `"$"`**: If the API receives `POST /v1/runs` and calls `XADD` *before* the first worker boots, `"$"` would set `last-delivered-id` to the tail and permanently skip already-queued jobs. Starting at `"0"` delivers all existing unconsumed messages, creates an empty stream if absent (`MKSTREAM`), and ignores `BUSYGROUP` (`strings.Contains(err.Error(), "BUSYGROUP")`) on subsequent startups/replicas.
  2. `Read(ctx context.Context, count int64) ([]EvalJob, error)`:
     - Calls `XReadGroup` with `Group: c.group`, `Consumer: c.consumerName`, `Streams: []string{c.stream, ">"}`, `Count: count`, `Block: c.blockTimeout`.
     - If `errors.Is(err, redis.Nil)` -> returns `(nil, nil)` (normal block timeout with no new jobs).
     - Decodes each `redis.XMessage` via `decodeEvalJob(msg)` (never fails the entire batch on one corrupt message; see below).
  3. `Reclaim(ctx context.Context, start string, count int64) ([]EvalJob, string, error)`:
     - Defaults `start` to `"0-0"` if empty.
     - Calls `XAutoClaim` with `Stream`, `Group`, `Consumer`, `MinIdle: c.reclaimMinIdle`, `Start: start`, `Count: count`.
     - Returns `(decodedJobs, nextStart, nil)`.
     - **Redis 7 `XAUTOCLAIM` nuance**: Redis scans at most `COUNT * 10` PEL entries per invocation, so it may return `len(jobs) == 0` with `nextStart != "0-0"` if scanned entries aren't idle >= `MinIdle` yet. Callers should track `nextStart` and cap empty consecutive scans per tick (e.g., max 5) so `XREADGROUP` is never starved.
  4. `Ack(ctx context.Context, messageIDs ...string) error`:
     - No-op if `len(messageIDs) == 0`; otherwise calls `c.client.XAck(ctx, c.stream, c.group, messageIDs...).Err()`.
  5. `IsNoGroupError(err error) bool`:
     - Checks `strings.Contains(err.Error(), "NOGROUP")` so the worker read loop can self-heal by re-calling `EnsureGroup` if Redis was flushed during local dev.
- **Poison / Malformed Message Handling**:
  - `EvalJob` decoder extracts string `run_id` and `run_result_id` from `msg.Values`. If `msg.Values == nil` or either field is missing/non-string/empty, `EvalJob` still carries `MessageID` (with empty `RunID`/`RunResultID`), and the worker's validation immediately detects invalid UUIDs/empty fields, logs `slog.Error("malformed_eval_job", ...)`, and calls `Ack(ctx, job.MessageID)` so a corrupt entry can never loop forever in the PEL.

---

### 2.2 `POST /v1/runs` Enqueue Integration (`internal/api/server.go`, `cmd/api/main.go`)

- **Interface & Backwards-Compatible Injection**:
  - Define in `internal/api/server.go`:
    ```go
    type JobEnqueuer interface {
        EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error
    }
    type ServerOption func(*Server)
    func WithEnqueuer(e JobEnqueuer) ServerOption
    ```
  - Update `NewServer(store *db.Store, redisClient *redis.Client, logger *slog.Logger, opts ...ServerOption) *Server`:
    - Default `enqueuer` to `queue.NewProducer(redisClient)` when `redisClient != nil` (preserving 100% signature compatibility with `cmd/api/main.go:86` and `internal/api/api_test.go:80`!).
    - Apply any `opts` so tests can inject a mock `JobEnqueuer` or stream-isolated `queue.NewProducerWithStream(redisClient, testStream)`.
- **Exact Enqueue Timing & Idempotency Guarantee** (`internal/api/server.go:315-339`):
  - Per Observation 1.2, `s.store.CreateOrGetRun` calls `tx.Commit(ctx)` at `queries.go:345` *before* returning `(run, true, nil)` at `queries.go:348`.
  - Inside `if created { ... }`:
    1. Extract `resultIDs := make([]string, len(run.RunResults))` for `i, rr := range run.RunResults`.
    2. Derive a detached bounded context:
       `enqCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)`
       `defer cancel()`
       *Rationale*: Go 1.26 supports `context.WithoutCancel`. If the HTTP client disconnects milliseconds after `tx.Commit()`, canceling `r.Context()` must NOT abort Redis enqueueing and leave a committed run stranded in `'queued'`.
    3. Call `s.enqueuer.EnqueueEvalJobs(enqCtx, run.ID, resultIDs)` (only when `s.enqueuer != nil && len(resultIDs) > 0`).
    4. When `created == false` (HTTP 200 idempotent replay — sequential OR losing goroutines in the 10-way concurrent race), `EnqueueEvalJobs` is **NEVER called**.
- **Error Handling Strategy if Enqueue Fails After `tx.Commit()`**:
  - Log structured JSON error: `s.logger.Error("enqueue_eval_jobs_failed", "project_id", project.ID, "run_id", run.ID, "job_count", len(resultIDs), "error", err)`.
  - Return HTTP `503 Service Unavailable` (`errorResponse{Error: "run created but failed to enqueue evaluation jobs"}`) rather than silently returning `202 Accepted`!
  - *Rationale*: Milestone 2 has no Postgres-to-Redis outbox sweeper. Returning `202` when Redis rejected the pipeline would falsely assure the client that work is queued. Returning `503` matches `GET /health` (`server.go:99`) for Redis degradation and makes the failure observable to callers/CI. (See Caveats §3 for the known dual-write trade-off and M3+ outbox path.)
- **API Test Strategy**:
  - Update `internal/api/api_test.go`: verify via `XRange` on the Redis stream that `idem-seq-001` enqueues exactly 3 messages with matching `run_id` and `run_result_id`s on `202`, adds **0** messages on `200` replay, and `idem-race-001` (10 concurrent POSTs) enqueues **exactly 3 messages** (1×202 winner only). Clean up test stream entries in `t.Cleanup` (`XDel` or isolated stream + one default-stream assertion) so local Redis stays spotless.
  - Add unit test in `internal/api/` injecting a fake/failing `JobEnqueuer` via `WithEnqueuer` to verify `503` status and error logging when enqueue fails, and verify `EnqueueEvalJobs` is called with exact IDs only on `created == true`.

---

### 2.3 `internal/db` Worker Queries & Concurrency-Safe Completion (`internal/db/worker_queries.go`)

Add a dedicated file `internal/db/worker_queries.go` in `package db` (keeping `queries.go` focused on Milestone 1 control-plane queries). Zero schema migrations needed!

#### 1. `GetEvalJobContext(ctx context.Context, runResultID string) (EvalJobContext, error)`
- Single indexed JOIN (1 round-trip instead of 3):
  ```sql
  SELECT
      rr.id, rr.run_id, rr.test_case_id, rr.raw_output, rr.latency_ms, rr.ttft_ms,
      rr.prompt_tokens, rr.completion_tokens, rr.cost_usd::float8,
      rr.deterministic_pass, rr.judge_score, rr.judge_reasoning,
      rr.status, rr.attempt_count, rr.created_at,
      r.id, r.project_id, r.dataset_id, r.idempotency_key, r.prompt_template,
      r.model_config_json, r.status, r.summary_json, r.git_sha, r.pr_number,
      r.created_at, r.completed_at,
      tc.id, tc.dataset_id, tc.input_json, tc.reference_context, tc.assertions_json, tc.created_at
  FROM run_results rr
  JOIN runs r ON r.id = rr.run_id
  JOIN test_cases tc ON tc.id = rr.test_case_id
  WHERE rr.id = $1
  ```
- Returns `ErrNotFound` on `pgx.ErrNoRows`.

#### 2. `MarkRunRunning(ctx context.Context, runID string) error`
- Atomic, race-safe conditional update:
  ```sql
  UPDATE runs
  SET status = 'running'
  WHERE id = $1 AND status = 'queued'
  ```
- Multiple concurrent workers picking up items from the same run serialize cleanly on the `runs` PK row lock; exactly one transitions `queued -> running`, the rest affect 0 rows with `err == nil`. It can never regress a `completed` or `failed` run back to `running`.

#### 3. `MarkRunResultRunning(ctx context.Context, runResultID string) error` (or `IncrementRunResultAttempt`)
- When beginning an attempt:
  ```sql
  UPDATE run_results
  SET status = 'running',
      attempt_count = attempt_count + 1
  WHERE id = $1
    AND status NOT IN ('completed', 'failed')
  RETURNING attempt_count
  ```
- Benefits:
  - `GET /v1/runs/{id}` reflects live `status = 'running'` and live `attempt_count` during retries.
  - Survives mid-retry worker crashes accurately (DB already records attempts spent before crash).
  - Never regresses an already-terminal (`completed`/`failed`) row; if `pgx.ErrNoRows`, another worker already completed it concurrently -> abort and `XACK`!

#### 4. `CompleteRunResult(ctx context.Context, params CompleteRunResultParams) (RunCompletionResult, error)`
**Race-Condition Analysis for Concurrent Last-Item Completion:**
- Under PostgreSQL's default `READ COMMITTED`, if Worker 1 and Worker 2 finish the last 2 items (`rr1`, `rr2`) of run `R` in separate concurrent transactions *without locking `runs`*, Tx1's `COUNT(*)` sees `rr2` still `'running'` and Tx2's `COUNT(*)` sees `rr1` still `'running'`. Both skip updating `runs`, leaving `runs.status` permanently stuck at `'running'`!
- **Solution — Single Transaction with Strict Lock Ordering (`runs` -> `run_results`)**:
  1. `tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})` (+ `defer tx.Rollback(ctx)`).
  2. **Lock parent run first**:
     ```sql
     SELECT status FROM runs WHERE id = $1 FOR UPDATE
     ```
     - Strictly serializes finalization of items in the same run *only* during the ~1ms commit phase (never during slow LLM calls).
     - Strict lock order `runs` -> `run_results` matches `CreateOrGetRun` (`queries.go:288,329`) and `MarkRunRunning`, guaranteeing **zero deadlocks**.
     - Once Worker 1 commits `rr1` and releases `runs(R)`'s lock, Worker 2 acquires `FOR UPDATE` and its `READ COMMITTED` snapshot is guaranteed to observe Worker 1's committed `rr1` status.
  3. **Idempotent result write** (guarded against overwriting `completed`):
     ```sql
     UPDATE run_results
     SET raw_output        = $2,
         latency_ms        = $3,
         ttft_ms           = $4,
         prompt_tokens     = $5,
         completion_tokens = $6,
         cost_usd          = $7,
         status            = $8,
         attempt_count     = $9
     WHERE id = $1
       AND status <> 'completed'
     ```
     - Validate `params.CostUSD`: if non-nil and (`math.IsNaN(*v)` || `math.IsInf(*v, 0)`), reject/zero before write.
  4. **Single-pass aggregate check** (uses `idx_run_results_run_id`):
     ```sql
     SELECT
         COUNT(*) FILTER (WHERE status IN ('pending', 'running')) AS remaining_count,
         COUNT(*) FILTER (WHERE status = 'completed')             AS completed_count,
         COUNT(*) FILTER (WHERE status = 'failed')                AS failed_count,
         COUNT(*)                                                 AS total_count
     FROM run_results
     WHERE run_id = $1
     ```
  5. **Conditional run completion**:
     - If `remaining_count == 0` and current `runStatus` is `'queued'` or `'running'`:
       - `finalRunStatus = "completed"`, EXCEPT if `total_count > 0 && failed_count == total_count` (`completed_count == 0 && failed_count > 0`) -> `finalRunStatus = "failed"`.
       - Execute:
         ```sql
         UPDATE runs
         SET status = $2,
             completed_at = COALESCE(completed_at, NOW())
         WHERE id = $1
           AND status IN ('queued', 'running')
         ```
       - Mark `RunFinalized = true`, `FinalRunStatus = finalRunStatus`.
  6. `tx.Commit(ctx)`!
- **Crash-Window Immunity**: Because `UPDATE run_results` and `UPDATE runs` commit in the *same* transaction, a crash between updating the last `run_result` and `XACK` can NEVER leave `runs.status` stuck at `'running'`.
- **Defense-in-Depth Helper**: Also expose `FinalizeRunIfDone(ctx context.Context, runID string) (RunCompletionResult, error)` using the same `SELECT ... FOR UPDATE` + aggregate check, called defensively if a redelivered job is already terminal in `run_results` while `runs.status` is somehow still `queued`/`running`.

---

### 2.4 Concurrent Worker Pool (`cmd/worker/main.go` & `cmd/worker/worker.go`)

#### Package Boundary & Testability Decision
- **Recommended layout**: `cmd/worker/main.go` (thin wiring entrypoint mirroring `cmd/api/main.go`) + `cmd/worker/worker.go` (core `Worker` struct, narrow interfaces `JobConsumer`, `JobStore`, `LLMClient`, coordinator loop, retry/backoff, shutdown) + `cmd/worker/worker_test.go` (fast mocked unit tests + live Postgres/Redis/mock-LLM integration tests).
- *Rationale*:
  1. Matches `SPEC.md:14` and `ORIGINAL_REQUEST.md:24` strictly without introducing an unlisted `internal/worker` package.
  2. `package main` inside `cmd/worker/worker_test.go` can test all internal/unexported worker helpers directly AND import `internal/api`, `internal/db`, `internal/queue`, `internal/llm`, `internal/config` for full end-to-end tests under `go test -v -race ./...`.
  3. *(Alternative)*: If the orchestrator anticipates other packages importing `Worker`, moving `worker.go` to `internal/worker` with a thin `cmd/worker/main.go` is equally clean and mirrors `cmd/api` -> `internal/api`.

#### Concurrency Architecture: Semaphore-Gated Single Coordinator Loop (NOT Buffered Channel Prefetch / NOT N Blocking Readers)
- **Why NOT a buffered channel (`make(chan EvalJob, 2*N)`)**: Messages sitting in Go channel memory are already in Redis's PEL — they age toward the 60s `XAUTOCLAIM` threshold while waiting for a free worker, and on `SIGTERM` they are either stranded unacked or violate "stop pulling new jobs."
- **Why NOT `N` goroutines each calling `XREADGROUP`**: Each blocking `XREADGROUP` parks a dedicated Redis TCP connection; high `WORKER_CONCURRENCY` (e.g., 25+) can exhaust `go-redis`'s default connection pool (`10 * GOMAXPROCS`) and starve `XACK`/`XAUTOCLAIM`.
- **Recommended Pattern — Semaphore-Gated Single Coordinator**:
  1. `sem := make(chan struct{}, concurrency)` (`concurrency = cfg.WorkerConcurrency`, default `5`).
  2. One coordinator loop owns BOTH `XReadGroup` and periodic `XAutoClaim` (`reclaimTicker := time.NewTicker(reclaimInterval)` + initial `reclaimDue = true` on startup for prompt crash recovery).
  3. On each iteration:
     - Block on `select { case sem <- struct{}{}: case <-fetchCtx.Done(): return }`.
     - Greedily try-acquire additional free slots (non-blocking) up to `min(concurrency, 10)` so we hold `slots >= 1` genuinely free worker slots.
     - If `reclaimDue` (or `reclaimTicker.C` fired):
       - Call `consumer.Reclaim(fetchCtx, reclaimCursor, int64(slots))`.
       - Dispatch each reclaimed job to a goroutine (consuming 1 held slot each); update `reclaimCursor = nextStart` (resetting `reclaimDue = false` when `nextStart == "0-0"`).
       - If `len(claimed) > 0`, release `slots - len(claimed)` unused tokens and continue loop.
       - If `len(claimed) == 0`, advance cursor (capping empty scans per tick at 5 so `XREADGROUP` is never starved) and fall through to `XReadGroup` with the still-held `slots`!
     - Call `consumer.Read(fetchCtx, int64(slots))`.
       - If `fetchCtx.Err() != nil`: release all `slots` and exit loop cleanly.
       - If `queue.IsNoGroupError(err)`: log warning, call `EnsureGroup(fetchCtx)`, release `slots`, brief backoff.
       - On other Redis errors: log error, release `slots`, sleep `500ms` (cancelable on `fetchCtx.Done()`) to avoid hot-looping.
       - Dispatch each returned job to a goroutine (`wg.Add(1)` + LIFO `defer wg.Done()`, `defer func() { <-sem }()`, `defer recover()`), and release `slots - len(jobs)` unused tokens immediately.
  4. **Guarantees**:
     - Strictly enforces `<= WORKER_CONCURRENCY` concurrent LLM calls across BOTH fresh and reclaimed jobs.
     - **Zero excess prefetch** (at most `N` unacked jobs in process).
     - Only **1** blocking Redis connection regardless of `WORKER_CONCURRENCY`.
     - Synchronous, immediate stop of both `XREADGROUP` and `XAUTOCLAIM` when `SIGTERM`/`SIGINT` cancels `fetchCtx`.

#### Job Execution Lifecycle (`processJob(inflightCtx, fetchCtx, job)`)
1. **Validate message fields**:
   - Check `job.RunResultID` is a valid UUID (and `job.RunID`, if present, is valid UUID).
   - If malformed -> log `slog.Error("malformed_eval_job", ...)`, `Ack(ackCtx, job.MessageID)`, return.
2. **Load `EvalJobContext`** via `store.GetEvalJobContext(inflightCtx, job.RunResultID)`:
   - If `errors.Is(err, db.ErrNotFound)` -> deleted/orphan record (e.g., project deleted via CASCADE). Log `slog.Warn("eval_job_not_found", ...)`, `Ack(ackCtx, job.MessageID)`, return.
   - If other DB error -> log `slog.Error("eval_job_load_failed", ...)`, do **NOT** `Ack` (leave for `XAUTOCLAIM`), return.
3. **Idempotency skip check**:
   - If `execCtx.RunResult.Status == "completed"` or `execCtx.RunResult.Status == "failed"` (terminal state after a prior post-commit pre-XACK crash):
     - If `execCtx.Run.Status == "queued" || execCtx.Run.Status == "running"`, defensively call `store.FinalizeRunIfDone(inflightCtx, execCtx.Run.ID)`.
     - Log `slog.Info("eval_job_skipped_terminal", "status", execCtx.RunResult.Status, ...)`, `Ack(ackCtx, job.MessageID)`, return.
4. **Mark run & result started**:
   - Call `store.MarkRunRunning(inflightCtx, execCtx.Run.ID)`. (On DB error, log & return without `Ack`.)
5. **Execute LLM call with retry + exponential backoff + jitter**:
   - `maxRetries = 3` -> up to **4 total attempts** (`1 initial + 3 retries`), configurable via `WorkerOptions.MaxRetries` (default `3`).
   - Also guard against crash-loop poison pills: if `execCtx.RunResult.AttemptCount >= w.maxTotalAttempts` (e.g., default `10`), mark `failed` and `Ack`.
   - Loop `for retry := 0; retry <= w.maxRetries; retry++`:
     a. Call `attemptCount, err := store.IncrementRunResultAttempt(inflightCtx, job.RunResultID)`:
        - If `errors.Is(err, db.ErrNotFound)` (concurrently completed by another worker): `Ack` and return.
        - If DB error: log & return without `Ack`.
     b. Derive per-attempt timeout: `attemptCtx, cancel := context.WithTimeout(inflightCtx, w.attemptTimeout)` (default `45s`, keeping single attempts safely under the `60s` `XAUTOCLAIM` idle window).
     c. Call `resp, err := w.llm.Generate(attemptCtx, req)`; `cancel()`.
     d. **Success (`err == nil`)**: break with `succeeded = true`, save metrics & `status = "completed"`.
     e. **Shutdown abort (`inflightCtx.Err() != nil`)**: log `slog.Warn("eval_job_aborted_shutdown", ...)`, do **NOT** mark `failed`, do **NOT** `Ack`, return (so `XAUTOCLAIM` recovers cleanly).
     f. **Error classification (`isRetryableError(err, inflightCtx)`)**:
        - **Retryable**: HTTP `429`, HTTP `408`, HTTP `5xx` (`500..599`), `context.DeadlineExceeded` (when `inflightCtx.Err() == nil`), `net.Error`, `io.EOF` / `io.ErrUnexpectedEOF`, or typed `llm` error exposing `Retryable() bool`.
        - **Non-retryable**: other HTTP `4xx` (`400`, `401`, `403`, `404`, `422`), prompt/config errors -> break immediately (`succeeded = false`), persist `status = "failed"` with current `attemptCount` (e.g., `1`) and `Ack`.
     g. **Retry exhaustion check**: if `retry == w.maxRetries` -> break (`succeeded = false`), persist `status = "failed"` with `attemptCount` (e.g., `4` for fresh job) and `Ack`.
     h. **Shutdown check before sleeping**: if `fetchCtx.Err() != nil` (graceful shutdown already in progress and current attempt just failed transiently) -> log `slog.Info("eval_job_skipping_retry_on_shutdown", ...)`, return WITHOUT marking failed and WITHOUT `Ack` (fast clean drain, safe reclaim on restart!).
     i. **Backoff sleep (equal jitter, `math/rand/v2`)**:
        - `capDelay = min(maxBackoff, baseBackoff << retry)` (defaults: `baseBackoff = 500ms`, `maxBackoff = 8s`, giving `[250ms..500ms]`, `[500ms..1s]`, `[1s..2s]` — fast enough to fit within both 15s shutdown and 60s reclaim windows while spreading 429 bursts!).
        - `delay = capDelay/2 + time.Duration(rand.Int64N(int64(capDelay/2)+1))` (if `llm` error exposes `RetryAfter > 0`, respect `min(retryAfter, maxBackoff)`).
        - Sleep with `time.NewTimer(delay)` selecting on `inflightCtx.Done()` AND `fetchCtx.Done()`! If canceled during sleep, return without marking failed and without `Ack`.
6. **Persist final result & check run completion atomically**:
   - On `succeeded`: `CompleteRunResultParams{RunResultID, RunID, RawOutput: &resp.Output, LatencyMs: &resp.LatencyMs, TTFTMs: &resp.TTFTMs, PromptTokens: &resp.PromptTokens, CompletionTokens: &resp.CompletionTokens, CostUSD: &resp.CostUSD, Status: "completed", AttemptCount: attemptCount}`.
   - On terminal failure: `CompleteRunResultParams{RunResultID, RunID, RawOutput: nil, LatencyMs: &lastAttemptMs, Status: "failed", AttemptCount: attemptCount}` (keep `raw_output`, `ttft_ms`, tokens, `cost_usd` NULL so Milestone 3 graders never mistake error text for model output).
   - Call `completion, err := store.CompleteRunResult(inflightCtx, params)`:
     - If DB error -> log `slog.Error("eval_job_save_failed", ...)`, do **NOT** `Ack`, return.
     - If `completion.RunFinalized` -> log `slog.Info("eval_run_finalized", "run_id", execCtx.Run.ID, "status", completion.FinalRunStatus)`.
7. **Acknowledge message**:
   - Use `ackCtx, cancel := context.WithTimeout(context.WithoutCancel(inflightCtx), 3*time.Second)` so a DB commit finishing at t = 14.99s still completes its 1ms `XACK` cleanly.
   - Call `consumer.Ack(ackCtx, job.MessageID)`. If `Ack` fails, log `slog.Error("eval_job_ack_failed", ...)` — safe because Postgres already holds the terminal status, so future `XAUTOCLAIM` will simply skip and `Ack`.

#### Graceful `SIGTERM`/`SIGINT` Shutdown (Two-Context Architecture)
- `fetchCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)`
- `inflightCtx, cancelInflight := context.WithCancel(context.Background())`
- Coordinator loop exits immediately when `fetchCtx` cancels (stops calling `XReadGroup` and `XAutoClaim` — no new jobs pulled).
- Wait for `wg.Wait()` up to `shutdownTimeout = 15 * time.Second` while `inflightCtx` remains **LIVE** so in-flight LLM calls, DB commits, and `XACK`s succeed!
- If `done` closes before 15s -> call `cancelInflight()`, log `worker_stopped`, return `nil` -> `main()` runs `defer redisClient.Close()` and `defer pool.Close()` cleanly.
- If 15s timer expires -> log `worker_shutdown_timeout`, call `cancelInflight()`, wait briefly (e.g., up to 2s) for canceled goroutines to unwind before returning -> `defer` closes pools safely.

---

### 2.5 Configuration, `.env.example`, and `Makefile`

- **`internal/config/config.go`**:
  - Add fields to `Config` (lines 16-31):
    - `LLMMode string` (`LLM_MODE`, default `"mock"`, lowercased & validated to `"mock"` or `"live"`)
    - `LLMBaseURL string` (`LLM_BASE_URL`, default `"http://localhost:11434/v1"`)
    - `LLMAPIKey string` (`LLM_API_KEY`, default `""`)
    - `WorkerConcurrency int` (`WORKER_CONCURRENCY`, default `5`, parsed via `strconv.Atoi` and validated `>= 1`, mirroring `REDIS_DB` validation at lines 41-51)
  - Because all new vars have defaults when unset/empty, existing `.env` files (and `cmd/api`) remain 100% backwards-compatible.
- **`.env.example`**:
  - Update lines 21-23 to include `LLM_MODE=mock`, `LLM_BASE_URL=http://localhost:11434/v1`, `LLM_API_KEY=`, and add `# Eval Worker` section with `WORKER_CONCURRENCY=5`.
- **`Makefile`**:
  - Update `.PHONY` (line 2) to include `run-worker`.
  - Add `run-worker:` target running `go run ./cmd/worker`.
- **`pgxpool` sizing note in `cmd/worker/main.go`**:
  - Default `pgxpool` `MaxConns` is `max(4, runtime.NumCPU())`; optionally configure `MaxConns` or note that since DB locks are held < 1ms outside LLM streaming, default pool handles `WORKER_CONCURRENCY=5` comfortably, and bumping `MaxConns` when `cfg.WorkerConcurrency > 4` avoids queueing at high concurrency.

---

### 2.6 Feature Inventory & File/Line Implementation Plan

| Area | Feature / Requirement | Target File(s) | Key Edge Cases & Constraints | Dependencies |
|---|---|---|---|---|
| **Config** | Parse & validate `LLM_MODE` (`mock`\|`live`), `LLM_BASE_URL`, `LLM_API_KEY`, `WORKER_CONCURRENCY` (default `5`, `>= 1`) | `internal/config/config.go:16-63` | Must preserve `.env` fallback & process env precedence; defaults must not break existing M1 `.env` | stdlib |
| **DevEx** | Add `run-worker` target & Milestone 2 env defaults | `Makefile:1-22`, `.env.example:21-24` | `.PHONY` updated; `LLM_MODE=mock`, `WORKER_CONCURRENCY=5` | — |
| **Queue Producer** | `EnqueueEvalJobs` pushing `run_id`, `run_result_id` per `run_result_id` onto `tracebench:eval_jobs` via Redis pipeline | `internal/queue/stream.go`, `internal/queue/producer.go` | No-op on empty slice; validate non-empty IDs; chunk pipelines at 1,000; configurable stream for isolated tests | `go-redis/v9` |
| **Queue Consumer** | `EnsureGroup` (`XGROUP CREATE ... 0 MKSTREAM`, ignore `BUSYGROUP`), `Read` (`XREADGROUP`), `Ack` (`XACK`), `Reclaim` (`XAUTOCLAIM` idle > 60s) | `internal/queue/consumer.go` | Start ID `"0"` (not `"$"`); `Block > 0` (2s, not 0); handle `redis.Nil` as empty batch; handle `NOGROUP` self-heal; handle Redis 7 empty-batch non-`"0-0"` cursor; handle malformed/nil `Values` | `go-redis/v9` |
| **API Enqueue** | `POST /v1/runs` enqueues ONLY on brand-new 202 run, strictly after `tx.Commit()`, NEVER on 200 replay | `internal/api/server.go:29-45,315-339`, `cmd/api/main.go:85-86` | Detached 5s ctx (`context.WithoutCancel`); `JobEnqueuer` interface + `WithEnqueuer` option keeps `NewServer` backwards-compatible; return `503` + `slog.Error` on Redis enqueue failure | `internal/queue`, `internal/db` |
| **DB Worker Queries** | `GetEvalJobContext` (3-table JOIN), `MarkRunRunning` (conditional), `IncrementRunResultAttempt`, `CompleteRunResult` (atomic `FOR UPDATE` tx), `FinalizeRunIfDone` | `internal/db/worker_queries.go` | Zero new migrations; lock order strictly `runs` -> `run_results`; `WHERE status <> 'completed'` prevents regression; `COUNT(*) FILTER` distinguishes all-failed (`failed`) vs partial/full success (`completed`); guard NaN/Inf on `cost_usd` | `pgx/v5` |
| **Worker Pool** | Bounded semaphore-gated coordinator (`WORKER_CONCURRENCY`, default 5), JSON `slog`, periodic `XAUTOCLAIM` (idle > 60s), panic recovery | `cmd/worker/main.go`, `cmd/worker/worker.go` | Zero over-prefetch; single blocking Redis conn; respects concurrency across both `XREADGROUP` and `XAUTOCLAIM`; skips + `XACK`s already-terminal (`completed`/`failed`), `ErrNotFound`, and malformed UUID messages | `internal/config`, `internal/db`, `internal/queue`, `internal/llm` |
| **Retries & Errors** | Retry transient errors (429, 408, 5xx, network/timeout) up to 3 times (4 total attempts) with exponential backoff + equal jitter; fail fast on non-retryable 4xx | `cmd/worker/worker.go` | Per-attempt timeout (`45s`) vs shutdown abort (`inflightCtx.Err() != nil`); never mark `failed` or `XACK` on shutdown abort; `math/rand/v2` race-free jitter; cancelable timer; poison-pill total attempt cap | `internal/llm` |
| **Graceful Shutdown** | `SIGTERM`/`SIGINT` stops pulling new jobs immediately, drains in-flight goroutines + DB saves + `XACK` for up to 15s, then exits cleanly | `cmd/worker/main.go`, `cmd/worker/worker.go` | Separate `fetchCtx` (signal-canceled) vs `inflightCtx` (live during 15s grace); detached 3s `ackCtx` post-commit; close DB/Redis pools only after `wg.Wait()` completes | stdlib |
| **Test Suite** | Unit tests (mocked interfaces) + Live integration tests (Postgres 16 + Redis 7 + mock LLM) | `internal/config/config_test.go`, `internal/queue/queue_test.go`, `internal/api/api_test.go`, `cmd/worker/worker_test.go` | Short test timeouts (`ReclaimMinIdle=50ms`, `BaseBackoff=1ms`); cleanup Redis streams in `t.Cleanup`; `-race` clean | `testing`, `httptest` |

---

## 3. Caveats

1. **Cross-Boundary Interface with `internal/llm` (Owned by Survey 1)**:
   - Exact `internal/llm` package types (`Client`, `Request`, `Response`, `APIError` / `IsRetryable`) were outside this survey's scope and must be reconciled with Survey 1's output during planning. Our worker `LLMClient` interface and `isRetryableError` helper are deliberately thin so they adapt trivially to Survey 1's concrete types.
2. **Placeholder Syntax Discrepancy in Milestone 1 Test**:
   - `internal/api/api_test.go:314` and `:392` use Go-template-style `{{.question}}` while `ORIGINAL_REQUEST.md:20` specifies `{{key}}`. This is an `internal/llm` prompt-rendering detail (not queue/worker), flagged here so Milestone 2 implementation/tests remain consistent across `api_test.go` and `internal/llm`.
3. **Post-Commit Dual-Write Gap on Redis Outage**:
   - Because PostgreSQL commits in `CreateOrGetRun` before Redis `EnqueueEvalJobs` executes, a Redis failure at that exact instant leaves a `runs` row (`status = 'queued'`) in Postgres with no queued jobs, and a client retrying with the same `Idempotency-Key` receives `200 OK` without re-enqueueing. Returning `503 Service Unavailable` + `slog.Error` prevents silent failure in Milestone 2; full automatic recovery requires a transactional outbox or queued-run sweeper in a later milestone.
4. **Empty Dataset (0 Test Cases) Edge Case**:
   - `POST /v1/datasets` permits 0 test cases (`server.go:206`), producing a `runs` row with `status = 'queued'` and 0 `run_results`. `EnqueueEvalJobs` cleanly returns `nil` (no jobs enqueued), meaning such a run remains `'queued'` (preserving Milestone 1's `POST /v1/runs` response contract).
5. **Slow LLM Calls Exceeding 60s `XAUTOCLAIM` Idle Window**:
   - Under live providers, if 4 total attempts each took 30s (120s total), a live job could exceed the 60s `XAUTOCLAIM` idle threshold and be reclaimed concurrently. Mitigation: default per-attempt timeout `45s` (most calls complete well under 60s), idempotent `WHERE status <> 'completed'` updates prevent data corruption, and if a reclaimed job arrives after completion it is skipped & `XACK`ed.
6. **Out of Scope**:
   - `internal/grader` (Tier-1/Tier-2), Redis Pub/Sub SSE streaming, and `/web` frontend were intentionally excluded per boundaries.

---

## 4. Conclusion

The Milestone 2 Queue and Worker Pool architecture fits cleanly onto Milestone 1 with **zero schema changes** and **zero breaking API changes**:
1. Implement `internal/config` additions + `.env.example` + `Makefile` (`run-worker`).
2. Implement `internal/queue` (`Producer.EnqueueEvalJobs` via batched Redis pipelines; `Consumer` with `XGroupCreateMkStream(..., "0")`, finite-`Block` `XReadGroup`, `XAck`, `XAutoClaim` with `MinIdle=60s`).
3. Wire `JobEnqueuer` into `internal/api/server.go` (`handleCreateRun`, strictly inside `if created` after `CreateOrGetRun` commits, with `context.WithoutCancel` + 5s timeout and `503` on error).
4. Add `internal/db/worker_queries.go` (`GetEvalJobContext`, `MarkRunRunning`, `IncrementRunResultAttempt`, `CompleteRunResult` with `SELECT ... FROM runs WHERE id = $1 FOR UPDATE` + `COUNT(*) FILTER`, and `FinalizeRunIfDone`).
5. Implement `cmd/worker/{main.go,worker.go}` using a semaphore-gated single coordinator loop, typed retry/backoff (3 retries / 4 attempts with equal jitter), and two-context 15s graceful shutdown.
6. Cover every component and concurrency invariant with fast mocked unit tests plus live Postgres/Redis integration tests under `go test -v -race ./...`.

---

## 5. Verification Method

Once implemented, independently verify Milestone 2 Queue & Worker Pool via:

1. **Static & Build Verification**:
   ```bash
   go vet ./...
   go build ./cmd/api ./cmd/worker
   ```
2. **Full Automated Test Suite with Race Detector** (requires `make up`):
   ```bash
   make up
   make migrate
   go test -v -race ./...
   ```
   Key test cases to inspect & verify pass:
   - `internal/queue/queue_test.go`:
     - `EnqueueEvalJobs` pipelines exact `run_id`/`run_result_id` pairs onto stream; empty slice is a no-op.
     - `EnsureGroup` creates stream + group at `"0"` (delivers pre-existing messages!) and ignores `BUSYGROUP` on second call.
     - `Read` returns `(nil, nil)` on `redis.Nil` block timeout, delivers messages, and `Ack` clears PEL (`XPENDING` count = 0).
     - `Reclaim` (`MinIdle = 50ms` in test) reclaims unacked message from Consumer A to Consumer B via `XAUTOCLAIM` and clears PEL on `Ack`.
   - `internal/api/api_test.go` (and unit tests):
     - `POST /v1/runs` (`202`) enqueues exact `len(run_results)` jobs; `200` sequential replay enqueues 0; 10-way concurrent race enqueues exact `len(run_results)` jobs (1×202 winner only).
     - Mock failing `JobEnqueuer` causes `503 Service Unavailable` and does not panic.
   - `cmd/worker/worker_test.go`:
     - Bounded concurrency test: verify max simultaneous in-flight LLM calls never exceeds `WORKER_CONCURRENCY`.
     - Idempotency skip test: pre-completed (and pre-failed) `run_result` is skipped (0 LLM calls) and `XACK`ed; missing `run_result` (`ErrNotFound`) and malformed UUID message are logged and `XACK`ed.
     - Retry test: transient errors (429, 500, 503, network/timeout) retry up to 3 times (4 attempts total), verifying `attempt_count` increments and succeeds on retry 3 or marks `failed` after retry 3; non-retryable 400/401 fails immediately with `attempt_count = 1` and `XACK`s.
     - Concurrent run completion test: run with 10+ test cases processed concurrently by 5 workers transitions `runs.status`: `queued -> running -> completed` (with `completed_at != nil`) with zero stuck runs; partial failures still mark run `completed`; all-failed items mark run `failed` (with `completed_at != nil`).
     - Graceful shutdown test: trigger context cancel while jobs are in flight; verify no new jobs are pulled after cancel, in-flight jobs finish DB save + `XACK` within grace window, and jobs exceeding grace window abort without marking `failed` and without `XACK`ing.
     - End-to-end Milestone 2 test (`api` -> Redis Stream -> `worker` -> `LLM_MODE=mock` -> Postgres -> `GET /v1/runs/{id}`): verifies populated `raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd`, `attempt_count = 1`, `status = "completed"`, and `runs.completed_at != nil`.
3. **Live Smoke Check**:
   - Run `make up && make migrate`, start `make run-api` and `make run-worker` (with `LLM_MODE=mock`), create project/dataset/run via `curl`, verify `GET /v1/runs/{id}` reaches `status: "completed"`, then send `SIGTERM` to worker and confirm clean JSON shutdown log with exit code 0.
4. **Invalidation Conditions**:
   - Any test failing under `-race`, any message remaining in `XPENDING tracebench:eval_jobs eval-workers` after run completion, any run remaining stuck in `running` after all `run_results` reach terminal status, or duplicate stream entries produced on `200` idempotent replay invalidates the implementation.
