# Project: TraceBench — Milestone 2 (Redis Streams Queue, Worker Pool & OpenAI-Compatible LLM Client)

## Architecture
Milestone 2 adds asynchronous evaluation execution on top of the implemented Milestone 1 control plane (`cmd/api`, `internal/config`, `internal/db`, `internal/api`, PostgreSQL 16, Redis 7) with **zero new SQL migrations** and **no Milestone 3 (grading/SSE) or Milestone 4 (frontend) features**:

```text
POST /v1/runs (HTTP 202 brand-new run ONLY, strictly after tx.Commit())
        │
        ▼ (Redis Pipeline: XADD * run_id ... run_result_id ...)
Redis Stream: tracebench:eval_jobs
        │
        ├── XREADGROUP (group: eval-workers, start: "0" MKSTREAM)
        └── XAUTOCLAIM (periodic reclaim, idle > 60s)
        │
        ▼
cmd/worker (bounded semaphore pool, WORKER_CONCURRENCY default 5, JSON slog)
        │
        ├── Load EvalJobContext (run_results ⋈ runs ⋈ test_cases); skip+XACK if terminal/missing
        ├── MarkRunRunning (queued -> running)
        ├── internal/llm (OpenAI-compatible SSE client | deterministic offline mock)
        │     • Render {{key}} (+ {{ key }} / {{.key}}) from input_json + optional system reference_context
        │     • Measure exact ttft_ms & latency_ms, parse usage (or ~4 chars/token fallback), compute cost_usd
        │     • Retry transient errors (429/408/5xx/network/timeout) up to 3 times w/ exp backoff + jitter
        ├── CompleteRunResult (single tx: SELECT runs FOR UPDATE -> update run_result -> finalize runs if 0 pending/running)
        └── XACK (using detached ackCtx; 15s graceful drain on SIGTERM/SIGINT)
```

**Execution Strategy (Project Pattern Step 1 → 2B):**
All Milestone 2 components form one cohesive, tightly-coupled execution pipeline (~14–16 files, ~2,200–2,700 LOC total, zero new migrations, zero new external Go dependencies) grounded by 3 complete Step 0 Survey reports (2 Explorers + 1 Spec Miner). We execute via Step 2B (Iteration Loop: Survey findings → Worker implementation + unit/integration/E2E tests → Parallel 5-agent Verification Wave: 2 Reviewers + 2 Challengers + 1 Forensic Auditor → Strict AND Gate).

## Code Layout
Conforming strictly to `SPEC.md`:
- `internal/config/config.go` *(modify)* — Add `LLMMode`, `LLMBaseURL`, `LLMAPIKey`, `WorkerConcurrency` parsing & validation (preserving `.env` fallback & process-env precedence).
- `internal/config/config_test.go` *(new)* — Unit tests for M2 config defaults and validation.
- `internal/queue/stream.go`, `producer.go`, `consumer.go` *(new; or combined cleanly in `internal/queue/`)* — Redis Streams producer (`EnqueueEvalJobs` via pipeline) and consumer (`EnsureGroup`, `Read`, `Ack`, `Reclaim`, `IsNoGroupError`).
- `internal/queue/queue_test.go` *(new)* — Integration tests against live Redis 7 (pipeline enqueue, empty no-op, `BUSYGROUP` idempotency, `"0"` start delivery, `XREADGROUP`/`redis.Nil`, `XACK`, `XAUTOCLAIM` reclaim).
- `internal/llm/client.go`, `template.go`, `sse.go`, `pricing.go`, `errors.go`, `mock.go` *(new)* — OpenAI-compatible streaming SSE client, single-pass template renderer, system context builder, pricing map & token estimator, typed error classification + `Retry-After`, deterministic offline mock mode.
- `internal/llm/llm_test.go` *(new)* — Offline unit, boundary, and `httptest.NewServer` live-SSE & fault-injection tests.
- `internal/db/worker_queries.go` *(new)* — Worker persistence queries (`GetEvalJobContext`, `MarkRunRunning`, `IncrementRunResultAttempt`, `CompleteRunResult` with `SELECT ... FOR UPDATE`, `FinalizeRunIfDone`).
- `internal/api/server.go` *(modify)* — Add `JobEnqueuer` interface, `WithEnqueuer` option (defaulting to `queue.NewProducer(redisClient)`), and post-commit enqueue strictly inside `if created` (HTTP 202 only; never on 200 replays).
- `internal/api/api_test.go` *(modify)* — Assert `tracebench:eval_jobs` enqueuing on 202 only (not 200 sequential/concurrent replays), add 503 enqueue-failure unit test, and clean up test Redis stream entries in `t.Cleanup`.
- `cmd/worker/main.go`, `cmd/worker/worker.go` *(new)* — Bounded semaphore-gated coordinator worker pool, structured JSON `slog`, retry/backoff+jitter, periodic `XAUTOCLAIM`, 15s two-context graceful `SIGTERM`/`SIGINT` shutdown.
- `cmd/worker/worker_test.go` *(new)* — Mocked unit tests (concurrency cap, idempotency skips, poison-pill ack, retries/backoff, permanent errors, partial/all-failed finalization, graceful shutdown drain) + full live E2E test (`POST /v1/runs` -> Redis Stream -> Worker -> `LLM_MODE=mock` -> Postgres -> `GET /v1/runs/{id}`).
- `Makefile` *(modify)* — Add `run-worker` to `.PHONY` and target `go run ./cmd/worker`.
- `.env.example` *(modify)* — Add `LLM_MODE=mock`, `LLM_BASE_URL=http://localhost:11434/v1`, `LLM_API_KEY=`, `WORKER_CONCURRENCY=5`.

**Explicitly Out of Scope (MUST NOT touch or create):**
- `internal/grader/` (Milestone 3)
- Redis Pub/Sub SSE live updates (Milestone 3)
- `/web/` frontend (Milestone 4)
- New SQL migrations in `migrations/` (not needed; `001_init.sql` already has all M2 columns and indexes)

## Feature Inventory
Every Survey feature from `explorer_survey_1`, `explorer_survey_2`, and `spec_miner_survey_3` is assigned to Milestone `M2`:

| # | Feature | Description | Milestone | Source |
|---|---------|-------------|-----------|--------|
| 1 | Queue Constants & Types | Export `EvalJobsStream = "tracebench:eval_jobs"`, `EvalWorkersGroup = "eval-workers"`, `DefaultReclaimMinIdle = 60s`, `EvalJob{MessageID, RunID, RunResultID}` | M2 | survey_1, survey_2, survey_3 |
| 2 | Pipelined Producer (`EnqueueEvalJobs`) | Push 1 entry per `run_result_id` (`run_id`, `run_result_id`) onto `tracebench:eval_jobs` via Redis pipeline (chunked at 1,000; empty slice no-op; validate non-empty IDs; configurable stream for isolated tests) | M2 | survey_1, survey_2, survey_3 |
| 3 | Consumer Group Bootstrap (`EnsureGroup`) | `XGROUP CREATE <stream> eval-workers 0 MKSTREAM` (start `"0"`, NOT `"$"`, ignoring `BUSYGROUP`) | M2 | survey_1, survey_2, survey_3 |
| 4 | Group Consumer Read (`Read`) | `XREADGROUP GROUP eval-workers <consumer> COUNT <n> BLOCK <d>` with finite `Block > 0` (2s), `redis.Nil` -> empty slice, `IsNoGroupError` self-heal helper, safe malformed-message decoding | M2 | survey_1, survey_2, survey_3 |
| 5 | Job Acknowledgement (`Ack`) | `XACK <stream> eval-workers <ids...>` (no-op on empty slice) | M2 | survey_1, survey_2, survey_3 |
| 6 | Stuck Job Reclamation (`Reclaim`) | `XAUTOCLAIM` with `MinIdle = 60s`, returning `([]EvalJob, nextStart, error)` and handling Redis 7 empty-batch non-`"0-0"` cursor | M2 | survey_1, survey_2, survey_3 |
| 7 | `POST /v1/runs` Post-Commit Enqueue | Enqueue all created `run.RunResults` strictly inside `if created` (HTTP 202) after `CreateOrGetRun`'s `tx.Commit()`, NEVER on 200 idempotent replays; detached 5s `context.WithoutCancel`; `JobEnqueuer` + `WithEnqueuer`; log error & return `503` on enqueue failure | M2 | survey_1, survey_2, survey_3 |
| 8 | DB `GetEvalJobContext` | 3-table JOIN (`run_results` + `runs` + `test_cases`) by `run_result_id`; returns `db.ErrNotFound` when absent | M2 | survey_1, survey_2, survey_3 |
| 9 | DB `MarkRunRunning` | Atomic conditional `UPDATE runs SET status = 'running' WHERE id = $1 AND status = 'queued'` | M2 | survey_1, survey_2, survey_3 |
| 10 | DB `IncrementRunResultAttempt` | Atomic `UPDATE run_results SET status = 'running', attempt_count = attempt_count + 1 WHERE id = $1 AND status NOT IN ('completed', 'failed') RETURNING attempt_count` | M2 | survey_1, survey_2 |
| 11 | DB `CompleteRunResult` & `FinalizeRunIfDone` | Single tx locking `SELECT status FROM runs WHERE id = $1 FOR UPDATE` first (strict lock order `runs` -> `run_results`), updating `run_results` (`WHERE status NOT IN ('completed', 'failed')` and `attempt_count = GREATEST(attempt_count, $9)`), checking `COUNT(*) FILTER`, setting `runs.status = 'failed'` iff all items failed else `'completed'` and `completed_at = COALESCE(completed_at, NOW())` when remaining == 0; finite/range check on `cost_usd` (post 8-decimal rounding `< 10000`); never touching M3 grading columns | M2 | survey_1, survey_2, survey_3, iter1_review |
| 12 | LLM Client & Mode Selection | `Completer` interface + `Client` supporting `LLM_MODE=live` and `LLM_MODE=mock`; validate mode and live URL; allow empty `LLM_API_KEY` | M2 | survey_1, survey_3 |
| 13 | Prompt Template & System Context | Single-pass `ReplaceAllStringFunc` replacing `{{key}}` (+ `{{ key }}` and optional leading-dot `{{.key}}` for M1 `api_test.go` compatibility) from `input_json` decoded via `UseNumber()`; prepend `system` message iff `reference_context` is non-nil & non-whitespace | M2 | survey_1, survey_3 |
| 14 | OpenAI-Compatible Live Request | `POST {trimmed(LLM_BASE_URL)}/chat/completions`, optional `Authorization: Bearer` (omitted when key empty for Ollama), merge `model_config_json` preserving explicit `0.0` floats (e.g. `temperature: 0.0`), force `stream: true` & `stream_options: {"include_usage": true}`, streaming-safe `http.Transport` timeouts | M2 | survey_1, survey_3 |
| 15 | SSE Wire Protocol Parser | `bufio.Reader`-based parser (no 64 KiB `Scanner` cap) handling UTF-8 BOM, CRLF/LF/CR, `:` comments, `data:` with/without space, `[DONE]`, role-only chunks, empty `choices: []` usage chunks, mid-stream `{"error":...}`, and non-SSE `application/json` 200 fallback | M2 | survey_1, survey_3 |
| 16 | Exact `ttft_ms`, `latency_ms` & Token Usage + Fallback | Monotonic `ttft_ms` on first non-empty `delta.content` (preserving leading-space tokens; `ttft_ms = latency_ms` on empty completion; `0 <= ttft_ms <= latency_ms`); parse provider `usage` or fall back independently via `(utf8.RuneCountInString+3)/4` (~4 chars/token) | M2 | survey_1, survey_3 |
| 17 | Model Pricing Map & `cost_usd` | Deterministic sorted longest-prefix lookup (`gpt-4o-mini` before `gpt-4o`, optional `provider/` strip, Ollama/unknown = `$0`), rounded to 8 decimal places for `NUMERIC(12, 8)` | M2 | survey_1, survey_3 |
| 18 | Typed Error Classification & `Retry-After` | `*APIError` + `IsRetryable(err)` (transient: 429, 408, 5xx, network/timeout/unexpected EOF, transient mid-stream error; permanent: 400/401/402/403/404/422, validation errors, parent `context.Canceled`); parse `Retry-After` seconds/HTTP-date; bound error body reads (<=16 KiB) | M2 | survey_2, survey_3 |
| 19 | Offline Deterministic Mock Mode | `LLM_MODE=mock`: zero HTTP calls, SHA-256 deterministic response, simulated 100–300ms latency split into TTFT + stream phases respecting `ctx.Done()`, deterministic tokens & `cost_usd`, default model `"mock-model"` when `{}` | M2 | survey_1, survey_3 |
| 20 | Bounded Worker Pool & JSON Logging | `cmd/worker` semaphore-gated single coordinator (`WORKER_CONCURRENCY`, default 5), zero excess prefetch, 1 blocking Redis conn, panic recovery, JSON `slog` | M2 | survey_1, survey_2, survey_3 |
| 21 | Job Lifecycle, Idempotency & Retries | Skip+`XACK` terminal (`completed`/`failed`), `ErrNotFound`, and malformed UUID jobs; retry transient errors up to 3 times (`DefaultMaxRetries = 3` -> 4 max attempts) with exponential backoff + equal jitter (`math/rand/v2`) and capped `Retry-After`; fail fast on permanent errors (`attempt_count = 1`); persist `completed`/`failed` + atomic run finalization + `XACK` | M2 | survey_1, survey_2, survey_3 |
| 22 | Periodic `XAUTOCLAIM` Loop | Periodic reclaim (default interval 15s, `minIdle = 60s`, initial check on startup, capped empty scans per tick) feeding reclaimed jobs through the same concurrency semaphore | M2 | survey_1, survey_2, survey_3 |
| 23 | Graceful `SIGTERM`/`SIGINT` Shutdown (15s) | Two-context shutdown: `fetchCtx` stops `XREADGROUP`/`XAUTOCLAIM` immediately; `inflightCtx` stays live up to 15s for in-flight LLM/DB/`XACK` completion (plus 3s detached `ackCtx` after DB commit); aborting backoff on shutdown exits without marking failed or `XACK`ing | M2 | survey_1, survey_2, survey_3 |
| 24 | Config, `.env.example`, `Makefile` & Full Test Suite | `internal/config` fields & validation (`LLM_MODE`, `LLM_BASE_URL`, `LLM_API_KEY`, `WORKER_CONCURRENCY`), `Makefile` `run-worker`, `.env.example` updates, unit + live Postgres/Redis integration + full M2 E2E tests passing under `go test -v -race ./...` | M2 | survey_1, survey_2, survey_3 |

## Milestones
| # | Name | Scope | Dependencies | Status |
|---|------|-------|--------------|--------|
| M2 | Milestone 2: Queue, LLM Client & Concurrent Worker | All 24 Feature Inventory items (Queue, API enqueue hook, DB worker queries, LLM Client, Concurrent Worker Pool, Config/Makefile/`.env.example`, comprehensive unit/integration/E2E tests) | Milestone 1 (commit `e2acc31`, already implemented) | IN_PROGRESS |

## Interface Contracts

### `internal/config` ↔ `cmd/api`, `cmd/worker`, `internal/llm`
- `Config` additions:
  - `LLMMode string` (`LLM_MODE`, default `"mock"`, lowercased, valid: `"mock"` | `"live"`)
  - `LLMBaseURL string` (`LLM_BASE_URL`, default `"http://localhost:11434/v1"`, validated as `http`/`https` URL with non-empty host when `LLMMode == "live"`)
  - `LLMAPIKey string` (`LLM_API_KEY`, trimmed, default `""`, empty allowed in both modes)
  - `WorkerConcurrency int` (`WORKER_CONCURRENCY`, default `5`, must parse as integer `>= 1`)

### `internal/queue` ↔ `internal/api` & `cmd/worker`
- Constants: `EvalJobsStream = "tracebench:eval_jobs"`, `EvalWorkersGroup = "eval-workers"`, `FieldRunID = "run_id"`, `FieldRunResultID = "run_result_id"`, `DefaultBlockTimeout = 2 * time.Second`, `DefaultReclaimMinIdle = 60 * time.Second`.
- `type EvalJob struct { MessageID, RunID, RunResultID string }`
- `Producer`: `NewProducer(client redis.Cmdable) *Producer`, `NewProducerWithStream(client redis.Cmdable, stream string) *Producer`, `(*Producer).EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error`, plus package helper `EnqueueEvalJobs(ctx context.Context, client redis.Cmdable, runID string, runResultIDs []string) error`.
- `Consumer`: `NewConsumer(client redis.Cmdable, opts ConsumerOptions) *Consumer`, `EnsureGroup(ctx) error`, `Read(ctx, count int64) ([]EvalJob, error)`, `Reclaim(ctx, start string, count int64) ([]EvalJob, string, error)`, `Ack(ctx, messageIDs ...string) error`, `IsNoGroupError(err error) bool`.

### `internal/api` ↔ `internal/queue`
- `type JobEnqueuer interface { EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error }`
- `type ServerOption func(*Server)` + `func WithEnqueuer(e JobEnqueuer) ServerOption`
- `NewServer(store *db.Store, redisClient *redis.Client, logger *slog.Logger, opts ...ServerOption) *Server` (backwards-compatible; defaults `enqueuer` to `queue.NewProducer(redisClient)` when `redisClient != nil`).
- `handleCreateRun`: strictly inside `if created` (post `tx.Commit()`), enqueue `run.RunResults` IDs using `context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)`; on failure log `slog.Error` and return `503 Service Unavailable`. Never enqueue on `200 OK` replay.

### `internal/llm` ↔ `cmd/worker`
- `type Completer interface { Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error) }`
- `type Config struct { Mode, BaseURL, APIKey string; HTTPClient *http.Client }`
- `type CompletionRequest struct { PromptTemplate string; InputJSON json.RawMessage; ReferenceContext *string; ModelConfigJSON json.RawMessage }`
- `type CompletionResponse struct { RawOutput string; LatencyMs int; TTFTMs int; PromptTokens int; CompletionTokens int; CostUSD float64; Model string }`
- `type APIError struct { StatusCode int; Message string; Type string; RetryAfter time.Duration; Retryable bool }`
- `func IsRetryable(err error) bool` (never retries `context.Canceled` or permanent 4xx/validation errors; retries 429, 408, 5xx, network/timeout, `io.ErrUnexpectedEOF`, transient mid-stream errors).
- `func RetryAfter(err error) (time.Duration, bool)` helper for worker backoff.
- `func RenderPrompt(template string, inputJSON json.RawMessage) (string, error)`, `func BuildMessages(renderedPrompt string, referenceContext *string) []Message`, `func EstimateTokens(text string) int`, `func CalculateCostUSD(model string, promptTokens, completionTokens int) float64`.

### `internal/db` ↔ `cmd/worker`
- `type EvalJobContext struct { RunResult RunResult; Run Run; TestCase TestCase }`
- `type CompleteRunResultParams struct { RunResultID, RunID string; RawOutput *string; LatencyMs, TTFTMs, PromptTokens, CompletionTokens *int; CostUSD *float64; Status string; AttemptCount int }`
- `type RunCompletionResult struct { RunFinalized bool; FinalRunStatus string }`
- Methods on `*Store`:
  - `GetEvalJobContext(ctx, runResultID string) (EvalJobContext, error)`
  - `MarkRunRunning(ctx, runID string) error`
  - `IncrementRunResultAttempt(ctx, runResultID string) (int, error)`
  - `CompleteRunResult(ctx, params CompleteRunResultParams) (RunCompletionResult, error)`
  - `FinalizeRunIfDone(ctx, runID string) (RunCompletionResult, error)`

## Verification Criteria
1. `go vet ./...` exits 0.
2. `go build ./cmd/api ./cmd/worker` exits 0.
3. `make test` (`go test -v -race ./...`) passes 100% against live PostgreSQL 16 and Redis 7 (including Milestone 1 tests + all new Milestone 2 unit, integration, concurrency, retry, reclaim, graceful shutdown, and full E2E tests).
4. Zero leftover test data or unacked pending entries in Redis/Postgres after tests complete.
5. Independent verification by 2 Reviewers, 2 Challengers, and 1 Forensic Auditor (`teamwork_preview_auditor`) all return `APPROVE` / `CLEAN`.
