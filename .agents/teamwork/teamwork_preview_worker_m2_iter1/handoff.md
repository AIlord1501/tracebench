# Milestone 2 Implementation Handoff Report (`teamwork_preview_worker_m2_iter1`)

**Handoff Type:** Hard (Task Complete)  
**Timestamp:** 2026-12-27T14:40:40Z  
**Repository:** `/home/antigravity/AIlord1501/tracebench`  
**Scope Delivered:** All 24 Feature Inventory items in `PROJECT.md` for Milestone 2 (Redis Streams Queue, Worker Pool & OpenAI-Compatible LLM Client), zero new SQL migrations, zero new external Go dependencies, and full unit/integration/concurrency/fault-injection/shutdown/E2E test coverage passing under `-race`.

---

## 1. Observation

### 1.1 Files Modified (5 files)
- `internal/config/config.go` (187 lines; `+64 / -10` diff):
  - Added `LLMMode`, `LLMBaseURL`, `LLMAPIKey`, and `WorkerConcurrency` to `Config` (lines 29–39).
  - Implemented defaults & validation in `Load()` (lines 50–86) and `validateHTTPURL` (lines 90–103): `LLM_MODE` defaults to `"mock"`, validated case-insensitively as `"mock"|"live"`; `LLM_BASE_URL` defaults to `"http://localhost:11434/v1"` and requires `http`/`https` with non-empty host in `"live"` mode; `LLM_API_KEY` is trimmed and allows empty string in both modes (local Ollama); `WORKER_CONCURRENCY` defaults to `5` and validates integer `>= 1`. Existing `.env` fallback and process-env precedence are preserved.
- `internal/api/server.go` (478 lines; `+61 / -9` diff):
  - Exported `JobEnqueuer` interface, `ServerOption`, and `WithEnqueuer(e JobEnqueuer)` (lines 27–40).
  - Updated `NewServer(store, redisClient, logger, opts ...ServerOption)` backwards-compatibly, defaulting `enqueuer` to `queue.NewProducer(redisClient)` when `redisClient != nil` (lines 53–72).
  - Updated `handleCreateRun` strictly inside `if created` (post `CreateOrGetRun`'s `tx.Commit()`) to enqueue all created `run.RunResults` IDs using `context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)`, logging `enqueue_eval_jobs_failed` via `slog.Error` and returning HTTP `503 Service Unavailable` on enqueue failure (lines 364–392). Never enqueues on `200 OK` idempotent replays.
- `internal/api/api_test.go` (656 lines; `+157 / -6` diff):
  - Extended `setupTestEnv(t, opts ...api.ServerOption)` with tracked `runID` Redis Stream cleanup in `t.Cleanup` (deleting test stream entries and removing `tracebench:eval_jobs` when empty with 0 groups).
  - Added Redis stream entry assertions in `runs_idempotency_and_precreated_results` (3 entries on `202 Accepted` matching exact `run_result_id`s, 0 new entries on `200 OK` replay) and `runs_concurrent_idempotency_race` (exact 3 entries across 10 concurrent POSTs).
  - Added `TestCreateRunEnqueueFailureReturns503` verifying `503 Service Unavailable` when `JobEnqueuer` fails and `200 OK` without re-enqueueing on replay.
- `Makefile` (26 lines): Added `run-worker` to `.PHONY` and target `run-worker` (`go run ./cmd/worker`).
- `.env.example` (25 lines): Added `LLM_MODE=mock` and `WORKER_CONCURRENCY=5` alongside `LLM_BASE_URL=http://localhost:11434/v1` and `LLM_API_KEY=`.

### 1.2 Files Created (17 files)
- `internal/config/config_test.go` (212 lines): Unit tests for defaults, case-insensitive mode parsing, live URL validation, API key trimming/empty live key, concurrency bounds, and `.env` fallback vs process env precedence.
- `internal/queue/stream.go` (80 lines): Exports `EvalJobsStream = "tracebench:eval_jobs"`, `EvalWorkersGroup = "eval-workers"`, `FieldRunID`, `FieldRunResultID`, `DefaultBlockTimeout = 2s`, `DefaultReclaimMinIdle = 60s`, `DefaultReclaimInterval = 15s`, `EvalJob`, `IsNoGroupError`, and safe `decodeEvalJob`.
- `internal/queue/producer.go` (99 lines): `Producer`, `NewProducer`, `NewProducerWithStream`, `(*Producer).EnqueueEvalJobs` (empty slice no-op, upfront non-empty ID validation, chunked 1,000-item `Pipeline()` + `XAdd`), plus package helper `EnqueueEvalJobs`.
- `internal/queue/consumer.go` (194 lines): `ConsumerOptions`, `Consumer`, `NewConsumer` (enforcing finite `BlockTimeout > 0` and default unique consumer name `worker-<host>-<pid>-<8-hex>`), `EnsureGroup` (`XGroupCreateMkStream(..., "0")` ignoring `BUSYGROUP`), `Read` (`XReadGroup`, `redis.Nil` -> `(nil, nil)`), `Reclaim` (`XAutoClaim` with default `60s` min idle returning `([]EvalJob, nextStart, error)`), and `Ack` (`XAck`, empty no-op).
- `internal/queue/queue_test.go` (305 lines): Unit + live Redis 7 integration tests covering validation, empty no-op, pre-group enqueue + `"0"` start delivery, `BUSYGROUP` idempotency, `redis.Nil` timeout, `XAck`, `XAUTOCLAIM` idle reclamation, >1,000 chunked pipeline batching (`1005` entries), and `NOGROUP` self-heal.
- `internal/db/worker_queries.go` (346 lines): `EvalJobContext`, `CompleteRunResultParams`, `RunCompletionResult`, and `*Store` methods `GetEvalJobContext` (3-table JOIN), `MarkRunRunning`, `IncrementRunResultAttempt`, `CompleteRunResult` (single tx with `SELECT status FROM runs WHERE id = $1 FOR UPDATE` first, `WHERE status <> 'completed'` guard, `cost_usd` finite/`[0, 10000)` validation, forced `NULL` output/ttft/tokens/cost on `failed`, `COUNT(*) FILTER` run finalization), and `FinalizeRunIfDone`. Never modifies Milestone 3 grading columns.
- `internal/db/worker_queries_test.go` (385 lines): Live Postgres 16 tests covering 3-table JOIN, `MarkRunRunning`, 12-way concurrent `CompleteRunResult` race (verifying single run finalization and zero deadlocks), idempotency protection on `completed` rows, partial-failure -> `completed`, all-failed -> `failed` with `NULL` output/tokens/cost, `FinalizeRunIfDone` recovery, and `cost_usd` NaN/Inf/range validation.
- `internal/llm/errors.go` (209 lines): `APIError`, `ValidationError`, `IsRetryable` (never retries `context.Canceled`, validation errors, or permanent 4xx; retries 429/408/5xx, `context.DeadlineExceeded`, network errors, `io.EOF`/`io.ErrUnexpectedEOF`, transient mid-stream errors), `RetryAfter`, bounded 16 KiB error body parsing, and `Retry-After` seconds/HTTP-date parser.
- `internal/llm/template.go` (118 lines): `Message`, single-pass `RenderPrompt` (`UseNumber()` JSON object decoding, `ReplaceAllStringFunc`, `{{key}}`/`{{ key }}`/`{{.key}}` fallback, exact formatting without recursive expansion or `$1` corruption, preserving unknown placeholders verbatim), and `BuildMessages` (prepending `system` message iff `reference_context` is non-nil and non-whitespace).
- `internal/llm/pricing.go` (140 lines): `ModelPricing`, deterministic sorted longest-prefix lookup (`gpt-4o-mini` before `gpt-4o`, provider prefix strip, local Ollama/unknown `$0.00`), `EstimateTokens` (`(runes+3)/4`), `EstimateMessagesTokens`, and 8-decimal rounded `CalculateCostUSD`.
- `internal/llm/sse.go` (304 lines): `bufio.Reader`-based SSE parser (no 64 KiB `bufio.Scanner` cap, 32 MiB memory guard) supporting UTF-8 BOM, CRLF/LF/CR, `:` comments, `data:` with/without space, `[DONE]`, role-only chunks, space-only tokens, empty `choices: []` usage chunks, mid-stream `{"error":...}`, and `parseNonStreamingJSONFallback` for `application/json` 200 responses.
- `internal/llm/mock.go` (121 lines): Offline deterministic SHA-256 `LLM_MODE=mock` execution with zero HTTP calls, 100–300ms split TTFT/stream timers respecting `ctx.Done()`, default `"mock-model"` when `{}`, deterministic token counts and `cost_usd`.
- `internal/llm/client.go` (282 lines): `Completer`, `Config`, `CompletionRequest`, `CompletionResponse`, `Client`, `NewClient`, streaming-safe `http.Transport` (no short `http.Client.Timeout`), URL normalization, optional `Authorization` header (omitted when key empty), `map[string]any` `model_config_json` merging preserving `temperature: 0.0`, forced `stream: true` & `stream_options: {"include_usage": true}`, exact monotonic `ttft_ms`/`latency_ms`, and token fallback.
- `internal/llm/llm_test.go` (544 lines): Comprehensive matrix covering template rendering, `BuildMessages`, token estimation & pricing, client validation, mock determinism & fast cancellation, live `httptest.NewServer` SSE streaming (role-only delay, space tokens, `temperature: 0.0`, Ollama auth omission + >128 KiB SSE line + BOM/CR + token fallback, empty completion, `application/json` fallback), and fault injection (429/408/5xx/4xx, `Retry-After` seconds & HTTP-date, mid-stream errors, truncated EOF, invalid `model_config_json`).
- `cmd/worker/worker.go` (790 lines): `JobConsumer`, `JobStore`, `WorkerOptions`, `Worker` with semaphore-gated single coordinator (`WORKER_CONCURRENCY`, default 5), zero excess prefetch, panic recovery, periodic `XAUTOCLAIM` with Redis 7 empty-cursor cap, per-job UUID/DB/idempotency/poison-pill checks, retry loop (`DefaultMaxRetries = 3` -> 4 attempts, exponential backoff + equal jitter via `math/rand/v2` + capped `Retry-After`, 45s attempt timeout), atomic `CompleteRunResult`, detached 3s `XACK`, and two-context 15s graceful shutdown.
- `cmd/worker/main.go` (111 lines): Worker entrypoint with `config.Load`, JSON `slog`, `signal.NotifyContext(SIGTERM, SIGINT)`, Postgres pool, Redis client + ping + `EnsureGroup`, `llm.NewClient`, `Worker.Run`, and clean deferred pool close before exit.
- `cmd/worker/worker_test.go` (1126 lines): Unit tests (concurrency cap, idempotency/missing/malformed/poison-pill/panic recovery, retries/exhaustion/permanent errors/DB failure no-ack, periodic reclaim with Redis 7 non-`"0-0"` cursor, 3-scenario two-context graceful shutdown) + full live E2E test (`POST /v1/runs` -> Redis 7 -> Worker -> `LLM_MODE=mock` & live `httptest` SSE provider -> Postgres 16 -> `GET /v1/runs/{id}` + live `XAUTOCLAIM` crash recovery).

### 1.3 Verification Commands & Exact Results (Post Final Edit)
Executed in `/home/antigravity/AIlord1501/tracebench`:

1. `gofmt -l cmd/ internal/` -> exit `0` (empty output; all Go files formatted).
2. `go vet ./...` -> exit `0` (0 warnings/errors).
3. `go build ./cmd/api ./cmd/worker` -> exit `0`.
4. `make test` (`go test -v -race ./...`) -> exit `0`.
5. `go test -count=1 -race ./...` (uncached fresh execution across all packages):
   ```text
   ?   	github.com/AIlord1501/tracebench/cmd/api	[no test files]
   ok  	github.com/AIlord1501/tracebench/cmd/worker	2.652s
   ok  	github.com/AIlord1501/tracebench/internal/api	1.452s
   ok  	github.com/AIlord1501/tracebench/internal/config	1.040s
   ok  	github.com/AIlord1501/tracebench/internal/db	1.546s
   ok  	github.com/AIlord1501/tracebench/internal/llm	1.547s
   ok  	github.com/AIlord1501/tracebench/internal/queue	1.510s
   ```
6. Live compiled `cmd/worker` `SIGTERM` smoke test (`LLM_MODE=mock WORKER_CONCURRENCY=5`):
   ```json
   {"time":"2026-12-27T14:39:02.563014246Z","level":"INFO","msg":"worker_starting","concurrency":5,"llm_mode":"mock","stream":"tracebench:eval_jobs","group":"eval-workers","consumer":"worker-devbox-62422-95f3341c"}
   {"time":"2026-12-27T14:39:04.658301388Z","level":"INFO","msg":"worker_draining_inflight","shutdown_timeout":"15s"}
   {"time":"2026-12-27T14:39:04.658567546Z","level":"INFO","msg":"worker_stopped"}
   ```
   Exited cleanly with `worker_exit_code=0`. Temporary scratch directory was deleted and `tracebench:eval_jobs` cleaned.
7. Cleanliness & Scope Check:
   - `docker exec tracebench-redis-1 redis-cli DBSIZE` -> `0` (zero leftover keys or pending entries).
   - `git status --short`:
     ```text
      M .env.example
      M Makefile
      M internal/api/api_test.go
      M internal/api/server.go
      M internal/config/config.go
     ?? .agents/
     ?? PROJECT.md
     ?? cmd/worker/
     ?? internal/config/config_test.go
     ?? internal/db/worker_queries.go
     ?? internal/db/worker_queries_test.go
     ?? internal/llm/
     ?? internal/queue/
     ```
   - `go.mod`, `go.sum`, `migrations/`, `.env`, `SPEC.md`, `PROJECT.md`, and `ORIGINAL_REQUEST.md` were NOT modified. No M3 (`internal/grader`, Pub/Sub SSE) or M4 (`/web`) files were created.

---

## 2. Logic Chain

1. **Zero-migration persistence & race-free finalization**: Because `migrations/001_init.sql` already contains every Milestone 2 column and index (`idx_run_results_run_id`), `internal/db/worker_queries.go` implements all worker reads and updates without schema changes. Acquiring `SELECT status FROM runs WHERE id = $1 FOR UPDATE` *before* updating `run_results` inside `CompleteRunResult` enforces strict lock order (`runs -> run_results`, matching `CreateOrGetRun`) and serializes only the ~1ms commit phase, eliminating `READ COMMITTED` lost-finalization races when concurrent workers finish the final items of a run (Observation 1.2, verified by 12-way race test in `worker_queries_test.go`).
2. **Post-commit enqueueing without idempotency duplicates**: `Store.CreateOrGetRun` commits `tx.Commit()` before returning `(run, true, nil)`. Calling `s.enqueuer.EnqueueEvalJobs` strictly inside `if created` in `internal/api/server.go` with `context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)` guarantees that Redis enqueueing runs only after commit, never runs on `200 OK` sequential or concurrent replays, and survives immediate client disconnects (Observation 1.1, verified in `api_test.go`).
3. **Zero-prefetch concurrency control & safe two-context shutdown**: In `cmd/worker/worker.go`, a single coordinator acquires `1..min(concurrency, 10)` permits from `sem` *before* calling `Reclaim` or `Read` (using finite `DefaultBlockTimeout = 2s`), preventing excess PEL buffering and limiting blocking Redis connections to 1. Separating `fetchCtx` (signal-canceled immediately) from `inflightCtx` (live up to `15s`) lets active LLM/DB/`XACK` calls complete cleanly on `SIGTERM`, while aborting retry backoffs without marking failed or `XACK`ing so `XAUTOCLAIM` recovers them on restart (Observation 1.2 & 1.3).
4. **Protocol fidelity & M1 compatibility in `internal/llm`**: Decoding `input_json` and `model_config_json` with `json.Decoder` + `UseNumber()` preserves large integers and explicit zero floats (`temperature: 0.0` used in `api_test.go`). Single-pass `ReplaceAllStringFunc` with `{{key}}`/`{{ key }}`/`{{.key}}` prevents recursive placeholder injection and `$1` backreference bugs while maintaining Milestone 1 test compatibility. Using `bufio.Reader` avoids `bufio.Scanner`'s 64 KiB cap and handles BOM, CRLF/LF/CR, space-only tokens, empty `choices: []` usage chunks, mid-stream errors, and `application/json` 200 fallbacks (Observation 1.2 & 1.3).

---

## 3. Caveats

1. **Post-commit dual-write failure window**: As documented in `PROJECT.md` and Surveys 1–3, if Redis fails immediately after `CreateOrGetRun`'s `tx.Commit()`, `POST /v1/runs` logs `enqueue_eval_jobs_failed` and returns `503 Service Unavailable`, while the committed `runs` row stays `queued` and subsequent retries with the same `Idempotency-Key` return `200 OK` without re-enqueueing (a transactional outbox/sweeper is out of Milestone 2 scope).
2. **`go-redis/v9` `XREADGROUP` shutdown latency**: Without `ContextTimeoutEnabled: true`, `go-redis/v9` waits for the active `XREADGROUP BLOCK` call to return on idle shutdown; because `DefaultBlockTimeout` is bounded at `2s`, an idle worker stops cleanly within `<= 2s` on `SIGTERM` (observed at ~2.0s in the live binary smoke test), well within the 15s grace window.
3. **Pre-existing Postgres rows from Milestone 1**: Two pre-existing `"SupportBot Demo"` projects created prior to this session (`2026-12-27 14:08:44Z` and `14:10:08Z`) remain untouched in Postgres; zero rows from Milestone 2 tests remain after `t.Cleanup`.
4. **Empty datasets (0 test cases)**: Preserving Milestone 1 behavior, `EnqueueEvalJobs` treats an empty `runResultIDs` slice as a clean no-op, leaving 0-case runs in `queued`.

---

## 4. Conclusion

All 24 Milestone 2 Feature Inventory items from `PROJECT.md` are genuinely implemented, formatted, built, and verified against live PostgreSQL 16 and Redis 7 with zero race conditions and zero leftover test artifacts. The codebase is ready for the Verification Wave (Reviewers, Challengers, and Forensic Auditor).

---

## 5. Verification Method

Independently verify from `/home/antigravity/AIlord1501/tracebench` (with Postgres 16 and Redis 7 running via `make up`):

```bash
gofmt -l cmd/ internal/
go vet ./...
go build ./cmd/api ./cmd/worker
make test
go test -count=1 -race ./...
git status --short
docker exec tracebench-redis-1 redis-cli DBSIZE
```

Key files to inspect:
- `internal/config/{config.go,config_test.go}`
- `internal/queue/{stream.go,producer.go,consumer.go,queue_test.go}`
- `internal/db/{worker_queries.go,worker_queries_test.go}`
- `internal/llm/{client.go,template.go,sse.go,pricing.go,errors.go,mock.go,llm_test.go}`
- `internal/api/{server.go,api_test.go}`
- `cmd/worker/{main.go,worker.go,worker_test.go}`
- `Makefile`, `.env.example`

**Invalidation conditions:** Any test failure under `-race`, any `go vet` or build error, non-zero leftover keys/pending messages in Redis after `make test`, any modification to `migrations/` or `go.mod`, or any Milestone 3/4 code introduced out of scope.
