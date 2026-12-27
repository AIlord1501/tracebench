# Handoff Report — TraceBench Milestone 2 Specification Survey (`internal/llm` Deep Dive & Complete Requirement/Edge-Case Matrix)

**Agent:** `teamwork_preview_spec_miner_survey_3` (Read-Only Specification Investigator)  
**Handoff Type:** Hard (Task Complete)  
**Target Milestone:** Milestone 2 — Redis Streams Queue, Concurrent Worker Pool & OpenAI-Compatible Streaming LLM Client  
**Timestamp:** 2026-12-27T14:20:00Z  

---

## 1. Observation

### 1.1 Authoritative Sources Read
1. **`ORIGINAL_REQUEST.md`** (`/home/antigravity/AIlord1501/tracebench/.agents/teamwork/ORIGINAL_REQUEST.md`, 35 lines):
   - Line 4: *"Read SPEC.md and implement Milestone 2 (Redis Streams Queue, Worker Pool & OpenAI-Compatible LLM Client)—do not build the grading engine or frontend yet"*
   - Lines 6–12 (`internal/queue`): Redis Streams producer `EnqueueEvalJobs` pushing one message per `run_result_id` to `tracebench:eval_jobs` (fields: `run_id`, `run_result_id`) via Redis pipeline; `POST /v1/runs` enqueues ONLY on brand-new creation (HTTP `202`, never `200` idempotent replay) AFTER `tx.Commit()` succeeds; consumer helper creating group `eval-workers` (`XGROUP CREATE ... MKSTREAM`, ignoring `BUSYGROUP`), reading via `XREADGROUP`, acking via `XACK`, and periodically reclaiming stuck pending jobs via `XAUTOCLAIM` (`idle > 60s`).
   - Lines 14–22 (`internal/llm`): OpenAI-compatible streaming client (`POST {LLM_BASE_URL}/chat/completions`, env `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODE=live|mock`); `LLM_MODE=mock` (realistic deterministic responses with simulated 100–300ms latency for offline tests) and `LLM_MODE=live` (Ollama `http://localhost:11434/v1` and cloud OpenAI-compatible APIs); render `prompt_template` replacing `{{key}}` placeholders from `test_cases.input_json` and include `reference_context` as system context if non-empty; measure exact `ttft_ms` (first non-empty content delta) and total `latency_ms`; parse `prompt_tokens` / `completion_tokens` via `stream_options: {"include_usage": true}` with ~4 chars/token fallback if omitted; compute `cost_usd` from a small model pricing map.
   - Lines 24–32 (`cmd/worker/main.go`): Bounded worker pool (`WORKER_CONCURRENCY`, default `5`), structured `slog` JSON logging; per-job load `run` + `test_case` + `run_result` (skip & `XACK` if already completed), transition `runs.status` to `running` if still `queued`, call `internal/llm`, retry transient errors (429, 5xx, network/timeout) up to 3 times with exponential backoff + jitter (incrementing `attempt_count`), save `raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd`, and `status` (`completed` or `failed`) to `run_results`; check remaining `pending`/`running` items for `run_id` and if zero remain update `runs.status` to `completed` (or `failed` if all items failed) and set `completed_at = NOW()`; graceful `SIGTERM`/`SIGINT` shutdown stopping new pulls and waiting up to 15s for in-flight goroutines to finish and `XACK`.
   - Line 34: Update `Makefile` with `run-worker` and `.env.example` with `LLM_MODE=mock`, `LLM_BASE_URL`, `LLM_API_KEY`, and `WORKER_CONCURRENCY=5`.

2. **`SPEC.md`** (`/home/antigravity/AIlord1501/tracebench/SPEC.md`, 55 lines):
   - Lines 4–7: Go 1.23+ (repo uses Go `1.26.0`), standard `net/http`, `pgx/v5/pgxpool`, `redis/go-redis/v9`, `log/slog` JSON, no ORMs (raw SQL + numbered `.sql` migrations), PostgreSQL 16 + Redis 7. OpenAI-compatible HTTP client supporting local Ollama in dev and Groq/OpenAI/Gemini in prod.
   - Lines 9–28: Layout places `cmd/worker/main.go`, `internal/queue/`, `internal/llm/`.
   - Lines 50–54: Milestone 1 implemented; Milestone 2 is queue/worker/LLM; Milestone 3 is `internal/grader` + Pub/Sub SSE; Milestone 4 is `/web` React dashboard.

### 1.2 Direct Codebase Observations (Milestone 1 Data Formats & Constraints)
1. **`migrations/001_init.sql`** (101 lines):
   - All Milestone 2 columns **already exist** — no new SQL migration is required.
   - `test_cases` (lines 27–34): `input_json JSONB NOT NULL`, `reference_context TEXT` (nullable), `assertions_json JSONB NOT NULL DEFAULT '[]'::jsonb`.
   - `runs` (lines 39–53): `prompt_template TEXT NOT NULL DEFAULT ''`, `model_config_json JSONB NOT NULL DEFAULT '{}'::jsonb`, `status TEXT NOT NULL DEFAULT 'queued'` (no SQL `CHECK` constraint), `summary_json JSONB`, `completed_at TIMESTAMPTZ`. Unique constraint `uq_runs_project_idempotency UNIQUE (project_id, idempotency_key)`.
   - `run_results` (lines 58–75): `raw_output TEXT`, `latency_ms INTEGER`, `ttft_ms INTEGER`, `prompt_tokens INTEGER`, `completion_tokens INTEGER`, `cost_usd NUMERIC(12, 8)`, `deterministic_pass BOOLEAN`, `judge_score DOUBLE PRECISION`, `judge_reasoning TEXT`, `status TEXT NOT NULL DEFAULT 'pending'`, `attempt_count INTEGER NOT NULL DEFAULT 0`. **No `error_message` column exists.**
   - Indexes (lines 95–100): `idx_runs_status` on `runs(status)` and `idx_run_results_run_id` on `run_results(run_id)`.

2. **`internal/db/queries.go`** (500 lines):
   - `TestCase` (lines 39–46): `InputJSON json.RawMessage`, `ReferenceContext *string`, `AssertionsJSON json.RawMessage`.
   - `RunResult` (lines 68–84): nullable pointers for `RawOutput *string`, `LatencyMs *int`, `TTFTMs *int`, `PromptTokens *int`, `CompletionTokens *int`, `CostUSD *float64` (cast via `cost_usd::float8` on read at lines 335, 386, 440), `Status string`, `AttemptCount int`.
   - `Run` (lines 89–103): `PromptTemplate string`, `ModelConfigJSON json.RawMessage`, `Status string`, `CompletedAt *time.Time`, `RunResults []RunResult` (always non-nil).
   - `CreateOrGetRun` (lines 259–403): commits `tx.Commit(ctx)` at line 345 before returning `(run, true, nil)` on creation, or commits at line 399 and returns `(run, false, nil)` on idempotent replay. Pre-seeds `run_results` in `ORDER BY created_at ASC, id ASC` with `status = 'pending'`, `attempt_count = 0` (lines 328–337).

3. **`internal/api/server.go`** (425 lines) & **`internal/api/api_test.go`** (508 lines):
   - `NewServer(store *db.Store, redisClient *redis.Client, logger *slog.Logger) *Server` (lines 36–45) already accepts `*redis.Client`.
   - `handleCreateDataset` (lines 207–239): validates `input_json` (or alias `input`) ONLY as non-empty, non-`null`, `json.Valid` — **does not enforce JSON object** and **allows empty `test_cases: []`** (0 test cases).
   - `handleCreateRun` (lines 273–339):
     - Does **not** require non-empty `prompt_template` (defaults to `""`).
     - Validates `model_config_json` (or alias `model_config`) ONLY as `json.Valid`, normalizing empty/`null` to `{}` (lines 303–313). Does **not** require a `"model"` key or enforce JSON object.
     - Lines 334–338: branches on `if created` -> `202 Accepted`, else `200 OK`. This is the exact post-`tx.Commit()` hook point for `EnqueueEvalJobs`.
   - **`api_test.go` critical observations**:
     - Lines 314 & 392 use Go-template dot syntax `"Answer clearly: {{.question}}"` and `"Race test: {{.question}}"` with `input_json: {"question": "..."}` (line 281)!
     - Lines 315–318 pass `"model_config_json": {"model": "gpt-4o-mini", "temperature": 0.0}` — note explicit zero `temperature: 0.0`!
     - Lines 390–393 omit `model_config_json` completely (stored as `{}`).
     - Lines 280–292 include one test case with non-empty `reference_context` and two with `nil` `reference_context`.
     - Line 47 runs `config.Load()` from `internal/api` cwd (where `.env` does not exist, relying on Go defaults).

4. **`internal/config/config.go`** (132 lines), **`.env.example`** (24 lines), **`.env`**, **`Makefile`** (23 lines), **`cmd/api/main.go`** (125 lines):
   - `config.Config` (lines 16–31) currently only defines `Port`, `LogLevel`, `DatabaseURL`, `RedisAddr`, `RedisPassword`, `RedisDB`.
   - `loadDotEnv(".env")` (lines 37, 92–131) reads `.env` from cwd without overriding already-set process env vars (via `os.LookupEnv`).
   - `.env.example` lines 21–23 currently contain:
     ```dotenv
     # LLM Client (used in later milestones)
     LLM_BASE_URL=http://localhost:11434/v1
     LLM_API_KEY=
     ```
     (`diff -u .env.example .env` returned empty — local `.env` is identical and currently lacks `LLM_MODE` and `WORKER_CONCURRENCY`.)
   - `Makefile` lines 1–23: `.PHONY: up down migrate run-api test`; lacks `run-worker`.
   - `cmd/api/main.go` lines 43–50, 113–123: establishes project conventions for `slog.NewJSONHandler(os.Stdout, ...)`, `signal.NotifyContext(..., syscall.SIGTERM, syscall.SIGINT)`, and 15-second graceful shutdown.

5. **Installed Dependencies & Library Verification (`go.mod`, `go doc`, `GOMODCACHE`)**:
   - `go.mod`: `go 1.26.0`, `github.com/jackc/pgx/v5 v5.14.1`, `github.com/redis/go-redis/v9 v9.24.1`.
   - Verified `go-redis/v9@v9.24.1` exact signatures:
     - `Client.Pipeline() Pipeliner`
     - `Client.XAdd(ctx, *XAddArgs) *StringCmd`
     - `Client.XGroupCreateMkStream(ctx, stream, group, start string) *StatusCmd`
     - `Client.XReadGroup(ctx, *XReadGroupArgs) *XStreamSliceCmd`
     - `Client.XAck(ctx, stream, group string, ids ...string) *IntCmd`
     - `Client.XAutoClaim(ctx, *XAutoClaimArgs) *XAutoClaimCmd` with `Result() (messages []XMessage, start string, err error)`
   - Verified `pgx/v5@v5.14.1/pgtype/numeric.go:447–505`: `NumericCodec.PlanEncode` supports `Float64Valuer` (native Go `float64`) in both binary and text modes via `strconv.FormatFloat(n.Float64, 'f', -1, 64)` -> `parseNumericString`. Values must be finite and `< 10000.0` (PostgreSQL `NUMERIC(12, 8)` max is `9999.99999999`).

### 1.3 Authoritative External Protocol Verification (Web Search)
- **OpenAI Chat Completions Streaming API** (`developers.openai.com`):
  - `POST {base_url}/chat/completions` with `"stream": true` and `"stream_options": {"include_usage": true}`.
  - Emits SSE `data: <json>` chunks containing `choices[].delta.{role,content}` and `usage: null`; when `include_usage: true`, emits a final chunk with `choices: []` and populated `usage: {prompt_tokens, completion_tokens, total_tokens}` followed by `data: [DONE]`.
  - Rate limit (`429`) and `503` responses may include a `Retry-After` header (delta seconds or HTTP-date); OpenAI guidance specifies honoring `Retry-After` when present.
- **Ollama OpenAI-Compatible API** (`docs.ollama.com/api/openai-compatibility`, `github.com/ollama/ollama/blob/main/docs/api/openai-compatibility.mdx`):
  - Supports `POST http://localhost:11434/v1/chat/completions`, `stream`, `stream_options.include_usage`, `temperature`, `top_p`, `max_tokens`, `seed`, `stop`, `response_format`.
  - Ignores/does not require `Authorization` header for local models.
- **WHATWG HTML Standard § 9.2 Server-Sent Events** (`html.spec.whatwg.org/multipage/server-sent-events.html`):
  - UTF-8 encoded, MIME `text/event-stream`, optional leading UTF-8 BOM, line endings CRLF (`\r\n`), LF (`\n`), or CR (`\r`).
  - Comment lines begin with `:` (used for proxy keep-alives); field lines `name:value` strip at most ONE leading U+0020 space after `:`; blank line dispatches event.
- **Verified Model Pricing (USD per 1M tokens, input / output)**:
  - OpenAI: `gpt-4o` ($2.50 / $10.00), `gpt-4o-mini` ($0.15 / $0.60), `gpt-4.1` ($2.00 / $8.00), `gpt-4.1-mini` ($0.40 / $1.60), `gpt-4.1-nano` ($0.10 / $0.40), `o3` ($2.00 / $8.00), `o3-mini` ($1.10 / $4.40), `gpt-3.5-turbo` ($0.50 / $1.50 — legacy/historical; delisted from OpenAI's 2026 active table).
  - Google Gemini (OpenAI-compat): `gemini-2.5-flash` ($0.30 / $2.50), `gemini-2.5-flash-lite` ($0.10 / $0.40), `gemini-2.5-pro` ($1.25 / $10.00), `gemini-2.0-flash` ($0.10 / $0.40 historical; shut down June 2026).
  - Groq (OpenAI-compat): `llama-3.3-70b-versatile` ($0.59 / $0.79), `llama-3.1-8b-instant` ($0.05 / $0.08).
  - Local Ollama models (`llama3*`, `mistral*`, `qwen*`, `gemma*`, `phi*`, `deepseek*` or `:<tag>` local variants): $0.00 / $0.00.

---

## 2. Logic Chain

### 2.1 Complete Milestone 2 Features Discovered

| # | Category | Feature | Description | Inputs | Outputs | Error Behavior | Discovered Via |
|---|---|---|---|---|---|---|---|
| 1 | Queue (`internal/queue`) | Stream & Consumer Constants | Define authoritative Redis stream `tracebench:eval_jobs`, consumer group `eval-workers`, and default reclaim idle threshold `60s`. | Constant configuration (with optional stream override for isolated tests). | Exported package constants (`StreamEvalJobs`, `GroupEvalWorkers`, `DefaultReclaimIdle`). | N/A | `ORIGINAL_REQUEST.md:8,12` |
| 2 | Queue (`internal/queue`) | Pipeline Job Producer (`EnqueueEvalJobs`) | Push one Redis Stream entry per `run_result_id` onto `tracebench:eval_jobs` using a single Redis pipeline (`XADD * run_id <id> run_result_id <id>`). | `ctx`, `runID string`, `runResultIDs []string`. | Enqueued stream messages; `nil` error. Empty `runResultIDs` is a zero-command no-op. | Returns wrapped Redis pipeline error if `pipe.Exec(ctx)` fails; validates non-empty `runID`. | `ORIGINAL_REQUEST.md:8`, `go doc go-redis/v9` |
| 3 | Queue (`internal/queue`) | Consumer Group Bootstrap (`EnsureGroup`) | Create consumer group `eval-workers` via `XGROUP CREATE tracebench:eval_jobs eval-workers 0 MKSTREAM`. Must start at `"0"` (not `"$"`) so jobs enqueued before worker startup are consumed. | `ctx`. | Group exists on stream; `nil` error. | Ignores `BUSYGROUP` error; returns all other Redis/network errors. | `ORIGINAL_REQUEST.md:12`, `go doc go-redis/v9` |
| 4 | Queue (`internal/queue`) | Group Consumer Read (`ReadJobs`) | Pull new jobs via `XREADGROUP GROUP eval-workers <consumer> COUNT <n> BLOCK <d> STREAMS tracebench:eval_jobs >` into typed `EvalJob{MessageID, RunID, RunResultID}`. | `ctx`, `consumer`, `count`, `block` (bounded e.g. 1–2s for fast shutdown). | `[]EvalJob`, `nil`. `redis.Nil` (block timeout) returns empty slice and `nil`. | Returns Redis/ctx error on transport failure; flags malformed messages (missing `run_id`/`run_result_id`) so caller can log & `XACK` poison entries. | `ORIGINAL_REQUEST.md:12`, `go doc go-redis/v9` |
| 5 | Queue (`internal/queue`) | Job Acknowledgement (`Ack`) | Acknowledge processed message IDs via `XACK tracebench:eval_jobs eval-workers <ids...>`. | `ctx`, `messageIDs ...string`. | Ack count / `nil` error. | Returns wrapped Redis error on failure. | `ORIGINAL_REQUEST.md:12`, `go doc go-redis/v9` |
| 6 | Queue (`internal/queue`) | Stuck Pending Job Reclamation (`ReclaimStuckJobs`) | Periodically reclaim idle un-acked jobs (`idle > 60s`) via `XAUTOCLAIM tracebench:eval_jobs eval-workers <consumer> 60000 <start> COUNT <n>`. | `ctx`, `consumer`, `minIdle` (60s), `start` (`"0-0"`), `count`. | `[]EvalJob`, `nextStart string`, `error`. | Ignores/handles deleted-entry empty values from Redis; propagates transport errors. | `ORIGINAL_REQUEST.md:12`, `go doc go-redis/v9` |
| 7 | API (`internal/api`) | Post-Commit Run Enqueue in `POST /v1/runs` | After `s.store.CreateOrGetRun` commits `tx.Commit()` AND ONLY when `created == true` (HTTP `202 Accepted`), enqueue all created `run.RunResults` IDs to `tracebench:eval_jobs`. Never enqueue on `200 OK` idempotent replays. | Newly created `db.Run` with `RunResults`. | `202 Accepted` JSON response + queued Redis stream jobs. | If `EnqueueEvalJobs` fails after DB commit: log structured error (`enqueue_eval_jobs_failed`) and return HTTP `500` (or `503`) rather than silently dropping jobs. | `ORIGINAL_REQUEST.md:10`, `internal/api/server.go:315-338`, `internal/db/queries.go:345-348` |
| 8 | DB (`internal/db`) | Load Eval Job Context | Fetch joined `run_result` (`id`, `run_id`, `test_case_id`, `status`, `attempt_count`), `run` (`status`, `prompt_template`, `model_config_json`), and `test_case` (`input_json`, `reference_context`) by `run_result_id`. | `ctx`, `runResultID string`. | `EvalJobRecord` struct. | Returns `db.ErrNotFound` when row/project was deleted; wraps DB errors. | `ORIGINAL_REQUEST.md:28`, `migrations/001_init.sql:27-75` |
| 9 | DB (`internal/db`) | Transition Run/Result to `running` | Conditionally update `runs.status = 'running' WHERE id = $1 AND status = 'queued'` (idempotent under concurrent workers) and optionally `run_results.status = 'running' WHERE id = $1 AND status = 'pending'`. | `ctx`, `runID`, `runResultID`. | Rows updated; `nil` error. | Propagates DB errors; zero rows affected is NOT an error (already `running`). | `ORIGINAL_REQUEST.md:28,30`, `migrations/001_init.sql:46,71` |
| 10 | DB (`internal/db`) | Save Run Result Outcome | Persist `raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd` (`NUMERIC(12,8)`), `status` (`completed`\|`failed`), and `attempt_count` on `run_results`. Guard against overwriting an already-`completed` row. Never touch M3 grading columns (`deterministic_pass`, `judge_score`, `judge_reasoning`). | `ctx`, `SaveRunResultParams`. | Updated row persisted. | Propagates DB errors; validates non-negative metrics and finite `cost_usd < 10000`. | `ORIGINAL_REQUEST.md:28`, `migrations/001_init.sql:58-75`, `internal/db/queries.go:68-84` |
| 11 | DB (`internal/db`) | Atomic Run Completion Check & Finalization | After committing `run_result` update, check if any `pending`/`running` results remain for `run_id`. If `remaining == 0`, set `runs.status = 'failed'` iff all items failed (`failed == total && total > 0`), else `'completed'`, and set `completed_at = NOW()`. Must execute AFTER `run_result` commit (or lock `runs FOR UPDATE`) to avoid concurrent-worker phantom-pending livelock. | `ctx`, `runID string`. | Finalized `runs.status` & `completed_at` (idempotent when multiple workers finish simultaneously). | Propagates DB errors; no-op when `remaining > 0` or run already terminal. | `ORIGINAL_REQUEST.md:30`, `migrations/001_init.sql:46,51,71` |
| 12 | LLM (`internal/llm`) | Client Abstraction & Mode Selection | OpenAI-compatible streaming LLM client implementing a `Completer` interface supporting `LLM_MODE=live` and `LLM_MODE=mock`. | `llm.Config{Mode, BaseURL, APIKey, HTTPClient/Timeout}`. | Configured `*llm.Client`. | Fails construction if mode is invalid (`!= "live" && != "mock"`) or if `BaseURL` is missing/invalid URL in `live` mode. Empty `APIKey` is valid in both modes. | `ORIGINAL_REQUEST.md:16,18`, `SPEC.md:7` |
| 13 | LLM (`internal/llm`) | Prompt Template Rendering & System Context | Render `runs.prompt_template` by single-pass replacing `{{key}}` placeholders (plus whitespace `{{ key }}` and optional leading-dot `{{.key}}` for M1 `api_test.go` compatibility) from `test_cases.input_json`. Prepend `{"role": "system", "content": refCtx}` iff `test_cases.reference_context` is non-nil and non-whitespace. | `promptTemplate string`, `inputJSON json.RawMessage`, `referenceContext *string`. | Ordered `[]Message` (`[system?, user]`). | Permanent (non-retryable) error if `input_json` is invalid JSON or non-object JSON. Preserves missing placeholders as literal text; never re-expands values containing `{{...}}` or `$1`. | `ORIGINAL_REQUEST.md:20`, `internal/api/api_test.go:281-291,314,392` |
| 14 | LLM (`internal/llm`) | OpenAI-Compatible Live Request Builder | Send `POST {trimmed(LLM_BASE_URL)}/chat/completions` with `Content-Type: application/json`, `Accept: text/event-stream`, optional `Authorization: Bearer {LLM_API_KEY}` (omitted when empty for Ollama), body `{model, messages, stream: true, stream_options: {"include_usage": true}, ...optional model_config_json params}`. | `ctx`, `model_config_json`, rendered `[]Message`. | Outbound streaming `*http.Request`. | Permanent error if `model_config_json` is non-object JSON or `model` is missing/empty/non-string in `live` mode. Preserves explicit zero values like `temperature: 0.0`. Prevents overriding `stream`/`stream_options`/`messages`. | `ORIGINAL_REQUEST.md:16,18,22`, `internal/api/api_test.go:315-318` |
| 15 | LLM (`internal/llm`) | SSE Stream Parser | Parse `text/event-stream` response incrementally using `bufio.Reader` (no 64 KiB `bufio.Scanner` token limit). Handle CRLF/LF/CR, UTF-8 BOM, `:` comments, blank lines, `event:`/`id:`/`retry:`, `data:` with or without leading space, `[DONE]`, role-only chunks, empty `choices: []` usage chunks, `usage: null`, and mid-stream `{"error": ...}` payloads. | `resp.Body`, `start time.Time`. | Concatenated `raw_output`, `ttft_ms`, `latency_ms`, optional provider `usage`. | Mid-stream transport/EOF drop -> transient/retryable error; malformed JSON or mid-stream non-transient provider error -> typed error. | `ORIGINAL_REQUEST.md:16,22`, OpenAI/Ollama/WHATWG SSE specs |
| 16 | LLM (`internal/llm`) | Latency, TTFT & Token Usage + Fallback | Measure monotonic `ttft_ms` (from request start to first non-empty `choices[0].delta.content`, ignoring role-only/empty chunks and SSE comments) and total `latency_ms`. Parse `usage.{prompt_tokens,completion_tokens}` when provided; fall back independently to deterministic `(utf8.RuneCountInString(text) + 3) / 4` (~4 chars/token, ceiling) if omitted/zero. | `start`, stream chunks, sent `messages`, `raw_output`. | `TTFTMs`, `LatencyMs`, `PromptTokens`, `CompletionTokens` (`0 <= ttft_ms <= latency_ms`). | Empty completion sets `ttft_ms = latency_ms` and `completion_tokens = 0`. Never returns negative values. | `ORIGINAL_REQUEST.md:22` |
| 17 | LLM (`internal/llm`) | Model Pricing Map & `cost_usd` Calculation | Lookup `(input, output)` USD per 1M tokens using normalized exact + longest-prefix matching (`gpt-4o-mini` before `gpt-4o`, stripping optional `provider/` prefix, local Ollama models = `$0`, unknown = `$0`). Compute `(prompt*in + completion*out) / 1e6` rounded to 8 decimal places for `NUMERIC(12, 8)`. | `model string`, `promptTokens int`, `completionTokens int`. | `cost_usd float64` (8-decimal rounded, `>= 0`). | Unknown models return `0.0` without error; negative token inputs clamped to `0`. | `ORIGINAL_REQUEST.md:22`, `migrations/001_init.sql:67`, verified provider pricing |
| 18 | LLM (`internal/llm`) | Typed Error Classification & `Retry-After` | Classify HTTP/network/stream failures via `*APIError` and `IsRetryable(err)`. Transient/retryable: HTTP `429`, `5xx`, `408`, DNS/connect/reset/timeout, mid-stream unexpected EOF, per-attempt deadline exceeded. Permanent/non-retryable: HTTP `400`, `401`, `402`, `403`, `404`, `422`, local validation errors, parent `context.Canceled`. Parse `Retry-After` header (seconds or HTTP-date). | HTTP status, headers, bounded body (<=16 KiB), Go error. | `*APIError` / `IsRetryable(err) bool` / `RetryAfter time.Duration`. | Never classifies parent `context.Canceled` as retryable; bounds response body reads to prevent OOM. | `ORIGINAL_REQUEST.md:28`, OpenAI error spec |
| 19 | LLM (`internal/llm`) | Offline Deterministic Mock Mode (`LLM_MODE=mock`) | Return realistic deterministic text derived via SHA-256 of `(model, systemContext, renderedPrompt)` with zero external HTTP calls; simulate 100–300ms total latency split into TTFT + stream phases (`0 < ttft_ms <= latency_ms`); compute deterministic token counts (`(runes+3)/4`) and `cost_usd` via pricing map. | `ctx`, `model_config_json`, rendered `[]Message`. | Realistic deterministic `CompletionResponse`. | Respects `ctx.Done()` immediately during simulated sleep (returns `ctx.Err()`). Defaults empty `model` to `"mock-model"` (`$0`). | `ORIGINAL_REQUEST.md:18` |
| 20 | Worker (`cmd/worker`) | Bounded Worker Pool & Structured Logging | Spin up bounded concurrency pool (`WORKER_CONCURRENCY`, default `5`) with `slog.NewJSONHandler(os.Stdout, Level: cfg.SlogLevel())`, unique consumer name (`worker-<host>-<pid>-<rand>`), Postgres pool, Redis client, and LLM client. | Loaded `config.Config`. | Running worker daemon consuming `tracebench:eval_jobs`. | Startup failures (config, Postgres, Redis, `EnsureGroup`) log structured JSON error and exit code `1`. | `ORIGINAL_REQUEST.md:26`, `cmd/api/main.go:35-84` |
| 21 | Worker (`cmd/worker`) | Job Processing, Retry w/ Backoff+Jitter & Idempotency | For each job: load DB context (if missing -> warn & `XACK`); if `run_result` already `completed` (or terminal `failed`) -> skip & `XACK`; mark run `running` if `queued`; invoke `internal/llm` retrying transient errors up to 3 times with exponential backoff + jitter (honoring capped `Retry-After` and `ctx.Done()`), incrementing `attempt_count`; persist outcome to `run_results`; finalize `runs` if zero `pending`/`running` remain; `XACK` only after DB save succeeds. | `EvalJob` from `XREADGROUP` or `XAUTOCLAIM`. | Updated `run_results` & `runs` rows; `XACK`ed Redis entry. | Permanent LLM error -> fail immediately (`attempt_count=1`, no retry), save `failed`, finalize run, `XACK`. Transient exhaustion -> save `failed`, finalize run, `XACK`. DB persistence error -> do NOT `XACK` (allows `XAUTOCLAIM` recovery). | `ORIGINAL_REQUEST.md:28,30` |
| 22 | Worker (`cmd/worker`) | Periodic `XAUTOCLAIM` Background Loop | Run periodic ticker (e.g. every 15–30s) calling `XAUTOCLAIM` with `minIdle = 60s` and feeding reclaimed jobs into the bounded worker pool (subject to concurrency permits). | `fetchCtx`, worker pool semaphore. | Reclaimed stuck jobs re-executed and `XACK`ed. | Logs Redis errors and retries next tick without crashing worker process. | `ORIGINAL_REQUEST.md:12` |
| 23 | Worker (`cmd/worker`) | Graceful `SIGTERM`/`SIGINT` Shutdown (15s) | Separate `fetchCtx` (canceled immediately on signal to stop `XREADGROUP` & `XAUTOCLAIM`) from `jobCtx` (kept alive up to 15s grace period so in-flight goroutines finish LLM + DB save + `XACK`). Cancel `jobCtx` only if 15s deadline expires; close DB & Redis pools cleanly before exit. | `syscall.SIGTERM`, `syscall.SIGINT`. | Zero dropped/corrupted in-flight jobs; clean exit `0` (or logged timeout warning after 15s). | Prevents premature abort of in-flight DB writes / `XACK` during grace window; avoids pulling excess buffered jobs beyond `WORKER_CONCURRENCY`. | `ORIGINAL_REQUEST.md:32`, `cmd/api/main.go:49-50,113-123` |
| 24 | Config & Tooling | `internal/config`, `.env.example`, `Makefile` | Add `LLMMode`, `LLMBaseURL`, `LLMAPIKey`, `WorkerConcurrency` to `config.Config` with defaults & validation; update `.env.example` with `LLM_MODE=mock`, `LLM_BASE_URL`, `LLM_API_KEY`, `WORKER_CONCURRENCY=5`; add `run-worker` target to `Makefile`. | Process env / `.env` file. | Validated `config.Config`; `make run-worker` runnable. | Fails fast on invalid `LLM_MODE`, invalid/non-positive `WORKER_CONCURRENCY`, or malformed `LLM_BASE_URL` in `live` mode. | `ORIGINAL_REQUEST.md:16,18,26,34`, `internal/config/config.go`, `.env.example`, `Makefile` |

#### Explicit Out-of-Scope Items (Do NOT Build in Milestone 2)
- **Milestone 3 — Grading Engine (`internal/grader`)**: Tier-1 deterministic assertions (`assertions_json` -> `deterministic_pass`), Tier-2 LLM-as-a-Judge (`judge_score`, `judge_reasoning`), `runs.summary_json` score aggregation, baseline pinning/diffing.
- **Milestone 3 — Live SSE Updates**: Redis Pub/Sub event publishing and `GET /v1/runs/{id}/events`.
- **Milestone 4 — Frontend**: `/web` React + Vite + TypeScript + Tailwind CSS dashboard.
- **Database Migrations**: No `002_*.sql` migration needed (`001_init.sql` already contains every Milestone 2 column and index).

---

### 2.2 Deep Protocol Specification: `internal/llm`

#### A. Endpoint URL & HTTP Headers
- **URL Normalization**: `endpoint = strings.TrimRight(strings.TrimSpace(baseURL), "/") + "/chat/completions"`
  - `http://localhost:11434/v1` -> `http://localhost:11434/v1/chat/completions`
  - `http://localhost:11434/v1/` -> `http://localhost:11434/v1/chat/completions`
  - `https://api.openai.com/v1` -> `https://api.openai.com/v1/chat/completions`
  - `https://api.groq.com/openai/v1` -> `https://api.groq.com/openai/v1/chat/completions`
  - `https://generativelanguage.googleapis.com/v1beta/openai/` -> `https://generativelanguage.googleapis.com/v1beta/openai/chat/completions`
- **Headers**:
  - `Content-Type: application/json`
  - `Accept: text/event-stream`
  - `Authorization: Bearer <trimmed_api_key>` — **ONLY set when `strings.TrimSpace(apiKey) != ""`**. When empty (local Ollama), omit `Authorization` completely.
- **HTTP Transport Timeouts (Streaming-Safe)**:
  - Do **NOT** rely on a short `http.Client.Timeout` (which aborts valid slow SSE streams mid-generation).
  - Configure `http.Transport` with `DialContext` timeout `10s`, `TLSHandshakeTimeout: 10s`, `ResponseHeaderTimeout: 60s`, `IdleConnTimeout: 90s`, plus apply a default per-attempt `context.WithTimeout` (e.g., `120s`) when the caller context has no shorter deadline.

#### B. Request Payload & `runs.model_config_json` Merging
- Parse `runs.model_config_json` using `json.NewDecoder` with `dec.UseNumber()` into `map[string]any`:
  - Empty or `"null"` bytes -> treat as empty map `{}`.
  - Non-object JSON (e.g. `[]`, `"gpt-4o"`, `123`) or invalid JSON -> return permanent (`Retryable: false`) validation error.
- Extract `"model"`:
  - If present and not a JSON string -> permanent error.
  - Trim whitespace. In `live` mode, if empty -> permanent error (fail fast, no retries). In `mock` mode, if empty -> default to `"mock-model"` (so M1 runs created with `{}` like `api_test.go:390-393` still run cleanly offline).
- Merge optional parameters from `model_config_json` directly into the outbound request payload map:
  - Preserves exact `temperature: 0.0` (verified in `api_test.go:317` — avoids Go struct `omitempty` dropping `0.0`!), `max_tokens`, `max_completion_tokens`, `top_p`, `frequency_penalty`, `presence_penalty`, `seed`, `stop` (string or array), `response_format`, etc.
  - **Protected keys ALWAYS overwritten by `internal/llm`**:
    - `"model"`: resolved model string
    - `"messages"`: `[system?, user]`
    - `"stream"`: `true`
    - `"stream_options"`: `map[string]bool{"include_usage": true}`

#### C. Prompt Template Rendering (`RenderPrompt` & `BuildMessages`)
1. Decode `test_cases.input_json` with `json.NewDecoder` + `UseNumber()` into `map[string]any` (reject invalid or non-object JSON with permanent error; `{}` is valid).
2. Single-pass regex substitution using ``regexp.MustCompile(`\{\{([^{}]+)\}\}`)`` with `ReplaceAllStringFunc`:
   - **Why `ReplaceAllStringFunc` (never `ReplaceAllString` or map-loop `strings.ReplaceAll`)**:
     1. Single-pass prevents recursive injection if `input_json` contains `{"a": "{{b}}", "b": "secret"}` and avoids Go map iteration non-determinism.
     2. `ReplaceAllStringFunc` prevents `$1`/`$100` in replacement values from being interpreted as regex backreferences.
   - Key lookup for each match `rawInner`:
     1. `key := strings.TrimSpace(rawInner)`. If `key == ""`, return original match unchanged.
     2. Exact lookup `val, ok := inputs[key]`.
     3. If `!ok && strings.HasPrefix(key, ".")`: lookup `inputs[key[1:]]` (ensures compatibility with Milestone 1's `api_test.go:314,392` `{{.question}}` while prioritizing literal `{{key}}` per `ORIGINAL_REQUEST.md:20`).
     4. If still not found: leave original `{{...}}` placeholder untouched (avoids corrupting literal double-braces in prompt text/code).
   - Value formatting (`formatJSONValue`):
     - `string` -> raw string (no quotes).
     - `json.Number` -> `v.String()` (exact digits; avoids scientific notation for large ints).
     - `bool` -> `"true"` / `"false"`.
     - `nil` (JSON `null`) -> `""` (empty string; never `"<nil>"`).
     - `map[string]any` / `[]any` -> compact JSON via `json.Marshal(v)` (never Go `map[...]` format).
3. Message construction:
   - If `referenceContext != nil && strings.TrimSpace(*referenceContext) != ""`: prepend `Message{Role: "system", Content: *referenceContext}`.
   - Always append `Message{Role: "user", Content: renderedPrompt}`.

#### D. SSE Wire Protocol Parser (`bufio.Reader`)
- Read response line-by-line with `bufio.NewReaderSize(resp.Body, 64*1024)` + `ReadString('\n')` (avoids `bufio.Scanner`'s 64 KiB `ErrTooLong` limit on large chunks; optionally cap line/total response size e.g. 16 MiB to guard memory).
- Handle final line on `io.EOF` when `len(line) > 0`.
- Strip UTF-8 BOM (`\xEF\xBB\xBF`) on line 1; strip trailing `\r\n`, `\n`, or `\r`.
- Dispatch rules:
  - Blank line `""`: ignore.
  - Comment line starting with `":"`: ignore (do NOT mark TTFT).
  - Non-data fields (`event:`, `id:`, `retry:`): ignore.
  - `data:` line: strip `"data:"`, then strip at most ONE leading `' '` (WHATWG SSE spec — supports both `data: {...}` and `data:{...}`).
  - If `strings.TrimSpace(payload) == "[DONE]"`: terminate stream cleanly.
  - Otherwise JSON-unmarshal into:
    ```go
    type sseChunk struct {
        Model   string      `json:"model"`
        Choices []sseChoice `json:"choices"`
        Usage   *sseUsage   `json:"usage"`
        Error   *sseError   `json:"error"`
    }
    type sseChoice struct {
        Index        int      `json:"index"`
        Delta        sseDelta `json:"delta"`
        FinishReason *string  `json:"finish_reason"`
    }
    type sseDelta struct {
        Role    string `json:"role"`
        Content string `json:"content"`
    }
    type sseUsage struct {
        PromptTokens     int `json:"prompt_tokens"`
        CompletionTokens int `json:"completion_tokens"`
        TotalTokens      int `json:"total_tokens"`
    }
    ```
  - If `chunk.Error != nil`: return typed `*APIError` (retryable if 429/5xx/rate_limit/server_error/overloaded, else permanent).
  - If `len(chunk.Choices) > 0`: read `delta := chunk.Choices[0].Delta`. If `delta.Content != ""` (byte length > 0 — **never** `TrimSpace`, preserving leading space tokens!):
    - If `!gotFirstToken`: `ttftMs = int(time.Since(start).Milliseconds())`, `gotFirstToken = true`.
    - Append `delta.Content` to `strings.Builder`.
  - If `chunk.Usage != nil`: record latest non-nil `PromptTokens` and `CompletionTokens` (handles final chunk where `choices: []`).
- **Non-SSE `200 OK` Fallback**: If response `Content-Type` is `application/json` (e.g., proxy/provider ignored `stream: true` or returned a 200 JSON error body), parse non-streaming `ChatCompletion` (`choices[0].message.content`, `usage`, `error`) so it neither silently returns empty nor crashes.

#### E. Metrics, Token Fallback & Pricing Map
- **Timing**: `start := time.Now()` (monotonic).
  - `latencyMs = int(time.Since(start).Milliseconds())` at stream end.
  - `ttftMs`: recorded at first non-empty `delta.content`; if stream completed with zero non-empty content, set `ttftMs = latencyMs`. Always enforce `0 <= ttftMs <= latencyMs`.
- **Token Estimation Fallback** (~4 chars/token, deterministic ceiling):
  ```go
  func EstimateTokens(text string) int {
      n := utf8.RuneCountInString(text)
      if n == 0 {
          return 0
      }
      return (n + 3) / 4
  }
  ```
  - `prompt_tokens`: use provider `usage.PromptTokens` when `usage != nil && usage.PromptTokens > 0`; else compute total rune count across all sent `messages` (`system` + `user`) and return `(totalRunes + 3) / 4`.
  - `completion_tokens`: use provider `usage.CompletionTokens` when `usage != nil && usage.CompletionTokens > 0`; else if `rawOutput == ""` -> `0`, else `EstimateTokens(rawOutput)`.
- **Model Pricing Map & Matching Order**:
  - Normalize `model`: `strings.ToLower(strings.TrimSpace(model))`, strip single optional provider prefix before `/` (e.g. `openai/gpt-4o-mini` -> `gpt-4o-mini`).
  - Lookup: exact match first, then **longest-prefix match** with `-` or `:` boundary (deterministic slice sorted by descending prefix length — NEVER iterate a Go map with `HasPrefix`!).
  - Verified rates (USD per 1M tokens, input / output):
    - `gpt-4o-mini`: `0.15` / `0.60`
    - `gpt-4o`: `2.50` / `10.00`
    - `gpt-4.1-mini`: `0.40` / `1.60`
    - `gpt-4.1-nano`: `0.10` / `0.40`
    - `gpt-4.1`: `2.00` / `8.00`
    - `gpt-3.5-turbo`: `0.50` / `1.50` *(legacy reference)*
    - `o3-mini`: `1.10` / `4.40`
    - `o3`: `2.00` / `8.00`
    - `gemini-2.5-flash-lite`: `0.10` / `0.40`
    - `gemini-2.5-flash`: `0.30` / `2.50`
    - `gemini-2.5-pro`: `1.25` / `10.00`
    - `gemini-2.0-flash`: `0.10` / `0.40` *(legacy reference)*
    - `llama-3.3-70b-versatile`: `0.59` / `0.79`
    - `llama-3.1-8b-instant`: `0.05` / `0.08`
    - Local Ollama prefixes (`llama3`, `llama3.1`, `llama3.2`, `mistral`, `qwen`, `gemma`, `phi`, `deepseek`, `codellama`, `mock-model`) & unknown models: `0.00` / `0.00`.
  - Formula: `math.Round(((float64(promptTokens)*in + float64(completionTokens)*out) / 1_000_000.0) * 1e8) / 1e8` (exact match to PostgreSQL `NUMERIC(12, 8)`).

#### F. Error Classification Matrix
- **Transient (`IsRetryable(err) == true`)**:
  - HTTP `429` (honors capped `Retry-After`), `408`, `500–599`.
  - Network/transport errors (`net.Error`, DNS, TCP refused/reset, TLS timeout, `io.ErrUnexpectedEOF` mid-stream, per-attempt `context.DeadlineExceeded` when parent context is still active).
  - Mid-stream SSE error object indicating rate limit / server error / overloaded.
- **Permanent (`IsRetryable(err) == false`)**:
  - HTTP `400`, `401`, `402`, `403`, `404`, `422` (and all other `4xx` except `408`/`429`).
  - Local validation errors (malformed `input_json` / `model_config_json`, missing `model` in `live` mode).
  - Parent context cancellation (`errors.Is(err, context.Canceled)` — **must never retry during graceful shutdown**).

#### G. Mock Mode (`LLM_MODE=mock`)
- Zero HTTP calls; ignores `LLM_BASE_URL` and `LLM_API_KEY`.
- SHA-256 digest of `model + "\x00" + systemContext + "\x00" + renderedPrompt` drives:
  - Deterministic realistic text response (incorporating prompt summary + snippet of `reference_context` if present + `[mock:<8-hex>]`).
  - Deterministic simulated total latency in `[100ms, 300ms]`: `totalMs = 100 + int(sum[0])%201`, split into Phase 1 `ttftDelay = totalDelay / 3` (`33–100ms`) and Phase 2 `totalDelay - ttftDelay`.
  - Both sleeps use `time.NewTimer` + `select { case <-timer.C: case <-ctx.Done(): timer.Stop(); return ..., ctx.Err() }` for instant cancellation responsiveness.
  - Deterministic `prompt_tokens`, `completion_tokens` (via `EstimateTokens`), and `cost_usd` (via `CalculateCost`).

---

### 2.3 Edge Cases Matrix

| # | Feature | Input / Condition | Expected / Observed Behavior |
|---|---|---|---|
| 1 | `LLM_BASE_URL` normalization | `http://localhost:11434/v1/`, `.../v1///`, `.../v1` | Strip all trailing `/` before appending `/chat/completions` -> always `.../v1/chat/completions`. |
| 2 | Local Ollama auth | `LLM_MODE=live`, `LLM_API_KEY=""` | Startup succeeds; outbound HTTP request **omits** `Authorization` header (never sends `Authorization: Bearer `). |
| 3 | Zero `temperature` in `model_config_json` | `{"model": "gpt-4o-mini", "temperature": 0.0}` (`api_test.go:315-318`) | Outbound JSON MUST include `"temperature": 0` (must NOT be dropped by Go `omitempty`). |
| 4 | Omitted `model_config_json` (`{}`) | `runs.model_config_json = '{}'` (`api_test.go:390-393`) | In `mock` mode: defaults `model` to `"mock-model"`, succeeds with `$0.00` cost. In `live` mode: fails fast with permanent non-retryable error (no wasted retries). |
| 5 | `stream: false` inside `model_config_json` | `{"model": "gpt-4o-mini", "stream": false}` | Client forcibly overwrites `"stream": true` and `"stream_options": {"include_usage": true}` so TTFT and usage tracking always work. |
| 6 | Non-object `model_config_json` | `model_config_json = "[]"` or `"123"` (allowed by M1 `json.Valid`) | Fails fast with permanent non-retryable validation error (`model_config_json must be a JSON object`). |
| 7 | `{{.key}}` vs `{{key}}` template syntax | `prompt_template = "Answer clearly: {{.question}}"` (`api_test.go:314,392`) with `{"question": "Hi"}` | Lookup exact key first; if absent and starts with `.`, strip leading `.` and lookup `"question"` -> renders `"Answer clearly: Hi"`. Also handles `{{ key }}` whitespace. |
| 8 | Recursive placeholder injection & `$` signs | `input_json = {"a": "{{b}}", "b": "$100"}`, `template = "{{a}} costs {{b}}"` | Single-pass `ReplaceAllStringFunc` renders `"{{b}} costs $100"` — no recursive expansion of `"{{b}}"` and no `$1` regex backreference corruption. |
| 9 | Diverse JSON types in `input_json` | `{"s":"hi","n":9007199254740993,"f":3.5,"b":true,"z":null,"arr":[1,2],"obj":{"k":"v"}}` | Using `UseNumber()`: `s`->`hi`, `n`->`9007199254740993` (not `9.007e+15`), `f`->`3.5`, `b`->`true`, `z`->`""` (never `<nil>`), `arr`->`[1,2]`, `obj`->`{"k":"v"}`. |
| 10 | Missing template key | `template = "Hello {{missing}}"`, `input_json = {"other": "x"}` | Leaves `{{missing}}` untouched so literal double-braces in prompts/code snippets are not destroyed. |
| 11 | Whitespace-only `reference_context` | `reference_context = nil`, `""`, or `"   \n\t "` | Omit `system` message completely; send only `[user]`. |
| 12 | Role-only first chunk & empty content chunks | Chunk 1: `{"choices":[{"delta":{"role":"assistant","content":""}}]}`, Chunk 2 (after 80ms): `{"choices":[{"delta":{"content":"Hi"}}]}` | `ttft_ms` recorded at Chunk 2 (~80ms), NOT Chunk 1. |
| 13 | Space-only token delta | Chunk: `{"choices":[{"delta":{"content":" "}}]}` | Treated as non-empty content (`len > 0`); triggers TTFT if first and preserves space in `raw_output`. |
| 14 | Final usage chunk with `choices: []` | `data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":8}}` | Does NOT panic on `choices[0]`; captures `prompt_tokens=12`, `completion_tokens=8`. |
| 15 | Large SSE line (>64 KiB) | Single `data: {...}` line of 128 KiB | `bufio.Reader.ReadString('\n')` parses cleanly without hitting `bufio.Scanner`'s 64 KiB `ErrTooLong` limit. |
| 16 | SSE comments, CRLF, BOM, no space after `data:` | `\xEF\xBB\xBF: keep-alive\r\n\r\ndata:{"choices":[...]}\r\n\r\ndata: [DONE]\r\n` | Strips BOM, ignores `: keep-alive` (doesn't trigger TTFT), parses `data:{...}` without space, handles CRLF. |
| 17 | Provider omits `usage` (older Ollama / proxy) | Stream ends with `[DONE]` and `usage == nil` | Fallback: `prompt_tokens = (promptRunes+3)/4` (system+user), `completion_tokens = (outputRunes+3)/4` (`0` if empty output). |
| 18 | Empty completion stream | Stream finishes `[DONE]` with zero non-empty content deltas | `raw_output = ""`, `completion_tokens = 0`, `ttft_ms = latency_ms` (preserves `0 <= ttft_ms <= latency_ms` and avoids bogus 0ms TTFT). |
| 19 | Mid-stream network drop vs clean EOF | Connection drops mid-JSON (`io.ErrUnexpectedEOF`) vs server closes cleanly after `finish_reason` without `[DONE]` | Transport/unexpected EOF -> transient/retryable error; clean EOF after valid chunks -> treated as completed stream. |
| 20 | Mid-stream 200 SSE error event | `HTTP 200` then `data: {"error":{"message":"rate limit","type":"rate_limit_error"}}` | Detected via `chunk.Error != nil`; returned as typed `*APIError` (classified retryable if transient type/code). |
| 21 | Pricing prefix collision | Model `"gpt-4o-mini-2024-07-18"` or `"openai/gpt-4.1-mini-2025-04-14"` | Longest-prefix deterministic matching selects `gpt-4o-mini` (never `gpt-4o`) and `gpt-4.1-mini` (never `gpt-4.1`). |
| 22 | `NUMERIC(12, 8)` precision & overflow | Tiny cost `$0.00000015` or float noise `0.00012000000000000001` | Rounded via `math.Round(cost*1e8)/1e8` -> exact 8 decimals; guard finite and `< 10000.0` to prevent Postgres `22003` overflow. |
| 23 | Shutdown `SIGTERM` during in-flight LLM / backoff | `SIGTERM` received while job is in backoff sleep or active HTTP call | `fetchCtx` cancels immediately (stops pulling new jobs); `jobCtx` remains alive up to 15s grace window so in-flight job finishes DB write & `XACK`. Once 15s expires, `jobCtx` cancels and backoff/mock timers exit immediately without retrying `context.Canceled`. |
| 24 | Redis `XGROUP CREATE` start ID (`"0"` vs `"$"`) | API enqueues jobs BEFORE worker boots for the first time | `XGROUP CREATE ... 0 MKSTREAM` ensures pre-enqueued jobs are delivered; `"$"` would lose them permanently. |
| 25 | Empty dataset (`0` test cases) | `POST /v1/datasets` with `test_cases: []`, then `POST /v1/runs` | `EnqueueEvalJobs` with 0 IDs is a clean no-op. Note: run stays `queued` forever unless `CreateOrGetRun` or API immediately finalizes 0-case runs (documented in Caveats). |
| 26 | Post-commit Redis enqueue failure | `POST /v1/runs` commits DB tx, then Redis is unreachable | Return HTTP 500/503 and log `enqueue_eval_jobs_failed`. Note idempotent replay would see `created == false` (DB row exists); documented in Caveats. |
| 27 | Concurrent workers finalizing last 2 `run_results` | Worker A and Worker B finish last 2 items simultaneously | `SaveRunResult` MUST commit BEFORE `FinalizeRunIfDone` executes (or lock `runs FOR UPDATE`), preventing `READ COMMITTED` snapshot livelock where neither worker sees `remaining == 0`. |
| 28 | Partial vs total run failure | 2 of 3 items `completed`, 1 `failed` vs 3 of 3 `failed` | Partial -> `runs.status = 'completed'`, `completed_at = NOW()`. All failed -> `runs.status = 'failed'`, `completed_at = NOW()`. |
| 29 | Permanent error (`401`/`400`) vs transient (`429`/`503`) | Provider returns `401 Unauthorized` | Fails on attempt 1 (`attempt_count = 1`, zero retries), saves `status = 'failed'`, finalizes run if last item, `XACK`s message. |
| 30 | Reclaimed duplicate job already completed | Previous worker saved DB `completed` then crashed before `XACK`; `XAUTOCLAIM` redelivers after 60s | Worker loads `run_result`, sees `status == "completed"` (or terminal `"failed"`), skips LLM call, runs `FinalizeRunIfDone` (safety), and `XACK`s immediately. |
| 31 | Existing local `.env` missing M2 vars | Milestone 1 `.env` lacks `LLM_MODE` and `WORKER_CONCURRENCY` | `config.Load()` defaults `LLM_MODE="mock"` and `WORKER_CONCURRENCY=5` so existing setups and offline tests work seamlessly. |

---

### 2.4 Concrete File & Line Strategy

#### New Files (`internal/llm/`)
- `internal/llm/client.go`: `Config`, `Message`, `CompletionRequest`, `CompletionResponse`, `Completer` interface, `Client`, `NewClient`, `Complete`, live HTTP execution + `model_config_json` merging.
- `internal/llm/template.go`: `RenderPrompt`, `BuildMessages`, `formatJSONValue`.
- `internal/llm/sse.go`: `parseSSEStream` (`bufio.Reader`), `parseNonStreamingJSONFallback`, chunk structs.
- `internal/llm/pricing.go`: `ModelPricing`, sorted deterministic pricing table, `LookupPricing`, `EstimateTokens`, `CalculateCost`.
- `internal/llm/errors.go`: `APIError`, `IsRetryable`, `parseRetryAfter`, `parseErrorResponse`.
- `internal/llm/mock.go`: `completeMock` (SHA-256 deterministic response, 100–300ms split TTFT/total timer respecting `ctx.Done()`).
- `internal/llm/*_test.go`: Offline unit, boundary, and `httptest.NewServer` streaming/fault-injection tests.

#### Existing Files Requiring Updates (Verified Exact Lines)
- **`internal/config/config.go`**:
  - Lines 16–31 (`Config` struct): add `LLMMode string`, `LLMBaseURL string`, `LLMAPIKey string`, `WorkerConcurrency int`.
  - Lines 36–63 (`Load()`): parse/validate `LLM_MODE` (default `"mock"`, allowed `"live"|"mock"` case-insensitive), `LLM_BASE_URL` (default `"http://localhost:11434/v1"`, validate `http`/`https` URL with host when `live`), `LLM_API_KEY` (trimmed, default `""`, empty allowed in `live`), `WORKER_CONCURRENCY` (default `5`, must parse as integer `>= 1`).
- **`.env.example`**:
  - Lines 21–24: update section to:
    ```dotenv
    # LLM Client & Eval Worker
    LLM_MODE=mock
    LLM_BASE_URL=http://localhost:11434/v1
    LLM_API_KEY=
    WORKER_CONCURRENCY=5
    ```
- **`Makefile`**:
  - Line 1–2: add `run-worker` to `.PHONY: up down migrate run-api run-worker test`.
  - After line 18 (`run-api` target): add:
    ```makefile
    # Run the Redis Streams concurrent eval worker locally.
    run-worker:
    	go run ./cmd/worker
    ```
- **Cross-Component Touchpoints** (covered by peer survey agents, listed here for completeness):
  - `internal/queue/`: producer (`EnqueueEvalJobs`), consumer (`EnsureGroup`, `ReadJobs`, `Ack`, `ReclaimStuckJobs`).
  - `internal/db/queries.go`: worker job load, conditional `running` transition, `run_results` save, atomic `runs` finalization.
  - `internal/api/server.go:36-45,334-338`: wire queue producer from existing `redisClient` and enqueue ONLY in `if created` branch after `CreateOrGetRun` commits.
  - `cmd/worker/main.go`: bounded worker pool, retry loop with backoff+jitter, `XAUTOCLAIM` ticker, 15s graceful shutdown.

---

### 2.5 Test Scenario Matrix

| Layer | Test Suite / Scenario | Key Assertions |
|---|---|---|
| Unit (`internal/llm`) | Template rendering matrix (`{{key}}`, `{{ key }}`, `{{.key}}`, missing key, repeated key, all JSON types, large int `9007199254740993`, `null`->`""`, `$100` value, `{{other}}` value injection, unicode/newlines, non-object JSON error) | Exact rendered string; zero recursive expansion; zero `$` backreference corruption; zero `<nil>`. |
| Unit (`internal/llm`) | System context injection (`nil`, `""`, `"  \n"`, non-empty) | `messages` has length 1 when empty/whitespace, length 2 (`[system, user]`) when non-empty. |
| Unit (`internal/llm`) | Pricing & token fallback (`EstimateTokens` for 0, 1, 4, 5, 100 runes; `CalculateCost` exact/prefix/provider-strip/case-insensitive/Ollama `$0`/unknown `$0`; 100x loop on `gpt-4o-mini-2024-07-18` vs `gpt-4o`) | Deterministic pricing; 8-decimal rounding; zero prefix collisions. |
| Unit (`internal/llm`) | `httptest.NewServer` live SSE streaming (OpenAI format with role-only chunk + delayed content + space tokens + empty `choices:[]` usage chunk + `[DONE]`; Ollama format without `Authorization` header; omitted `usage` fallback; >128 KiB SSE line; comments/CRLF/BOM/`data:{...}`; empty completion; non-SSE JSON fallback) | Exact URL normalization (`.../v1/` -> `.../v1/chat/completions`), `temperature: 0` preserved, `stream: true` & `stream_options.include_usage: true` enforced, `ttft_ms` excludes role-only/comment latency, `ttft_ms <= latency_ms`, fallback token counts match `(runes+3)/4`. |
| Fault Injection (`internal/llm`) | HTTP 429 (integer & HTTP-date `Retry-After`), 500/502/503/504, 408, mid-stream abrupt EOF, timeout vs 400/401/403/404/422, invalid `model_config_json`, missing `model` in live mode, mid-stream `{"error":...}`, parent `context.Canceled` | Exact `IsRetryable` classification & `RetryAfter` parsing; parent cancel is never retryable. |
| Unit (`internal/llm`) | Mock mode (`LLM_MODE=mock`) | Zero network calls, deterministic output/tokens/cost across calls, `100 <= latency_ms <= 350`, `0 < ttft_ms <= latency_ms`, context cancel returns in `< 50ms`, empty `{}` model config succeeds. |
| Unit (`internal/config`) | Defaults & validation (`LLM_MODE`, `LLM_BASE_URL`, `LLM_API_KEY`, `WORKER_CONCURRENCY`) | Defaults `mock`/`http://localhost:11434/v1`/`""`/`5`; rejects invalid mode, `<=0` concurrency, bad live URL; allows empty key in live mode. |
| Integration (`internal/queue` & `internal/api`) | `POST /v1/runs` enqueue on 202 vs 0 enqueue on 200 sequential & 10-way concurrent race; `EnsureGroup` idempotency (`BUSYGROUP`) & `"0"` start; `XAUTOCLAIM` recovery; empty dataset 0-item no-op | `XLEN` / stream entries match `len(run_results)` strictly once; reclaimed pending job redelivered. |
| Integration (`cmd/worker`) | Transient retry (2x 429 then 200 -> `attempt_count=3`, `completed`), transient exhaustion (all 503 -> `failed`), permanent 401 (`attempt_count=1`, no retry -> `failed`), partial failure (`runs.status=completed`), all failed (`runs.status=failed`), duplicate already-completed skip+`XACK`, graceful `SIGTERM` drains in-flight within 15s | DB `run_results` & `runs` states, `attempt_count`, `completed_at`, Redis `XPENDING == 0`. |
| End-to-End (M1+M2) | Full flow in `LLM_MODE=mock`: `POST /v1/projects` -> `POST /v1/datasets` -> `POST /v1/runs` -> worker consumes `tracebench:eval_jobs` -> `GET /v1/runs/{id}` | `runs.status == "completed"`, `completed_at != nil`, all `run_results` `completed` with metrics populated, `cost_usd` scanned cleanly, M3 grading columns remain `null`. |

---

## 3. Caveats

1. **Retry Count Phrasing Ambiguity ("retry transient errors ... up to 3 times")**:
   - `ORIGINAL_REQUEST.md:28` states: *"retry transient errors (429, 5xx, network/timeout) up to 3 times with exponential backoff + jitter (incrementing attempt_count)"*.
   - **Interpretation A (literal retries)**: 1 initial attempt + up to 3 retries = **4 max total attempts** (`attempt_count <= 4`).
   - **Interpretation B (total attempts)**: **3 max total attempts** (1 initial + 2 retries, `attempt_count <= 3`).
   - **Recommendation**: Clarify and fix one explicit constant in the implementation plan (`maxRetries = 3` -> up to 4 total attempts matches the English phrase *"retry ... up to 3 times"* literally; either way, document the exact constant in code and tests so unit assertions agree).
2. **`raw_output` on `failed` `run_results`**:
   - `migrations/001_init.sql:58-75` has no `error_message` column. Leaving `raw_output` as `NULL` on `status = 'failed'` (and logging error details via structured `slog` JSON) prevents Milestone 3 deterministic graders from mistaking an error string for model output.
3. **Empty Dataset Runs (`test_cases: []`)**:
   - Milestone 1 permits datasets with 0 test cases; `POST /v1/runs` creates `runs.status = 'queued'` with 0 `run_results`. Because 0 jobs are enqueued, the run would remain `queued` indefinitely unless `CreateOrGetRun` immediately marks 0-case runs `completed` (`completed_at = NOW()`). This is a subtle edge case worth deciding explicitly in planning (note: existing `api_test.go` always uses 3 test cases, so it won't break existing tests).
4. **Post-Commit Enqueue Failure Window**:
   - Because `ORIGINAL_REQUEST.md:10` requires enqueueing *after* `tx.Commit()` (avoiding holding DB transactions open across Redis I/O), a Redis failure between DB commit and `XADD` leaves a committed `queued` run whose `Idempotency-Key` replay returns `200 OK` without re-enqueueing. Without a transactional outbox (overkill for M2), returning `500`/`503` and logging `enqueue_eval_jobs_failed` with `run_id` is the clean Milestone 2 behavior.
5. **Reasoning-Model Delta Fields**:
   - Some local Ollama thinking models (e.g., `deepseek-r1`, `qwen3`) emit `delta.reasoning` or `delta.reasoning_content` prior to `delta.content`. Per `ORIGINAL_REQUEST.md:22`, `ttft_ms` and `raw_output` strictly track `delta.content`.
6. **External Pricing Drift**:
   - Cloud LLM token pricing changes periodically; prices documented above were verified via web search as of December 2026 (`gpt-3.5-turbo` and `gemini-2.0-flash` are legacy/historical reference rates kept for backwards compatibility in benchmarks).
7. **Read-Only Scope**:
   - No repository files were modified, and live PostgreSQL/Redis services were not mutated during this survey.

---

## 4. Conclusion

Milestone 2 is fully specified across all 24 features and 31 edge cases with zero schema migrations needed (`migrations/001_init.sql` already includes every column and index required). The existing Milestone 1 codebase contains several high-impact implementation constraints that directly shape Milestone 2:
1. **`api_test.go` compatibility**: existing tests use `{{.question}}`, explicit zero `temperature: 0.0`, and omitted `{}` `model_config_json` — `internal/llm` must preserve `0.0` floats, support `{{key}}`/`{{ key }}`/`{{.key}}` via single-pass `ReplaceAllStringFunc`, and handle empty `model_config_json` gracefully in mock mode.
2. **Streaming SSE rigor**: `internal/llm` must use `bufio.Reader` (avoiding `bufio.Scanner`'s 64 KiB cap), streaming-safe transport timeouts, optional `Authorization` header (for Ollama), empty `choices: []` final usage chunk support, `ttft_ms` gated strictly on first non-empty `delta.content`, `(runes+3)/4` fallback token estimation, deterministic longest-prefix pricing rounded to `NUMERIC(12, 8)`, and strict separation of retryable errors vs parent `context.Canceled`.
3. **Worker/Queue correctness**: Redis group creation must start at `"0"` (not `"$"`), `SaveRunResult` must commit before `FinalizeRunIfDone` to prevent `READ COMMITTED` snapshot livelock, concurrency permits must bound pre-fetching, and graceful 15s shutdown must separate `fetchCtx` from `jobCtx`.

The specification is ready to hand off to the Milestone 2 planning and implementation team.

---

## 5. Verification Method

To independently verify every observation and constraint in this report:
1. **Verify authoritative requirements**:
   - Inspect `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/ORIGINAL_REQUEST.md` (lines 1–35) and `/home/antigravity/AIlord1501/tracebench/SPEC.md` (lines 1–55).
2. **Verify Milestone 1 schema & code constraints**:
   - `migrations/001_init.sql` (lines 27–75, 95–100) — confirm all M2 columns (`raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd NUMERIC(12,8)`, `status`, `attempt_count`, `runs.completed_at`) exist and no `error_message` column exists.
   - `internal/api/server.go` (lines 36–45, 207–239, 303–339) — confirm `NewServer` receives `*redis.Client`, `input_json`/`model_config_json` validation scope, and `if created` post-commit branch.
   - `internal/api/api_test.go` (lines 280–293, 314–318, 390–393) — confirm `{{.question}}`, `temperature: 0.0`, and omitted `model_config_json`.
   - `internal/config/config.go` (lines 16–63), `.env.example` (lines 21–24), `Makefile` (lines 1–23).
3. **Verify library signatures & numeric encoding**:
   ```bash
   cd /home/antigravity/AIlord1501/tracebench
   go doc github.com/redis/go-redis/v9.Client.XGroupCreateMkStream
   go doc github.com/redis/go-redis/v9.Client.XAutoClaim
   go doc github.com/redis/go-redis/v9.Client.XReadGroup
   go doc github.com/redis/go-redis/v9.Client.XAdd
   go doc github.com/redis/go-redis/v9.Client.XAck
   ```
4. **Verify workspace remained read-only**:
   ```bash
   git -C /home/antigravity/AIlord1501/tracebench status --short
   ```
   (Only untracked `.agents/` directory should appear.)
5. **Post-implementation verification commands** (for Milestone 2 implementers/verifiers):
   ```bash
   go test -v -race ./internal/llm/... ./internal/config/...
   make up && make migrate && make test
   ```
6. **Invalidation conditions**:
   - Any schema change adding columns (e.g., `error_message`) or SQL `CHECK` constraints in a new migration.
   - Any change to `ORIGINAL_REQUEST.md` modifying stream/group names, retry semantics, or mock latency bounds.
