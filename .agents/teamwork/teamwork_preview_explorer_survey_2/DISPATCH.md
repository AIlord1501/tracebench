## 2026-12-27T14:14:36Z

You are `teamwork_preview_explorer_survey_2`, a read-only Explorer performing Step 0 Survey for TraceBench Milestone 2 focusing on Queue, Worker Pool, and Concurrency/Reliability Architecture.

Working directory (project root): `/home/antigravity/AIlord1501/tracebench`
Your state folder (metadata only — write `progress.md` and `handoff.md` here, never source/tests/data): `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/teamwork_preview_explorer_survey_2`
Original User Request (MUST read FIRST, verbatim): `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/ORIGINAL_REQUEST.md`
Project Specification: `/home/antigravity/AIlord1501/tracebench/SPEC.md`

## Objective
Analyze the existing codebase and Milestone 2 requirements to produce a complete architectural & implementation strategy for `internal/queue`, `cmd/worker/main.go`, and the supporting `internal/db` / `internal/api` / `internal/config` changes.

## Scope & Instructions
1. FIRST read `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/ORIGINAL_REQUEST.md` and `/home/antigravity/AIlord1501/tracebench/SPEC.md`.
2. Inspect the relevant existing codebase (`go.mod`, `migrations/001_init.sql`, `internal/db/`, `internal/api/`, `internal/config/`, `cmd/api/main.go`, `Makefile`, `.env.example`) to ground every design detail in exact existing types, SQL schema, and `go-redis/v9` / `pgx/v5` versions.
3. Produce detailed design & file/line implementation strategy covering:
   - **`internal/queue` (Redis Streams producer & consumer)**:
     - `EnqueueEvalJobs` pushing one message per `run_result_id` onto stream `tracebench:eval_jobs` (fields: `run_id`, `run_result_id`) using a Redis pipeline.
     - `POST /v1/runs` enqueueing ONLY when a brand-new run is created (HTTP 202, NEVER on 200 idempotent replays), strictly AFTER `tx.Commit()` succeeds; how enqueue errors should be handled/logged/surfaced, and how API handler tests should inject/mock or test the producer cleanly.
     - Consumer helper: creating consumer group `eval-workers` (`XGROUP CREATE ... MKSTREAM`, ignoring `BUSYGROUP`), reading with `XREADGROUP`, acknowledging with `XACK`, and periodically reclaiming stuck pending jobs with `XAUTOCLAIM` (idle > 60s). Verify exact `go-redis/v9` method signatures (`XGroupCreateMkStream`, `XReadGroup`, `XAck`, `XAutoClaim`) in the installed module version.
   - **`cmd/worker/main.go` (Concurrent Worker Pool)**:
     - Bounded worker pool (`WORKER_CONCURRENCY`, default 5) with structured `slog` JSON logging.
     - Job lifecycle: load run + test_case + run_result (skip & XACK if already `completed` — also analyze what if `failed` or missing/malformed message?), set `runs.status` to `running` if still `queued` (atomic conditional UPDATE, race-safe), call `internal/llm`, retry transient errors (429, 5xx, network/timeout) up to 3 times with exponential backoff + jitter (clarify exact `attempt_count` increments and total attempts vs retries, plus non-retryable 4xx handling), save `raw_output`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `cost_usd`, `attempt_count`, and `status` (`completed` or `failed`) to `run_results`.
     - Run completion check: after updating a `run_result`, check if any `pending`/`running` items remain for `run_id`; if zero remain, update `runs.status` to `completed` (or `failed` if all items failed) and set `completed_at = NOW()`. Analyze race conditions when multiple workers finish the last items of the same run concurrently!
     - Graceful `SIGTERM`/`SIGINT` shutdown: stop pulling new jobs, wait up to 15s for in-flight goroutines to finish and XACK, then exit cleanly (including context handling so in-flight DB updates + XACK can complete within the 15s grace period rather than immediately failing with canceled context!).
   - Clean package boundaries & testability (e.g. putting core worker logic in an internal package or testable `cmd/worker` functions with interfaces for queue/store/llm so unit tests + real Redis/Postgres integration tests both work).
4. Include a Feature Inventory list of all queue & worker features, constraints, edge cases, and module dependencies.

## Boundaries
- READ-ONLY: Do NOT modify any source, test, or config files in the repository.
- Do NOT design grading engine (`internal/grader`) or frontend (`/web`).

## Output & Completion Criteria
Write a self-contained `handoff.md` in `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/teamwork_preview_explorer_survey_2/handoff.md` and send a concise completion message to your caller with key highlights and the path to `handoff.md`.

## 2026-12-27T14:20:12Z

**Context**: Heartbeat status check for Step 0 Survey (`explorer_survey_2`).
**Content**: Checking in on your progress on the Queue & Worker Architecture survey.
**Action**: Reply briefly with your current status or complete and send your `handoff.md` path when ready.
