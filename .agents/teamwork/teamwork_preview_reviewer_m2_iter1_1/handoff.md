# Milestone 2 Primary Full-Suite Review & Adversarial Challenge Report (`teamwork_preview_reviewer_m2_iter1_1`)

**Handoff Type:** Hard (Task Complete)  
**Timestamp:** 2026-12-27T14:50:44Z  
**Repository:** `/home/antigravity/AIlord1501/tracebench`  
**Role:** Primary Full-Suite Reviewer & Adversarial Critic (Iteration 1 Verification Wave)

---

## Review Summary

Verdict: REQUEST_CHANGES

**Overall risk assessment:** MEDIUM (1 confirmed Major data-consistency bug under `XAUTOCLAIM` concurrent redelivery; zero integrity violations; all builds and existing tests pass under `-race`; overall code quality, architecture, test coverage, and scope discipline are strong).

---

## 1. Observation

### 1.1 Independent Full-Suite Verification Commands & Verbatim Results
All commands were executed read-only against `/home/antigravity/AIlord1501/tracebench` with live PostgreSQL 16 (`tracebench-postgres-1`) and Redis 7 (`tracebench-redis-1`, `REDIS_DB=0`):

1. **Pre-test cleanliness baseline:**
   - `docker exec tracebench-redis-1 redis-cli DBSIZE` -> `0`
   - `docker exec tracebench-postgres-1 psql -U tracebench -d tracebench -c "SELECT 'projects' AS tbl, COUNT(*) FROM projects UNION ALL SELECT 'datasets', COUNT(*) FROM datasets UNION ALL SELECT 'runs', COUNT(*) FROM runs UNION ALL SELECT 'run_results', COUNT(*) FROM run_results;"`:
     ```text
          tbl     | count 
     -------------+-------
      projects    |     2
      datasets    |     1
      runs        |     1
      run_results |     2
     (4 rows)
     ```
2. **Formatting & static analysis:**
   - `gofmt -l cmd/ internal/` -> exit `0` (empty output)
   - `go vet ./...` -> exit `0` (empty output)
3. **Binary builds (staged in `chmod 700` temp probe dir and deleted immediately):**
   - `go build -o "$PROBE_DIR/api" ./cmd/api` -> exit `0` (`19,282,660` bytes)
   - `go build -o "$PROBE_DIR/worker" ./cmd/worker` -> exit `0` (`19,365,957` bytes)
4. **`make test` (`go test -v -race ./...`):** -> exit `0` (all tests passed; initial cached run followed by uncached runs below).
5. **Uncached full verbose & summary race runs:**
   - `go test -count=1 -v -race ./...` -> exit `0`
   - `go test -count=1 -v -race ./cmd/worker ./internal/api` -> exit `0` (all subtests PASS: `TestWorkerConcurrencyCap`, `TestWorkerIdempotencyMissingMalformedAndPanicRecovery`, `TestWorkerRetriesExhaustionPermanentAndDBFailure`, `TestWorkerPeriodicReclaimLoopAndEmptyCursorCap`, `TestWorkerGracefulShutdown/{3 subtests}`, `TestMilestone2EndToEnd/{mock_mode_full_pipeline_and_xautoclaim_recovery,live_sse_retries_partial_all_failed_and_reclaim}`, `TestMilestone1EndToEnd/{7 subtests}`, `TestCreateRunEnqueueFailureReturns503`)
   - `go test -count=1 -race ./...`:
     ```text
     ?   	github.com/AIlord1501/tracebench/cmd/api	[no test files]
     ok  	github.com/AIlord1501/tracebench/cmd/worker	2.621s
     ok  	github.com/AIlord1501/tracebench/internal/api	1.445s
     ok  	github.com/AIlord1501/tracebench/internal/config	1.057s
     ok  	github.com/AIlord1501/tracebench/internal/db	1.465s
     ok  	github.com/AIlord1501/tracebench/internal/llm	1.540s
     ok  	github.com/AIlord1501/tracebench/internal/queue	1.557s
     ```
6. **Live compiled `cmd/worker` `SIGTERM` graceful shutdown smoke test (isolated on `REDIS_DB=1`):**
   ```text
   Sending SIGTERM to PID 77987 at 2026-12-27T14:49:11.268Z
   Worker exited with code 0 at 2026-12-27T14:49:12.500Z
   {"time":"2026-12-27T14:49:10.682402004Z","level":"INFO","msg":"worker_starting","concurrency":5,"llm_mode":"mock","stream":"tracebench:eval_jobs","group":"eval-workers","consumer":"worker-devbox-77987-76994df7"}
   {"time":"2026-12-27T14:49:12.491663609Z","level":"INFO","msg":"worker_draining_inflight","shutdown_timeout":"15s"}
   {"time":"2026-12-27T14:49:12.491740208Z","level":"INFO","msg":"worker_stopped"}
   ```
7. **Live Redis 7 `XAUTOCLAIM` self-reclaim probe (`REDIS_DB=1`, test key deleted immediately):**
   - `XREADGROUP GROUP g w1 COUNT 1 STREAMS tracebench:probe:selfreclaim ">"` delivered `1798382882933-0` to `w1`.
   - After `150ms`, `XAUTOCLAIM tracebench:probe:selfreclaim g w1 100 0-0 COUNT 1` by the **same** consumer `w1` returned `1798382882933-0` back to `w1`.
8. **Post-test cleanliness & scope compliance checks:**
   - `docker exec tracebench-redis-1 redis-cli -n 0 DBSIZE` -> `0`
   - Post-test Postgres counts unchanged (`projects=2, datasets=1, runs=1, run_results=2`).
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
   - `grep -rn -E '(grader|PubSub|Publish|Subscribe|TODO|FIXME|HACK|XXX)' cmd/ internal/` -> only one comment line (`internal/db/worker_queries.go:186`).
   - `go.mod`, `go.sum`, `migrations/001_init.sql` unmodified; no `internal/grader/`, no Pub/Sub SSE, no `/web/`, no non-metadata files in `.agents/teamwork/`.

### 1.2 Direct Code Observations Supporting Findings
- `internal/db/worker_queries.go:130-136` (`IncrementRunResultAttempt`): treats both `'completed'` and `'failed'` as terminal (`WHERE id = $1 AND status NOT IN ('completed', 'failed')`).
- `cmd/worker/worker.go:412` (`processJob`): treats both `'completed'` and `'failed'` as terminal (`if execCtx.RunResult.Status == "completed" || execCtx.RunResult.Status == "failed"`).
- `internal/db/worker_queries.go:215-228` (`CompleteRunResult`): only excludes `'completed'` (`WHERE id = $1 AND run_id = $10 AND status <> 'completed'`) and sets `attempt_count = $9` unconditionally.
- `internal/db/worker_queries.go:290-296` (`finalizeRunInTx`): returns early without updating `runs` when `currentRunStatus != "queued" && currentRunStatus != "running"`.
- `cmd/worker/worker.go:23,32` & `internal/queue/stream.go:26`: `DefaultMaxRetries = 3` (4 attempts) × `DefaultAttemptTimeout = 45s` = `180s` (+ backoff), exceeding `DefaultReclaimMinIdle = 60s`. `cmd/worker/worker.go` tracks no in-process `inFlight` job set.
- `internal/db/worker_queries.go:44,193`: `maxCostUSDExclusive = 10000.0` allows unrounded float values in `[9999.999999995, 10000.0)` which round to `10000.00000000` and overflow Postgres `NUMERIC(12, 8)`.
- `internal/config/config.go:115` & `internal/llm/client.go:278`: URL validation checks `strings.TrimSpace(u.Host) == ""` rather than `u.Hostname() == ""` (accepting port-only URLs such as `http://:11434/v1`).
- `internal/llm/errors.go:193-198`: `parseRetryAfter` casts `secs * float64(time.Second)` directly to `time.Duration` (`int64`) without overflow guarding; values `> ~9.22e9` seconds overflow to negative `time.Duration`.
- `internal/llm/sse.go:195-205` & `internal/llm/client.go:181-183`: early return on `data: [DONE]` closes `resp.Body` before reading trailing `\r\n` / chunk terminator (preventing HTTP/1.1 keep-alive reuse, though avoiding hangs on non-closing servers); multi-line `data:` re-runs `json.Valid` on accumulated `dataBuf` per line.
- `cmd/worker/worker.go:441-465,493-525`: `MaxTotalAttempts` is checked once before entering the retry loop rather than per attempt, allowing cumulative attempts up to `maxTotalAttempts + maxRetries` (e.g., `13` when entering at `9`).

---

## Findings

### [Major] Finding 1: `CompleteRunResult` permits terminal `'failed'` overwrite and `attempt_count` regression under concurrent `XAUTOCLAIM` redelivery (corrupting `runs.status` invariant)

- **What:** `CompleteRunResult` updates `run_results` with `WHERE id = $1 AND run_id = $10 AND status <> 'completed'` and `attempt_count = $9`. When two workers (or two goroutines in the same worker after `XAUTOCLAIM` self-reclaim) concurrently execute the same `run_result_id`, a slower attempt finishing after the row has already been marked `'failed'` (and its parent `runs` row finalized as `'failed'`) overwrites `run_results.status` back to `'completed'` and regresses `attempt_count` downward, while `runs.status` remains `'failed'` permanently. Even when neither has failed yet, a slower earlier attempt (`attemptCount = 1`) finishing after a concurrent attempt incremented `attempt_count` to `2` overwrites `attempt_count` back to `1`.
- **Where:**
  - `internal/db/worker_queries.go:215-228` (`CompleteRunResult`)
  - `internal/db/worker_queries.go:290-296` (`finalizeRunInTx`)
  - `cmd/worker/worker.go:23,32,279-306` (`DefaultAttemptTimeout = 45s` × 4 attempts = `180s` > `DefaultReclaimMinIdle = 60s`, with no in-process in-flight dedup against Redis `XAUTOCLAIM` self-reclaim)
- **Why:**
  1. We verified live on `tracebench-redis-1` that Redis 7 `XAUTOCLAIM` reclaims pending entries owned by the **calling consumer itself** once PEL idle time exceeds `60s`.
  2. Under default settings (`DefaultAttemptTimeout = 45s`, `DefaultMaxRetries = 3`, `DefaultReclaimMinIdle = 60s`), a single job experiencing 1 timeout (45s) + retry attempt 2 (>15s) legitimately exceeds 60s, causing `XAUTOCLAIM` to launch a concurrent duplicate execution even in a single-worker deployment (and in multi-worker deployments whenever any job spans >60s).
  3. `IncrementRunResultAttempt` (`worker_queries.go:135`) and `processJob` (`worker.go:412`) already treat **both** `'completed'` and `'failed'` as terminal, and `finalizeRunInTx` (`worker_queries.go:291`) refuses to modify an already-finalized `'failed'` run. Leaving `CompleteRunResult` with only `status <> 'completed'` creates a direct split-brain inconsistency in PostgreSQL: `runs.status = 'failed'` (with `completed_at` set) while 100% of its `run_results` are `status = 'completed'`, directly violating `ORIGINAL_REQUEST.md` line 30 ("update `runs.status` to `completed` (or `failed` if all items failed)") and breaking monotonic `attempt_count`.
- **Suggestion:**
  1. **(Required)** In `internal/db/worker_queries.go:215-228`, guard both terminal statuses and preserve monotonic `attempt_count`:
     ```sql
     UPDATE run_results
     SET raw_output        = $2,
         latency_ms        = $3,
         ttft_ms           = $4,
         prompt_tokens     = $5,
         completion_tokens = $6,
         cost_usd          = $7,
         status            = $8,
         attempt_count     = GREATEST(attempt_count, $9)
     WHERE id = $1
       AND run_id = $10
       AND status NOT IN ('completed', 'failed')
     ```
     (Consider also exposing/checking `RowsAffected() > 0` or documenting no-op behavior when already terminal.)
  2. **(Recommended)** Add a regression test in `internal/db/worker_queries_test.go` verifying that:
     - `CompleteRunResult(status='completed', attempt=1)` after `CompleteRunResult(status='failed', attempt=3)` does **not** mutate the `'failed'` row or regress `attempt_count`, keeping `runs.status` and `run_results.status` consistent.
     - `CompleteRunResult(status='completed', attempt=1)` after `IncrementRunResultAttempt` raised `attempt_count` to `2` preserves `attempt_count = 2`.
  3. **(Recommended defense-in-depth)** In `cmd/worker/worker.go`, track an in-process set of active `inFlight` `run_result_id`s (or `MessageID`s) so if `XAUTOCLAIM` self-reclaims a message already executing inside the same worker process, the worker skips spawning a duplicate goroutine (without XACKing it) and avoids doubling LLM API spend.

---

### [Minor] Finding 2: `NUMERIC(12, 8)` upper-bound check allows float64 rounding overflow in `[9999.999999995, 10000.0)`

- **What:** `maxCostUSDExclusive = 10000.0` accepts values such as `9999.999999996`, which PostgreSQL rounds half-away-from-zero to `10000.00000000` and rejects with SQLSTATE `22003` (`numeric field overflow`).
- **Where:** `internal/db/worker_queries.go:44,193`
- **Why:** Minor validation gap for direct callers passing unrounded `float64` values near the upper limit (`llm.CalculateCostUSD` already rounds to 8 decimals, so `9999.999999995` rounds to `10000.0` before DB validation).
- **Suggestion:** Validate `math.Round(*costUSD*1e8)/1e8 >= maxCostUSDExclusive` (or `const maxCostUSD = 9999.99999999` with `*costUSD > maxCostUSD`).

### [Minor] Finding 3: Live `LLM_BASE_URL` validation checks `u.Host` instead of `u.Hostname()`

- **What:** `validateHTTPURL` and `validateBaseURL` check `strings.TrimSpace(u.Host) == ""`, which accepts port-only URLs like `http://:11434/v1` (where `u.Host == ":11434"` but `u.Hostname() == ""`).
- **Where:** `internal/config/config.go:115`, `internal/llm/client.go:278`
- **Why:** Misconfigured env vars with an empty hostname pass startup validation and fail later at request time.
- **Suggestion:** Check `strings.TrimSpace(u.Hostname()) == ""` in both validators.

### [Minor] Finding 4: `parseRetryAfter` overflows `int64` (`time.Duration`) on extreme numeric `Retry-After` headers

- **What:** `time.Duration(secs * float64(time.Second))` wraps to negative `math.MinInt64` when `secs > ~9.22e9`, causing `RetryAfter(err)` to return `(0, false)` instead of capping at `maxBackoff`.
- **Where:** `internal/llm/errors.go:193-198`
- **Why:** Does not panic or hang (worker safely falls back to exponential backoff), but loses the intended `maxBackoff` cap on pathological headers.
- **Suggestion:** Clamp `secs` (e.g., `if secs > 86400 { return 24 * time.Hour }`) before converting to `time.Duration`.

### [Minor] Finding 5: Early `[DONE]` return prevents HTTP/1.1 keep-alive connection reuse; multi-line `data:` re-validates JSON per line

- **What:** (a) Returning immediately on `data: [DONE]` in `parseSSEStream` leaves the trailing `\r\n` and HTTP chunked terminator unread when `resp.Body.Close()` runs, causing Go's HTTP/1.1 transport to close the TCP/TLS connection instead of returning it to `MaxIdleConnsPerHost: 20`. (b) Buffering multi-line `data:` lines calls `json.Valid([]byte(dataBuf.String()))` on every `data:` line (O(N) for standard 1-line OpenAI chunks, O(L·N) for pathological thousands-of-lines split JSON events up to the 32 MiB guard).
- **Where:** `internal/llm/sse.go:195-205`, `internal/llm/client.go:181-183`
- **Why:** Pure efficiency/latency observations; no leaks or memory bugs (closing unread `resp.Body` is a deliberate safety tradeoff against buggy servers that never close the connection after `[DONE]`).
- **Suggestion:** Optional: only note/keep as-is unless high-throughput live TLS handshakes become a bottleneck; for multi-line SSE, dispatching on blank line (or only running `json.Valid` when the current line ends with `}` or `]`) eliminates pathological quadratic scanning without hurting TTFT.

### [Minor] Finding 6: `MaxTotalAttempts` checked once before retry loop rather than inside loop

- **What:** A job reclaimed with `attempt_count = 9` (`< DefaultMaxTotalAttempts = 10`) can still run all 4 attempts in the retry loop, reaching `attempt_count = 13`.
- **Where:** `cmd/worker/worker.go:441-465,493-525`
- **Why:** Still safely bounded at `maxTotalAttempts + maxRetries` (prevents infinite crash loops), just slightly exceeds the configured constant.
- **Suggestion:** Optional: also break out of the retry loop if `attemptCount >= w.maxTotalAttempts`.

---

## Verified Claims

| Claim / Requirement | Verification Method | Result |
|---|---|---|
| `EnqueueEvalJobs` pushes 1 entry per `run_result_id` (`run_id`, `run_result_id`) onto `tracebench:eval_jobs` via Redis pipeline | Code inspection (`internal/queue/{stream.go,producer.go}`) + `go test -count=1 -v -race ./internal/queue` (incl. 1005-item chunked pipeline test) | **PASS** |
| `POST /v1/runs` enqueues strictly on HTTP 202 brand-new runs after `tx.Commit()`, never on 200 sequential/concurrent replays, returns 503 on enqueue failure | Code inspection (`internal/api/server.go:345-393`, `internal/db/queries.go:324-349`) + `go test -count=1 -v -race ./internal/api` | **PASS** |
| Consumer creates group `eval-workers` (`XGROUP CREATE ... 0 MKSTREAM`, ignoring `BUSYGROUP`), reads `XREADGROUP` with finite `Block > 0`, acks `XACK`, reclaims `XAUTOCLAIM` (`idle > 60s`), detects `NOGROUP` | Code inspection (`internal/queue/{stream.go,consumer.go}`) + `go test -count=1 -v -race ./internal/queue` + `go-redis/v9` `XAutoClaimCmd` inspection | **PASS** |
| `internal/llm` OpenAI-compatible client (`mock` deterministic 100–300ms offline + `live` Ollama/cloud SSE, `{{key}}`/`{{.key}}` single-pass template, system `reference_context`, exact `ttft_ms`/`latency_ms`, `stream_options.include_usage` + ~4 chars/token fallback, pricing map, retryable/permanent classification + `Retry-After`) | Code inspection (`internal/llm/*.go`) + `go test -count=1 -v -race ./internal/llm` | **PASS** |
| Worker pool (`WORKER_CONCURRENCY` default 5, JSON `slog`, load+skip terminal, `MarkRunRunning`, up to 3 retries with exp backoff + jitter via `math/rand/v2`, save all fields, panic recovery, periodic `XAUTOCLAIM`, 15s graceful `SIGTERM`/`SIGINT` drain) | Code inspection (`cmd/worker/{main.go,worker.go}`) + `go test -count=1 -v -race ./cmd/worker` + live compiled binary `SIGTERM` smoke test (`exit 0`) | **PASS** |
| Race-free `CompleteRunResult` & run finalization (`runs -> run_results` lock order, `completed` vs `failed` if all failed, `completed_at = NOW()`, M3 grading columns untouched) | Code inspection (`internal/db/worker_queries.go`) + `go test -count=1 -v -race ./internal/db` + adversarial reclaim-race analysis | **FAIL (Partial — Finding 1)** — 12-way normal completion race is safe, but terminal `'failed'` overwrite & `attempt_count` regression under `XAUTOCLAIM` concurrent redelivery is unprotected |
| `Makefile` (`run-worker`) and `.env.example` (`LLM_MODE=mock`, `LLM_BASE_URL`, `LLM_API_KEY`, `WORKER_CONCURRENCY=5`) + `internal/config` validation | Direct file inspection + `go test -count=1 -v -race ./internal/config` | **PASS** |
| Integrity & Scope Compliance (no hardcoded outputs/facades, no `internal/grader`, no Pub/Sub SSE, no `/web`, no new migrations, no `go.mod` changes, zero API key logging, zero leftover DB 0 keys/Postgres rows) | Full code audit, `grep`, `git status --short`, `git diff`, `DBSIZE`, Postgres row counts before/after tests | **PASS** |

---

## Adversarial Challenge Summary

### [High] Challenge 1: Concurrent `XAUTOCLAIM` Redelivery (Including Single-Worker Self-Reclaim)
- **Assumption challenged:** A `run_results` row that fails is never concurrently overwritten by a slower in-flight duplicate worker, and `CompleteRunResult`'s `WHERE status <> 'completed'` suffices for terminal idempotency.
- **Attack scenario:** `DefaultAttemptTimeout` (`45s`) × 4 attempts (`180s`) exceeds `DefaultReclaimMinIdle` (`60s`). When attempt 1 times out at `45s` and attempt 2 runs >15s, Redis 7 `XAUTOCLAIM` reclaims the message (verified live even for the *same* consumer `w1`). The duplicate attempt fails (`status='failed'`, `attempt_count=3`) and finalizes `runs.status='failed'`. The original slow attempt then succeeds and executes `CompleteRunResult(status='completed', attempt_count=2)` — matching `status <> 'completed'`, flipping `run_results` to `'completed'` and regressing `attempt_count` to `2` while `runs.status` remains `'failed'` permanently.
- **Blast radius:** Permanent PostgreSQL state corruption (`runs.status = 'failed'` contradicting 100% `'completed'` `run_results`) and regressed `attempt_count` telemetry, plus wasted duplicate LLM API calls on slow/retrying jobs.
- **Mitigation:** Fix `CompleteRunResult` SQL to `WHERE id = $1 AND run_id = $10 AND status NOT IN ('completed', 'failed')` with `attempt_count = GREATEST(attempt_count, $9)` (Required — Finding 1), and optionally add in-process `inFlight` tracking in `cmd/worker/worker.go` to skip self-reclaimed duplicates.

### [Low] Challenge 2: Hostile/Pathological Provider Inputs (`Retry-After`, Port-Only URLs, Multi-line SSE, `NUMERIC(12,8)` Boundary)
- **Assumption challenged:** Providers always send bounded `Retry-After` integers, well-formed hostnames, 1-line SSE JSON payloads, and pre-rounded `cost_usd`.
- **Attack scenario:** `Retry-After: 1e18` overflows `time.Duration` to negative; `LLM_BASE_URL=http://:11434/v1` passes `u.Host != ""`; multi-line split JSON SSE triggers quadratic `json.Valid`; unrounded `9999.999999996` overflows Postgres `NUMERIC(12,8)`.
- **Blast radius:** Low — no panics, crashes, OOMs, or deadlocks (32 MiB SSE cap, 16 KiB error cap, and `maxBackoff` guard all hold).
- **Mitigation:** Minor hardening suggestions listed in Findings 2–5.

---

## 2. Logic Chain

1. Independent execution of `gofmt`, `go vet`, `go build`, `make test`, `go test -count=1 -v -race ./...`, compiled worker `SIGTERM` smoke test, `DBSIZE`, and Postgres row-count checks confirms all existing Milestone 1 and Milestone 2 unit, integration, concurrency, and E2E tests pass cleanly with zero race detections and zero leftover artifacts (Observation 1.1).
2. Full line-by-line review of all 5 modified and 17 created files confirms genuine implementation of all 24 `PROJECT.md` Feature Inventory items, clean error/timeout/timer handling, zero API key leakage, zero SQL injection, strict Milestone 2 scope compliance, and zero integrity violations (Observations 1.1–1.2).
3. However, tracing the interaction between `DefaultAttemptTimeout = 45s` (`cmd/worker/worker.go:32`), `DefaultMaxRetries = 3` (`worker.go:23`), `DefaultReclaimMinIdle = 60s` (`internal/queue/stream.go:26`), Redis 7's `XAUTOCLAIM` self-reclaim behavior (Observation 1.1.7), `finalizeRunInTx` (`internal/db/worker_queries.go:291`), and `CompleteRunResult` (`worker_queries.go:215-228`) proves a concrete concurrent-redelivery bug: `CompleteRunResult` permits overwriting terminal `'failed'` rows and regressing `attempt_count` after `runs` has finalized as `'failed'` (Observation 1.2, Finding 1).
4. Because this violates the `runs.status` / `run_results.status` consistency invariant and is reachable under default configuration with a small, low-risk SQL fix + regression test, the objective verdict is `REQUEST_CHANGES`.

---

## 3. Caveats

1. `PROJECT.md` Feature #11 originally specified `WHERE status <> 'completed'` in `CompleteRunResult`; the worker faithfully implemented that line, while also correctly making `IncrementRunResultAttempt`, `processJob`, and `finalizeRunInTx` treat `'failed'` as terminal. Tightening `CompleteRunResult` to `AND status NOT IN ('completed', 'failed')` + `attempt_count = GREATEST(attempt_count, $9)` resolves the internal state-machine contradiction cleanly without breaking any contract or test.
2. During our live `cmd/worker` `SIGTERM` smoke test on isolated `REDIS_DB=1`, another concurrent verification agent appeared to exercise `REDIS_DB=1` simultaneously; `REDIS_DB=0` remained completely untouched (`DBSIZE = 0`) throughout.

---

## 4. Conclusion

**Verdict: REQUEST_CHANGES**

Milestone 2 is nearly ready for approval: the architecture, streaming SSE client, Redis Streams producer/consumer, bounded semaphore worker pool, graceful shutdown, config/Makefile/`.env.example`, scope discipline, and test suite are thorough and pass 100% under `-race` with zero integrity violations.

Before approval, please address **Finding 1 (Major)**:
1. Update `CompleteRunResult` in `internal/db/worker_queries.go:215-228` to guard `AND status NOT IN ('completed', 'failed')` and preserve monotonic `attempt_count = GREATEST(attempt_count, $9)`.
2. Add a regression test in `internal/db/worker_queries_test.go` covering late completion after `'failed'` finalization and monotonic `attempt_count` preservation.
3. *(Recommended)* Add in-process `inFlight` deduplication in `cmd/worker/worker.go` against `XAUTOCLAIM` self-reclaim of active jobs, and consider the Minor hardening items (Findings 2–6) while touching these files.

---

## 5. Verification Method

After applying the fix in Iteration 2, independently verify from `/home/antigravity/AIlord1501/tracebench`:

```bash
gofmt -l cmd/ internal/
go vet ./...
PROBE_DIR=$(mktemp -d) && chmod 700 "$PROBE_DIR"
go build -o "$PROBE_DIR/api" ./cmd/api && go build -o "$PROBE_DIR/worker" ./cmd/worker
rm -rf "$PROBE_DIR"
make test
go test -count=1 -v -race ./...
docker exec tracebench-redis-1 redis-cli -n 0 DBSIZE
git status --short
```

Key lines to re-inspect:
- `internal/db/worker_queries.go:215-244` (`CompleteRunResult` SQL guard & `GREATEST(attempt_count, $9)`)
- `internal/db/worker_queries_test.go` (new regression test for terminal `'failed'` immutability and monotonic `attempt_count`)
- `cmd/worker/worker.go` (if in-process `inFlight` dedup is added, verify race-freedom under `-race` and no premature `XACK`)

**Invalidation conditions:** Any failure under `go test -count=1 -v -race ./...`, `go vet`, or `go build`; non-zero `DBSIZE` on Redis DB 0 after tests; any mutation of `'failed'` rows or regressed `attempt_count` in `CompleteRunResult`; any out-of-scope M3/M4 additions or migration/`go.mod` modifications.

---

## Unchallenged Areas

- **Real external LLM endpoints (live Ollama daemon, OpenAI, Groq, Gemini):** Tested via local `httptest.NewServer` SSE/JSON mocks and `LLM_MODE=mock` only (no live external provider credentials or running Ollama service in sandbox).
- **High-scale load / soak testing (>10,000 test cases or sustained multi-minute pool saturation):** Verified chunked pipeline batching at `1,005` entries and 12-way concurrent DB finalization, but did not run long-duration soak/OOM benchmarks.
- **Hard mid-TCP network partition / packet loss between worker and Postgres/Redis:** Tested via simulated store/consumer errors and HTTP fault injection rather than `iptables`/network chaos injection.
