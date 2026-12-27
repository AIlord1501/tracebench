# Adversarial Black-Box E2E, Concurrency & Process-Level Lifecycle Challenge Report (`teamwork_preview_challenger_m2_iter1_2`)

**Verdict: APPROVE**  
**Overall Risk Assessment:** LOW  
**Handoff Type:** Hard (Task Complete)  
**Timestamp:** 2026-12-27T14:56:15Z  
**Repository:** `/home/antigravity/AIlord1501/tracebench`  
**Isolation Used:** Ephemeral API port (`46223` in final clean run), isolated `REDIS_DB=1` (`REDIS_DB=0` untouched, `make test` not invoked), isolated probe temp directory (`/tmp/teamwork_probe.5uftra`, `chmod 700`, removed after verification).

---

## 1. Observation

### 1.1 Compiled Black-Box Binaries Tested
From `/home/antigravity/AIlord1501/tracebench` into isolated `/tmp/teamwork_probe.5uftra/bin/`:
- `go build -o /tmp/teamwork_probe.5uftra/bin/api ./cmd/api` (exit `0`, 19,282,660 bytes)
- `go build -o /tmp/teamwork_probe.5uftra/bin/worker ./cmd/worker` (exit `0`, 19,365,957 bytes)
- `go build -race -o /tmp/teamwork_probe.5uftra/bin/worker_race ./cmd/worker` (exit `0`, 23,919,429 bytes)

All scenarios below were executed as real OS child processes via a standalone Go black-box probe harness (`/tmp/teamwork_probe.5uftra/harness/main.go`) talking over real TCP sockets to `cmd/api`, PostgreSQL 16 (`tracebench-postgres-1`), Redis 7 `DB 1` (`tracebench-redis-1`), and a local programmable HTTP/SSE fake OpenAI server (`http://127.0.0.1:39925/v1`).

*(Note on Run 1 vs Run 2: Run 1 passed every process lifecycle, retry, concurrency, `SIGTERM`, and `SIGKILL` `XAUTOCLAIM` test, while flagging 6 assertion mismatches solely because our initial harness indexed `run.RunResults[i]` positionally even though Milestone 1 `GetRunByID` (`internal/db/queries.go:445`) orders by `ORDER BY created_at ASC, id ASC` (random UUIDv4 tie-breaker within one transaction). Run 2 mapped `run_results` by `test_case_id` returned by `POST /v1/datasets` and added extra adversarial probes 5A–5D; Run 2 passed 100% with **0 failures**.)*

---

### 1.2 Challenge 1 — Real End-to-End Flow (`LLM_MODE=mock`) + Replay + Concurrent Storm + JSON Logs
- **Process boot & `.env` override**: Started compiled `cmd/api` with `cwd=/home/antigravity/AIlord1501/tracebench` (where `.env` sets `PORT=8080` and `REDIS_DB=0`) and exported process env `PORT=46223`, `REDIS_DB=1`. `GET http://127.0.0.1:46223/health` returned `200 OK` (`{"status":"ok","postgres":"ok","redis":"ok"}`).
- **Project & Dataset**:
  - `POST /v1/projects` -> `201 Created` (`id=dfa79ad3-4fb2-4596-89ad-579b42ba9115`, valid `tb_<64 hex>` key).
  - `POST /v1/datasets` -> `201 Created` (`id=31c08d3b-0c56-44a9-89d3-d526555d51cd`, `test_case_count=10`): 9 cases with `reference_context` (`"Policy doc #N: always verify account tier."`) + 1 case with `reference_context: null`; `input_json` containing string, integer, bool, recursive-injection trap `"trick": "{{plan}}"`, backreference trap `"dollar": "$1"`, plus template `"Hello {{user}} on {{ plan }} (n={{.count}}, active={{active}}, trick={{trick}}, price={{dollar}}, keep={{missing}})"`.
- **Create Run & Idempotent Replay**:
  - `POST /v1/runs` (`Idempotency-Key: chal1-idem-001`, `model_config_json: {"model":"gpt-4o-mini","temperature":0.0}`) -> **`202 Accepted`** (`run_id=ebef2474-cc53-443a-8f02-2b8cbaf4334e`, `status=queued`, 10 `pending` results).
  - `REDIS_DB=1` `XLEN tracebench:eval_jobs` == **`10`** (proving pipelined enqueue AND `.env` `REDIS_DB=0` override).
  - Replay `POST /v1/runs` with identical `Idempotency-Key: chal1-idem-001` -> **`200 OK`**, identical `run_id`, and `XLEN tracebench:eval_jobs` remained **`10`** (**0 duplicate stream entries**).
- **Pre-Group Enqueue Delivery & Full Completion**:
  - Started compiled `cmd/worker` (`LLM_MODE=mock`, `WORKER_CONCURRENCY=5`, `REDIS_DB=1`, `cwd=repoRoot`) *after* enqueueing; `XGROUP CREATE ... 0 MKSTREAM` delivered all 10 pre-enqueued entries.
  - Polled `GET /v1/runs/ebef2474-cc53-443a-8f02-2b8cbaf4334e` -> `status="completed"`, `completed_at="2026-12-27T14:53:51.637034Z"`.
  - All 10 `run_results` matched by `test_case_id`: `status=="completed"`, non-empty `raw_output` verifying single-pass rendering (`trick={{plan}}`, `price=$1`, `keep={{missing}}`) and presence/absence of `reference_context`, `latency_ms >= 100`, `0 < ttft_ms <= latency_ms`, `prompt_tokens > 0`, `completion_tokens > 0`, exact `gpt-4o-mini` `cost_usd`, `attempt_count == 1`, and M3 columns (`deterministic_pass`, `judge_score`, `judge_reasoning`) all `null`. Sample `tc[0]`: `latency_ms=172, ttft_ms=57, tokens=32/51, cost_usd=0.00003540, attempts=1`.
  - Direct Postgres verification (`psql`): `SELECT status, completed_at IS NOT NULL, (SELECT count(*) FROM run_results WHERE ... AND deterministic_pass IS NULL AND judge_score IS NULL AND judge_reasoning IS NULL) FROM runs WHERE id=...` -> **`completed|t|10`**.
  - `REDIS_DB=1` `XPENDING tracebench:eval_jobs eval-workers` == **`0`**.
- **Mock Empty `model_config_json: {}` Sub-check**: Completed cleanly with default `"mock-model"` and `cost_usd=0.0`.
- **10-Way Concurrent `POST /v1/runs` Idempotency Storm**: 10 simultaneous HTTP POSTs with identical `Idempotency-Key` -> **`1x 202 Accepted`**, **`9x 200 OK`**, identical `run_id=b9e7c3bf-6e74-46cb-9ae6-4e081e67f7f2`, `XLEN` delta == **`+10` exact** (not `+100`).
- **JSON `slog` Validation & Clean Exit**: `worker-mock` exited cleanly on `SIGTERM` (`exit_code=0`, `1.71s`). All **27/27** stdout lines parsed as valid JSON objects with `time`, `level`, `msg` covering `worker_starting`, `eval_job_completed`, `eval_run_finalized`, `worker_draining_inflight`, `worker_stopped`. Sample lines:
  ```json
  {"time":"2026-12-27T14:53:51.163606405Z","level":"INFO","msg":"worker_starting","concurrency":5,"llm_mode":"mock","stream":"tracebench:eval_jobs","group":"eval-workers","consumer":"worker-devbox-84469-bc41c6ac"}
  {"time":"2026-12-27T14:53:54.920535392Z","level":"INFO","msg":"worker_stopped"}
  ```

---

### 1.3 Challenge 2 — Real Live-Mode Streaming, Retries, Partial/All-Failed, Concurrency Cap & Ollama Mode (`LLM_MODE=live`)
Pointed compiled `cmd/worker` at local fake OpenAI SSE server (`LLM_MODE=live`, `LLM_BASE_URL=http://127.0.0.1:39925/v1`, `LLM_API_KEY=test-key`, `REDIS_DB=1`):

- **Scenario A (Transient Retry -> Success + Protocol Fidelity + Mid-Stream Retry + Usage Fallback)**:
  - **A1**: Attempt 1 returned HTTP `429` (`Retry-After: 1`), Attempt 2 returned HTTP `503`, Attempt 3 streamed `: keep-alive`, role-only delta at 60ms (`model: "gpt-4o-mini-2024-07-18"`), `"Hello"` at 150ms, space-only `" "` at 210ms, `"world!"` at 270ms, empty-choices `usage: {prompt_tokens: 120, completion_tokens: 40}`, `[DONE]`.
    - Verified wire request: `Authorization: Bearer test-key`, `stream: true`, `stream_options: {"include_usage": true}`, `temperature: 0.0` preserved, `messages[0]` = `system` (`"Ground truth policy A1"`), `messages[1]` = `user` (`"[CASE:A1] Please answer: greet"`).
    - Verified `Retry-After: 1` honored: Attempt 1 → Attempt 2 gap = **`1.012s`**.
    - Verified DB/API result: `status="completed"`, `attempt_count=3`, `raw_output="Hello world!"`, `ttft_ms=153` (proving comment & role-only delta did NOT stamp TTFT), `latency_ms=275`, `prompt_tokens=120`, `completion_tokens=40`, `cost_usd=0.00004200` (exact `gpt-4o-mini` prefix match `(120*0.15 + 40*0.60)/1e6`, not `gpt-4o`).
  - **A2**: Attempt 1 emitted mid-stream `{"error":{"type":"server_error","code":"overloaded"}}`; Attempt 2 streamed `"Fallback token estimate test!!"` (30 runes) with NO `usage` chunk.
    - Verified DB/API result: `status="completed"`, `attempt_count=2`, `raw_output="Fallback token estimate test!!"`, fallback token estimates `prompt_tokens=9`, `completion_tokens=8` (`(30+3)/4`), `cost_usd=0.00000615`.
  - Parent run: `status="completed"`, `completed_at != null`, `XPENDING == 0`.
- **Scenario B (Transient Exhaustion + Partial Failure)**:
  - `B_FAIL` (persistent HTTP `503`): fake server received **4 requests** (1 initial + 3 retries) over `retry_span=2.546s`; DB/API shows `attempt_count=4`, `status="failed"`, `raw_output=null`, `ttft_ms=null`, `prompt_tokens=null`, `completion_tokens=null`, `cost_usd=null`, `latency_ms != null`.
  - `B_OK`: `attempt_count=1`, `status="completed"`, `raw_output="Partial run survivor"`.
  - Parent run: `runs.status == "completed"`, `completed_at="2026-12-27T14:54:00.239189Z"`, `XPENDING == 0`.
- **Scenario C (All Failed — Permanent 401 + Transient 500)**:
  - `C_401` (HTTP `401`): fake server received **1 request** (**0 retries**), `attempt_count=1`, `status="failed"`, `raw_output=null`.
  - `C_500` (HTTP `500`): fake server received **4 requests**, `attempt_count=4`, `status="failed"`, `raw_output=null`.
  - Parent run: `runs.status == "failed"`, `completed_at="2026-12-27T14:54:03.177342Z"`, `XPENDING == 0`.
- **Scenario D (Concurrency Cap on `-race` Binary)**:
  - Ran compiled `worker_race` (`go build -race`) with `WORKER_CONCURRENCY=3` against 9 slow-streaming (450ms) test cases.
  - Observed `maxInFlight == 3` (`2 <= 3 <= 3`), total wall time **`1.58s`** (vs ~4.05s sequential), all 9 `completed`, `XPENDING == 0`, clean `SIGTERM` exit `0`, **zero `DATA RACE` warnings** on stderr.
- **Scenario E (Bonus — Empty `LLM_API_KEY` Ollama Mode)**:
  - Started compiled `cmd/worker` with `LLM_MODE=live`, `LLM_API_KEY=""`, model `"llama3.2"`.
  - Verified fake server received empty `Authorization` header (omitted), completion succeeded, `cost_usd == 0.00`.

---

### 1.4 Challenge 3 — Real OS `SIGTERM` Graceful Shutdown Drain Test
- Started compiled `cmd/worker` (`WORKER_CONCURRENCY=2`, `LLM_MODE=live`, `REDIS_DB=1`) pointing at fake SSE server configured for `1.5s` streaming completions.
- Enqueued 6 test cases (`SIGTERM_1`..`SIGTERM_6`). As soon as fake server observed `2` simultaneous in-flight requests, sent real OS `syscall.SIGTERM` to `worker-sigterm-1` (`pid=85509`).
- **Observed immediately after Worker 1 exited**:
  1. Exit code: **`0`**, drain duration: **`1.519s`** (`< 15s`, waited cleanly for the 1.5s in-flight SSE streams).
  2. Total requests hitting fake server: **`2`** (NOT 6 — worker immediately stopped pulling the remaining 4 jobs!).
  3. Postgres/API state: **`2` `completed`** (`attempt_count=1`), **`4` `pending`** (`attempt_count=0`), `runs.status == "running"`, `completed_at == null`.
  4. Redis `REDIS_DB=1` `XPENDING tracebench:eval_jobs eval-workers` == **`0`** (both in-flight jobs `XACK`ed cleanly; remaining 4 never entered PEL).
  5. Worker 1 emitted valid JSON `worker_draining_inflight` and `worker_stopped` logs.
- **Resume with Fresh Worker 2**:
  - Started fresh `worker-sigterm-2` (`WORKER_CONCURRENCY=2`, `REDIS_DB=1`).
  - Worker 2 pulled and completed the remaining 4 jobs -> total requests hit fake server == **`6`** (`2 + 4`), all 6 `run_results` `status=="completed"` (`attempt_count=1`), `runs.status == "completed"`, `completed_at != null`, `XPENDING == 0`.

---

### 1.5 Challenge 4 — Already-Completed Skip + `XACK`, Poison Pills, Real `SIGKILL` `XAUTOCLAIM` & Backoff Abort
- **4A (Duplicate Already-Completed Message)**:
  - Manually executed `XADD tracebench:eval_jobs * run_id <completedRunID> run_result_id 5c87a612-b61f-495a-a36f-518fcbe096f5` on `REDIS_DB=1` while `worker-sigterm-2` was running.
  - Observed: **0** additional requests to fake LLM server, `attempt_count` remained `1` in Postgres, worker logged `eval_job_skipped_terminal`, and `XPENDING == 0`.
- **4B (Poison Pill Defense)**:
  - Pushed 1 malformed UUID entry (`not-a-uuid` / `also-bad`) and 1 non-existent UUID entry (`00000000-0000-0000-0000-000000000001` / `...0002`).
  - Observed: **0** additional LLM calls, worker logged `malformed_eval_job` and `eval_job_not_found`, remained healthy, and `XACK`ed both (`XPENDING == 0`).
- **4C (Real `SIGKILL` Crash Recovery via `XAUTOCLAIM`, idle > 60s)**:
  - Started `worker-crash-victim` (`WORKER_CONCURRENCY=1`), enqueued 1-case run whose Attempt 1 hangs on fake server, then sent `syscall.SIGKILL` to `pid=85811` mid-request.
  - Post-`SIGKILL` state: `XPENDING == 1` (message `1798383259634-0` stuck in PEL), `runs.status == "running"`, `run_results.status == "running"`, `attempt_count == 1`.
  - Waited until Redis reported PEL idle `61215ms` (`> 60000ms`), then started fresh compiled `worker-reclaimer`.
  - `worker-reclaimer` immediately reclaimed the stuck message on startup (`reclaimed_eval_jobs` JSON log), ran Attempt 2, persisted `status="completed"`, `attempt_count=2`, `raw_output="Recovered via XAUTOCLAIM after SIGKILL!"`, finalized `runs.status="completed"`, and `XACK`ed (`XPENDING == 0`).
- **4D (Bonus — `SIGTERM` During 8s `Retry-After` Backoff)**:
  - Started `worker-backoff-term`, triggered HTTP `429` with `Retry-After: 8`, waited for `eval_job_retry_scheduled`, then sent `syscall.SIGTERM`.
  - Observed: worker exited cleanly (`exit_code=0`) in **`4ms`** (immediately aborted the 8s sleep), left `run_results.status == "running"` (`attempt_count=1`, NOT falsely marked `failed`), and left `XPENDING == 1` in PEL for `XAUTOCLAIM` recovery.

---

### 1.6 Challenge 5 — Extra Adversarial Process & Wire-Protocol Probes
- **5A (Invalid Config Fail-Fast)**: Compiled `cmd/worker` rejected `LLM_MODE=bogus`, `LLM_MODE=live` + `LLM_BASE_URL=ftp://bad.local`, and `WORKER_CONCURRENCY=0` with `exit_code=1` and valid JSON `config_load_failed` stdout logs.
- **5B (Live Mode Missing `model` in `model_config_json: {}`)**: Permanent `ValidationError` failed fast with **0 HTTP requests** to fake server, `attempt_count=1`, `runs.status == "failed"`, `XPENDING == 0`.
- **5C (SSE Wire-Protocol Torture)**:
  - `F_BIGLINE`: UTF-8 BOM + CRLF + single **140 KiB** (`143,360` bytes, >2x `bufio.Scanner`'s 64 KiB cap) SSE `data:` line persisted verbatim in Postgres.
  - `F_JSON200`: `Content-Type: application/json` 200 OK non-streaming fallback parsed output (`"Non-streaming JSON 200 fallback ok"`) and usage (`50/20`).
  - `F_EOF_RETRY`: Truncated SSE JSON followed by abrupt EOF retried cleanly (`attempt_count=2`, `raw_output="Recovered after EOF!"`).
- **5D (Live `NOGROUP` Self-Healing)**: Executed external `DEL tracebench:eval_jobs` on `REDIS_DB=1` while `worker-live-abc` was running -> worker logged `nogroup_detected`, self-healed consumer group via `EnsureGroup`, and processed a subsequently created run to `status="completed"` with `XPENDING == 0`.
- **`cmd/api` Shutdown & Logs**: Exited cleanly on `SIGTERM` (`exit_code=0`, `9ms`), 100% valid structured JSON `slog` output.

---

### 1.7 Cleanup & Repository Hygiene Verification
- Deleted both created Postgres projects (`dfa79ad3-4fb2-4596-89ad-579b42ba9115`, `7b8202df-c5b6-44b6-bf47-c2cf31b3c731`, cascading all datasets/test_cases/runs/run_results); confirmed Postgres `projects` table contains only the 2 pre-existing `"SupportBot Demo"` rows.
- Flushed ONLY `REDIS_DB=1` -> `docker exec tracebench-redis-1 redis-cli -n 1 DBSIZE` returned **`0`** (`REDIS_DB=0` never touched).
- Removed temp probe dir `/tmp/teamwork_probe.5uftra` (`PROBE_DIR_REMOVED=OK`) and scratch dir; verified zero leftover `teamwork_probe` processes (`NO_LEFTOVER_PROCS=OK`).
- Verified `git status --short` in `/home/antigravity/AIlord1501/tracebench` is identical to pre-challenge baseline (zero working-tree mutations; zero non-metadata files in `.agents/teamwork/`).

---

## 2. Logic Chain

1. **End-to-end control-plane + queue + worker integration holds under real OS process isolation**: Compiling and executing `./cmd/api` and `./cmd/worker` from the repo root with `REDIS_DB=1` proved that process environment overrides `.env`, `POST /v1/runs` enqueues onto `tracebench:eval_jobs` strictly on `202 Accepted` (never on sequential or 10-way concurrent `200 OK` replays), and `XGROUP CREATE ... 0 MKSTREAM` delivers pre-enqueued messages cleanly (Observations 1.1, 1.2).
2. **OpenAI-compatible SSE client & retry/finalization state machine match `SPEC.md` and `PROJECT.md` under adversarial fault injection**: Real HTTP/SSE faults (`429` with `Retry-After`, `503`, `500`, `401`, mid-stream `{"error":...}`, truncated EOF, missing `usage`, `application/json` 200 fallback, 140 KiB BOM+CRLF line, empty `LLM_API_KEY`, missing `model`) produced exact attempt counts, non-retried permanent failures, accurate TTFT/latency/token/cost persistence, NULL failure metrics, and correct partial-vs-all-failed run finalization (Observations 1.3, 1.6).
3. **Bounded concurrency and two-context signal lifecycle are empirically sound and race-free**: Running the `-race` worker binary under `WORKER_CONCURRENCY=3` confirmed `maxInFlight == 3` with zero race detector alerts; real OS `SIGTERM` during full pool saturation drained only the 2 active jobs (`exit_code=0`, `1.519s`, `XPENDING=0`) without pulling the remaining 4; `SIGTERM` during retry backoff exited in `4ms` without false failure or premature `XACK`; and real `SIGKILL` crash recovery succeeded end-to-end via `XAUTOCLAIM` after 60s idle (Observations 1.3, 1.4, 1.5).

---

## 3. Caveats

1. **Non-blocking edge-case observation (`CompleteRunResult` `WHERE status <> 'completed'` under overlapping >60s reclaim)**:
   - In `internal/db/worker_queries.go:227`, `CompleteRunResult` guards updates with `WHERE id = $1 AND run_id = $10 AND status <> 'completed'` (matching `PROJECT.md` Feature #11 verbatim), whereas `IncrementRunResultAttempt` (`worker_queries.go:135`) and `worker.go:412` treat both `'completed'` and `'failed'` as terminal.
   - If a slow job's cumulative retry duration exceeds the 60s `XAUTOCLAIM` idle window so two workers overlap on the same `run_result_id`, and Worker 1 fails the item + finalizes `runs.status = 'failed'` right before Worker 2 succeeds, Worker 2's `CompleteRunResult` can update `run_results.status` from `'failed'` to `'completed'` while `finalizeRunInTx` (`worker_queries.go:291`) skips updating `runs.status` because it is already `'failed'`.
   - **Risk assessment**: Low/non-blocking for M2 because `DefaultAttemptTimeout` (45s) < `DefaultReclaimMinIdle` (60s) prevents single-attempt overlap and `WHERE status <> 'completed'` explicitly conforms to `PROJECT.md`'s contract. Worth tightening in a future hardening pass (`WHERE status NOT IN ('completed', 'failed')` or allowing `runs.status` re-evaluation).

## Unchallenged Areas

- **Hard 15s `SIGTERM` shutdown timeout exhaustion (`worker_shutdown_timeout`)**: Not exercised in real time (would require blocking an in-flight LLM stream > 15s on `SIGTERM` to trigger the non-zero timeout exit path; covered by worker's unit tests in `cmd/worker/worker_test.go`).
- **Real external cloud LLM providers (OpenAI / Groq / Gemini) and local Ollama daemon**: Substituted with a local wire-accurate OpenAI-compatible HTTP/SSE server for deterministic offline fault injection.
- **High-scale multi-worker stress (>1,000 test cases across multiple concurrent worker OS processes)**: Pipelined batching (>1,000 entries) and multi-process contention were not stress-tested at >1k scale in black-box mode (tested up to 10-case runs and 9-way concurrent live jobs).
- **Mid-flight PostgreSQL / Redis network outage recovery**: Tested external `DEL tracebench:eval_jobs` (`NOGROUP`), but did not stop/restart Postgres or Redis containers (to preserve strict isolation from parallel verification wave agents).

---

## 4. Conclusion

**Verdict: APPROVE**

Every Milestone 2 black-box E2E, streaming protocol, retry/backoff, partial/all-failed finalization, bounded concurrency (`-race`), real OS `SIGTERM` graceful drain, duplicate skip, poison pill, `NOGROUP` self-heal, and real `SIGKILL` `XAUTOCLAIM` crash recovery requirement passed empirically against the compiled `cmd/api` and `cmd/worker` OS binaries with **0 failures** and clean isolation/cleanup.

---

## 5. Verification Method

To independently reproduce this black-box verification without mutating the repo or touching `REDIS_DB=0`:
1. Compile `./cmd/api` and `./cmd/worker` (plus `-race` `./cmd/worker`) into a temporary `chmod 700` directory via `go build -o <probe>/bin/...`.
2. Launch `<probe>/bin/api` with an ephemeral `PORT` and `REDIS_DB=1` alongside `<probe>/bin/worker` pointing at `REDIS_DB=1` (in `LLM_MODE=mock`, then `LLM_MODE=live` against a local programmable OpenAI-compatible SSE server).
3. Exercise `POST /v1/projects`, `POST /v1/datasets`, `POST /v1/runs` (including identical `Idempotency-Key` sequential and concurrent replays), `GET /v1/runs/{id}`, direct `psql` row checks, `redis-cli -n 1 XLEN`/`XPENDING`/`XADD`/`DEL`, real OS `SIGTERM` and `SIGKILL` signals, and JSON `slog` stdout parsing.
4. Clean up all created projects via `DELETE FROM projects WHERE id = ...`, run `redis-cli -n 1 FLUSHDB`, remove `<probe>`, and confirm `git status --short` is unchanged.

**Invalidation conditions:** Any failure in `202`/`200` idempotent enqueueing, non-zero `XPENDING` after completion or `SIGTERM` drain, concurrency exceeding `WORKER_CONCURRENCY`, `-race` warnings, non-JSON stdout logs, unretried transient errors, retried permanent 4xx errors, or failure to reclaim a `SIGKILL`ed worker's stuck PEL entry after 60s idle.
