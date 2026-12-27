# Milestone 2 Secondary Deep Protocol, Spec & Adversarial Review (`teamwork_preview_reviewer_m2_iter1_2`)

**Handoff Type:** Hard (Task Complete)  
**Timestamp:** 2026-12-27T14:47:57Z  
**Repository:** `/home/antigravity/AIlord1501/tracebench`  
**Verdict: APPROVE**  
**Overall Risk Assessment:** LOW (zero Critical/Major defects, zero integrity violations, zero Milestone 3/4 scope leakage; 6 Minor non-blocking hardening notes documented below)

---

## Review Summary

**Verdict**: APPROVE

All Milestone 2 requirements from `ORIGINAL_REQUEST.md`, `SPEC.md`, and `PROJECT.md` within this reviewer's protocol, config, interface-contract, and offline worker-logic scope are genuinely, cleanly, and accurately implemented. Every exported interface contract in `PROJECT.md` matches the source code verbatim, error classification and two-context shutdown semantics (`fetchCtx` / `inflightCtx` / `attemptCtx` / `ackCtx`) are race-free and consistent across packages, and all target-scoped offline tests pass with `-race` and zero `go vet` or `gofmt` issues.

---

## 1. Observation

### 1.1 Exact Verification Commands Run & Verbatim Results

Executed read-only in `/home/antigravity/AIlord1501/tracebench` (zero live Redis DB 0 or PostgreSQL access):

1. **Formatting & static analysis:**
   ```bash
   gofmt -l cmd/ internal/
   go vet ./...
   ```
   Verbatim output: *(empty output; both exited `0`)*.

2. **Offline `-race` unit & `httptest` test suites (`internal/llm`, `internal/config`):**
   ```bash
   go test -count=1 -v -race ./internal/llm/... ./internal/config/...
   ```
   Verbatim summary & subtests (full non-truncated run confirmed via split rerun of top 5 `internal/llm` tests):
   ```text
   === RUN   TestRenderPromptMatrix
   === RUN   TestRenderPromptMatrix/all_json_types_whitespace_dot_and_missing_keys
   === RUN   TestRenderPromptMatrix/no_recursive_expansion_and_no_dollar_backref_corruption
   === RUN   TestRenderPromptMatrix/invalid_or_non_object_input_json_is_permanent_error
   --- PASS: TestRenderPromptMatrix (0.00s)
   === RUN   TestBuildMessages
   --- PASS: TestBuildMessages (0.00s)
   === RUN   TestEstimateTokensAndPricing
   --- PASS: TestEstimateTokensAndPricing (0.00s)
   === RUN   TestClientValidation
   --- PASS: TestClientValidation (0.00s)
   === RUN   TestMockModeDeterministicLatencyAndCancellation
   --- PASS: TestMockModeDeterministicLatencyAndCancellation (0.24s)
   === RUN   TestLiveSSEStreamingMetricsHeadersAndFallbacks
   --- PASS: TestLiveSSEStreamingMetricsHeadersAndFallbacks (0.24s)
       --- PASS: TestLiveSSEStreamingMetricsHeadersAndFallbacks/openai_sse_exact_ttft_space_tokens_usage_and_zero_temp_preserved (0.12s)
       --- PASS: TestLiveSSEStreamingMetricsHeadersAndFallbacks/ollama_omits_auth_and_uses_token_fallback_and_large_sse_line_and_bom_cr (0.09s)
       --- PASS: TestLiveSSEStreamingMetricsHeadersAndFallbacks/empty_completion_sets_ttft_equal_to_latency (0.03s)
       --- PASS: TestLiveSSEStreamingMetricsHeadersAndFallbacks/non_sse_application_json_200_fallback (0.00s)
   === RUN   TestLiveErrorClassificationAndRetryAfter
   --- PASS: TestLiveErrorClassificationAndRetryAfter (0.04s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/429_seconds (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/429_http_date (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/408_timeout (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/500_internal (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/502_bad_gateway (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/503_unavailable (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/504_gateway_timeout (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/400_bad_request (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/401_unauthorized (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/402_payment_required (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/403_forbidden (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/404_not_found (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/422_unprocessable (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/mid_stream_transient_and_permanent_errors (0.01s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/truncated_mid_stream_eof_is_retryable (0.00s)
       --- PASS: TestLiveErrorClassificationAndRetryAfter/missing_model_and_non_object_model_config_in_live_mode (0.00s)
   PASS
   ok  	github.com/AIlord1501/tracebench/internal/llm	1.544s
   === RUN   TestLoadDefaults
   --- PASS: TestLoadDefaults (0.00s)
   === RUN   TestLoadLLMModeAndURLValidation
   --- PASS: TestLoadLLMModeAndURLValidation (0.01s)
   === RUN   TestLoadWorkerConcurrencyValidation
   --- PASS: TestLoadWorkerConcurrencyValidation (0.00s)
   === RUN   TestLoadDotEnvFallbackAndProcessPrecedence
   --- PASS: TestLoadDotEnvFallbackAndProcessPrecedence (0.00s)
   PASS
   ok  	github.com/AIlord1501/tracebench/internal/config	1.037s
   ```

3. **Offline `-race` unit tests (`internal/queue`, `cmd/worker` with `SKIP_INTEGRATION=1`):**
   ```bash
   SKIP_INTEGRATION=1 go test -count=1 -v -race ./internal/queue/... ./cmd/worker/...
   ```
   Verbatim output:
   ```text
   === RUN   TestProducerValidationAndNoOp
   --- PASS: TestProducerValidationAndNoOp (0.00s)
   === RUN   TestQueuePipelineEnqueueEnsureGroupReadAckAndReclaim
       queue_test.go:112: SKIP_INTEGRATION=1
   --- SKIP: TestQueuePipelineEnqueueEnsureGroupReadAckAndReclaim (0.00s)
   === RUN   TestProducerChunkedPipelineBatching
       queue_test.go:254: SKIP_INTEGRATION=1
   --- SKIP: TestProducerChunkedPipelineBatching (0.00s)
   === RUN   TestConsumerNoGroupDetectionAndSelfHeal
       queue_test.go:278: SKIP_INTEGRATION=1
   --- SKIP: TestConsumerNoGroupDetectionAndSelfHeal (0.00s)
   PASS
   ok  	github.com/AIlord1501/tracebench/internal/queue	1.024s
   === RUN   TestWorkerConcurrencyCap
   --- PASS: TestWorkerConcurrencyCap (0.15s)
   === RUN   TestWorkerIdempotencyMissingMalformedAndPanicRecovery
   --- PASS: TestWorkerIdempotencyMissingMalformedAndPanicRecovery (0.01s)
   === RUN   TestWorkerRetriesExhaustionPermanentAndDBFailure
   --- PASS: TestWorkerRetriesExhaustionPermanentAndDBFailure (0.02s)
   === RUN   TestWorkerPeriodicReclaimLoopAndEmptyCursorCap
   --- PASS: TestWorkerPeriodicReclaimLoopAndEmptyCursorCap (0.02s)
   === RUN   TestWorkerGracefulShutdown
   --- PASS: TestWorkerGracefulShutdown (0.15s)
       --- PASS: TestWorkerGracefulShutdown/stops_pulling_new_jobs_and_drains_inflight_with_xack (0.04s)
       --- PASS: TestWorkerGracefulShutdown/transient_failure_during_shutdown_skips_retry_and_leaves_unacked (0.03s)
       --- PASS: TestWorkerGracefulShutdown/shutdown_timeout_cancels_inflight_without_failing_or_acking (0.08s)
   === RUN   TestMilestone2EndToEnd
       worker_test.go:712: SKIP_INTEGRATION=1
   --- SKIP: TestMilestone2EndToEnd (0.00s)
   PASS
   ok  	github.com/AIlord1501/tracebench/cmd/worker	1.376s
   ```

4. **Out-of-scope & read-only cleanliness check:**
   ```bash
   grep -rnE 'grader|PubSub|Subscribe|Publish|deterministic_pass\s*=|judge_score\s*=|judge_reasoning\s*=|summary_json\s*=' cmd/ internal/
   ls -d web internal/grader
   git diff go.mod go.sum migrations/ SPEC.md .env
   git status --short
   ```
   Verbatim results:
   - Single grep match is an explanatory comment in `internal/db/worker_queries.go:186` (`// graders never mistake missing/error data for model completions.`).
   - `web` and `internal/grader` do not exist.
   - `git diff` on `go.mod`, `go.sum`, `migrations/`, `SPEC.md`, `.env` is empty.
   - `git status --short` matches worker handoff exactly (only `.env.example`, `Makefile`, `internal/api/{server.go,api_test.go}`, `internal/config/{config.go,config_test.go}`, `internal/db/worker_queries{,_test}.go`, `internal/llm/*`, `internal/queue/*`, `cmd/worker/*`, `PROJECT.md`, `.agents/`).

---

### 1.2 Verified Claims & Contract Audit

| Area | Claim / Contract | Verified Location | Status |
|---|---|---|---|
| **LLM Endpoint & Auth** | `POST {trimmed(LLM_BASE_URL)}/chat/completions`, trailing slashes stripped, `Authorization` omitted when `LLM_API_KEY` empty | `internal/llm/client.go:72,101,165,172-174`; `llm_test.go:266,285,324,354` | PASS |
| **Mock vs Live Mode** | `mock`: SHA-256 deterministic, 100–300ms latency split TTFT/stream, zero HTTP calls, instant `ctx.Done()`, default `"mock-model"`; `live`: requires valid `http`/`https` URL & non-empty `model` | `internal/llm/client.go:63-77,130-140`; `mock.go:17-121`; `llm_test.go:154-218` | PASS |
| **Template & Context** | Single-pass `ReplaceAllStringFunc`, `{{key}}` / `{{ key }}` / `{{.key}}`, `UseNumber()`, `$1` safe, non-recursive, `null`->`""`, compact JSON for array/object, unknown kept verbatim; `system` message prepended iff `reference_context` non-nil & non-whitespace | `internal/llm/template.go:19-118`; `llm_test.go:19-86` | PASS |
| **`model_config_json` Merge** | Preserves explicit `temperature: 0.0` via `UseNumber()`, forces `stream: true` & `stream_options: {"include_usage": true}` & `messages` & `model`, rejects non-object JSON & non-string/missing `model` in live mode | `internal/llm/client.go:120-163,254-264`; `llm_test.go:279,291-299,531-543` | PASS |
| **SSE Parser & Fallback** | `bufio.Reader` (no 64 KiB cap, 32 MiB guard), UTF-8 BOM, CRLF/LF/CR, `:` comments, `data:` with/without space, `[DONE]`, role-only chunks, space-only tokens, `choices: []` usage chunks, mid-stream `{"error":...}`, `application/json` 200 fallback, `defer resp.Body.Close()` | `internal/llm/sse.go:13-305`; `client.go:181-198`; `llm_test.go:220-417,479-529` | PASS |
| **Metrics, Tokens & Pricing** | Monotonic `0 <= ttft_ms <= latency_ms` (`ttft_ms = latency_ms` on empty completion); provider usage parsed with independent `(runes+3)/4` fallback; sorted longest-prefix pricing (`gpt-4o-mini` before `gpt-4o`, provider `/` strip, Ollama = `$0`), 8-decimal `NUMERIC(12,8)` rounding | `internal/llm/client.go:200-241`; `pricing.go:24-140`; `llm_test.go:88-136,304-316,360-369` | PASS |
| **Error Classification** | 429/408/5xx/network/timeout/`io.EOF`/`io.ErrUnexpectedEOF`/transient mid-stream retryable; 4xx/validation/`context.Canceled` non-retryable (`context.Canceled` checked BEFORE `net.Error` so `*url.Error` cancel is never retried); 16 KiB error body cap; `Retry-After` seconds + HTTP-date | `internal/llm/errors.go:18-209`; `llm_test.go:419-544` | PASS |
| **Config, Makefile, `.env.example`** | `LLMMode` (`"mock"`), `LLMBaseURL` (`"http://localhost:11434/v1"`, validated live), `LLMAPIKey` (trimmed, empty allowed), `WorkerConcurrency` (`5`, `>=1`), `.env` fallback & process-env precedence; `Makefile` `run-worker`; `.env.example` keys | `internal/config/config.go:29-187`; `config_test.go:1-212`; `Makefile:2,21-22`; `.env.example:22-25` | PASS |
| **Worker Retries, Shutdown & XAUTOCLAIM** | Semaphore-gated zero-prefetch coordinator (`WORKER_CONCURRENCY`, default 5), `DefaultMaxRetries = 3` (4 max attempts), `math/rand/v2` equal jitter + capped `Retry-After`, clean `attemptCtx` vs `inflightCtx` vs `fetchCtx` handling, 15s grace drain + 3s detached `ackCtx`, startup + periodic `XAUTOCLAIM` with Redis 7 empty-cursor cap & `NOGROUP` self-heal | `cmd/worker/worker.go:18-790`; `cmd/worker/main.go:31-111`; `worker_test.go:233-706` | PASS |
| **API & Cross-Package Contracts** | All 5 interface contract groups in `PROJECT.md` match verbatim; `POST /v1/runs` enqueues strictly inside `if created` after `CreateOrGetRun`'s `tx.Commit()` (`queries.go:345-348`), detached 5s timeout, 503 on error, never on 200 replays | `internal/api/server.go:29-75,364-393`; `internal/db/queries.go:345-348`; `internal/db/worker_queries.go:14-346`; `internal/queue/{stream,producer,consumer}.go` | PASS |
| **Integrity Check** | Zero hardcoded outputs, zero facade implementations, zero shortcuts, zero fabricated logs, zero M3/M4 leakage | All files inspected line-by-line | PASS |

---

## 2. Logic Chain

1. **Protocol & metric correctness (`internal/llm`)**: From Observation 1.1–1.2, `Client.Complete` decodes `input_json` and `model_config_json` with `json.Decoder.UseNumber()`, preventing both integer precision loss and zero-value float omission (`temperature: 0.0`). `parseSSEStream` reads via `bufio.Reader` + `io.LimitReader(body, 32 MiB+1)`, avoiding `bufio.Scanner`'s 64 KiB cap while bounding memory, and triggers `GotFirstToken` strictly on `content != ""` (preserving space-only tokens while ignoring comments and role-only deltas). Because `errors.Is(err, context.Canceled)` executes at `errors.go:64` *before* `errors.As(err, &netErr)` at `errors.go:85`, Go's `*url.Error` (which implements `net.Error`) never misclassifies shutdown cancellation as a retryable network error.
2. **Worker concurrency, retry & shutdown soundness (`cmd/worker/worker.go`)**: Every exit/continue branch after acquiring `slots` permits in `coordinatorLoop` (`worker.go:250-344`) either releases all `slots` or transfers ownership via `dispatchBatch` (whose goroutines unconditionally `defer func() { <-sem }()`), eliminating semaphore leaks. `wg.Add(1)` runs synchronously on the single coordinator goroutine strictly before `wg.Wait()` (`worker.go:205,350`), preventing `WaitGroup` races. Separating `fetchCtx` (stops `Read`/`Reclaim` and aborts retry sleeps without failing/acking) from `inflightCtx` (stays live for 15s grace drain so active LLM/DB commits finish) and `ackCtx` (`context.WithoutCancel`, 3s) guarantees at-least-once safety without spurious failures during `SIGTERM`.
3. **Contract conformance & scope hygiene**: Every symbol and behavior in `PROJECT.md`'s 5 interface contracts matches the actual implementation (`internal/config`, `internal/queue`, `internal/api`, `internal/llm`, `internal/db`), `go vet` / `gofmt` / all offline `-race` tests pass, and zero M3/M4 files or grading-column mutations exist.

---

## Findings (Quality Review) & Challenges (Adversarial Review)

Zero **Critical** or **Major** findings. All items below are **Minor / Low-risk** hardening opportunities that do not block Milestone 2 approval:

### [Minor] Finding 1 — `parseRetryAfter` numeric overflow for extreme values
- **Where**: `internal/llm/errors.go:193-198`
- **Assumption challenged**: `secs * float64(time.Second)` fits in `int64` (`time.Duration`).
- **Attack scenario**: A buggy/hostile server returns `Retry-After: 99999999999` (`> ~292 years`). Converting `secs * 1e9` to `time.Duration` overflows `int64` to negative (`math.MinInt64`), causing `llm.RetryAfter(err)` (`> 0` check) to return `(0, false)`.
- **Blast radius**: Low — never panics, hangs, or sleeps negatively; worker safely falls back to exponential backoff instead of clamping to `maxBackoff` (8s).
- **Mitigation**: Clamp `secs` (e.g., if `secs >= float64(math.MaxInt64/int64(time.Second))`, return `time.Duration(math.MaxInt64)`).

### [Minor] Finding 2 — Multi-line SSE `json.Valid` $O(K^2)$ scanning & clean-EOF mid-stream truncation tradeoff
- **Where**: `internal/llm/sse.go:195-196`, `internal/llm/sse.go:224-228`, `internal/llm/client.go:181-183`
- **Assumption challenged**: (a) SSE JSON payloads arrive as single `data:` lines; (b) EOF after any chunk indicates clean completion.
- **Attack scenario**: (a) An adversarial provider splitting a large JSON object across thousands of `data:` lines triggers repeated `json.Valid` scans over the growing `dataBuf` ($O(K^2)$ CPU, bounded by the 32 MiB cap). (b) If an upstream proxy sends 1 content chunk and cleanly closes TCP (FIN) without `[DONE]` or `finish_reason`, `sawAnyChunk == true` returns partial output with `err == nil`. (c) Exiting early on `[DONE]` without draining a trailing `\r\n` before `resp.Body.Close()` prevents HTTP keep-alive connection reuse on that response.
- **Blast radius**: Low — standard OpenAI/Ollama/Groq/Gemini streams send single-line JSON chunks, and tolerating missing `[DONE]` improves compatibility with providers that omit it; closing `resp.Body` leaks zero FDs.
- **Mitigation**: Optionally check `json.Valid` only when `dataBuf` ends with `}` / `]` (or on blank lines for multi-line events), and optionally drain up to 512 bytes before closing `resp.Body` after `[DONE]`.

### [Minor] Finding 3 — Hostless port-only URL accepted by `validateHTTPURL` / `validateBaseURL`
- **Where**: `internal/config/config.go:115`, `internal/llm/client.go:278`, `internal/llm/client.go:165`
- **Assumption challenged**: Non-empty `u.Host` implies a valid hostname, and `LLM_BASE_URL` carries no query string.
- **Attack scenario**: `LLM_BASE_URL=http://:11434/v1` has `u.Host == ":11434"` (non-empty) while `u.Hostname() == ""`. Additionally, an Azure-style URL with query string (`https://host/v1?api-version=2024`) concatenated via `c.baseURL + "/chat/completions"` appends the path onto the query string.
- **Blast radius**: Low — fails quickly at request time if misconfigured; SPEC/PROJECT.md explicitly specify `POST {LLM_BASE_URL}/chat/completions`.
- **Mitigation**: Validate `strings.TrimSpace(u.Hostname()) == ""` in both validators; use `url.JoinPath` if query-bearing base URLs are ever supported.

### [Minor] Finding 4 — Rare >60s reclaim overlap on `CompleteRunResult` (`status <> 'completed'` & `attempt_count`)
- **Where**: `internal/db/worker_queries.go:215-227`
- **Assumption challenged**: Only one worker commits `CompleteRunResult` for a given `run_result_id` at a time.
- **Attack scenario**: If Worker A hits a 45s attempt timeout on attempt 1 and is still in retry 2 past 60s (`DefaultReclaimMinIdle`), Worker B reclaims the job via `XAUTOCLAIM` and increments DB `attempt_count` to 3. (1) If Worker A finishes with local `attemptCount = 2`, `SET attempt_count = $9` regresses DB `attempt_count` from 3 to 2. (2) If Worker A marks the final item `'failed'` (finalizing `runs.status = 'failed'`) and Worker B subsequently succeeds, `WHERE status <> 'completed'` allows Worker B to flip `run_results.status` to `'completed'` while `runs.status` remains `'failed'` (since `finalizeRunInTx` returns early on already-terminal runs).
- **Blast radius**: Low/Medium (only occurs when a single job's retries span >60s AND concurrent reclaim finishes out of order). Note: `WHERE status <> 'completed'` was **explicitly required by `PROJECT.md` line 68**, so this is NOT a spec violation.
- **Mitigation**: In a future hardening pass, consider `attempt_count = GREATEST(attempt_count, $9)` and `AND status NOT IN ('completed', 'failed')` (matching `IncrementRunResultAttempt`).

### [Minor] Finding 5 — `maxTotalAttempts` checked pre-loop only
- **Where**: `cmd/worker/worker.go:441` vs `cmd/worker/worker.go:493-525`
- **Assumption challenged**: `attempt_count` cannot exceed `DefaultMaxTotalAttempts` (10).
- **Attack scenario**: A reclaimed job entering with `AttemptCount = 9` runs up to `1 + DefaultMaxRetries = 4` attempts (`attempt_count` reaches 13) before exiting.
- **Blast radius**: Low — crash-loops remain strictly bounded at `maxTotalAttempts + maxRetries` (13).
- **Mitigation**: Check `attemptCount >= w.maxTotalAttempts` inside the retry loop before scheduling another retry.

### [Minor] Finding 6 — `classifyStreamError` keyword match overrides explicit 4xx mid-stream error code
- **Where**: `internal/llm/errors.go:154-176`
- **Assumption challenged**: Substring tokens like `"timeout"` only appear in transient mid-stream errors.
- **Attack scenario**: A mid-stream SSE JSON error `{"error":{"code":400,"type":"invalid_request_error","message":"invalid timeout value"}}` has `statusCode = 400`, `retryable = false`, then line 172 matches `"timeout"` and flips `retryable = true`. (Does NOT affect HTTP 4xx status responses, which use `parseErrorResponse`.)
- **Blast radius**: Low — at most wastes 3 retries on a rare mid-stream 400 error mentioning `"timeout"`.
- **Mitigation**: Skip the keyword scan when `statusCode` is a known permanent 4xx (`400 <= statusCode < 500 && statusCode != 408 && statusCode != 429`).

---

## 3. Caveats & Unchallenged Areas

## Unchallenged Areas
- **Live PostgreSQL 16 & Redis 7 integration / E2E suites (`internal/queue` live tests, `internal/db/worker_queries_test.go`, `internal/api/api_test.go`, `cmd/worker` `TestMilestone2EndToEnd`, live compiled binary `SIGTERM` test)** — intentionally NOT executed by this secondary reviewer per Wave Verifier Rule (ii) ("primary Reviewer owns full live Redis/Postgres test suite — do NOT touch live Redis DB 0 or Postgres to avoid concurrent stream collisions"). All source and test code for those suites was audited statically, and offline subsets passed under `-race`.
- **Live external LLM network endpoints (real Ollama, OpenAI, Groq, Gemini servers)** — out of scope for offline verification; protocol compliance was verified against `httptest.NewServer` wire fixtures and WHATWG SSE / OpenAI specs.
- **JSON HTML-escaping in `template.go:112`** — `json.Marshal` for nested array/object template values escapes `<`, `>`, `&` as `\u003c`/`\u003e`/`\u0026` (top-level strings are unescaped). Noted only as a minor Go stdlib behavior.

---

## 4. Conclusion

**Verdict: APPROVE**

The Milestone 2 implementation across `internal/llm/`, `internal/config/`, `cmd/worker/`, `internal/api/server.go`, `internal/queue/`, `internal/db/worker_queries.go`, `Makefile`, and `.env.example` satisfies every protocol, functional, interface-contract, and scope requirement with zero Critical/Major findings and zero integrity violations.

---

## 5. Verification Method

Independently verify offline (without touching Redis/Postgres) from `/home/antigravity/AIlord1501/tracebench`:

```bash
gofmt -l cmd/ internal/
go vet ./...
go test -count=1 -v -race ./internal/llm/... ./internal/config/...
SKIP_INTEGRATION=1 go test -count=1 -v -race ./internal/queue/... ./cmd/worker/...
git status --short
```

**Invalidation conditions:** Any test failure or race warning in the commands above, any `go vet` or `gofmt` diagnostic, any contract mismatch with `PROJECT.md`, or any live integration failure reported by the Primary Reviewer.
