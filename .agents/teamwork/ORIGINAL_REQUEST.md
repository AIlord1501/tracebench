# Original User Request

## Initial Request — 2026-12-27T14:12:19Z
Read SPEC.md and implement Milestone 2 (Redis Streams Queue, Worker Pool & OpenAI-Compatible LLM Client)—do not build the grading engine or frontend yet:

Queue (internal/queue):

Add a Redis Streams producer (EnqueueEvalJobs) that pushes one message per run_result_id onto stream tracebench:eval_jobs (fields: run_id, run_result_id) using a Redis pipeline.

Update POST /v1/runs so that only when a brand-new run is created (HTTP 202, never on 200 idempotent replays), after tx.Commit() succeeds, it enqueues all created run_results to tracebench:eval_jobs.

Add a Redis Streams consumer helper that creates consumer group eval-workers (XGROUP CREATE ... MKSTREAM, ignoring BUSYGROUP), reads with XREADGROUP, acknowledges with XACK, and periodically reclaims stuck pending jobs with XAUTOCLAIM (idle > 60s).

LLM Client (internal/llm):

Build an OpenAI-compatible streaming client (POST {LLM_BASE_URL}/chat/completions, configurable via env LLM_BASE_URL, LLM_API_KEY, LLM_MODE=live|mock).

Support LLM_MODE=mock (returns realistic deterministic responses with simulated 100–300ms latency so tests work offline) and LLM_MODE=live (works with Ollama http://localhost:11434/v1 and cloud OpenAI-compatible APIs).

Render prompt_template by replacing {{key}} placeholders from test_cases.input_json (and include reference_context as system context if non-empty).

Measure exact ttft_ms (time until first non-empty content delta) and total latency_ms, parse prompt_tokens / completion_tokens (request stream_options: {"include_usage": true} and fall back to ~4 chars/token estimate if omitted by provider), and compute cost_usd from a small model pricing map.

Concurrent Worker (cmd/worker/main.go):

Spin up a bounded worker pool (WORKER_CONCURRENCY, default 5) with structured slog JSON logging.

For each job: load run + test_case + run_result (skip and XACK if already completed), set run status to running if still queued, call internal/llm, retry transient errors (429, 5xx, network/timeout) up to 3 times with exponential backoff + jitter (incrementing attempt_count), and save raw_output, latency_ms, ttft_ms, prompt_tokens, completion_tokens, cost_usd, and status (completed or failed) to run_results.

After updating a run_result, check if any pending/running items remain for that run_id; if zero remain, update runs.status to completed (or failed if all items failed) and set completed_at = NOW().

Implement graceful SIGTERM/SIGINT shutdown: stop pulling new jobs, wait up to 15s for in-flight goroutines to finish and XACK, then exit cleanly.

Update Makefile with run-worker and .env.example with LLM_MODE=mock, LLM_BASE_URL, LLM_API_KEY, and WORKER_CONCURRENCY=5.
