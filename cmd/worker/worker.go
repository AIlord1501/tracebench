package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"github.com/AIlord1501/tracebench/internal/db"
	"github.com/AIlord1501/tracebench/internal/llm"
	"github.com/AIlord1501/tracebench/internal/queue"
)

const (
	// DefaultWorkerConcurrency bounds concurrent LLM evaluation jobs per worker.
	DefaultWorkerConcurrency = 5
	// DefaultMaxRetries is the maximum number of retries after an initial transient
	// failure (1 initial attempt + 3 retries = 4 total attempts).
	DefaultMaxRetries = 3
	// DefaultMaxTotalAttempts caps cumulative attempts across worker crashes/reclaims
	// so poison-pill jobs cannot crash-loop forever.
	DefaultMaxTotalAttempts = 10
	// DefaultBaseBackoff is the initial exponential backoff ceiling before jitter.
	DefaultBaseBackoff = 500 * time.Millisecond
	// DefaultMaxBackoff caps both exponential backoff and provider Retry-After hints.
	DefaultMaxBackoff = 8 * time.Second
	// DefaultAttemptTimeout bounds a single LLM attempt safely below the 60s reclaim window.
	DefaultAttemptTimeout = 45 * time.Second
	// DefaultReclaimInterval controls how frequently the coordinator runs XAUTOCLAIM.
	DefaultReclaimInterval = queue.DefaultReclaimInterval
	// DefaultShutdownTimeout bounds graceful draining of in-flight jobs on SIGTERM/SIGINT.
	DefaultShutdownTimeout = 15 * time.Second
	// DefaultAckTimeout bounds the detached post-commit XACK call.
	DefaultAckTimeout = 3 * time.Second
	// DefaultErrorBackoff prevents hot-looping when Redis returns transient errors.
	DefaultErrorBackoff = 500 * time.Millisecond

	maxEmptyReclaimScansPerTick = 5
	maxReadBatchSize            = 10
)

// JobConsumer abstracts the Redis Streams consumer operations required by Worker.
type JobConsumer interface {
	EnsureGroup(ctx context.Context) error
	Read(ctx context.Context, count int64) ([]queue.EvalJob, error)
	Reclaim(ctx context.Context, start string, count int64) ([]queue.EvalJob, string, error)
	Ack(ctx context.Context, messageIDs ...string) error
}

// JobStore abstracts the PostgreSQL persistence methods required by Worker.
type JobStore interface {
	GetEvalJobContext(ctx context.Context, runResultID string) (db.EvalJobContext, error)
	MarkRunRunning(ctx context.Context, runID string) error
	IncrementRunResultAttempt(ctx context.Context, runResultID string) (int, error)
	CompleteRunResult(ctx context.Context, params db.CompleteRunResultParams) (db.RunCompletionResult, error)
	FinalizeRunIfDone(ctx context.Context, runID string) (db.RunCompletionResult, error)
}

// WorkerOptions configures concurrency, retry backoff, reclaim cadence, and shutdown timeouts.
type WorkerOptions struct {
	Concurrency      int
	MaxRetries       int // Negative values default to DefaultMaxRetries; 0 disables retries if MaxRetriesSet is true.
	MaxRetriesSet    bool
	MaxTotalAttempts int
	BaseBackoff      time.Duration
	MaxBackoff       time.Duration
	AttemptTimeout   time.Duration
	ReclaimInterval  time.Duration
	ShutdownTimeout  time.Duration
	AckTimeout       time.Duration
	ErrorBackoff     time.Duration
}

// Worker coordinates bounded concurrent execution of evaluation jobs from Redis Streams.
type Worker struct {
	store            JobStore
	consumer         JobConsumer
	llm              llm.Completer
	logger           *slog.Logger
	concurrency      int
	maxRetries       int
	maxTotalAttempts int
	baseBackoff      time.Duration
	maxBackoff       time.Duration
	attemptTimeout   time.Duration
	reclaimInterval  time.Duration
	shutdownTimeout  time.Duration
	ackTimeout       time.Duration
	errorBackoff     time.Duration

	inFlightMu sync.Mutex
	inFlight   map[string]struct{}
}

// NewWorker creates a Worker with safe production defaults for unset options.
func NewWorker(
	store JobStore,
	consumer JobConsumer,
	llmClient llm.Completer,
	logger *slog.Logger,
	opts WorkerOptions,
) *Worker {
	if logger == nil {
		logger = slog.Default()
	}

	concurrency := opts.Concurrency
	if concurrency < 1 {
		concurrency = DefaultWorkerConcurrency
	}

	maxRetries := opts.MaxRetries
	if !opts.MaxRetriesSet && maxRetries <= 0 {
		maxRetries = DefaultMaxRetries
	}
	if maxRetries < 0 {
		maxRetries = 0
	}

	maxTotalAttempts := opts.MaxTotalAttempts
	if maxTotalAttempts <= 0 {
		maxTotalAttempts = DefaultMaxTotalAttempts
	}

	baseBackoff := opts.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = DefaultBaseBackoff
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = DefaultMaxBackoff
	}
	if maxBackoff < baseBackoff {
		maxBackoff = baseBackoff
	}

	attemptTimeout := opts.AttemptTimeout
	if attemptTimeout <= 0 {
		attemptTimeout = DefaultAttemptTimeout
	}
	reclaimInterval := opts.ReclaimInterval
	if reclaimInterval <= 0 {
		reclaimInterval = DefaultReclaimInterval
	}
	shutdownTimeout := opts.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = DefaultShutdownTimeout
	}
	ackTimeout := opts.AckTimeout
	if ackTimeout <= 0 {
		ackTimeout = DefaultAckTimeout
	}
	errorBackoff := opts.ErrorBackoff
	if errorBackoff <= 0 {
		errorBackoff = DefaultErrorBackoff
	}

	return &Worker{
		store:            store,
		consumer:         consumer,
		llm:              llmClient,
		logger:           logger,
		concurrency:      concurrency,
		maxRetries:       maxRetries,
		maxTotalAttempts: maxTotalAttempts,
		baseBackoff:      baseBackoff,
		maxBackoff:       maxBackoff,
		attemptTimeout:   attemptTimeout,
		reclaimInterval:  reclaimInterval,
		shutdownTimeout:  shutdownTimeout,
		ackTimeout:       ackTimeout,
		errorBackoff:     errorBackoff,
		inFlight:         make(map[string]struct{}),
	}
}

// Run executes the single-coordinator semaphore-gated worker loop until fetchCtx
// is canceled (e.g. via SIGTERM/SIGINT). On cancellation, it immediately stops
// pulling new jobs via XREADGROUP/XAUTOCLAIM while keeping inflightCtx live for
// up to ShutdownTimeout (default 15s) so in-flight goroutines finish LLM execution,
// DB persistence, and XACK cleanly.
func (w *Worker) Run(fetchCtx context.Context) error {
	if w.store == nil || w.consumer == nil || w.llm == nil {
		return errors.New("worker requires non-nil store, consumer, and llm client")
	}

	inflightCtx, cancelInflight := context.WithCancel(context.Background())
	defer cancelInflight()

	sem := make(chan struct{}, w.concurrency)
	var wg sync.WaitGroup

	releaseSlots := func(n int) {
		for i := 0; i < n; i++ {
			<-sem
		}
	}

	dispatchBatch := func(jobs []queue.EvalJob, heldSlots int) int {
		dispatched := 0
		for _, job := range jobs {
			key := inFlightKey(job)
			if !w.tryMarkInFlight(key) {
				w.logger.Info(
					"eval_job_already_inflight",
					"message_id", job.MessageID,
					"run_id", job.RunID,
					"run_result_id", job.RunResultID,
				)
				continue
			}
			if dispatched >= heldSlots {
				// Defensive guard for custom test mocks that ignore COUNT.
				sem <- struct{}{}
			}
			dispatched++
			wg.Add(1)
			go func(j queue.EvalJob, jobKey string) {
				defer wg.Done()
				defer func() { <-sem }()
				defer w.clearInFlight(jobKey)
				defer func() {
					if rec := recover(); rec != nil {
						w.logger.Error(
							"worker_job_panic",
							"message_id", j.MessageID,
							"run_id", j.RunID,
							"run_result_id", j.RunResultID,
							"panic", rec,
							"stack", string(debug.Stack()),
						)
					}
				}()
				w.processJob(inflightCtx, fetchCtx, j)
			}(job, key)
		}
		if heldSlots > dispatched {
			releaseSlots(heldSlots - dispatched)
		}
		return dispatched
	}

	reclaimTicker := time.NewTicker(w.reclaimInterval)
	defer reclaimTicker.Stop()

	// Run one reclaim sweep on startup for prompt crash recovery.
	reclaimDue := true
	reclaimCursor := "0-0"
	emptyReclaimScans := 0

	maxBatch := w.concurrency
	if maxBatch > maxReadBatchSize {
		maxBatch = maxReadBatchSize
	}

coordinatorLoop:
	for {
		if fetchCtx.Err() != nil {
			break
		}

		// Acquire at least 1 concurrency permit before touching Redis so we never
		// prefetch jobs beyond WORKER_CONCURRENCY.
		select {
		case <-fetchCtx.Done():
			break coordinatorLoop
		case sem <- struct{}{}:
		}

		slots := 1
	acquireMore:
		for slots < maxBatch {
			select {
			case sem <- struct{}{}:
				slots++
			default:
				break acquireMore
			}
		}

		if fetchCtx.Err() != nil {
			releaseSlots(slots)
			break
		}

		select {
		case <-reclaimTicker.C:
			reclaimDue = true
			emptyReclaimScans = 0
		default:
		}

		if reclaimDue {
			claimed, nextStart, err := w.consumer.Reclaim(fetchCtx, reclaimCursor, int64(slots))
			if err != nil {
				if fetchCtx.Err() != nil {
					releaseSlots(slots)
					break
				}
				if queue.IsNoGroupError(err) {
					w.logger.Warn("reclaim_nogroup_detected", "error", err)
					if ensureErr := w.consumer.EnsureGroup(fetchCtx); ensureErr != nil {
						w.logger.Error("ensure_group_failed", "error", ensureErr)
					}
				} else {
					w.logger.Error("reclaim_jobs_failed", "cursor", reclaimCursor, "error", err)
				}
				reclaimDue = false
				emptyReclaimScans = 0
			} else {
				reclaimCursor = nextStart
				if len(claimed) > 0 {
					w.logger.Info("reclaimed_eval_jobs", "count", len(claimed), "next_cursor", nextStart)
					dispatched := dispatchBatch(claimed, slots)
					if dispatched > 0 {
						emptyReclaimScans = 0
						if nextStart == "0-0" {
							reclaimDue = false
						}
						continue
					}
					if nextStart == "0-0" {
						reclaimDue = false
						emptyReclaimScans = 0
					} else {
						emptyReclaimScans++
						if emptyReclaimScans >= maxEmptyReclaimScansPerTick {
							reclaimDue = false
							emptyReclaimScans = 0
						}
					}
					continue
				}
				if nextStart == "0-0" {
					reclaimDue = false
					emptyReclaimScans = 0
				} else {
					emptyReclaimScans++
					if emptyReclaimScans >= maxEmptyReclaimScansPerTick {
						reclaimDue = false
						emptyReclaimScans = 0
					}
				}
			}
		}

		jobs, err := w.consumer.Read(fetchCtx, int64(slots))
		if err != nil {
			releaseSlots(slots)
			if fetchCtx.Err() != nil {
				break
			}
			if queue.IsNoGroupError(err) {
				w.logger.Warn("read_nogroup_detected", "error", err)
				if ensureErr := w.consumer.EnsureGroup(fetchCtx); ensureErr != nil {
					w.logger.Error("ensure_group_failed", "error", ensureErr)
				}
			} else {
				w.logger.Error("read_jobs_failed", "error", err)
			}
			sleepCancelable(fetchCtx, w.errorBackoff)
			continue
		}

		if len(jobs) == 0 {
			releaseSlots(slots)
			continue
		}

		dispatchBatch(jobs, slots)
	}

	w.logger.Info("worker_draining_inflight", "shutdown_timeout", w.shutdownTimeout.String())

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(w.shutdownTimeout)
	defer timer.Stop()

	select {
	case <-done:
		cancelInflight()
		w.logger.Info("worker_stopped")
		return nil
	case <-timer.C:
		w.logger.Warn("worker_shutdown_timeout", "timeout", w.shutdownTimeout.String())
		cancelInflight()
		unwindTimer := time.NewTimer(2 * time.Second)
		defer unwindTimer.Stop()
		select {
		case <-done:
		case <-unwindTimer.C:
		}
		return fmt.Errorf("worker shutdown timed out after %s with jobs still in flight", w.shutdownTimeout)
	}
}

func (w *Worker) processJob(inflightCtx, fetchCtx context.Context, job queue.EvalJob) {
	if !isValidUUID(job.RunResultID) || (job.RunID != "" && !isValidUUID(job.RunID)) {
		w.logger.Error(
			"malformed_eval_job",
			"message_id", job.MessageID,
			"run_id", job.RunID,
			"run_result_id", job.RunResultID,
		)
		w.ackJob(inflightCtx, job)
		return
	}

	execCtx, err := w.store.GetEvalJobContext(inflightCtx, job.RunResultID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			w.logger.Warn(
				"eval_job_not_found",
				"message_id", job.MessageID,
				"run_id", job.RunID,
				"run_result_id", job.RunResultID,
			)
			w.ackJob(inflightCtx, job)
			return
		}
		w.logger.Error(
			"eval_job_load_failed",
			"message_id", job.MessageID,
			"run_id", job.RunID,
			"run_result_id", job.RunResultID,
			"error", err,
		)
		return
	}

	runID := execCtx.Run.ID

	// Skip already-terminal jobs (for example, redelivered after a post-commit pre-XACK crash).
	if execCtx.RunResult.Status == "completed" || execCtx.RunResult.Status == "failed" {
		if execCtx.Run.Status == "queued" || execCtx.Run.Status == "running" {
			fin, finErr := w.store.FinalizeRunIfDone(inflightCtx, runID)
			if finErr != nil {
				w.logger.Error(
					"eval_run_finalize_defense_failed",
					"message_id", job.MessageID,
					"run_id", runID,
					"run_result_id", job.RunResultID,
					"error", finErr,
				)
				return
			}
			if fin.RunFinalized {
				w.logger.Info("eval_run_finalized", "run_id", runID, "status", fin.FinalRunStatus)
			}
		}
		w.logger.Info(
			"eval_job_skipped_terminal",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"status", execCtx.RunResult.Status,
		)
		w.ackJob(inflightCtx, job)
		return
	}

	// Poison-pill cap across repeated worker crashes/reclaims.
	if execCtx.RunResult.AttemptCount >= w.maxTotalAttempts {
		w.logger.Error(
			"eval_job_max_total_attempts_exceeded",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"attempt_count", execCtx.RunResult.AttemptCount,
			"max_total_attempts", w.maxTotalAttempts,
		)
		completion, saveErr := w.store.CompleteRunResult(inflightCtx, db.CompleteRunResultParams{
			RunResultID:  job.RunResultID,
			RunID:        runID,
			Status:       "failed",
			AttemptCount: execCtx.RunResult.AttemptCount,
		})
		if saveErr != nil {
			w.logger.Error("eval_job_save_failed", "run_id", runID, "run_result_id", job.RunResultID, "error", saveErr)
			return
		}
		if completion.RunFinalized {
			w.logger.Info("eval_run_finalized", "run_id", runID, "status", completion.FinalRunStatus)
		}
		w.ackJob(inflightCtx, job)
		return
	}

	if err := w.store.MarkRunRunning(inflightCtx, runID); err != nil {
		w.logger.Error(
			"mark_run_running_failed",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"error", err,
		)
		return
	}

	req := llm.CompletionRequest{
		PromptTemplate:   execCtx.Run.PromptTemplate,
		InputJSON:        execCtx.TestCase.InputJSON,
		ReferenceContext: execCtx.TestCase.ReferenceContext,
		ModelConfigJSON:  execCtx.Run.ModelConfigJSON,
	}

	var (
		succeeded     bool
		llmResp       llm.CompletionResponse
		attemptCount  int
		lastLatencyMs int
		lastErr       error
	)

	for retry := 0; retry <= w.maxRetries; retry++ {
		if inflightCtx.Err() != nil {
			w.logger.Warn(
				"eval_job_aborted_shutdown",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
			)
			return
		}

		attemptCount, err = w.store.IncrementRunResultAttempt(inflightCtx, job.RunResultID)
		if err != nil {
			if errors.Is(err, db.ErrNotFound) {
				// Concurrently finished by another worker.
				w.logger.Info(
					"eval_job_already_terminal_on_attempt",
					"message_id", job.MessageID,
					"run_id", runID,
					"run_result_id", job.RunResultID,
				)
				w.ackJob(inflightCtx, job)
				return
			}
			w.logger.Error(
				"increment_attempt_failed",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"error", err,
			)
			return
		}

		if attemptCount > w.maxTotalAttempts {
			lastErr = fmt.Errorf("max total attempts (%d) exceeded", w.maxTotalAttempts)
			w.logger.Error(
				"eval_job_max_total_attempts_exceeded",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
				"max_total_attempts", w.maxTotalAttempts,
			)
			break
		}

		attemptStart := time.Now()
		attemptCtx, attemptCancel := context.WithTimeout(inflightCtx, w.attemptTimeout)
		resp, callErr := w.llm.Complete(attemptCtx, req)
		attemptCancel()
		lastLatencyMs = int(time.Since(attemptStart).Milliseconds())
		if lastLatencyMs < 0 {
			lastLatencyMs = 0
		}

		if callErr == nil {
			succeeded = true
			llmResp = resp
			break
		}
		lastErr = callErr

		// If the 15s grace deadline canceled inflightCtx, abort without marking failed or XACKing.
		if inflightCtx.Err() != nil {
			w.logger.Warn(
				"eval_job_aborted_shutdown",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
				"error", callErr,
			)
			return
		}

		if !llm.IsRetryable(callErr) {
			w.logger.Warn(
				"eval_job_permanent_error",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
				"error", callErr,
			)
			break
		}

		if attemptCount >= w.maxTotalAttempts {
			w.logger.Error(
				"eval_job_max_total_attempts_exceeded",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
				"max_total_attempts", w.maxTotalAttempts,
				"error", callErr,
			)
			break
		}

		if retry == w.maxRetries {
			w.logger.Error(
				"eval_job_retries_exhausted",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
				"max_retries", w.maxRetries,
				"error", callErr,
			)
			break
		}

		// During graceful shutdown, do not start new retry backoffs after a transient failure;
		// leave the message unacked so XAUTOCLAIM cleanly recovers it on restart.
		if fetchCtx.Err() != nil {
			w.logger.Info(
				"eval_job_skipping_retry_on_shutdown",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
				"error", callErr,
			)
			return
		}

		delay := w.computeBackoff(retry, callErr)
		w.logger.Warn(
			"eval_job_retry_scheduled",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"attempt_count", attemptCount,
			"retry", retry+1,
			"delay_ms", delay.Milliseconds(),
			"error", callErr,
		)

		if !waitBackoff(fetchCtx, inflightCtx, delay) {
			w.logger.Info(
				"eval_job_retry_aborted_shutdown",
				"message_id", job.MessageID,
				"run_id", runID,
				"run_result_id", job.RunResultID,
				"attempt_count", attemptCount,
			)
			return
		}
	}

	var params db.CompleteRunResultParams
	if succeeded {
		rawOut := llmResp.RawOutput
		lat := llmResp.LatencyMs
		ttft := llmResp.TTFTMs
		pt := llmResp.PromptTokens
		ct := llmResp.CompletionTokens
		cost := llmResp.CostUSD
		params = db.CompleteRunResultParams{
			RunResultID:      job.RunResultID,
			RunID:            runID,
			RawOutput:        &rawOut,
			LatencyMs:        &lat,
			TTFTMs:           &ttft,
			PromptTokens:     &pt,
			CompletionTokens: &ct,
			CostUSD:          &cost,
			Status:           "completed",
			AttemptCount:     attemptCount,
		}
	} else {
		lat := lastLatencyMs
		params = db.CompleteRunResultParams{
			RunResultID:  job.RunResultID,
			RunID:        runID,
			LatencyMs:    &lat,
			Status:       "failed",
			AttemptCount: attemptCount,
		}
	}

	completion, err := w.store.CompleteRunResult(inflightCtx, params)
	if err != nil {
		w.logger.Error(
			"eval_job_save_failed",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"status", params.Status,
			"error", err,
		)
		return
	}

	if succeeded {
		w.logger.Info(
			"eval_job_completed",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"model", llmResp.Model,
			"latency_ms", llmResp.LatencyMs,
			"ttft_ms", llmResp.TTFTMs,
			"prompt_tokens", llmResp.PromptTokens,
			"completion_tokens", llmResp.CompletionTokens,
			"cost_usd", llmResp.CostUSD,
			"attempt_count", attemptCount,
		)
	} else {
		w.logger.Error(
			"eval_job_failed",
			"message_id", job.MessageID,
			"run_id", runID,
			"run_result_id", job.RunResultID,
			"attempt_count", attemptCount,
			"error", lastErr,
		)
	}

	if completion.RunFinalized {
		w.logger.Info("eval_run_finalized", "run_id", runID, "status", completion.FinalRunStatus)
	}

	w.ackJob(inflightCtx, job)
}

func (w *Worker) ackJob(inflightCtx context.Context, job queue.EvalJob) {
	if job.MessageID == "" {
		return
	}
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(inflightCtx), w.ackTimeout)
	defer cancel()
	if err := w.consumer.Ack(ackCtx, job.MessageID); err != nil {
		w.logger.Error(
			"eval_job_ack_failed",
			"message_id", job.MessageID,
			"run_id", job.RunID,
			"run_result_id", job.RunResultID,
			"error", err,
		)
	}
}

// computeBackoff applies exponential backoff with equal jitter (math/rand/v2)
// and honors provider Retry-After hints capped at maxBackoff.
func (w *Worker) computeBackoff(retry int, err error) time.Duration {
	exp := w.baseBackoff
	for i := 0; i < retry; i++ {
		if exp >= w.maxBackoff/2 {
			exp = w.maxBackoff
			break
		}
		exp *= 2
	}
	if exp > w.maxBackoff {
		exp = w.maxBackoff
	}

	half := exp / 2
	delay := half
	if half > 0 {
		delay += time.Duration(rand.Int64N(int64(half) + 1))
	}

	if ra, ok := llm.RetryAfter(err); ok && ra > 0 {
		if ra > w.maxBackoff {
			ra = w.maxBackoff
		}
		if ra > delay {
			delay = ra
		}
	}
	return delay
}

func waitBackoff(fetchCtx, inflightCtx context.Context, d time.Duration) bool {
	if d <= 0 {
		return fetchCtx.Err() == nil && inflightCtx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-fetchCtx.Done():
		return false
	case <-inflightCtx.Done():
		return false
	}
}

func sleepCancelable(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func inFlightKey(job queue.EvalJob) string {
	if job.RunResultID != "" {
		return job.RunResultID
	}
	return job.MessageID
}

func (w *Worker) tryMarkInFlight(key string) bool {
	if key == "" {
		return true
	}
	w.inFlightMu.Lock()
	defer w.inFlightMu.Unlock()
	if w.inFlight == nil {
		w.inFlight = make(map[string]struct{})
	}
	if _, exists := w.inFlight[key]; exists {
		return false
	}
	w.inFlight[key] = struct{}{}
	return true
}

func (w *Worker) clearInFlight(key string) {
	if key == "" {
		return
	}
	w.inFlightMu.Lock()
	delete(w.inFlight, key)
	w.inFlightMu.Unlock()
}
