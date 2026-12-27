package db

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
)

// EvalJobContext bundles the joined run_result, parent run, and test_case rows
// required by a worker to execute a single evaluation job.
type EvalJobContext struct {
	RunResult RunResult
	Run       Run
	TestCase  TestCase
}

// CompleteRunResultParams carries the terminal outcome for one run_results row
// persisted atomically alongside the parent run completion check.
type CompleteRunResultParams struct {
	RunResultID      string
	RunID            string
	RawOutput        *string
	LatencyMs        *int
	TTFTMs           *int
	PromptTokens     *int
	CompletionTokens *int
	CostUSD          *float64
	Status           string
	AttemptCount     int
}

// RunCompletionResult reports whether the parent run transitioned to a terminal
// state ("completed" or "failed") during CompleteRunResult or FinalizeRunIfDone.
type RunCompletionResult struct {
	RunFinalized   bool
	FinalRunStatus string
}

// maxCostUSDExclusive is the exclusive upper bound for PostgreSQL NUMERIC(12, 8),
// whose maximum representable value is 9999.99999999.
const maxCostUSDExclusive = 10000.0

// GetEvalJobContext loads the joined run_result, run, and test_case rows for
// runResultID in a single indexed round-trip. Returns ErrNotFound when the row
// (or its cascaded parent project/run) no longer exists.
func (s *Store) GetEvalJobContext(ctx context.Context, runResultID string) (EvalJobContext, error) {
	const q = `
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
WHERE rr.id = $1`

	var out EvalJobContext
	out.Run.RunResults = make([]RunResult, 0)

	err := s.pool.QueryRow(ctx, q, runResultID).Scan(
		&out.RunResult.ID,
		&out.RunResult.RunID,
		&out.RunResult.TestCaseID,
		&out.RunResult.RawOutput,
		&out.RunResult.LatencyMs,
		&out.RunResult.TTFTMs,
		&out.RunResult.PromptTokens,
		&out.RunResult.CompletionTokens,
		&out.RunResult.CostUSD,
		&out.RunResult.DeterministicPass,
		&out.RunResult.JudgeScore,
		&out.RunResult.JudgeReasoning,
		&out.RunResult.Status,
		&out.RunResult.AttemptCount,
		&out.RunResult.CreatedAt,
		&out.Run.ID,
		&out.Run.ProjectID,
		&out.Run.DatasetID,
		&out.Run.IdempotencyKey,
		&out.Run.PromptTemplate,
		&out.Run.ModelConfigJSON,
		&out.Run.Status,
		&out.Run.SummaryJSON,
		&out.Run.GitSHA,
		&out.Run.PRNumber,
		&out.Run.CreatedAt,
		&out.Run.CompletedAt,
		&out.TestCase.ID,
		&out.TestCase.DatasetID,
		&out.TestCase.InputJSON,
		&out.TestCase.ReferenceContext,
		&out.TestCase.AssertionsJSON,
		&out.TestCase.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return EvalJobContext{}, ErrNotFound
		}
		return EvalJobContext{}, fmt.Errorf("query eval job context: %w", err)
	}
	return out, nil
}

// MarkRunRunning atomically transitions runs.status from 'queued' to 'running'.
// It is a safe no-op if the run is already 'running', 'completed', or 'failed'.
func (s *Store) MarkRunRunning(ctx context.Context, runID string) error {
	const q = `
UPDATE runs
SET status = 'running'
WHERE id = $1 AND status = 'queued'`

	if _, err := s.pool.Exec(ctx, q, runID); err != nil {
		return fmt.Errorf("mark run running: %w", err)
	}
	return nil
}

// IncrementRunResultAttempt marks a non-terminal run_result as 'running' and
// atomically increments attempt_count, returning the updated attempt count.
// Returns ErrNotFound if the row does not exist or is already 'completed'/'failed'.
func (s *Store) IncrementRunResultAttempt(ctx context.Context, runResultID string) (int, error) {
	const q = `
UPDATE run_results
SET status = 'running',
    attempt_count = attempt_count + 1
WHERE id = $1
  AND status NOT IN ('completed', 'failed')
RETURNING attempt_count`

	var attemptCount int
	err := s.pool.QueryRow(ctx, q, runResultID).Scan(&attemptCount)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("increment run result attempt: %w", err)
	}
	return attemptCount, nil
}

// CompleteRunResult atomically persists a terminal run_result outcome ('completed'
// or 'failed') and finalizes the parent run when zero 'pending'/'running' items
// remain. It locks the parent runs row FOR UPDATE before updating run_results to
// guarantee strict lock ordering (runs -> run_results) and eliminate concurrent
// READ COMMITTED lost-finalization races.
//
// Milestone 3 grading columns (deterministic_pass, judge_score, judge_reasoning)
// are never modified. For 'failed' results, raw_output, ttft_ms, prompt_tokens,
// completion_tokens, and cost_usd are always written as NULL.
func (s *Store) CompleteRunResult(ctx context.Context, params CompleteRunResultParams) (RunCompletionResult, error) {
	if params.Status != "completed" && params.Status != "failed" {
		return RunCompletionResult{}, fmt.Errorf("invalid run_result terminal status %q", params.Status)
	}
	if params.AttemptCount < 0 {
		return RunCompletionResult{}, fmt.Errorf("invalid attempt_count %d: must be >= 0", params.AttemptCount)
	}
	if err := validateOptionalNonNegativeInt("latency_ms", params.LatencyMs); err != nil {
		return RunCompletionResult{}, err
	}
	if err := validateOptionalNonNegativeInt("ttft_ms", params.TTFTMs); err != nil {
		return RunCompletionResult{}, err
	}
	if err := validateOptionalNonNegativeInt("prompt_tokens", params.PromptTokens); err != nil {
		return RunCompletionResult{}, err
	}
	if err := validateOptionalNonNegativeInt("completion_tokens", params.CompletionTokens); err != nil {
		return RunCompletionResult{}, err
	}

	rawOutput := params.RawOutput
	ttftMs := params.TTFTMs
	promptTokens := params.PromptTokens
	completionTokens := params.CompletionTokens
	costUSD := params.CostUSD

	if params.Status == "failed" {
		// Leave output, TTFT, token counts, and cost NULL on failed rows so downstream
		// graders never mistake missing/error data for model completions.
		rawOutput = nil
		ttftMs = nil
		promptTokens = nil
		completionTokens = nil
		costUSD = nil
	} else if costUSD != nil {
		if math.IsNaN(*costUSD) || math.IsInf(*costUSD, 0) || *costUSD < 0 || *costUSD >= maxCostUSDExclusive || math.Round(*costUSD*1e8)/1e8 >= maxCostUSDExclusive {
			return RunCompletionResult{}, fmt.Errorf("invalid cost_usd %v: must be finite and in [0, %v) after 8-decimal rounding", *costUSD, maxCostUSDExclusive)
		}
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return RunCompletionResult{}, fmt.Errorf("begin complete run result tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var runStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1 FOR UPDATE`, params.RunID).Scan(&runStatus)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return RunCompletionResult{}, ErrNotFound
		}
		return RunCompletionResult{}, fmt.Errorf("lock parent run: %w", err)
	}

	const updateResult = `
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
  AND status NOT IN ('completed', 'failed')`

	if _, err := tx.Exec(
		ctx,
		updateResult,
		params.RunResultID,
		rawOutput,
		params.LatencyMs,
		ttftMs,
		promptTokens,
		completionTokens,
		costUSD,
		params.Status,
		params.AttemptCount,
		params.RunID,
	); err != nil {
		return RunCompletionResult{}, fmt.Errorf("update run_result: %w", err)
	}

	completion, err := finalizeRunInTx(ctx, tx, params.RunID, runStatus)
	if err != nil {
		return RunCompletionResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return RunCompletionResult{}, fmt.Errorf("commit complete run result tx: %w", err)
	}
	return completion, nil
}

// FinalizeRunIfDone acquires a FOR UPDATE lock on the parent run and transitions
// runs.status to 'completed' (or 'failed' iff every run_result failed) with
// completed_at = COALESCE(completed_at, NOW()) when zero 'pending'/'running'
// results remain. Used defensively when skipping already-terminal redelivered jobs.
func (s *Store) FinalizeRunIfDone(ctx context.Context, runID string) (RunCompletionResult, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return RunCompletionResult{}, fmt.Errorf("begin finalize run tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var runStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1 FOR UPDATE`, runID).Scan(&runStatus)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return RunCompletionResult{}, ErrNotFound
		}
		return RunCompletionResult{}, fmt.Errorf("lock parent run: %w", err)
	}

	completion, err := finalizeRunInTx(ctx, tx, runID, runStatus)
	if err != nil {
		return RunCompletionResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return RunCompletionResult{}, fmt.Errorf("commit finalize run tx: %w", err)
	}
	return completion, nil
}

func finalizeRunInTx(ctx context.Context, tx pgx.Tx, runID, currentRunStatus string) (RunCompletionResult, error) {
	if currentRunStatus != "queued" && currentRunStatus != "running" {
		return RunCompletionResult{
			RunFinalized:   false,
			FinalRunStatus: currentRunStatus,
		}, nil
	}

	const countResults = `
SELECT
    COUNT(*) FILTER (WHERE status IN ('pending', 'running')) AS remaining_count,
    COUNT(*) FILTER (WHERE status = 'failed')                AS failed_count,
    COUNT(*)                                                 AS total_count
FROM run_results
WHERE run_id = $1`

	var remainingCount, failedCount, totalCount int64
	if err := tx.QueryRow(ctx, countResults, runID).Scan(&remainingCount, &failedCount, &totalCount); err != nil {
		return RunCompletionResult{}, fmt.Errorf("aggregate run_results counts: %w", err)
	}

	if remainingCount > 0 {
		return RunCompletionResult{
			RunFinalized:   false,
			FinalRunStatus: currentRunStatus,
		}, nil
	}

	finalStatus := "completed"
	if totalCount > 0 && failedCount == totalCount {
		finalStatus = "failed"
	}

	const updateRun = `
UPDATE runs
SET status = $2,
    completed_at = COALESCE(completed_at, NOW())
WHERE id = $1
  AND status IN ('queued', 'running')`

	tag, err := tx.Exec(ctx, updateRun, runID, finalStatus)
	if err != nil {
		return RunCompletionResult{}, fmt.Errorf("finalize run: %w", err)
	}

	return RunCompletionResult{
		RunFinalized:   tag.RowsAffected() > 0,
		FinalRunStatus: finalStatus,
	}, nil
}

func validateOptionalNonNegativeInt(name string, v *int) error {
	if v != nil && *v < 0 {
		return fmt.Errorf("invalid %s %d: must be >= 0", name, *v)
	}
	return nil
}
