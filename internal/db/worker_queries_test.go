package db_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AIlord1501/tracebench/internal/config"
	"github.com/AIlord1501/tracebench/internal/db"
)

func setupTestStore(t *testing.T) (*db.Store, string) {
	t.Helper()
	if os.Getenv("SKIP_INTEGRATION") == "1" {
		t.Skip("SKIP_INTEGRATION=1")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := db.RunMigrations(ctx, pool, filepath.Join("..", "..", "migrations")); err != nil {
		t.Fatalf("run migrations: %v", err)
	}

	store := db.NewStore(pool)

	var randBytes [16]byte
	if _, err := rand.Read(randBytes[:]); err != nil {
		t.Fatalf("rand apiKeyHash: %v", err)
	}
	proj, err := store.CreateProject(ctx, "db-worker-queries-test", hex.EncodeToString(randBytes[:]))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_, _ = pool.Exec(cleanCtx, `DELETE FROM projects WHERE id = $1`, proj.ID)
	})

	return store, proj.ID
}

func seedTestRun(t *testing.T, store *db.Store, projectID, idemKey string, numCases int) db.Run {
	t.Helper()
	ctx := context.Background()

	cases := make([]db.NewTestCase, numCases)
	for i := range cases {
		ref := fmt.Sprintf("context-%d", i)
		cases[i] = db.NewTestCase{
			InputJSON:        json.RawMessage(fmt.Sprintf(`{"question":"Q%d"}`, i)),
			ReferenceContext: &ref,
			AssertionsJSON:   json.RawMessage(`[]`),
		}
	}

	ds, err := store.CreateDatasetWithTestCases(ctx, projectID, "ds-"+idemKey, "desc", cases)
	if err != nil {
		t.Fatalf("CreateDatasetWithTestCases: %v", err)
	}

	run, created, err := store.CreateOrGetRun(ctx, db.CreateRunParams{
		ProjectID:       projectID,
		DatasetID:       ds.ID,
		IdempotencyKey:  idemKey,
		PromptTemplate:  "Answer: {{question}}",
		ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini","temperature":0}`),
	})
	if err != nil || !created {
		t.Fatalf("CreateOrGetRun: created=%v err=%v", created, err)
	}
	return run
}

func TestWorkerQueriesLifecycleAndConcurrentFinalization(t *testing.T) {
	store, projectID := setupTestStore(t)
	ctx := context.Background()

	const numItems = 12
	run := seedTestRun(t, store, projectID, "concurrent-finalize", numItems)

	// Verify GetEvalJobContext returns ErrNotFound for unknown UUID.
	if _, err := store.GetEvalJobContext(ctx, "00000000-0000-0000-0000-000000000099"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("GetEvalJobContext missing err = %v, want ErrNotFound", err)
	}

	// Verify GetEvalJobContext loads all 3 joined tables accurately.
	firstRR := run.RunResults[0]
	jobCtx, err := store.GetEvalJobContext(ctx, firstRR.ID)
	if err != nil {
		t.Fatalf("GetEvalJobContext: %v", err)
	}
	if jobCtx.RunResult.ID != firstRR.ID || jobCtx.Run.ID != run.ID || jobCtx.TestCase.ID != firstRR.TestCaseID {
		t.Fatalf("unexpected joined IDs: %+v", jobCtx)
	}
	if jobCtx.Run.PromptTemplate != "Answer: {{question}}" {
		t.Errorf("PromptTemplate = %q, want Answer: {{question}}", jobCtx.Run.PromptTemplate)
	}
	if jobCtx.TestCase.ReferenceContext == nil || len(*jobCtx.TestCase.ReferenceContext) == 0 {
		t.Errorf("ReferenceContext = %v, want non-empty context", jobCtx.TestCase.ReferenceContext)
	}

	// MarkRunRunning transitions queued -> running and is idempotent.
	if err := store.MarkRunRunning(ctx, run.ID); err != nil {
		t.Fatalf("MarkRunRunning: %v", err)
	}
	if err := store.MarkRunRunning(ctx, run.ID); err != nil {
		t.Fatalf("second MarkRunRunning: %v", err)
	}
	fetched, err := store.GetRunByID(ctx, projectID, run.ID)
	if err != nil {
		t.Fatalf("GetRunByID: %v", err)
	}
	if fetched.Status != "running" {
		t.Fatalf("run.Status = %q, want running", fetched.Status)
	}

	// Complete all 12 items concurrently and verify exactly one worker finalizes the run.
	var finalizedCount atomic.Int32
	start := make(chan struct{})
	errCh := make(chan error, numItems)
	var wg sync.WaitGroup
	wg.Add(numItems)

	for i, rr := range run.RunResults {
		go func(idx int, rrID string) {
			defer wg.Done()
			<-start

			attempt, err := store.IncrementRunResultAttempt(ctx, rrID)
			if err != nil {
				errCh <- fmt.Errorf("item %d increment: %w", idx, err)
				return
			}
			out := fmt.Sprintf("answer-%d", idx)
			lat := 150 + idx
			ttft := 50
			pt := 12
			ct := 8
			cost := 0.0000066

			res, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
				RunResultID:      rrID,
				RunID:            run.ID,
				RawOutput:        &out,
				LatencyMs:        &lat,
				TTFTMs:           &ttft,
				PromptTokens:     &pt,
				CompletionTokens: &ct,
				CostUSD:          &cost,
				Status:           "completed",
				AttemptCount:     attempt,
			})
			if err != nil {
				errCh <- fmt.Errorf("item %d complete: %w", idx, err)
				return
			}
			if res.RunFinalized {
				finalizedCount.Add(1)
			}
		}(i, rr.ID)
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent worker error: %v", err)
	}
	if finalizedCount.Load() != 1 {
		t.Fatalf("finalizedCount = %d, want exactly 1", finalizedCount.Load())
	}

	finalRun, err := store.GetRunByID(ctx, projectID, run.ID)
	if err != nil {
		t.Fatalf("GetRunByID final: %v", err)
	}
	if finalRun.Status != "completed" {
		t.Fatalf("finalRun.Status = %q, want completed", finalRun.Status)
	}
	if finalRun.CompletedAt == nil {
		t.Fatal("finalRun.CompletedAt is nil, want non-nil")
	}

	// Idempotency checks: completed row cannot increment attempts or be overwritten by failed.
	if _, err := store.IncrementRunResultAttempt(ctx, firstRR.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("IncrementRunResultAttempt on completed row err = %v, want ErrNotFound", err)
	}
	if _, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
		RunResultID:  firstRR.ID,
		RunID:        run.ID,
		Status:       "failed",
		AttemptCount: 99,
	}); err != nil {
		t.Fatalf("idempotent CompleteRunResult error: %v", err)
	}

	afterOverwriteAttempt, err := store.GetEvalJobContext(ctx, firstRR.ID)
	if err != nil {
		t.Fatalf("GetEvalJobContext after overwrite attempt: %v", err)
	}
	if afterOverwriteAttempt.RunResult.Status != "completed" || afterOverwriteAttempt.RunResult.AttemptCount != 1 {
		t.Fatalf("completed row was mutated: status=%q attempts=%d", afterOverwriteAttempt.RunResult.Status, afterOverwriteAttempt.RunResult.AttemptCount)
	}
	// Milestone 3 grading columns must remain untouched (NULL).
	if afterOverwriteAttempt.RunResult.DeterministicPass != nil || afterOverwriteAttempt.RunResult.JudgeScore != nil || afterOverwriteAttempt.RunResult.JudgeReasoning != nil {
		t.Fatalf("M3 grading columns were modified: %+v", afterOverwriteAttempt.RunResult)
	}
}

func TestWorkerQueriesPartialAndAllFailedFinalization(t *testing.T) {
	store, projectID := setupTestStore(t)
	ctx := context.Background()

	t.Run("partial_failure_marks_run_completed", func(t *testing.T) {
		run := seedTestRun(t, store, projectID, "partial-failure", 2)
		if err := store.MarkRunRunning(ctx, run.ID); err != nil {
			t.Fatalf("MarkRunRunning: %v", err)
		}

		// Item 0 succeeds.
		out := "ok"
		lat := 120
		ttft := 40
		pt, ct := 10, 5
		cost := 0.0000045
		res0, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
			RunResultID:      run.RunResults[0].ID,
			RunID:            run.ID,
			RawOutput:        &out,
			LatencyMs:        &lat,
			TTFTMs:           &ttft,
			PromptTokens:     &pt,
			CompletionTokens: &ct,
			CostUSD:          &cost,
			Status:           "completed",
			AttemptCount:     1,
		})
		if err != nil {
			t.Fatalf("CompleteRunResult[0]: %v", err)
		}
		if res0.RunFinalized {
			t.Fatal("run should not finalize while item 1 is pending")
		}

		// Item 1 fails (even if caller accidentally passed non-nil output/cost, DB layer enforces NULL).
		badOut := "must-be-nulled"
		res1, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
			RunResultID:      run.RunResults[1].ID,
			RunID:            run.ID,
			RawOutput:        &badOut,
			LatencyMs:        &lat,
			TTFTMs:           &ttft,
			PromptTokens:     &pt,
			CompletionTokens: &ct,
			CostUSD:          &cost,
			Status:           "failed",
			AttemptCount:     4,
		})
		if err != nil {
			t.Fatalf("CompleteRunResult[1]: %v", err)
		}
		if !res1.RunFinalized || res1.FinalRunStatus != "completed" {
			t.Fatalf("res1 = %+v, want finalized=true status=completed", res1)
		}

		finalRun, err := store.GetRunByID(ctx, projectID, run.ID)
		if err != nil {
			t.Fatalf("GetRunByID: %v", err)
		}
		if finalRun.Status != "completed" || finalRun.CompletedAt == nil {
			t.Fatalf("finalRun status=%q completed_at=%v, want completed + non-nil", finalRun.Status, finalRun.CompletedAt)
		}
		var failedRow *db.RunResult
		for i := range finalRun.RunResults {
			if finalRun.RunResults[i].ID == run.RunResults[1].ID {
				failedRow = &finalRun.RunResults[i]
				break
			}
		}
		if failedRow == nil {
			t.Fatalf("failed row %s not found in finalRun.RunResults", run.RunResults[1].ID)
		}
		if failedRow.Status != "failed" || failedRow.AttemptCount != 4 {
			t.Fatalf("failedRow status=%q attempts=%d, want failed/4", failedRow.Status, failedRow.AttemptCount)
		}
		if failedRow.RawOutput != nil || failedRow.TTFTMs != nil || failedRow.PromptTokens != nil || failedRow.CompletionTokens != nil || failedRow.CostUSD != nil {
			t.Fatalf("failedRow must have NULL output/ttft/tokens/cost, got %+v", *failedRow)
		}
	})

	t.Run("all_failed_marks_run_failed", func(t *testing.T) {
		run := seedTestRun(t, store, projectID, "all-failed", 2)
		lat := 50
		for i, rr := range run.RunResults {
			res, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
				RunResultID:  rr.ID,
				RunID:        run.ID,
				LatencyMs:    &lat,
				Status:       "failed",
				AttemptCount: 1,
			})
			if err != nil {
				t.Fatalf("CompleteRunResult[%d]: %v", i, err)
			}
			if i == 0 && res.RunFinalized {
				t.Fatal("should not finalize after first of 2 items")
			}
			if i == 1 && (!res.RunFinalized || res.FinalRunStatus != "failed") {
				t.Fatalf("final result = %+v, want finalized=true status=failed", res)
			}
		}

		finalRun, err := store.GetRunByID(ctx, projectID, run.ID)
		if err != nil {
			t.Fatalf("GetRunByID: %v", err)
		}
		if finalRun.Status != "failed" || finalRun.CompletedAt == nil {
			t.Fatalf("finalRun status=%q completed_at=%v, want failed + non-nil", finalRun.Status, finalRun.CompletedAt)
		}
	})

	t.Run("finalize_run_if_done_recovers_stuck_run", func(t *testing.T) {
		run := seedTestRun(t, store, projectID, "finalize-defense", 1)
		// Simulate a run_result updated to completed while run remained running.
		if _, err := store.Pool().Exec(ctx, `UPDATE run_results SET status = 'completed' WHERE id = $1`, run.RunResults[0].ID); err != nil {
			t.Fatalf("force run_result completed: %v", err)
		}
		res, err := store.FinalizeRunIfDone(ctx, run.ID)
		if err != nil {
			t.Fatalf("FinalizeRunIfDone: %v", err)
		}
		if !res.RunFinalized || res.FinalRunStatus != "completed" {
			t.Fatalf("FinalizeRunIfDone = %+v, want finalized=true completed", res)
		}
		// Calling a second time is a no-op.
		res2, err := store.FinalizeRunIfDone(ctx, run.ID)
		if err != nil {
			t.Fatalf("second FinalizeRunIfDone: %v", err)
		}
		if res2.RunFinalized || res2.FinalRunStatus != "completed" {
			t.Fatalf("second FinalizeRunIfDone = %+v, want finalized=false completed", res2)
		}
	})

	t.Run("cost_usd_validation_rejects_nonfinite_and_out_of_range", func(t *testing.T) {
		run := seedTestRun(t, store, projectID, "cost-validation", 1)
		for _, badCost := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -0.01, 9999.999999995, 9999.999999996, 10000.0} {
			c := badCost
			_, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
				RunResultID:  run.RunResults[0].ID,
				RunID:        run.ID,
				CostUSD:      &c,
				Status:       "completed",
				AttemptCount: 1,
			})
			if err == nil {
				t.Errorf("CompleteRunResult accepted invalid cost_usd=%v", badCost)
			}
		}

		// Maximum representable NUMERIC(12, 8) value (9999.99999999) must succeed.
		maxValidCost := 9999.99999999
		out := "max-cost-ok"
		res, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
			RunResultID:  run.RunResults[0].ID,
			RunID:        run.ID,
			RawOutput:    &out,
			CostUSD:      &maxValidCost,
			Status:       "completed",
			AttemptCount: 1,
		})
		if err != nil {
			t.Fatalf("CompleteRunResult rejected max valid cost_usd=%v: %v", maxValidCost, err)
		}
		if !res.RunFinalized || res.FinalRunStatus != "completed" {
			t.Fatalf("CompleteRunResult(maxValidCost) = %+v, want finalized completed", res)
		}
	})

	t.Run("terminal_failed_immutability_and_run_consistency", func(t *testing.T) {
		run := seedTestRun(t, store, projectID, "failed-immutable", 1)
		rrID := run.RunResults[0].ID
		lat := 75

		// Mark the run_result failed at attempt 3, finalizing runs.status = 'failed'.
		resFail, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
			RunResultID:  rrID,
			RunID:        run.ID,
			LatencyMs:    &lat,
			Status:       "failed",
			AttemptCount: 3,
		})
		if err != nil {
			t.Fatalf("CompleteRunResult(failed): %v", err)
		}
		if !resFail.RunFinalized || resFail.FinalRunStatus != "failed" {
			t.Fatalf("resFail = %+v, want finalized=true status=failed", resFail)
		}

		// A slower concurrent attempt trying to write completed with attempt=1 must NOT
		// overwrite the terminal 'failed' row, regress attempt_count, or desync runs.status.
		lateOut := "stale-late-completion"
		lateTTFT := 20
		latePT, lateCT := 10, 5
		lateCost := 0.00001
		resLate, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
			RunResultID:      rrID,
			RunID:            run.ID,
			RawOutput:        &lateOut,
			LatencyMs:        &lat,
			TTFTMs:           &lateTTFT,
			PromptTokens:     &latePT,
			CompletionTokens: &lateCT,
			CostUSD:          &lateCost,
			Status:           "completed",
			AttemptCount:     1,
		})
		if err != nil {
			t.Fatalf("late CompleteRunResult(completed) error: %v", err)
		}
		if resLate.RunFinalized || resLate.FinalRunStatus != "failed" {
			t.Fatalf("resLate = %+v, want finalized=false status=failed", resLate)
		}

		// Verify run_result remains failed with attempt_count=3 and NULL completion fields.
		gotCtx, err := store.GetEvalJobContext(ctx, rrID)
		if err != nil {
			t.Fatalf("GetEvalJobContext: %v", err)
		}
		if gotCtx.RunResult.Status != "failed" {
			t.Fatalf("run_result.Status = %q, want failed", gotCtx.RunResult.Status)
		}
		if gotCtx.RunResult.AttemptCount != 3 {
			t.Fatalf("run_result.AttemptCount = %d, want 3 (must not regress)", gotCtx.RunResult.AttemptCount)
		}
		if gotCtx.RunResult.RawOutput != nil || gotCtx.RunResult.TTFTMs != nil || gotCtx.RunResult.PromptTokens != nil || gotCtx.RunResult.CompletionTokens != nil || gotCtx.RunResult.CostUSD != nil {
			t.Fatalf("failed run_result metrics were mutated: %+v", gotCtx.RunResult)
		}

		// Verify parent run remains failed with completed_at set.
		gotRun, err := store.GetRunByID(ctx, projectID, run.ID)
		if err != nil {
			t.Fatalf("GetRunByID: %v", err)
		}
		if gotRun.Status != "failed" || gotRun.CompletedAt == nil {
			t.Fatalf("gotRun status=%q completed_at=%v, want failed + non-nil", gotRun.Status, gotRun.CompletedAt)
		}
	})

	t.Run("complete_run_result_preserves_monotonic_attempt_count", func(t *testing.T) {
		run := seedTestRun(t, store, projectID, "monotonic-attempt-count", 1)
		rrID := run.RunResults[0].ID

		// Simulate two concurrent attempt increments raising DB attempt_count to 2.
		a1, err := store.IncrementRunResultAttempt(ctx, rrID)
		if err != nil || a1 != 1 {
			t.Fatalf("IncrementRunResultAttempt #1 = (%d, %v), want (1, nil)", a1, err)
		}
		a2, err := store.IncrementRunResultAttempt(ctx, rrID)
		if err != nil || a2 != 2 {
			t.Fatalf("IncrementRunResultAttempt #2 = (%d, %v), want (2, nil)", a2, err)
		}

		// Earlier attempt #1 finishes and calls CompleteRunResult with attempt=1.
		out := "completed-by-attempt-1"
		lat := 100
		ttft := 30
		pt, ct := 8, 4
		cost := 0.000004
		res, err := store.CompleteRunResult(ctx, db.CompleteRunResultParams{
			RunResultID:      rrID,
			RunID:            run.ID,
			RawOutput:        &out,
			LatencyMs:        &lat,
			TTFTMs:           &ttft,
			PromptTokens:     &pt,
			CompletionTokens: &ct,
			CostUSD:          &cost,
			Status:           "completed",
			AttemptCount:     1,
		})
		if err != nil {
			t.Fatalf("CompleteRunResult: %v", err)
		}
		if !res.RunFinalized || res.FinalRunStatus != "completed" {
			t.Fatalf("res = %+v, want finalized=true completed", res)
		}

		gotCtx, err := store.GetEvalJobContext(ctx, rrID)
		if err != nil {
			t.Fatalf("GetEvalJobContext: %v", err)
		}
		if gotCtx.RunResult.Status != "completed" {
			t.Fatalf("run_result.Status = %q, want completed", gotCtx.RunResult.Status)
		}
		if gotCtx.RunResult.AttemptCount != 2 {
			t.Fatalf("run_result.AttemptCount = %d, want 2 (monotonic GREATEST)", gotCtx.RunResult.AttemptCount)
		}
	})
}
