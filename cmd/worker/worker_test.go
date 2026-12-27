package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AIlord1501/tracebench/internal/api"
	"github.com/AIlord1501/tracebench/internal/config"
	"github.com/AIlord1501/tracebench/internal/db"
	"github.com/AIlord1501/tracebench/internal/llm"
	"github.com/AIlord1501/tracebench/internal/queue"
	"github.com/redis/go-redis/v9"
)

// --- Unit test fakes ---

type fakeConsumer struct {
	mu           sync.Mutex
	readQueue    []queue.EvalJob
	reclaimQueue [][]queue.EvalJob
	reclaimCur   []string
	acked        []string
	readCalls    int
	reclaimCalls int
	onRead       func()
}

func (f *fakeConsumer) EnsureGroup(_ context.Context) error { return nil }

func (f *fakeConsumer) Read(ctx context.Context, count int64) ([]queue.EvalJob, error) {
	f.mu.Lock()
	f.readCalls++
	if f.onRead != nil {
		cb := f.onRead
		f.mu.Unlock()
		cb()
		f.mu.Lock()
	}
	if len(f.readQueue) > 0 {
		n := int(count)
		if n > len(f.readQueue) {
			n = len(f.readQueue)
		}
		batch := append([]queue.EvalJob(nil), f.readQueue[:n]...)
		f.readQueue = f.readQueue[n:]
		f.mu.Unlock()
		return batch, nil
	}
	f.mu.Unlock()

	timer := time.NewTimer(15 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeConsumer) Reclaim(_ context.Context, _ string, count int64) ([]queue.EvalJob, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reclaimCalls++
	if len(f.reclaimQueue) == 0 {
		return nil, "0-0", nil
	}
	batch := f.reclaimQueue[0]
	f.reclaimQueue = f.reclaimQueue[1:]
	next := "0-0"
	if len(f.reclaimCur) > 0 {
		next = f.reclaimCur[0]
		f.reclaimCur = f.reclaimCur[1:]
	}
	if int64(len(batch)) > count && count > 0 {
		rem := append([]queue.EvalJob(nil), batch[count:]...)
		batch = batch[:count]
		f.reclaimQueue = append([][]queue.EvalJob{rem}, f.reclaimQueue...)
		f.reclaimCur = append([]string{next}, f.reclaimCur...)
	}
	return batch, next, nil
}

func (f *fakeConsumer) Ack(_ context.Context, messageIDs ...string) error {
	f.mu.Lock()
	f.acked = append(f.acked, messageIDs...)
	f.mu.Unlock()
	return nil
}

func (f *fakeConsumer) ackedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.acked...)
}

type fakeStore struct {
	mu             sync.Mutex
	jobs           map[string]db.EvalJobContext
	attempts       map[string]int
	completed      map[string]db.CompleteRunResultParams
	finalizedCalls []string
	markedRunning  []string
	completeErr    error
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		jobs:      make(map[string]db.EvalJobContext),
		attempts:  make(map[string]int),
		completed: make(map[string]db.CompleteRunResultParams),
	}
}

func (s *fakeStore) GetEvalJobContext(_ context.Context, runResultID string) (db.EvalJobContext, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[runResultID]
	if !ok {
		return db.EvalJobContext{}, db.ErrNotFound
	}
	return j, nil
}

func (s *fakeStore) MarkRunRunning(_ context.Context, runID string) error {
	s.mu.Lock()
	s.markedRunning = append(s.markedRunning, runID)
	s.mu.Unlock()
	return nil
}

func (s *fakeStore) IncrementRunResultAttempt(_ context.Context, runResultID string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[runResultID]
	if !ok || j.RunResult.Status == "completed" || j.RunResult.Status == "failed" {
		return 0, db.ErrNotFound
	}
	j.RunResult.AttemptCount++
	s.attempts[runResultID] = j.RunResult.AttemptCount
	j.RunResult.Status = "running"
	s.jobs[runResultID] = j
	return j.RunResult.AttemptCount, nil
}

func (s *fakeStore) CompleteRunResult(_ context.Context, params db.CompleteRunResultParams) (db.RunCompletionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.completeErr != nil {
		return db.RunCompletionResult{}, s.completeErr
	}
	s.completed[params.RunResultID] = params
	if j, ok := s.jobs[params.RunResultID]; ok {
		j.RunResult.Status = params.Status
		j.RunResult.AttemptCount = params.AttemptCount
		s.jobs[params.RunResultID] = j
	}
	return db.RunCompletionResult{RunFinalized: true, FinalRunStatus: params.Status}, nil
}

func (s *fakeStore) FinalizeRunIfDone(_ context.Context, runID string) (db.RunCompletionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finalizedCalls = append(s.finalizedCalls, runID)
	return db.RunCompletionResult{RunFinalized: true, FinalRunStatus: "completed"}, nil
}

type fakeLLM struct {
	fn func(ctx context.Context, req llm.CompletionRequest) (llm.CompletionResponse, error)
}

func (f *fakeLLM) Complete(ctx context.Context, req llm.CompletionRequest) (llm.CompletionResponse, error) {
	return f.fn(ctx, req)
}

func testUUID(n int) string {
	return fmt.Sprintf("11111111-1111-1111-1111-%012d", n)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func makeJobContext(runID, rrID, status string) db.EvalJobContext {
	return db.EvalJobContext{
		RunResult: db.RunResult{
			ID:     rrID,
			RunID:  runID,
			Status: status,
		},
		Run: db.Run{
			ID:              runID,
			Status:          "queued",
			PromptTemplate:  "Q: {{q}}",
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		},
		TestCase: db.TestCase{
			InputJSON: json.RawMessage(`{"q":"hello"}`),
		},
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, msg)
}

// --- Unit Tests ---

func TestWorkerConcurrencyCap(t *testing.T) {
	const (
		concurrency = 3
		totalJobs   = 12
	)
	runID := testUUID(100)
	store := newFakeStore()
	consumer := &fakeConsumer{}
	for i := 1; i <= totalJobs; i++ {
		rrID := testUUID(i)
		store.jobs[rrID] = makeJobContext(runID, rrID, "pending")
		consumer.readQueue = append(consumer.readQueue, queue.EvalJob{
			MessageID:   fmt.Sprintf("1-%d", i),
			RunID:       runID,
			RunResultID: rrID,
		})
	}

	var curInFlight, maxInFlight atomic.Int32
	mockLLM := &fakeLLM{
		fn: func(ctx context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
			cur := curInFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(35 * time.Millisecond)
			curInFlight.Add(-1)
			return llm.CompletionResponse{
				RawOutput:        "ok",
				LatencyMs:        35,
				TTFTMs:           10,
				PromptTokens:     5,
				CompletionTokens: 2,
				Model:            "gpt-4o-mini",
			}, nil
		},
	}

	w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
		Concurrency:     concurrency,
		ReclaimInterval: time.Hour,
		ShutdownTimeout: 2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	waitUntil(t, 5*time.Second, func() bool {
		return len(consumer.ackedIDs()) == totalJobs
	}, "all 12 jobs acked")

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Worker.Run error = %v", err)
	}

	if got := maxInFlight.Load(); got > concurrency {
		t.Fatalf("maxInFlight = %d exceeded concurrency cap %d", got, concurrency)
	}
	if got := maxInFlight.Load(); got < 2 {
		t.Fatalf("maxInFlight = %d, expected concurrent execution (>1)", got)
	}
}

func TestWorkerIdempotencyMissingMalformedAndPanicRecovery(t *testing.T) {
	runID := testUUID(200)
	completedID := testUUID(201)
	failedID := testUUID(202)
	missingID := testUUID(203)
	panicID := testUUID(204)
	healthyID := testUUID(205)
	poisonID := testUUID(206)

	store := newFakeStore()
	compCtx := makeJobContext(runID, completedID, "completed")
	compCtx.Run.Status = "running" // Non-terminal parent run should trigger defensive FinalizeRunIfDone.
	store.jobs[completedID] = compCtx
	failCtx := makeJobContext(runID, failedID, "failed")
	failCtx.Run.Status = "completed" // Already-terminal parent run should NOT trigger FinalizeRunIfDone.
	store.jobs[failedID] = failCtx
	poisonCtx := makeJobContext(runID, poisonID, "running")
	poisonCtx.RunResult.AttemptCount = DefaultMaxTotalAttempts // Exceeds crash-loop poison cap.
	store.jobs[poisonID] = poisonCtx
	store.jobs[panicID] = makeJobContext(runID, panicID, "pending")
	store.jobs[healthyID] = makeJobContext(runID, healthyID, "pending")

	consumer := &fakeConsumer{
		readQueue: []queue.EvalJob{
			{MessageID: "m-malformed", RunID: runID, RunResultID: "not-a-uuid"},
			{MessageID: "m-completed", RunID: runID, RunResultID: completedID},
			{MessageID: "m-failed", RunID: runID, RunResultID: failedID},
			{MessageID: "m-missing", RunID: runID, RunResultID: missingID},
			{MessageID: "m-poison", RunID: runID, RunResultID: poisonID},
			{MessageID: "m-panic", RunID: runID, RunResultID: panicID},
			{MessageID: "m-healthy", RunID: runID, RunResultID: healthyID},
		},
	}

	var llmCalls atomic.Int32
	mockLLM := &fakeLLM{
		fn: func(_ context.Context, req llm.CompletionRequest) (llm.CompletionResponse, error) {
			n := llmCalls.Add(1)
			if n == 1 {
				// Trigger panic on one job to verify recover() keeps worker alive.
				panic("simulated unexpected panic")
			}
			return llm.CompletionResponse{RawOutput: "recovered", LatencyMs: 5, TTFTMs: 2, PromptTokens: 3, CompletionTokens: 3}, nil
		},
	}

	w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
		Concurrency:     1, // Sequential so panic job runs before healthy job deterministically.
		ReclaimInterval: time.Hour,
		ShutdownTimeout: 2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	// 6 acked: malformed, completed, failed, missing, poison, healthy (panic job intentionally not acked).
	waitUntil(t, 3*time.Second, func() bool {
		return len(consumer.ackedIDs()) == 6
	}, "6 non-panicking jobs acked")

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Worker.Run error = %v", err)
	}

	if llmCalls.Load() != 2 {
		t.Fatalf("llmCalls = %d, want 2 (panic + healthy only; skipped completed/failed/missing/malformed/poison)", llmCalls.Load())
	}
	store.mu.Lock()
	finCount := len(store.finalizedCalls)
	_, healthySaved := store.completed[healthyID]
	poisonSaved, hasPoison := store.completed[poisonID]
	store.mu.Unlock()
	if finCount != 1 {
		t.Errorf("FinalizeRunIfDone calls = %d, want 1", finCount)
	}
	if !healthySaved {
		t.Error("healthy job after panic was not saved")
	}
	if !hasPoison || poisonSaved.Status != "failed" || poisonSaved.AttemptCount != DefaultMaxTotalAttempts {
		t.Errorf("poisonSaved = (%v, %+v), want failed with attempts=%d", hasPoison, poisonSaved, DefaultMaxTotalAttempts)
	}
}

func TestWorkerRetriesExhaustionPermanentAndDBFailure(t *testing.T) {
	runID := testUUID(300)
	retrySuccessID := testUUID(301)
	exhaustID := testUUID(302)
	permFailID := testUUID(303)

	store := newFakeStore()
	ctx1 := makeJobContext(runID, retrySuccessID, "pending")
	ctx1.TestCase.InputJSON = json.RawMessage(`{"q":"retry-ok"}`)
	store.jobs[retrySuccessID] = ctx1

	ctx2 := makeJobContext(runID, exhaustID, "pending")
	ctx2.TestCase.InputJSON = json.RawMessage(`{"q":"exhaust"}`)
	store.jobs[exhaustID] = ctx2

	ctx3 := makeJobContext(runID, permFailID, "pending")
	ctx3.TestCase.InputJSON = json.RawMessage(`{"q":"perm-401"}`)
	store.jobs[permFailID] = ctx3

	consumer := &fakeConsumer{
		readQueue: []queue.EvalJob{
			{MessageID: "m-1", RunID: runID, RunResultID: retrySuccessID},
			{MessageID: "m-2", RunID: runID, RunResultID: exhaustID},
			{MessageID: "m-3", RunID: runID, RunResultID: permFailID},
		},
	}

	var retryOkCalls, exhaustCalls, permCalls atomic.Int32
	mockLLM := &fakeLLM{
		fn: func(_ context.Context, req llm.CompletionRequest) (llm.CompletionResponse, error) {
			switch string(req.InputJSON) {
			case `{"q":"retry-ok"}`:
				n := retryOkCalls.Add(1)
				if n == 1 {
					return llm.CompletionResponse{}, &llm.APIError{StatusCode: 429, Message: "rate limit", Retryable: true, RetryAfter: 5 * time.Millisecond}
				}
				if n == 2 {
					return llm.CompletionResponse{}, &llm.APIError{StatusCode: 503, Message: "unavailable", Retryable: true}
				}
				return llm.CompletionResponse{RawOutput: "eventually ok", LatencyMs: 12, TTFTMs: 4, PromptTokens: 6, CompletionTokens: 3, CostUSD: 0.00001}, nil
			case `{"q":"exhaust"}`:
				exhaustCalls.Add(1)
				return llm.CompletionResponse{}, &llm.APIError{StatusCode: 503, Message: "down", Retryable: true}
			case `{"q":"perm-401"}`:
				permCalls.Add(1)
				return llm.CompletionResponse{}, &llm.APIError{StatusCode: 401, Message: "unauthorized", Retryable: false}
			default:
				return llm.CompletionResponse{}, errors.New("unexpected input")
			}
		},
	}

	w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
		Concurrency:     3,
		MaxRetries:      DefaultMaxRetries, // 3 retries = 4 max attempts.
		BaseBackoff:     2 * time.Millisecond,
		MaxBackoff:      10 * time.Millisecond,
		ReclaimInterval: time.Hour,
		ShutdownTimeout: 2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	waitUntil(t, 3*time.Second, func() bool {
		return len(consumer.ackedIDs()) == 3
	}, "all 3 retry scenario jobs acked")

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Worker.Run error = %v", err)
	}

	if retryOkCalls.Load() != 3 {
		t.Errorf("retryOkCalls = %d, want 3", retryOkCalls.Load())
	}
	if exhaustCalls.Load() != 4 {
		t.Errorf("exhaustCalls = %d, want 4 (1 initial + 3 retries)", exhaustCalls.Load())
	}
	if permCalls.Load() != 1 {
		t.Errorf("permCalls = %d, want 1 (fail fast without retries)", permCalls.Load())
	}

	store.mu.Lock()
	defer store.mu.Unlock()

	if p := store.completed[retrySuccessID]; p.Status != "completed" || p.AttemptCount != 3 || p.RawOutput == nil || *p.RawOutput != "eventually ok" {
		t.Errorf("retrySuccess saved = %+v", p)
	}
	if p := store.completed[exhaustID]; p.Status != "failed" || p.AttemptCount != 4 || p.RawOutput != nil || p.TTFTMs != nil || p.CostUSD != nil {
		t.Errorf("exhaust saved = %+v, want failed/4 with nil output/ttft/cost", p)
	}
	if p := store.completed[permFailID]; p.Status != "failed" || p.AttemptCount != 1 || p.RawOutput != nil {
		t.Errorf("permFail saved = %+v, want failed/1 with nil output", p)
	}

	// Verify DB save failure does NOT ack message.
	dbFailStore := newFakeStore()
	dbFailID := testUUID(304)
	dbFailStore.jobs[dbFailID] = makeJobContext(runID, dbFailID, "pending")
	dbFailStore.completeErr = errors.New("postgres temporary outage")
	dbFailConsumer := &fakeConsumer{}
	wDBFail := NewWorker(dbFailStore, dbFailConsumer, &fakeLLM{
		fn: func(_ context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
			return llm.CompletionResponse{RawOutput: "ok", LatencyMs: 5, TTFTMs: 2}, nil
		},
	}, discardLogger(), WorkerOptions{})
	wDBFail.processJob(context.Background(), context.Background(), queue.EvalJob{MessageID: "m-dbfail", RunID: runID, RunResultID: dbFailID})
	if len(dbFailConsumer.ackedIDs()) != 0 {
		t.Fatalf("message must NOT be acked when DB CompleteRunResult fails, got acked=%v", dbFailConsumer.ackedIDs())
	}
}

func TestWorkerPeriodicReclaimLoopAndEmptyCursorCap(t *testing.T) {
	runID := testUUID(400)
	reclaimedID := testUUID(401)
	store := newFakeStore()
	store.jobs[reclaimedID] = makeJobContext(runID, reclaimedID, "pending")

	// Simulate Redis 7 returning an empty batch with a non-"0-0" cursor first,
	// then returning the reclaimed job on the follow-up scan.
	consumer := &fakeConsumer{
		reclaimQueue: [][]queue.EvalJob{
			nil,
			{{MessageID: "m-reclaimed", RunID: runID, RunResultID: reclaimedID}},
		},
		reclaimCur: []string{"1700000-0", "0-0"},
	}

	mockLLM := &fakeLLM{
		fn: func(_ context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
			return llm.CompletionResponse{RawOutput: "reclaimed-ok", LatencyMs: 5, TTFTMs: 2}, nil
		},
	}

	w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
		Concurrency:     2,
		ReclaimInterval: 20 * time.Millisecond,
		ShutdownTimeout: 2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	waitUntil(t, 3*time.Second, func() bool {
		return len(consumer.ackedIDs()) == 1
	}, "reclaimed job executed and acked")

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Worker.Run error = %v", err)
	}
	if acks := consumer.ackedIDs(); len(acks) != 1 || acks[0] != "m-reclaimed" {
		t.Fatalf("acked = %v, want [m-reclaimed]", acks)
	}
}

func TestWorkerGracefulShutdown(t *testing.T) {
	t.Run("stops_pulling_new_jobs_and_drains_inflight_with_xack", func(t *testing.T) {
		runID := testUUID(500)
		store := newFakeStore()
		for i := 1; i <= 4; i++ {
			id := testUUID(500 + i)
			store.jobs[id] = makeJobContext(runID, id, "pending")
		}

		consumer := &fakeConsumer{
			readQueue: []queue.EvalJob{
				{MessageID: "m-1", RunID: runID, RunResultID: testUUID(501)},
				{MessageID: "m-2", RunID: runID, RunResultID: testUUID(502)},
				{MessageID: "m-3", RunID: runID, RunResultID: testUUID(503)},
				{MessageID: "m-4", RunID: runID, RunResultID: testUUID(504)},
			},
		}

		started := make(chan struct{}, 2)
		release := make(chan struct{})
		mockLLM := &fakeLLM{
			fn: func(ctx context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
				started <- struct{}{}
				select {
				case <-release:
					return llm.CompletionResponse{RawOutput: "drained", LatencyMs: 50, TTFTMs: 10}, nil
				case <-ctx.Done():
					return llm.CompletionResponse{}, ctx.Err()
				}
			},
		}

		w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
			Concurrency:     2, // Only first 2 jobs can be pulled into flight.
			ReclaimInterval: time.Hour,
			ShutdownTimeout: 2 * time.Second,
		})

		fetchCtx, cancelFetch := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- w.Run(fetchCtx) }()

		// Wait for exactly 2 jobs to be in-flight, then trigger shutdown signal.
		<-started
		<-started
		cancelFetch()
		time.Sleep(40 * time.Millisecond)

		// Let the 2 in-flight jobs finish within the grace window.
		close(release)

		if err := <-errCh; err != nil {
			t.Fatalf("Worker.Run error = %v, want nil on clean drain", err)
		}

		// Exactly the 2 in-flight jobs completed & acked; jobs 3 & 4 were NEVER pulled.
		acks := consumer.ackedIDs()
		if len(acks) != 2 {
			t.Fatalf("acked = %v (len=%d), want exactly 2 drained jobs", acks, len(acks))
		}
		consumer.mu.Lock()
		remaining := len(consumer.readQueue)
		consumer.mu.Unlock()
		if remaining != 2 {
			t.Fatalf("remaining unpulled jobs = %d, want 2", remaining)
		}
	})

	t.Run("transient_failure_during_shutdown_skips_retry_and_leaves_unacked", func(t *testing.T) {
		runID := testUUID(510)
		rrID := testUUID(511)
		store := newFakeStore()
		store.jobs[rrID] = makeJobContext(runID, rrID, "pending")
		consumer := &fakeConsumer{
			readQueue: []queue.EvalJob{{MessageID: "m-retry-stop", RunID: runID, RunResultID: rrID}},
		}

		inBackoff := make(chan struct{}, 1)
		mockLLM := &fakeLLM{
			fn: func(_ context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
				inBackoff <- struct{}{}
				return llm.CompletionResponse{}, &llm.APIError{StatusCode: 503, Message: "transient", Retryable: true}
			},
		}

		w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
			Concurrency:     1,
			MaxRetries:      3,
			BaseBackoff:     5 * time.Second, // Long backoff so shutdown catches it mid-sleep.
			MaxBackoff:      10 * time.Second,
			ReclaimInterval: time.Hour,
			ShutdownTimeout: 2 * time.Second,
		})

		fetchCtx, cancelFetch := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- w.Run(fetchCtx) }()

		<-inBackoff
		time.Sleep(25 * time.Millisecond)
		cancelFetch()

		if err := <-errCh; err != nil {
			t.Fatalf("Worker.Run error = %v, want nil", err)
		}
		if len(consumer.ackedIDs()) != 0 {
			t.Fatalf("aborted retry must NOT be acked, got %v", consumer.ackedIDs())
		}
		store.mu.Lock()
		_, saved := store.completed[rrID]
		store.mu.Unlock()
		if saved {
			t.Fatal("aborted retry must NOT be marked failed in DB")
		}
	})

	t.Run("shutdown_timeout_cancels_inflight_without_failing_or_acking", func(t *testing.T) {
		runID := testUUID(520)
		rrID := testUUID(521)
		store := newFakeStore()
		store.jobs[rrID] = makeJobContext(runID, rrID, "pending")
		consumer := &fakeConsumer{
			readQueue: []queue.EvalJob{{MessageID: "m-hang", RunID: runID, RunResultID: rrID}},
		}

		started := make(chan struct{}, 1)
		mockLLM := &fakeLLM{
			fn: func(ctx context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
				started <- struct{}{}
				<-ctx.Done()
				return llm.CompletionResponse{}, ctx.Err()
			},
		}

		w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
			Concurrency:     1,
			ReclaimInterval: time.Hour,
			ShutdownTimeout: 80 * time.Millisecond,
		})

		fetchCtx, cancelFetch := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- w.Run(fetchCtx) }()

		<-started
		cancelFetch()

		err := <-errCh
		if err == nil {
			t.Fatal("expected shutdown timeout error, got nil")
		}
		if len(consumer.ackedIDs()) != 0 {
			t.Fatalf("timed-out job must NOT be acked, got %v", consumer.ackedIDs())
		}
		store.mu.Lock()
		_, saved := store.completed[rrID]
		store.mu.Unlock()
		if saved {
			t.Fatal("timed-out job must NOT be marked failed in DB")
		}
	})
}

func TestWorkerInFlightDedupPreventsSelfReclaimDuplicate(t *testing.T) {
	if got := inFlightKey(queue.EvalJob{MessageID: "m-1", RunResultID: "rr-1"}); got != "rr-1" {
		t.Fatalf("inFlightKey with RunResultID = %q, want rr-1", got)
	}
	if got := inFlightKey(queue.EvalJob{MessageID: "m-only"}); got != "m-only" {
		t.Fatalf("inFlightKey fallback to MessageID = %q, want m-only", got)
	}

	t.Run("self_reclaim_skips_duplicate_without_xack_and_cleans_inflight", func(t *testing.T) {
		runID := testUUID(600)
		rrID := testUUID(601)
		store := newFakeStore()
		store.jobs[rrID] = makeJobContext(runID, rrID, "pending")

		job := queue.EvalJob{MessageID: "m-self-reclaim", RunID: runID, RunResultID: rrID}
		consumer := &fakeConsumer{
			readQueue: []queue.EvalJob{job},
		}

		var llmCalls atomic.Int32
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		mockLLM := &fakeLLM{
			fn: func(ctx context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
				llmCalls.Add(1)
				select {
				case started <- struct{}{}:
				default:
				}
				select {
				case <-release:
					return llm.CompletionResponse{RawOutput: "single-exec", LatencyMs: 40, TTFTMs: 10, PromptTokens: 4, CompletionTokens: 2}, nil
				case <-ctx.Done():
					return llm.CompletionResponse{}, ctx.Err()
				}
			},
		}

		var logBuf syncBuffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

		w := NewWorker(store, consumer, mockLLM, logger, WorkerOptions{
			Concurrency:     2, // Keep a free slot so the coordinator invokes Reclaim while job 1 is in-flight.
			ReclaimInterval: 15 * time.Millisecond,
			ShutdownTimeout: 2 * time.Second,
		})

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- w.Run(ctx) }()

		// Wait until the first goroutine is actively executing inside LLM.
		<-started

		// Simulate XAUTOCLAIM self-reclaiming the exact same job while it is still running.
		consumer.mu.Lock()
		beforeReclaims := consumer.reclaimCalls
		consumer.reclaimQueue = append(consumer.reclaimQueue, []queue.EvalJob{job})
		consumer.reclaimCur = append(consumer.reclaimCur, "0-0")
		consumer.mu.Unlock()

		waitUntil(t, 2*time.Second, func() bool {
			consumer.mu.Lock()
			defer consumer.mu.Unlock()
			return consumer.reclaimCalls > beforeReclaims && len(consumer.reclaimQueue) == 0
		}, "Reclaim delivered duplicate in-flight job")

		// Give the coordinator a brief moment to process the duplicate and verify no second LLM call or premature XACK occurred.
		waitUntil(t, 2*time.Second, func() bool {
			return strings.Contains(logBuf.String(), `"msg":"eval_job_already_inflight"`)
		}, "eval_job_already_inflight log emitted")

		if got := llmCalls.Load(); got != 1 {
			t.Fatalf("llmCalls during self-reclaim = %d, want exactly 1", got)
		}
		if acks := consumer.ackedIDs(); len(acks) != 0 {
			t.Fatalf("duplicate self-reclaim must NOT trigger premature XACK, got acked=%v", acks)
		}

		w.inFlightMu.Lock()
		_, stillInFlight := w.inFlight[rrID]
		w.inFlightMu.Unlock()
		if !stillInFlight {
			t.Fatal("active job should remain registered in inFlight until completion")
		}

		// Release the active goroutine and verify clean completion, single XACK, and inFlight cleanup.
		close(release)

		waitUntil(t, 3*time.Second, func() bool {
			return len(consumer.ackedIDs()) == 1
		}, "active job finishes and XACKs once")

		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("Worker.Run error = %v", err)
		}

		if got := llmCalls.Load(); got != 1 {
			t.Fatalf("total llmCalls = %d, want 1", got)
		}
		if acks := consumer.ackedIDs(); len(acks) != 1 || acks[0] != "m-self-reclaim" {
			t.Fatalf("acked = %v, want [m-self-reclaim]", acks)
		}
		w.inFlightMu.Lock()
		remainingInFlight := len(w.inFlight)
		w.inFlightMu.Unlock()
		if remainingInFlight != 0 {
			t.Fatalf("inFlight map not empty after completion: len=%d", remainingInFlight)
		}
		store.mu.Lock()
		saved := store.completed[rrID]
		store.mu.Unlock()
		if saved.Status != "completed" || saved.AttemptCount != 1 {
			t.Fatalf("saved = %+v, want completed/1", saved)
		}
	})

	t.Run("panic_clears_inflight_allowing_subsequent_reclaim", func(t *testing.T) {
		runID := testUUID(610)
		rrID := testUUID(611)
		store := newFakeStore()
		store.jobs[rrID] = makeJobContext(runID, rrID, "pending")

		job := queue.EvalJob{MessageID: "m-panic-reclaim", RunID: runID, RunResultID: rrID}
		consumer := &fakeConsumer{
			readQueue: []queue.EvalJob{job},
		}

		var llmCalls atomic.Int32
		panicked := make(chan struct{}, 1)
		mockLLM := &fakeLLM{
			fn: func(_ context.Context, _ llm.CompletionRequest) (llm.CompletionResponse, error) {
				if llmCalls.Add(1) == 1 {
					panicked <- struct{}{}
					panic("boom during first execution")
				}
				return llm.CompletionResponse{RawOutput: "ok-after-panic", LatencyMs: 10, TTFTMs: 4}, nil
			},
		}

		w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
			Concurrency:     2,
			ReclaimInterval: 15 * time.Millisecond,
			ShutdownTimeout: 2 * time.Second,
		})

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- w.Run(ctx) }()

		<-panicked
		waitUntil(t, 2*time.Second, func() bool {
			w.inFlightMu.Lock()
			defer w.inFlightMu.Unlock()
			return len(w.inFlight) == 0
		}, "inFlight cleared after panic recovery")

		// Now reclaim the same job; since inFlight was cleaned up, it must execute and succeed.
		consumer.mu.Lock()
		consumer.reclaimQueue = append(consumer.reclaimQueue, []queue.EvalJob{job})
		consumer.reclaimCur = append(consumer.reclaimCur, "0-0")
		consumer.mu.Unlock()

		waitUntil(t, 3*time.Second, func() bool {
			return len(consumer.ackedIDs()) == 1
		}, "reclaimed job after panic completes and acks")

		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("Worker.Run error = %v", err)
		}
		if llmCalls.Load() != 2 {
			t.Fatalf("llmCalls = %d, want 2", llmCalls.Load())
		}
	})
}

func TestWorkerInLoopMaxTotalAttemptsEnforced(t *testing.T) {
	runID := testUUID(620)
	reclaimed9ID := testUUID(621)
	reclaimed8ID := testUUID(622)

	store := newFakeStore()
	ctx9 := makeJobContext(runID, reclaimed9ID, "running")
	ctx9.RunResult.AttemptCount = 9
	ctx9.TestCase.InputJSON = json.RawMessage(`{"q":"reclaimed-at-9"}`)
	store.jobs[reclaimed9ID] = ctx9

	ctx8 := makeJobContext(runID, reclaimed8ID, "running")
	ctx8.RunResult.AttemptCount = 8
	ctx8.TestCase.InputJSON = json.RawMessage(`{"q":"reclaimed-at-8"}`)
	store.jobs[reclaimed8ID] = ctx8

	consumer := &fakeConsumer{
		readQueue: []queue.EvalJob{
			{MessageID: "m-cap-9", RunID: runID, RunResultID: reclaimed9ID},
			{MessageID: "m-cap-8", RunID: runID, RunResultID: reclaimed8ID},
		},
	}

	var calls9, calls8 atomic.Int32
	mockLLM := &fakeLLM{
		fn: func(_ context.Context, req llm.CompletionRequest) (llm.CompletionResponse, error) {
			switch string(req.InputJSON) {
			case `{"q":"reclaimed-at-9"}`:
				calls9.Add(1)
			case `{"q":"reclaimed-at-8"}`:
				calls8.Add(1)
			}
			return llm.CompletionResponse{}, &llm.APIError{StatusCode: 503, Message: "transient outage", Retryable: true}
		},
	}

	w := NewWorker(store, consumer, mockLLM, discardLogger(), WorkerOptions{
		Concurrency:      2,
		MaxRetries:       DefaultMaxRetries, // 3 retries, but cumulative cap is 10.
		MaxTotalAttempts: DefaultMaxTotalAttempts,
		BaseBackoff:      2 * time.Millisecond,
		MaxBackoff:       5 * time.Millisecond,
		ReclaimInterval:  time.Hour,
		ShutdownTimeout:  2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	waitUntil(t, 3*time.Second, func() bool {
		return len(consumer.ackedIDs()) == 2
	}, "both capped jobs finalize and ack")

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Worker.Run error = %v", err)
	}

	if got := calls9.Load(); got != 1 {
		t.Fatalf("reclaimed-at-9 llm calls = %d, want 1 (must stop at maxTotalAttempts=10)", got)
	}
	if got := calls8.Load(); got != 2 {
		t.Fatalf("reclaimed-at-8 llm calls = %d, want 2 (attempts 9 and 10, must stop at maxTotalAttempts=10)", got)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if p := store.completed[reclaimed9ID]; p.Status != "failed" || p.AttemptCount != DefaultMaxTotalAttempts {
		t.Fatalf("reclaimed-at-9 saved = %+v, want failed with attempt_count=%d", p, DefaultMaxTotalAttempts)
	}
	if p := store.completed[reclaimed8ID]; p.Status != "failed" || p.AttemptCount != DefaultMaxTotalAttempts {
		t.Fatalf("reclaimed-at-8 saved = %+v, want failed with attempt_count=%d", p, DefaultMaxTotalAttempts)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// --- Full Live End-to-End Integration Test (API + Redis 7 + Worker + Postgres 16) ---

func TestMilestone2EndToEnd(t *testing.T) {
	if os.Getenv("SKIP_INTEGRATION") == "1" {
		t.Skip("SKIP_INTEGRATION=1")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	initCtx, initCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer initCancel()

	pool, err := db.NewPool(initCtx, cfg.DatabaseURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := db.RunMigrations(initCtx, pool, filepath.Join("..", "..", "migrations")); err != nil {
		t.Fatalf("run migrations: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(initCtx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	var randSuffix [6]byte
	if _, err := rand.Read(randSuffix[:]); err != nil {
		t.Fatalf("rand suffix: %v", err)
	}
	testStream := "tracebench:test:e2e:" + hex.EncodeToString(randSuffix[:])
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_ = rdb.Del(cleanCtx, testStream).Err()
	})

	store := db.NewStore(pool)
	logger := discardLogger()
	apiSrv := api.NewServer(store, rdb, logger, api.WithEnqueuer(queue.NewProducerWithStream(rdb, testStream)))
	ts := httptest.NewServer(apiSrv.Routes())
	t.Cleanup(ts.Close)

	postJSON := func(path, apiKey string, headers map[string]string, body any) (int, []byte) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req, err := http.NewRequest(http.MethodPost, ts.URL+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+apiKey)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}

	getRun := func(runID, apiKey string) db.Run {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/runs/"+runID, nil)
		req.Header.Set("Authorization", "Bearer "+apiKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /v1/runs/%s: %v", runID, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /v1/runs/%s status=%d body=%s", runID, resp.StatusCode, string(b))
		}
		var run db.Run
		if err := json.Unmarshal(b, &run); err != nil {
			t.Fatalf("decode run: %v", err)
		}
		return run
	}

	// Create project (cleaned up via ON DELETE CASCADE).
	status, projBytes := postJSON("/v1/projects", "", nil, map[string]string{"name": "m2-e2e-project"})
	if status != http.StatusCreated {
		t.Fatalf("POST /v1/projects status=%d body=%s", status, string(projBytes))
	}
	var proj struct {
		ID     string `json:"id"`
		APIKey string `json:"api_key"`
	}
	if err := json.Unmarshal(projBytes, &proj); err != nil {
		t.Fatalf("decode project: %v", err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_, _ = pool.Exec(cleanCtx, `DELETE FROM projects WHERE id = $1`, proj.ID)
	})

	// 1. Full pipeline with LLM_MODE=mock (5 test cases, concurrent workers).
	t.Run("mock_mode_full_pipeline_and_xautoclaim_recovery", func(t *testing.T) {
		refCtx := "TraceBench stores evaluation runs in PostgreSQL 16 and queues jobs in Redis 7."
		dsStatus, dsBytes := postJSON("/v1/datasets", proj.APIKey, nil, map[string]any{
			"name": "m2-mock-ds",
			"test_cases": []map[string]any{
				{"input_json": map[string]any{"question": "What DB does TraceBench use?", "num": 1}, "reference_context": refCtx},
				{"input_json": map[string]any{"question": "What queue does TraceBench use?", "num": 2}},
				{"input_json": map[string]any{"question": "How is TTFT measured?", "num": 3}, "reference_context": refCtx},
				{"input_json": map[string]any{"question": "How are retries scheduled?", "num": 4}},
				{"input_json": map[string]any{"question": "How does shutdown drain?", "num": 5}},
			},
		})
		if dsStatus != http.StatusCreated {
			t.Fatalf("POST /v1/datasets status=%d body=%s", dsStatus, string(dsBytes))
		}
		var ds db.Dataset
		_ = json.Unmarshal(dsBytes, &ds)

		// Enqueue run BEFORE worker starts (verifies EnsureGroup "0" start ID in full E2E).
		runStatus, runBytes := postJSON("/v1/runs", proj.APIKey, map[string]string{"Idempotency-Key": "m2-e2e-mock-1"}, map[string]any{
			"dataset_id":      ds.ID,
			"prompt_template": "Item {{num}}: {{.question}}",
			"model_config_json": map[string]any{
				"model":       "gpt-4o-mini",
				"temperature": 0.0,
			},
		})
		if runStatus != http.StatusAccepted {
			t.Fatalf("POST /v1/runs status=%d body=%s", runStatus, string(runBytes))
		}
		var createdRun db.Run
		_ = json.Unmarshal(runBytes, &createdRun)

		consumer := queue.NewConsumer(rdb, queue.ConsumerOptions{
			Stream:         testStream,
			Group:          queue.EvalWorkersGroup,
			ConsumerName:   "e2e-worker-live",
			BlockTimeout:   100 * time.Millisecond,
			ReclaimMinIdle: 120 * time.Millisecond,
		})
		if err := consumer.EnsureGroup(context.Background()); err != nil {
			t.Fatalf("EnsureGroup: %v", err)
		}

		mockClient, err := llm.NewClient(llm.Config{Mode: "mock"})
		if err != nil {
			t.Fatalf("llm.NewClient mock: %v", err)
		}

		w := NewWorker(store, consumer, mockClient, logger, WorkerOptions{
			Concurrency:     3,
			ReclaimInterval: 100 * time.Millisecond,
			ShutdownTimeout: 5 * time.Second,
		})

		workerCtx, cancelWorker := context.WithCancel(context.Background())
		workerErrCh := make(chan error, 1)
		go func() { workerErrCh <- w.Run(workerCtx) }()
		defer func() {
			cancelWorker()
			if err := <-workerErrCh; err != nil {
				t.Errorf("worker shutdown error: %v", err)
			}
		}()

		var finalRun db.Run
		waitUntil(t, 10*time.Second, func() bool {
			finalRun = getRun(createdRun.ID, proj.APIKey)
			return finalRun.Status == "completed"
		}, "mock E2E run reaches completed")

		if finalRun.CompletedAt == nil {
			t.Fatal("finalRun.CompletedAt is nil")
		}
		if len(finalRun.RunResults) != 5 {
			t.Fatalf("len(RunResults) = %d, want 5", len(finalRun.RunResults))
		}
		for i, rr := range finalRun.RunResults {
			if rr.Status != "completed" || rr.AttemptCount != 1 {
				t.Errorf("rr[%d] status=%q attempts=%d, want completed/1", i, rr.Status, rr.AttemptCount)
			}
			if rr.RawOutput == nil || !strings.Contains(*rr.RawOutput, "[mock:") {
				t.Errorf("rr[%d] unexpected RawOutput=%v", i, rr.RawOutput)
			}
			if rr.LatencyMs == nil || *rr.LatencyMs < 95 {
				t.Errorf("rr[%d] LatencyMs=%v, want >= 95", i, rr.LatencyMs)
			}
			if rr.TTFTMs == nil || *rr.TTFTMs <= 0 || *rr.TTFTMs > *rr.LatencyMs {
				t.Errorf("rr[%d] TTFTMs=%v LatencyMs=%v invalid", i, rr.TTFTMs, rr.LatencyMs)
			}
			if rr.PromptTokens == nil || *rr.PromptTokens <= 0 || rr.CompletionTokens == nil || *rr.CompletionTokens <= 0 {
				t.Errorf("rr[%d] tokens invalid: prompt=%v completion=%v", i, rr.PromptTokens, rr.CompletionTokens)
			}
			if rr.CostUSD == nil || *rr.CostUSD <= 0 {
				t.Errorf("rr[%d] gpt-4o-mini CostUSD=%v, want > 0", i, rr.CostUSD)
			}
			if rr.DeterministicPass != nil || rr.JudgeScore != nil || rr.JudgeReasoning != nil {
				t.Errorf("rr[%d] M3 grading columns must remain NULL", i)
			}
		}

		// Verify XPENDING is completely empty after run finishes.
		pending, err := rdb.XPending(context.Background(), testStream, queue.EvalWorkersGroup).Result()
		if err != nil {
			t.Fatalf("XPending: %v", err)
		}
		if pending.Count != 0 {
			t.Fatalf("XPending count = %d, want 0", pending.Count)
		}
	})

	// 2. Live SSE provider test with retries, partial failure, all-failed, and XAUTOCLAIM recovery.
	t.Run("live_sse_retries_partial_all_failed_and_reclaim", func(t *testing.T) {
		var reclaimSuffix [6]byte
		_, _ = rand.Read(reclaimSuffix[:])
		liveStream := "tracebench:test:live:" + hex.EncodeToString(reclaimSuffix[:])
		t.Cleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cleanCancel()
			_ = rdb.Del(cleanCtx, liveStream).Err()
		})

		liveAPISrv := api.NewServer(store, rdb, logger, api.WithEnqueuer(queue.NewProducerWithStream(rdb, liveStream)))
		liveTS := httptest.NewServer(liveAPISrv.Routes())
		defer liveTS.Close()

		var transientHits atomic.Int32
		fakeProvider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			body := string(raw)

			if strings.Contains(body, "FAIL_401") {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = fmt.Fprint(w, `{"error":{"message":"bad key","type":"authentication_error"}}`)
				return
			}
			if strings.Contains(body, "RETRY_429") {
				if transientHits.Add(1) <= 2 {
					w.Header().Set("Retry-After", "0.01")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = fmt.Fprint(w, `{"error":{"message":"slow down","type":"rate_limit_error"}}`)
					return
				}
			}

			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"model\":\"gpt-4o-mini\",\"choices\":[{\"delta\":{\"content\":\"Live OK\"}}]}\n\n")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":10}}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		}))
		defer fakeProvider.Close()

		postLive := func(path string, headers map[string]string, body any) (int, []byte) {
			raw, _ := json.Marshal(body)
			req, _ := http.NewRequest(http.MethodPost, liveTS.URL+path, bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+proj.APIKey)
			for k, v := range headers {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("POST %s: %v", path, err)
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, b
		}

		// Dataset A: 1 transient-retry success + 1 permanent 401 failure -> run must finalize as "completed".
		_, dsABytes := postLive("/v1/datasets", nil, map[string]any{
			"name": "m2-live-partial",
			"test_cases": []map[string]any{
				{"input_json": map[string]string{"tag": "RETRY_429"}},
				{"input_json": map[string]string{"tag": "FAIL_401"}},
			},
		})
		var dsA db.Dataset
		_ = json.Unmarshal(dsABytes, &dsA)

		// Dataset B: 2 permanent 401 failures -> run must finalize as "failed".
		_, dsBBytes := postLive("/v1/datasets", nil, map[string]any{
			"name": "m2-live-allfail",
			"test_cases": []map[string]any{
				{"input_json": map[string]string{"tag": "FAIL_401_A"}},
				{"input_json": map[string]string{"tag": "FAIL_401_B"}},
			},
		})
		var dsB db.Dataset
		_ = json.Unmarshal(dsBBytes, &dsB)

		// Enqueue Run A; simulate a dead consumer reading 1 message and crashing before the real worker boots!
		_, runABytes := postLive("/v1/runs", map[string]string{"Idempotency-Key": "m2-live-partial-1"}, map[string]any{
			"dataset_id":        dsA.ID,
			"prompt_template":   "Test {{tag}}",
			"model_config_json": map[string]any{"model": "gpt-4o-mini"},
		})
		var runA db.Run
		_ = json.Unmarshal(runABytes, &runA)

		deadConsumer := queue.NewConsumer(rdb, queue.ConsumerOptions{
			Stream:       liveStream,
			Group:        queue.EvalWorkersGroup,
			ConsumerName: "dead-worker",
			BlockTimeout: 100 * time.Millisecond,
		})
		if err := deadConsumer.EnsureGroup(context.Background()); err != nil {
			t.Fatalf("dead EnsureGroup: %v", err)
		}
		stolen, err := deadConsumer.Read(context.Background(), 1)
		if err != nil || len(stolen) != 1 {
			t.Fatalf("dead consumer read len=%d err=%v", len(stolen), err)
		}

		// Enqueue Run B as well.
		_, runBBytes := postLive("/v1/runs", map[string]string{"Idempotency-Key": "m2-live-allfail-1"}, map[string]any{
			"dataset_id":        dsB.ID,
			"prompt_template":   "Test {{tag}}",
			"model_config_json": map[string]any{"model": "gpt-4o-mini"},
		})
		var runB db.Run
		_ = json.Unmarshal(runBBytes, &runB)

		// Wait past ReclaimMinIdle (100ms) so the real worker reclaims the dead consumer's stuck job.
		time.Sleep(130 * time.Millisecond)

		liveConsumer := queue.NewConsumer(rdb, queue.ConsumerOptions{
			Stream:         liveStream,
			Group:          queue.EvalWorkersGroup,
			ConsumerName:   "live-worker",
			BlockTimeout:   100 * time.Millisecond,
			ReclaimMinIdle: 100 * time.Millisecond,
		})
		liveLLM, err := llm.NewClient(llm.Config{
			Mode:    "live",
			BaseURL: fakeProvider.URL + "/v1",
			APIKey:  "sk-test",
		})
		if err != nil {
			t.Fatalf("llm.NewClient live: %v", err)
		}

		w := NewWorker(store, liveConsumer, liveLLM, logger, WorkerOptions{
			Concurrency:     4,
			BaseBackoff:     5 * time.Millisecond,
			MaxBackoff:      25 * time.Millisecond,
			ReclaimInterval: 80 * time.Millisecond,
			ShutdownTimeout: 5 * time.Second,
		})

		workerCtx, cancelWorker := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- w.Run(workerCtx) }()
		defer func() {
			cancelWorker()
			if err := <-errCh; err != nil {
				t.Errorf("live worker shutdown error: %v", err)
			}
		}()

		var finalA, finalB db.Run
		waitUntil(t, 10*time.Second, func() bool {
			finalA = getRun(runA.ID, proj.APIKey)
			finalB = getRun(runB.ID, proj.APIKey)
			return finalA.Status == "completed" && finalB.Status == "failed"
		}, "Run A reaches completed and Run B reaches failed")

		if finalA.CompletedAt == nil || finalB.CompletedAt == nil {
			t.Fatalf("expected non-nil completed_at: A=%v B=%v", finalA.CompletedAt, finalB.CompletedAt)
		}

		// Verify Run A had 1 completed (attempts=3 after 2x 429) and 1 failed (attempts=1 after 401).
		completedA, failedA := 0, 0
		for _, rr := range finalA.RunResults {
			switch rr.Status {
			case "completed":
				completedA++
				if rr.AttemptCount != 3 || rr.RawOutput == nil || *rr.RawOutput != "Live OK" {
					t.Errorf("Run A completed row = %+v, want attempts=3 output='Live OK'", rr)
				}
			case "failed":
				failedA++
				if rr.AttemptCount != 1 || rr.RawOutput != nil || rr.TTFTMs != nil || rr.PromptTokens != nil || rr.CostUSD != nil {
					t.Errorf("Run A failed row = %+v, want attempts=1 and NULL output/ttft/tokens/cost", rr)
				}
			}
		}
		if completedA != 1 || failedA != 1 {
			t.Fatalf("Run A counts: completed=%d failed=%d, want 1/1", completedA, failedA)
		}

		// Verify Run B had 2 failed rows and zero pending messages left in Redis.
		for _, rr := range finalB.RunResults {
			if rr.Status != "failed" || rr.AttemptCount != 1 {
				t.Errorf("Run B row = %+v, want failed/1", rr)
			}
		}

		waitUntil(t, 3*time.Second, func() bool {
			p, err := rdb.XPending(context.Background(), liveStream, queue.EvalWorkersGroup).Result()
			return err == nil && p.Count == 0
		}, "liveStream XPENDING reaches 0")
	})
}
