package queue_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/AIlord1501/tracebench/internal/config"
	"github.com/AIlord1501/tracebench/internal/queue"
	"github.com/redis/go-redis/v9"
)

func setupTestRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	if os.Getenv("SKIP_INTEGRATION") == "1" {
		t.Skip("SKIP_INTEGRATION=1")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	t.Cleanup(func() {
		_ = rdb.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand stream suffix: %v", err)
	}
	stream := "tracebench:test:eval_jobs:" + hex.EncodeToString(b[:])

	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_ = rdb.Del(cleanCtx, stream).Err()
	})

	return rdb, stream
}

func TestProducerValidationAndNoOp(t *testing.T) {
	ctx := context.Background()

	// Empty slice is a no-op even with a nil client.
	p := queue.NewProducer(nil)
	if err := p.EnqueueEvalJobs(ctx, "run-1", nil); err != nil {
		t.Fatalf("empty nil slice error = %v, want nil", err)
	}
	if err := p.EnqueueEvalJobs(ctx, "run-1", []string{}); err != nil {
		t.Fatalf("empty slice error = %v, want nil", err)
	}
	if err := queue.EnqueueEvalJobs(ctx, nil, "run-1", nil); err != nil {
		t.Fatalf("package helper empty slice error = %v, want nil", err)
	}

	// Non-empty slice with nil client returns error.
	if err := p.EnqueueEvalJobs(ctx, "run-1", []string{"rr-1"}); err == nil {
		t.Fatal("expected error for nil redis client with non-empty IDs")
	}

	// Consumer defaults enforce finite BlockTimeout and ReclaimMinIdle.
	c := queue.NewConsumer(nil, queue.ConsumerOptions{})
	if c.Stream() != queue.EvalJobsStream {
		t.Errorf("Stream = %q, want %q", c.Stream(), queue.EvalJobsStream)
	}
	if c.Group() != queue.EvalWorkersGroup {
		t.Errorf("Group = %q, want %q", c.Group(), queue.EvalWorkersGroup)
	}
	if c.ConsumerName() == "" {
		t.Error("ConsumerName must not be empty")
	}
	if c.ReclaimMinIdle() != queue.DefaultReclaimMinIdle {
		t.Errorf("ReclaimMinIdle = %v, want %v", c.ReclaimMinIdle(), queue.DefaultReclaimMinIdle)
	}

	// Ack empty slice is a no-op even with nil client.
	if err := c.Ack(ctx); err != nil {
		t.Fatalf("empty Ack error = %v, want nil", err)
	}

	// IsNoGroupError matches NOGROUP messages only.
	if !queue.IsNoGroupError(errors.New("NOGROUP No such key 'tracebench:eval_jobs'")) {
		t.Error("IsNoGroupError returned false for NOGROUP error")
	}
	if queue.IsNoGroupError(errors.New("BUSYGROUP Consumer Group name already exists")) {
		t.Error("IsNoGroupError returned true for BUSYGROUP error")
	}
	if queue.IsNoGroupError(nil) {
		t.Error("IsNoGroupError returned true for nil")
	}
}

func TestQueuePipelineEnqueueEnsureGroupReadAckAndReclaim(t *testing.T) {
	rdb, stream := setupTestRedis(t)
	ctx := context.Background()

	producer := queue.NewProducerWithStream(rdb, stream)

	// Reject empty run_id or empty run_result_id without touching Redis.
	if err := producer.EnqueueEvalJobs(ctx, "", []string{"rr-1"}); err == nil {
		t.Fatal("expected error for empty run_id")
	}
	if err := producer.EnqueueEvalJobs(ctx, "run-1", []string{"rr-1", "   "}); err == nil {
		t.Fatal("expected error for empty run_result_id")
	}
	if n, err := rdb.Exists(ctx, stream).Result(); err != nil || n != 0 {
		t.Fatalf("stream should not exist after rejected enqueue: exists=%d err=%v", n, err)
	}

	// Enqueue BEFORE consumer group exists to verify EnsureGroup uses start "0" (NOT "$").
	wantRunID := "11111111-1111-1111-1111-111111111111"
	wantResultIDs := []string{
		"22222222-2222-2222-2222-222222222221",
		"22222222-2222-2222-2222-222222222222",
		"22222222-2222-2222-2222-222222222223",
	}
	if err := producer.EnqueueEvalJobs(ctx, wantRunID, wantResultIDs); err != nil {
		t.Fatalf("EnqueueEvalJobs: %v", err)
	}

	consumerA := queue.NewConsumer(rdb, queue.ConsumerOptions{
		Stream:         stream,
		Group:          queue.EvalWorkersGroup,
		ConsumerName:   "worker-a",
		BlockTimeout:   150 * time.Millisecond,
		ReclaimMinIdle: 60 * time.Millisecond,
	})

	// EnsureGroup must be idempotent (ignores BUSYGROUP on second call).
	if err := consumerA.EnsureGroup(ctx); err != nil {
		t.Fatalf("first EnsureGroup: %v", err)
	}
	if err := consumerA.EnsureGroup(ctx); err != nil {
		t.Fatalf("second EnsureGroup (BUSYGROUP): %v", err)
	}

	// Read all 3 pre-enqueued messages (verifies "0" start ID).
	jobs, err := consumerA.Read(ctx, 10)
	if err != nil {
		t.Fatalf("Read pre-enqueued jobs: %v", err)
	}
	if len(jobs) != len(wantResultIDs) {
		t.Fatalf("len(jobs) = %d, want %d", len(jobs), len(wantResultIDs))
	}
	for i, j := range jobs {
		if j.MessageID == "" || j.RunID != wantRunID || j.RunResultID != wantResultIDs[i] {
			t.Errorf("jobs[%d] = %+v, want run=%s result=%s", i, j, wantRunID, wantResultIDs[i])
		}
	}

	// Subsequent Read with no new messages must block briefly and return (nil, nil) on redis.Nil.
	emptyJobs, err := consumerA.Read(ctx, 5)
	if err != nil {
		t.Fatalf("Read empty batch error = %v, want nil", err)
	}
	if len(emptyJobs) != 0 {
		t.Fatalf("expected 0 jobs on timeout, got %d", len(emptyJobs))
	}

	// Ack all three initial jobs and verify PEL is empty before testing XAUTOCLAIM.
	if err := consumerA.Ack(ctx, jobs[0].MessageID, jobs[1].MessageID, jobs[2].MessageID); err != nil {
		t.Fatalf("Ack initial jobs: %v", err)
	}
	pending, err := rdb.XPending(ctx, stream, queue.EvalWorkersGroup).Result()
	if err != nil {
		t.Fatalf("XPending after initial ack: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("XPending count after initial ack = %d, want 0", pending.Count)
	}

	// Enqueue one job and have consumerA read it WITHOUT acking to simulate a crash.
	stuckResultID := "22222222-2222-2222-2222-222222222299"
	if err := producer.EnqueueEvalJobs(ctx, wantRunID, []string{stuckResultID}); err != nil {
		t.Fatalf("EnqueueEvalJobs stuck job: %v", err)
	}
	stuckBatch, err := consumerA.Read(ctx, 1)
	if err != nil || len(stuckBatch) != 1 {
		t.Fatalf("Read stuck job: len=%d err=%v", len(stuckBatch), err)
	}
	stuckJob := stuckBatch[0]

	pending, err = rdb.XPending(ctx, stream, queue.EvalWorkersGroup).Result()
	if err != nil {
		t.Fatalf("XPending: %v", err)
	}
	if pending.Count != 1 {
		t.Fatalf("XPending count = %d, want 1", pending.Count)
	}

	consumerB := queue.NewConsumer(rdb, queue.ConsumerOptions{
		Stream:         stream,
		Group:          queue.EvalWorkersGroup,
		ConsumerName:   "worker-b",
		BlockTimeout:   150 * time.Millisecond,
		ReclaimMinIdle: 120 * time.Millisecond,
	})

	// Immediately reclaiming before MinIdle (120ms) should return 0 jobs without error.
	earlyReclaimed, _, err := consumerB.Reclaim(ctx, "0-0", 10)
	if err != nil {
		t.Fatalf("early Reclaim error: %v", err)
	}
	if len(earlyReclaimed) != 0 {
		t.Fatalf("early Reclaim returned %d jobs, want 0", len(earlyReclaimed))
	}

	// Wait past ReclaimMinIdle and verify consumerB claims the stuck job.
	time.Sleep(150 * time.Millisecond)

	reclaimed, nextStart, err := consumerB.Reclaim(ctx, "0-0", 10)
	if err != nil {
		t.Fatalf("Reclaim stuck job: %v", err)
	}
	if len(reclaimed) != 1 {
		t.Fatalf("Reclaim returned %d jobs, want 1 (nextStart=%q)", len(reclaimed), nextStart)
	}
	if reclaimed[0].MessageID != stuckJob.MessageID || reclaimed[0].RunResultID != stuckResultID {
		t.Fatalf("reclaimed job = %+v, want %+v", reclaimed[0], stuckJob)
	}

	// Ack reclaimed job and verify PEL is completely drained.
	if err := consumerB.Ack(ctx, reclaimed[0].MessageID); err != nil {
		t.Fatalf("Ack reclaimed job: %v", err)
	}
	pending, err = rdb.XPending(ctx, stream, queue.EvalWorkersGroup).Result()
	if err != nil {
		t.Fatalf("XPending after ack: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("XPending count after ack = %d, want 0", pending.Count)
	}
}

func TestProducerChunkedPipelineBatching(t *testing.T) {
	rdb, stream := setupTestRedis(t)
	ctx := context.Background()

	producer := queue.NewProducerWithStream(rdb, stream)
	const total = 1005 // Crosses the 1,000-command pipeline batch boundary.
	ids := make([]string, total)
	for i := range ids {
		ids[i] = fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1)
	}

	if err := producer.EnqueueEvalJobs(ctx, "99999999-9999-9999-9999-999999999999", ids); err != nil {
		t.Fatalf("EnqueueEvalJobs(%d): %v", total, err)
	}

	xlen, err := rdb.XLen(ctx, stream).Result()
	if err != nil {
		t.Fatalf("XLen: %v", err)
	}
	if xlen != total {
		t.Fatalf("XLen = %d, want %d", xlen, total)
	}
}

func TestConsumerNoGroupDetectionAndSelfHeal(t *testing.T) {
	rdb, stream := setupTestRedis(t)
	ctx := context.Background()

	c := queue.NewConsumer(rdb, queue.ConsumerOptions{
		Stream:       stream,
		Group:        queue.EvalWorkersGroup,
		ConsumerName: "worker-nogroup",
		BlockTimeout: 100 * time.Millisecond,
	})

	// Reading before EnsureGroup must produce a NOGROUP error detectable by IsNoGroupError.
	_, err := c.Read(ctx, 1)
	if !queue.IsNoGroupError(err) {
		t.Fatalf("Read without group err = %v, want NOGROUP", err)
	}

	// Self-heal by calling EnsureGroup, then Read succeeds cleanly.
	if err := c.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	jobs, err := c.Read(ctx, 1)
	if err != nil {
		t.Fatalf("Read after EnsureGroup: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("expected 0 jobs on fresh stream, got %d", len(jobs))
	}
}
