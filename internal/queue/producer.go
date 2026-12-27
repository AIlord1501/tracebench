package queue

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// Producer enqueues evaluation jobs onto a Redis Stream using pipelined XADD commands.
type Producer struct {
	client redis.Cmdable
	stream string
}

// NewProducer creates a Producer targeting the default EvalJobsStream.
func NewProducer(client redis.Cmdable) *Producer {
	return NewProducerWithStream(client, EvalJobsStream)
}

// NewProducerWithStream creates a Producer targeting stream (defaulting to
// EvalJobsStream when stream is empty or whitespace).
func NewProducerWithStream(client redis.Cmdable, stream string) *Producer {
	s := strings.TrimSpace(stream)
	if s == "" {
		s = EvalJobsStream
	}
	return &Producer{
		client: client,
		stream: s,
	}
}

// Stream returns the Redis Stream key targeted by this Producer.
func (p *Producer) Stream() string {
	if p == nil || p.stream == "" {
		return EvalJobsStream
	}
	return p.stream
}

// EnqueueEvalJobs pushes one Redis Stream message per runResultID onto p.stream
// with fields run_id and run_result_id using chunked Redis pipelines (1,000 items
// per batch). Empty runResultIDs is a zero-command no-op.
func (p *Producer) EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error {
	if len(runResultIDs) == 0 {
		return nil
	}
	if p == nil || p.client == nil {
		return errors.New("queue producer redis client is nil")
	}

	runID = strings.TrimSpace(runID)
	if runID == "" {
		return errors.New("run_id must not be empty")
	}

	// Validate all IDs upfront so a malformed slice never leaves partially enqueued entries.
	cleanedIDs := make([]string, len(runResultIDs))
	for i, id := range runResultIDs {
		trimmed := strings.TrimSpace(id)
		if trimmed == "" {
			return fmt.Errorf("run_result_ids[%d] must not be empty", i)
		}
		cleanedIDs[i] = trimmed
	}

	for start := 0; start < len(cleanedIDs); start += enqueuePipelineBatch {
		end := start + enqueuePipelineBatch
		if end > len(cleanedIDs) {
			end = len(cleanedIDs)
		}

		pipe := p.client.Pipeline()
		for _, rrID := range cleanedIDs[start:end] {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: p.stream,
				ID:     "*",
				Values: []any{
					FieldRunID, runID,
					FieldRunResultID, rrID,
				},
			})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("enqueue eval jobs batch [%d:%d] on stream %s: %w", start, end, p.stream, err)
		}
	}

	return nil
}

// EnqueueEvalJobs is a package-level helper that pushes one message per runResultID
// onto EvalJobsStream using a Redis pipeline.
func EnqueueEvalJobs(ctx context.Context, client redis.Cmdable, runID string, runResultIDs []string) error {
	return NewProducer(client).EnqueueEvalJobs(ctx, runID, runResultIDs)
}
