// Package queue implements the Redis Streams producer and consumer group helpers
// for TraceBench evaluation jobs.
package queue

import (
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// EvalJobsStream is the Redis Stream key carrying per-test-case evaluation jobs.
	EvalJobsStream = "tracebench:eval_jobs"
	// EvalWorkersGroup is the Redis Streams consumer group shared by worker instances.
	EvalWorkersGroup = "eval-workers"
	// FieldRunID is the Redis Stream field name holding the parent runs.id UUID.
	FieldRunID = "run_id"
	// FieldRunResultID is the Redis Stream field name holding the run_results.id UUID.
	FieldRunResultID = "run_result_id"

	// DefaultBlockTimeout bounds each XREADGROUP BLOCK call so workers remain
	// responsive to shutdown signals and avoid infinite BLOCK 0 hangs.
	DefaultBlockTimeout = 2 * time.Second
	// DefaultReclaimMinIdle is the minimum PEL idle time before XAUTOCLAIM reclaims a job.
	DefaultReclaimMinIdle = 60 * time.Second
	// DefaultReclaimInterval is the default polling cadence for periodic XAUTOCLAIM sweeps.
	DefaultReclaimInterval = 15 * time.Second

	// enqueuePipelineBatch caps XADD commands per Redis pipeline round-trip.
	enqueuePipelineBatch = 1000
)

// EvalJob represents a single job message read or reclaimed from EvalJobsStream.
type EvalJob struct {
	MessageID   string
	RunID       string
	RunResultID string
}

// IsNoGroupError reports whether err is a Redis NOGROUP error (for example,
// when the stream or consumer group was deleted externally).
func IsNoGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}

// isBusyGroupError reports whether err is the Redis BUSYGROUP error returned by
// XGROUP CREATE when the consumer group already exists.
func isBusyGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

// decodeEvalJob extracts run_id and run_result_id from a Redis Stream entry without
// failing the enclosing batch if fields are missing or malformed. Downstream workers
// validate UUIDs and acknowledge poison messages explicitly.
func decodeEvalJob(msg redis.XMessage) EvalJob {
	return EvalJob{
		MessageID:   msg.ID,
		RunID:       extractStringField(msg.Values, FieldRunID),
		RunResultID: extractStringField(msg.Values, FieldRunResultID),
	}
}

func extractStringField(values map[string]any, key string) string {
	if values == nil {
		return ""
	}
	raw, ok := values[key]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}
