package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ConsumerOptions configures a Redis Streams Consumer.
type ConsumerOptions struct {
	// Stream defaults to EvalJobsStream when empty.
	Stream string
	// Group defaults to EvalWorkersGroup when empty.
	Group string
	// ConsumerName defaults to "worker-<hostname>-<pid>-<8-hex>" when empty.
	ConsumerName string
	// BlockTimeout sets the finite XREADGROUP BLOCK duration (default 2s).
	// Values <= 0 are replaced with DefaultBlockTimeout so BLOCK 0 infinite hangs cannot occur.
	BlockTimeout time.Duration
	// ReclaimMinIdle sets the minimum idle duration for XAUTOCLAIM (default 60s).
	ReclaimMinIdle time.Duration
}

// Consumer reads, reclaims, and acknowledges EvalJob messages from a Redis Stream
// consumer group.
type Consumer struct {
	client         redis.Cmdable
	stream         string
	group          string
	consumerName   string
	blockTimeout   time.Duration
	reclaimMinIdle time.Duration
}

// NewConsumer constructs a Consumer with safe defaults for any unset option.
func NewConsumer(client redis.Cmdable, opts ConsumerOptions) *Consumer {
	stream := strings.TrimSpace(opts.Stream)
	if stream == "" {
		stream = EvalJobsStream
	}
	group := strings.TrimSpace(opts.Group)
	if group == "" {
		group = EvalWorkersGroup
	}
	consumerName := strings.TrimSpace(opts.ConsumerName)
	if consumerName == "" {
		consumerName = defaultConsumerName()
	}
	blockTimeout := opts.BlockTimeout
	if blockTimeout <= 0 {
		blockTimeout = DefaultBlockTimeout
	}
	reclaimMinIdle := opts.ReclaimMinIdle
	if reclaimMinIdle <= 0 {
		reclaimMinIdle = DefaultReclaimMinIdle
	}

	return &Consumer{
		client:         client,
		stream:         stream,
		group:          group,
		consumerName:   consumerName,
		blockTimeout:   blockTimeout,
		reclaimMinIdle: reclaimMinIdle,
	}
}

// Stream returns the configured Redis Stream key.
func (c *Consumer) Stream() string { return c.stream }

// Group returns the configured Redis Streams consumer group name.
func (c *Consumer) Group() string { return c.group }

// ConsumerName returns the unique consumer identity within the consumer group.
func (c *Consumer) ConsumerName() string { return c.consumerName }

// ReclaimMinIdle returns the configured XAUTOCLAIM minimum idle duration.
func (c *Consumer) ReclaimMinIdle() time.Duration { return c.reclaimMinIdle }

// EnsureGroup creates the stream (if missing) and consumer group starting at ID "0"
// so jobs enqueued before the first worker boots are still delivered. BUSYGROUP
// errors are ignored so concurrent or repeated worker starts are idempotent.
func (c *Consumer) EnsureGroup(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("queue consumer redis client is nil")
	}
	err := c.client.XGroupCreateMkStream(ctx, c.stream, c.group, "0").Err()
	if err != nil && !isBusyGroupError(err) {
		return fmt.Errorf("xgroup create stream=%s group=%s: %w", c.stream, c.group, err)
	}
	return nil
}

// Read blocks up to BlockTimeout for up to count new (undelivered ">") messages.
// Returns (nil, nil) when the block timeout expires with no new messages (redis.Nil).
func (c *Consumer) Read(ctx context.Context, count int64) ([]EvalJob, error) {
	if c == nil || c.client == nil {
		return nil, errors.New("queue consumer redis client is nil")
	}
	if count <= 0 {
		count = 1
	}

	streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    c.group,
		Consumer: c.consumerName,
		Streams:  []string{c.stream, ">"},
		Count:    count,
		Block:    c.blockTimeout,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, fmt.Errorf("xreadgroup stream=%s group=%s: %w", c.stream, c.group, err)
	}

	var jobs []EvalJob
	for _, s := range streams {
		for _, msg := range s.Messages {
			jobs = append(jobs, decodeEvalJob(msg))
		}
	}
	return jobs, nil
}

// Reclaim claims pending messages that have been idle for at least ReclaimMinIdle
// using XAUTOCLAIM, returning the reclaimed jobs and the next Redis cursor.
// Callers should handle Redis 7's behavior where an empty batch may still return
// a non-"0-0" cursor when scanned PEL entries are not yet idle long enough.
func (c *Consumer) Reclaim(ctx context.Context, start string, count int64) ([]EvalJob, string, error) {
	if c == nil || c.client == nil {
		return nil, start, errors.New("queue consumer redis client is nil")
	}
	cursor := strings.TrimSpace(start)
	if cursor == "" {
		cursor = "0-0"
	}
	if count <= 0 {
		count = 1
	}

	msgs, nextStart, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   c.stream,
		Group:    c.group,
		Consumer: c.consumerName,
		MinIdle:  c.reclaimMinIdle,
		Start:    cursor,
		Count:    count,
	}).Result()
	if err != nil {
		return nil, cursor, fmt.Errorf("xautoclaim stream=%s group=%s start=%s: %w", c.stream, c.group, cursor, err)
	}

	jobs := make([]EvalJob, 0, len(msgs))
	for _, msg := range msgs {
		jobs = append(jobs, decodeEvalJob(msg))
	}
	return jobs, nextStart, nil
}

// Ack acknowledges processed stream message IDs in the consumer group.
// Calling Ack with zero messageIDs is a no-op.
func (c *Consumer) Ack(ctx context.Context, messageIDs ...string) error {
	if len(messageIDs) == 0 {
		return nil
	}
	if c == nil || c.client == nil {
		return errors.New("queue consumer redis client is nil")
	}
	if err := c.client.XAck(ctx, c.stream, c.group, messageIDs...).Err(); err != nil {
		return fmt.Errorf("xack stream=%s group=%s: %w", c.stream, c.group, err)
	}
	return nil
}

func defaultConsumerName() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "unknown"
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Sprintf("worker-%s-%d", host, os.Getpid())
	}
	return fmt.Sprintf("worker-%s-%d-%s", host, os.Getpid(), hex.EncodeToString(suffix[:]))
}
