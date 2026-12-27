// Command worker runs the TraceBench Redis Streams concurrent evaluation worker.
//
// It consumes per-test-case jobs from tracebench:eval_jobs (consumer group
// eval-workers), executes prompts via internal/llm (mock or live OpenAI-compatible
// streaming API), persists outcomes and run finalization to PostgreSQL 16, and
// handles SIGTERM/SIGINT with a 15-second graceful drain.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AIlord1501/tracebench/internal/config"
	"github.com/AIlord1501/tracebench/internal/db"
	"github.com/AIlord1501/tracebench/internal/llm"
	"github.com/AIlord1501/tracebench/internal/queue"
	"github.com/redis/go-redis/v9"
)

func main() {
	if err := runWorkerProcess(); err != nil {
		os.Exit(1)
	}
}

func runWorkerProcess() error {
	cfg, err := config.Load()
	if err != nil {
		logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
		logger.Error("config_load_failed", "error", err)
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.SlogLevel(),
	}))
	slog.SetDefault(logger)

	fetchCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	poolCtx, poolCancel := context.WithTimeout(fetchCtx, 10*time.Second)
	pool, err := db.NewPool(poolCtx, cfg.DatabaseURL)
	poolCancel()
	if err != nil {
		logger.Error("postgres_connect_failed", "error", err)
		return err
	}
	defer pool.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer func() {
		if err := redisClient.Close(); err != nil {
			logger.Warn("redis_close_error", "error", err)
		}
	}()

	redisInitCtx, redisInitCancel := context.WithTimeout(fetchCtx, 10*time.Second)
	if err := redisClient.Ping(redisInitCtx).Err(); err != nil {
		redisInitCancel()
		logger.Error("redis_connect_failed", "addr", cfg.RedisAddr, "error", err)
		return err
	}

	consumer := queue.NewConsumer(redisClient, queue.ConsumerOptions{})
	if err := consumer.EnsureGroup(redisInitCtx); err != nil {
		redisInitCancel()
		logger.Error("redis_ensure_group_failed", "stream", consumer.Stream(), "group", consumer.Group(), "error", err)
		return err
	}
	redisInitCancel()

	llmClient, err := llm.NewClient(llm.Config{
		Mode:    cfg.LLMMode,
		BaseURL: cfg.LLMBaseURL,
		APIKey:  cfg.LLMAPIKey,
	})
	if err != nil {
		logger.Error("llm_client_init_failed", "mode", cfg.LLMMode, "error", err)
		return err
	}

	store := db.NewStore(pool)
	worker := NewWorker(store, consumer, llmClient, logger, WorkerOptions{
		Concurrency: cfg.WorkerConcurrency,
	})

	logger.Info(
		"worker_starting",
		"concurrency", cfg.WorkerConcurrency,
		"llm_mode", cfg.LLMMode,
		"stream", consumer.Stream(),
		"group", consumer.Group(),
		"consumer", consumer.ConsumerName(),
	)

	if err := worker.Run(fetchCtx); err != nil {
		logger.Error("worker_exited_with_error", "error", err)
		return fmt.Errorf("worker run: %w", err)
	}
	return nil
}
