// Command api runs the TraceBench HTTP control-plane server and optional
// database migration runner.
//
// Supported flags:
//   - -migrate: apply unapplied SQL files from -migrations-dir and exit.
//   - -migrations-dir: directory containing numbered .sql migration files (default "migrations").
//
// Runtime configuration is loaded from environment variables (with optional .env
// fallback); see internal/config for keys and defaults. All logs are emitted as
// structured JSON via log/slog, and SIGTERM/SIGINT triggers a graceful shutdown.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AIlord1501/tracebench/internal/api"
	"github.com/AIlord1501/tracebench/internal/config"
	"github.com/AIlord1501/tracebench/internal/db"
	"github.com/redis/go-redis/v9"
)

func main() {
	migrateOnly := flag.Bool("migrate", false, "run database migrations and exit")
	migrationsDir := flag.String("migrations-dir", "migrations", "directory containing numbered .sql migration files")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		// Bootstrap a default JSON logger so startup configuration errors stay machine-parseable.
		logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
		logger.Error("config_load_failed", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.SlogLevel(),
	}))
	slog.SetDefault(logger)

	// Tie startup and server lifecycle to OS termination signals.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	poolCtx, poolCancel := context.WithTimeout(ctx, 10*time.Second)
	pool, err := db.NewPool(poolCtx, cfg.DatabaseURL)
	poolCancel()
	if err != nil {
		logger.Error("postgres_connect_failed", "error", err)
		os.Exit(1)
	}
	// Deferred closes run only after httpServer.Shutdown drains in-flight requests.
	defer pool.Close()

	if *migrateOnly {
		migrateCtx, migrateCancel := context.WithTimeout(ctx, 30*time.Second)
		applied, err := db.RunMigrations(migrateCtx, pool, *migrationsDir)
		migrateCancel()
		if err != nil {
			logger.Error("migrations_failed", "dir", *migrationsDir, "error", err)
			os.Exit(1)
		}
		logger.Info("migrations_complete", "dir", *migrationsDir, "applied_count", len(applied), "applied", applied)
		return
	}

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

	store := db.NewStore(pool)
	server := api.NewServer(store, redisClient, logger)

	httpServer := &http.Server{
		Addr:    ":" + cfg.Port,
		Handler: server.Routes(),
		// Bound request/connection lifetimes; ReadHeaderTimeout mitigates Slowloris attacks.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("api_server_starting", "addr", httpServer.Addr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("api_server_failed", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("api_server_shutting_down", "reason", "signal_received")
		// Use context.Background() because ctx is already canceled by the termination signal.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("api_server_shutdown_error", "error", err)
			os.Exit(1)
		}
		logger.Info("api_server_stopped")
	}
}
