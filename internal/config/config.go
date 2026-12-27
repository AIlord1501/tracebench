// Package config loads runtime settings for TraceBench from process environment
// variables with optional fallback values from a local .env file.
package config

import (
	"bufio"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// Config holds runtime configuration for the TraceBench API server and eval worker.
type Config struct {
	// Port is the TCP port the HTTP server binds to (env: PORT, default: "8080").
	Port string
	// LogLevel controls minimum JSON log verbosity: debug, info, warn/warning, or error
	// (env: LOG_LEVEL, default: "info").
	LogLevel string
	// DatabaseURL is the PostgreSQL connection URI
	// (env: DATABASE_URL, default: "postgres://tracebench:tracebench@localhost:5432/tracebench?sslmode=disable").
	DatabaseURL string
	// RedisAddr is the host:port address for Redis 7 (env: REDIS_ADDR, default: "localhost:6379").
	RedisAddr string
	// RedisPassword is the optional Redis AUTH password (env: REDIS_PASSWORD, default: "").
	RedisPassword string
	// RedisDB selects the Redis logical database index and must be >= 0 (env: REDIS_DB, default: 0).
	RedisDB int
	// LLMMode selects the LLM execution backend: "mock" or "live" (env: LLM_MODE, default: "mock").
	LLMMode string
	// LLMBaseURL is the OpenAI-compatible API base URL (env: LLM_BASE_URL, default: "http://localhost:11434/v1").
	// Validated as an http/https URL with a non-empty host when LLMMode is "live".
	LLMBaseURL string
	// LLMAPIKey is the optional Bearer token for live LLM requests (env: LLM_API_KEY, default: "").
	// May be empty in live mode for local Ollama servers.
	LLMAPIKey string
	// WorkerConcurrency bounds simultaneous LLM evaluation jobs per worker process
	// and must be >= 1 (env: WORKER_CONCURRENCY, default: 5).
	WorkerConcurrency int
}

// Load reads an optional .env file from the working directory (without overriding
// already-set process environment variables), validates numeric and LLM settings,
// and returns the resolved Config with development defaults.
func Load() (Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return Config{}, fmt.Errorf("load .env: %w", err)
	}

	redisDB := 0
	if raw := strings.TrimSpace(os.Getenv("REDIS_DB")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("invalid REDIS_DB %q: %w", raw, err)
		}
		if v < 0 {
			return Config{}, fmt.Errorf("invalid REDIS_DB %q: must be >= 0", raw)
		}
		redisDB = v
	}

	llmMode := strings.ToLower(getEnv("LLM_MODE", "mock"))
	if llmMode != "mock" && llmMode != "live" {
		return Config{}, fmt.Errorf("invalid LLM_MODE %q: must be \"mock\" or \"live\"", llmMode)
	}

	llmBaseURL := getEnv("LLM_BASE_URL", "http://localhost:11434/v1")
	if llmMode == "live" {
		if err := validateHTTPURL(llmBaseURL); err != nil {
			return Config{}, fmt.Errorf("invalid LLM_BASE_URL %q: %w", llmBaseURL, err)
		}
	}

	workerConcurrency := 5
	if raw := strings.TrimSpace(os.Getenv("WORKER_CONCURRENCY")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("invalid WORKER_CONCURRENCY %q: %w", raw, err)
		}
		if v < 1 {
			return Config{}, fmt.Errorf("invalid WORKER_CONCURRENCY %q: must be >= 1", raw)
		}
		workerConcurrency = v
	}

	cfg := Config{
		Port:              getEnv("PORT", "8080"),
		LogLevel:          getEnv("LOG_LEVEL", "info"),
		DatabaseURL:       getEnv("DATABASE_URL", "postgres://tracebench:tracebench@localhost:5432/tracebench?sslmode=disable"),
		RedisAddr:         getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:     os.Getenv("REDIS_PASSWORD"),
		RedisDB:           redisDB,
		LLMMode:           llmMode,
		LLMBaseURL:        llmBaseURL,
		LLMAPIKey:         strings.TrimSpace(os.Getenv("LLM_API_KEY")),
		WorkerConcurrency: workerConcurrency,
	}

	return cfg, nil
}

// validateHTTPURL verifies rawURL is a valid http or https URL with a non-empty host.
func validateHTTPURL(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return err
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("scheme must be http or https")
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return fmt.Errorf("host must not be empty")
	}
	return nil
}

// SlogLevel maps LogLevel (case-insensitive) to a slog.Level, accepting
// "debug", "warn", "warning", and "error", and defaulting to slog.LevelInfo.
func (c Config) SlogLevel() slog.Level {
	switch strings.ToLower(strings.TrimSpace(c.LogLevel)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// getEnv returns the trimmed value of key when set and non-empty, otherwise fallback.
func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// loadDotEnv parses simple KEY=VALUE lines from path into the process environment.
// It ignores missing files, blank lines, and '#' comments; accepts an optional
// "export " prefix; strips matching surrounding single or double quotes; and skips
// keys that are already present in the environment so explicit env vars win.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			return fmt.Errorf("line %d: expected KEY=VALUE", lineNo)
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if key == "" {
			return fmt.Errorf("line %d: empty key", lineNo)
		}
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		// Preserve process-level overrides even if explicitly set to an empty string.
		if _, exists := os.LookupEnv(key); !exists {
			if err := os.Setenv(key, val); err != nil {
				return fmt.Errorf("line %d: setenv %s: %w", lineNo, key, err)
			}
		}
	}
	return scanner.Err()
}
