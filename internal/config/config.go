// Package config loads runtime settings for TraceBench from process environment
// variables with optional fallback values from a local .env file.
package config

import (
	"bufio"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
)

// Config holds runtime configuration for the TraceBench API server.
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
}

// Load reads an optional .env file from the working directory (without overriding
// already-set process environment variables), validates REDIS_DB as a non-negative
// integer, and returns the resolved Config with development defaults.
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

	cfg := Config{
		Port:          getEnv("PORT", "8080"),
		LogLevel:      getEnv("LOG_LEVEL", "info"),
		DatabaseURL:   getEnv("DATABASE_URL", "postgres://tracebench:tracebench@localhost:5432/tracebench?sslmode=disable"),
		RedisAddr:     getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisDB:       redisDB,
	}

	return cfg, nil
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
