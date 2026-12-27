package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AIlord1501/tracebench/internal/config"
)

func clearRelevantEnv(t *testing.T) {
	t.Helper()
	keys := []string{
		"PORT",
		"LOG_LEVEL",
		"DATABASE_URL",
		"REDIS_ADDR",
		"REDIS_PASSWORD",
		"REDIS_DB",
		"LLM_MODE",
		"LLM_BASE_URL",
		"LLM_API_KEY",
		"WORKER_CONCURRENCY",
	}
	for _, k := range keys {
		// t.Setenv snapshots and restores the original env state automatically.
		t.Setenv(k, "")
		if err := os.Unsetenv(k); err != nil {
			t.Fatalf("unsetenv %s: %v", k, err)
		}
	}
}

func TestLoadDefaults(t *testing.T) {
	t.Chdir(t.TempDir())
	clearRelevantEnv(t)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Port != "8080" {
		t.Errorf("Port = %q, want 8080", cfg.Port)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want info", cfg.LogLevel)
	}
	if cfg.RedisDB != 0 {
		t.Errorf("RedisDB = %d, want 0", cfg.RedisDB)
	}
	if cfg.LLMMode != "mock" {
		t.Errorf("LLMMode = %q, want mock", cfg.LLMMode)
	}
	if cfg.LLMBaseURL != "http://localhost:11434/v1" {
		t.Errorf("LLMBaseURL = %q, want http://localhost:11434/v1", cfg.LLMBaseURL)
	}
	if cfg.LLMAPIKey != "" {
		t.Errorf("LLMAPIKey = %q, want empty", cfg.LLMAPIKey)
	}
	if cfg.WorkerConcurrency != 5 {
		t.Errorf("WorkerConcurrency = %d, want 5", cfg.WorkerConcurrency)
	}
}

func TestLoadLLMModeAndURLValidation(t *testing.T) {
	t.Run("case_insensitive_live_with_empty_api_key_allowed", func(t *testing.T) {
		t.Chdir(t.TempDir())
		clearRelevantEnv(t)
		t.Setenv("LLM_MODE", "  LIVE ")
		t.Setenv("LLM_BASE_URL", "https://api.openai.com/v1")
		t.Setenv("LLM_API_KEY", "   ")
		t.Setenv("WORKER_CONCURRENCY", "12")

		cfg, err := config.Load()
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.LLMMode != "live" {
			t.Errorf("LLMMode = %q, want live", cfg.LLMMode)
		}
		if cfg.LLMBaseURL != "https://api.openai.com/v1" {
			t.Errorf("LLMBaseURL = %q, want https://api.openai.com/v1", cfg.LLMBaseURL)
		}
		if cfg.LLMAPIKey != "" {
			t.Errorf("LLMAPIKey = %q, want empty", cfg.LLMAPIKey)
		}
		if cfg.WorkerConcurrency != 12 {
			t.Errorf("WorkerConcurrency = %d, want 12", cfg.WorkerConcurrency)
		}
	})

	t.Run("trims_api_key", func(t *testing.T) {
		t.Chdir(t.TempDir())
		clearRelevantEnv(t)
		t.Setenv("LLM_MODE", "Mock")
		t.Setenv("LLM_API_KEY", "  sk-test-123  ")

		cfg, err := config.Load()
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.LLMMode != "mock" {
			t.Errorf("LLMMode = %q, want mock", cfg.LLMMode)
		}
		if cfg.LLMAPIKey != "sk-test-123" {
			t.Errorf("LLMAPIKey = %q, want sk-test-123", cfg.LLMAPIKey)
		}
	})

	t.Run("invalid_llm_mode", func(t *testing.T) {
		t.Chdir(t.TempDir())
		clearRelevantEnv(t)
		t.Setenv("LLM_MODE", "hybrid")

		_, err := config.Load()
		if err == nil || !strings.Contains(err.Error(), "LLM_MODE") {
			t.Fatalf("Load() err = %v, want error mentioning LLM_MODE", err)
		}
	})

	t.Run("invalid_live_urls", func(t *testing.T) {
		badURLs := []string{
			"ftp://localhost:11434/v1",
			"http://",
			"http://:11434/v1",
			"https://:443/v1",
			"localhost:11434/v1",
			"://missing-scheme",
		}
		for _, raw := range badURLs {
			t.Run(raw, func(t *testing.T) {
				t.Chdir(t.TempDir())
				clearRelevantEnv(t)
				t.Setenv("LLM_MODE", "live")
				t.Setenv("LLM_BASE_URL", raw)

				_, err := config.Load()
				if err == nil || !strings.Contains(err.Error(), "LLM_BASE_URL") {
					t.Fatalf("Load() with LLM_BASE_URL=%q err = %v, want LLM_BASE_URL error", raw, err)
				}
			})
		}
	})

	t.Run("mock_mode_does_not_reject_unused_base_url", func(t *testing.T) {
		t.Chdir(t.TempDir())
		clearRelevantEnv(t)
		t.Setenv("LLM_MODE", "mock")
		t.Setenv("LLM_BASE_URL", "not-a-live-url")

		cfg, err := config.Load()
		if err != nil {
			t.Fatalf("Load() in mock mode error = %v", err)
		}
		if cfg.LLMMode != "mock" {
			t.Errorf("LLMMode = %q, want mock", cfg.LLMMode)
		}
	})
}

func TestLoadWorkerConcurrencyValidation(t *testing.T) {
	for _, raw := range []string{"0", "-1", "abc", "1.5"} {
		t.Run("invalid_"+raw, func(t *testing.T) {
			t.Chdir(t.TempDir())
			clearRelevantEnv(t)
			t.Setenv("WORKER_CONCURRENCY", raw)

			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), "WORKER_CONCURRENCY") {
				t.Fatalf("Load() with WORKER_CONCURRENCY=%q err = %v, want WORKER_CONCURRENCY error", raw, err)
			}
		})
	}
}

func TestLoadDotEnvFallbackAndProcessPrecedence(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	clearRelevantEnv(t)

	dotEnv := strings.Join([]string{
		"# sample .env",
		"LLM_MODE=live",
		"LLM_BASE_URL=http://127.0.0.1:11434/v1",
		"LLM_API_KEY=from-dotenv",
		"WORKER_CONCURRENCY=8",
	}, "\n")
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte(dotEnv), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	// Process env must win over .env values (including explicit empty string).
	t.Setenv("LLM_MODE", "mock")
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("WORKER_CONCURRENCY", "3")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LLMMode != "mock" {
		t.Errorf("LLMMode = %q, want mock (process env override)", cfg.LLMMode)
	}
	if cfg.LLMBaseURL != "http://127.0.0.1:11434/v1" {
		t.Errorf("LLMBaseURL = %q, want .env fallback", cfg.LLMBaseURL)
	}
	if cfg.LLMAPIKey != "" {
		t.Errorf("LLMAPIKey = %q, want empty (explicit process env override)", cfg.LLMAPIKey)
	}
	if cfg.WorkerConcurrency != 3 {
		t.Errorf("WorkerConcurrency = %d, want 3 (process env override)", cfg.WorkerConcurrency)
	}
}
