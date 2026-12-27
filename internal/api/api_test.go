// Integration tests for the TraceBench Milestone 1 HTTP control plane.
// Prerequisites: PostgreSQL 16 and Redis 7 must be running (e.g. `make up`).
// Set SKIP_INTEGRATION=1 to bypass these tests in environments without services.
package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	"github.com/AIlord1501/tracebench/internal/queue"
	"github.com/redis/go-redis/v9"
)

// testEnv groups the live backing services and httptest server for one test run.
type testEnv struct {
	server  *httptest.Server
	store   *db.Store
	redis   *redis.Client
	project struct {
		ID     string
		APIKey string
	}
	mu          sync.Mutex
	trackedRuns []string
}

func (e *testEnv) trackRun(runID string) {
	if runID == "" {
		return
	}
	e.mu.Lock()
	e.trackedRuns = append(e.trackedRuns, runID)
	e.mu.Unlock()
}

// setupTestEnv connects to PostgreSQL and Redis, applies migrations, starts an
// httptest.Server wrapping api.Server.Routes, and registers cleanup handlers.
// Deleting the created project removes its datasets, test cases, runs, and
// run_results automatically via ON DELETE CASCADE foreign keys; Redis stream
// entries created for tracked runs are also deleted in cleanup.
func setupTestEnv(t *testing.T, opts ...api.ServerOption) *testEnv {
	t.Helper()

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	migrationsDir := filepath.Join("..", "..", "migrations")
	if _, err := db.RunMigrations(ctx, pool, migrationsDir); err != nil {
		t.Fatalf("run migrations: %v", err)
	}

	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	t.Cleanup(func() {
		_ = redisClient.Close()
	})
	if err := redisClient.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	store := db.NewStore(pool)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	apiServer := api.NewServer(store, redisClient, logger, opts...)
	ts := httptest.NewServer(apiServer.Routes())
	t.Cleanup(ts.Close)

	env := &testEnv{
		server: ts,
		store:  store,
		redis:  redisClient,
	}

	// Clean up test Redis stream entries and Postgres project rows (CASCADE) in LIFO order
	// before pool and redisClient are closed.
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()

		env.mu.Lock()
		runs := append([]string(nil), env.trackedRuns...)
		env.mu.Unlock()

		if len(runs) > 0 {
			runSet := make(map[string]struct{}, len(runs))
			for _, id := range runs {
				runSet[id] = struct{}{}
			}
			msgs, err := redisClient.XRange(cleanCtx, queue.EvalJobsStream, "-", "+").Result()
			if err == nil {
				var delIDs []string
				for _, m := range msgs {
					if rid, ok := m.Values[queue.FieldRunID].(string); ok {
						if _, match := runSet[rid]; match {
							delIDs = append(delIDs, m.ID)
						}
					}
				}
				if len(delIDs) > 0 {
					_ = redisClient.XDel(cleanCtx, queue.EvalJobsStream, delIDs...).Err()
				}
				// Delete the empty stream key only if zero messages and zero groups exist.
				if xlen, err := redisClient.XLen(cleanCtx, queue.EvalJobsStream).Result(); err == nil && xlen == 0 {
					if groups, gerr := redisClient.XInfoGroups(cleanCtx, queue.EvalJobsStream).Result(); gerr == nil && len(groups) == 0 {
						_ = redisClient.Del(cleanCtx, queue.EvalJobsStream).Err()
					}
				}
			}
		}

		if env.project.ID != "" {
			_, _ = pool.Exec(cleanCtx, `DELETE FROM projects WHERE id = $1`, env.project.ID)
		}
	})

	return env
}

func streamMessagesForRun(t *testing.T, rdb *redis.Client, stream, runID string) []redis.XMessage {
	t.Helper()
	msgs, err := rdb.XRange(context.Background(), stream, "-", "+").Result()
	if err != nil {
		t.Fatalf("XRange %s: %v", stream, err)
	}
	var out []redis.XMessage
	for _, m := range msgs {
		if rid, ok := m.Values[queue.FieldRunID].(string); ok && rid == runID {
			out = append(out, m)
		}
	}
	return out
}

// doJSONRequest sends an HTTP request with optional JSON body, Bearer API key,
// and extra headers, returning the response and fully read body bytes.
// Call only from the main test goroutine because failures invoke t.Fatalf.
func doJSONRequest(t *testing.T, method, url, apiKey string, headers map[string]string, body any) (*http.Response, []byte) {
	t.Helper()

	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}

	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp, respBytes
}

// createTestProject creates a project via POST /v1/projects and asserts 201 Created
// and a "tb_"-prefixed API key.
func createTestProject(t *testing.T, baseURL, name string) (id, apiKey string) {
	t.Helper()
	resp, body := doJSONRequest(t, http.MethodPost, baseURL+"/v1/projects", "", nil, map[string]string{
		"name": name,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/projects status = %d, want 201; body = %s", resp.StatusCode, string(body))
	}
	var out struct {
		ID     string `json:"id"`
		Name   string `json:"name"`
		APIKey string `json:"api_key"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode project response: %v", err)
	}
	if out.ID == "" || !strings.HasPrefix(out.APIKey, "tb_") {
		t.Fatalf("unexpected project response: %+v", out)
	}
	return out.ID, out.APIKey
}

// TestMilestone1EndToEnd exercises all Milestone 1 endpoints, credential hashing,
// auth enforcement, transactional dataset inserts, idempotent and concurrent run
// creation, and cross-project run isolation against live Postgres and Redis.
func TestMilestone1EndToEnd(t *testing.T) {
	if os.Getenv("SKIP_INTEGRATION") == "1" {
		t.Skip("SKIP_INTEGRATION=1")
	}

	env := setupTestEnv(t)
	baseURL := env.server.URL

	// 1. GET /health
	t.Run("health", func(t *testing.T) {
		resp, body := doJSONRequest(t, http.MethodGet, baseURL+"/health", "", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /health status = %d, want 200; body = %s", resp.StatusCode, string(body))
		}
		var out struct {
			Status   string `json:"status"`
			Postgres string `json:"postgres"`
			Redis    string `json:"redis"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode health: %v", err)
		}
		if out.Status != "ok" || out.Postgres != "ok" || out.Redis != "ok" {
			t.Fatalf("unexpected health response: %+v", out)
		}
	})

	// 2. POST /v1/projects stores only SHA-256 hash
	projectID, apiKey := createTestProject(t, baseURL, "tracebench-test-project")
	env.project.ID = projectID
	env.project.APIKey = apiKey

	t.Run("project_stores_sha256_hash_only", func(t *testing.T) {
		sum := sha256.Sum256([]byte(apiKey))
		expectedHash := hex.EncodeToString(sum[:])

		var storedHash string
		err := env.store.Pool().QueryRow(
			context.Background(),
			`SELECT api_key_hash FROM projects WHERE id = $1`,
			projectID,
		).Scan(&storedHash)
		if err != nil {
			t.Fatalf("query stored api_key_hash: %v", err)
		}
		if storedHash != expectedHash {
			t.Fatalf("stored api_key_hash = %q, want %q", storedHash, expectedHash)
		}
		if storedHash == apiKey {
			t.Fatalf("raw api_key must not be stored in database")
		}
	})

	// 3. Auth checks
	t.Run("auth_required", func(t *testing.T) {
		for _, tc := range []struct {
			method string
			path   string
		}{
			{http.MethodPost, "/v1/datasets"},
			{http.MethodPost, "/v1/runs"},
			{http.MethodGet, "/v1/runs/00000000-0000-0000-0000-000000000001"},
		} {
			resp, _ := doJSONRequest(t, tc.method, baseURL+tc.path, "", nil, map[string]any{})
			if resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("%s %s without key status = %d, want 401", tc.method, tc.path, resp.StatusCode)
			}
			resp, _ = doJSONRequest(t, tc.method, baseURL+tc.path, "tb_invalid", nil, map[string]any{})
			if resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("%s %s with invalid key status = %d, want 401", tc.method, tc.path, resp.StatusCode)
			}
		}
	})

	// 4. POST /v1/datasets transactional validation & bulk insert
	var datasetID string
	var testCaseCount = 3
	t.Run("datasets_bulk_insert_and_rollback", func(t *testing.T) {
		// Invalid second test case must fail with 400 and leave zero dataset rows inserted.
		badPayload := map[string]any{
			"name":        "broken-dataset",
			"description": "should not persist",
			"test_cases": []map[string]any{
				{"input_json": map[string]string{"q": "valid"}},
				{"input_json": nil},
			},
		}
		resp, _ := doJSONRequest(t, http.MethodPost, baseURL+"/v1/datasets", apiKey, nil, badPayload)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid dataset status = %d, want 400", resp.StatusCode)
		}

		var count int
		if err := env.store.Pool().QueryRow(
			context.Background(),
			`SELECT COUNT(*) FROM datasets WHERE project_id = $1 AND name = 'broken-dataset'`,
			projectID,
		).Scan(&count); err != nil {
			t.Fatalf("count broken datasets: %v", err)
		}
		if count != 0 {
			t.Fatalf("expected 0 broken datasets, got %d", count)
		}

		refCtx := "TraceBench uses PostgreSQL 16 as source of truth."
		payload := map[string]any{
			"name":        "core-eval-v1",
			"description": "Milestone 1 integration test dataset",
			"test_cases": []map[string]any{
				{
					"input_json":        map[string]string{"question": "What DB does TraceBench use?"},
					"reference_context": refCtx,
					"assertions_json":   []map[string]string{{"type": "contains", "value": "PostgreSQL"}},
				},
				{
					"input_json":      map[string]string{"question": "What queue does TraceBench use?"},
					"assertions_json": []map[string]string{{"type": "contains", "value": "Redis"}},
				},
				{
					"input": map[string]string{"question": "Which Go version?"},
				},
			},
		}

		resp, body := doJSONRequest(t, http.MethodPost, baseURL+"/v1/datasets", apiKey, nil, payload)
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("POST /v1/datasets status = %d, want 201; body = %s", resp.StatusCode, string(body))
		}
		var ds db.Dataset
		if err := json.Unmarshal(body, &ds); err != nil {
			t.Fatalf("decode dataset: %v", err)
		}
		if ds.ID == "" || ds.TestCaseCount != testCaseCount || len(ds.TestCases) != testCaseCount {
			t.Fatalf("unexpected dataset response: id=%q count=%d len=%d", ds.ID, ds.TestCaseCount, len(ds.TestCases))
		}
		datasetID = ds.ID
	})

	// 5. POST /v1/runs idempotency, missing header, and concurrent race test
	var createdRunID string
	t.Run("runs_idempotency_and_precreated_results", func(t *testing.T) {
		runBody := map[string]any{
			"dataset_id":      datasetID,
			"prompt_template": "Answer clearly: {{.question}}",
			"model_config_json": map[string]any{
				"model":       "gpt-4o-mini",
				"temperature": 0.0,
			},
			"git_sha":   "abc1234",
			"pr_number": 42,
		}

		// Missing Idempotency-Key -> 400
		resp, _ := doJSONRequest(t, http.MethodPost, baseURL+"/v1/runs", apiKey, nil, runBody)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("POST /v1/runs without Idempotency-Key status = %d, want 400", resp.StatusCode)
		}

		// First call -> 202 Accepted
		headers := map[string]string{"Idempotency-Key": "idem-seq-001"}
		resp, body := doJSONRequest(t, http.MethodPost, baseURL+"/v1/runs", apiKey, headers, runBody)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("first POST /v1/runs status = %d, want 202; body = %s", resp.StatusCode, string(body))
		}
		var first db.Run
		if err := json.Unmarshal(body, &first); err != nil {
			t.Fatalf("decode first run: %v", err)
		}
		if first.Status != "queued" {
			t.Fatalf("run.status = %q, want queued", first.Status)
		}
		if len(first.RunResults) != testCaseCount {
			t.Fatalf("len(run_results) = %d, want %d", len(first.RunResults), testCaseCount)
		}
		for i, rr := range first.RunResults {
			if rr.Status != "pending" || rr.AttemptCount != 0 {
				t.Fatalf("run_results[%d] status=%q attempt_count=%d, want pending/0", i, rr.Status, rr.AttemptCount)
			}
		}
		createdRunID = first.ID
		env.trackRun(first.ID)

		// Verify Redis stream received exactly one job per run_result on 202 Accepted.
		streamMsgs := streamMessagesForRun(t, env.redis, queue.EvalJobsStream, first.ID)
		if len(streamMsgs) != testCaseCount {
			t.Fatalf("stream entries for run %s after 202 = %d, want %d", first.ID, len(streamMsgs), testCaseCount)
		}
		for i, rr := range first.RunResults {
			gotRRID, _ := streamMsgs[i].Values[queue.FieldRunResultID].(string)
			if gotRRID != rr.ID {
				t.Errorf("streamMsgs[%d].run_result_id = %q, want %q", i, gotRRID, rr.ID)
			}
		}

		// Replay -> 200 OK with same ID and zero additional Redis stream messages.
		resp2, body2 := doJSONRequest(t, http.MethodPost, baseURL+"/v1/runs", apiKey, headers, runBody)
		if resp2.StatusCode != http.StatusOK {
			t.Fatalf("replay POST /v1/runs status = %d, want 200; body = %s", resp2.StatusCode, string(body2))
		}
		var replay db.Run
		if err := json.Unmarshal(body2, &replay); err != nil {
			t.Fatalf("decode replay run: %v", err)
		}
		if replay.ID != first.ID {
			t.Fatalf("replay run.id = %q, want %q", replay.ID, first.ID)
		}
		if len(replay.RunResults) != testCaseCount {
			t.Fatalf("replay len(run_results) = %d, want %d", len(replay.RunResults), testCaseCount)
		}
		streamMsgsAfterReplay := streamMessagesForRun(t, env.redis, queue.EvalJobsStream, first.ID)
		if len(streamMsgsAfterReplay) != testCaseCount {
			t.Fatalf("stream entries for run %s after 200 replay = %d, want %d (must not enqueue on replay)", first.ID, len(streamMsgsAfterReplay), testCaseCount)
		}

		var runCount, resultCount int
		if err := env.store.Pool().QueryRow(
			context.Background(),
			`SELECT COUNT(*) FROM runs WHERE project_id = $1 AND idempotency_key = 'idem-seq-001'`,
			projectID,
		).Scan(&runCount); err != nil {
			t.Fatalf("count runs: %v", err)
		}
		if err := env.store.Pool().QueryRow(
			context.Background(),
			`SELECT COUNT(*) FROM run_results WHERE run_id = $1`,
			first.ID,
		).Scan(&resultCount); err != nil {
			t.Fatalf("count run_results: %v", err)
		}
		if runCount != 1 || resultCount != testCaseCount {
			t.Fatalf("db counts: runs=%d (want 1), run_results=%d (want %d)", runCount, resultCount, testCaseCount)
		}
	})

	t.Run("runs_concurrent_idempotency_race", func(t *testing.T) {
		const workers = 10
		runBody := map[string]any{
			"dataset_id":      datasetID,
			"prompt_template": "Race test: {{.question}}",
		}
		headers := map[string]string{"Idempotency-Key": "idem-race-001"}

		type outcome struct {
			status int
			runID  string
			err    error
		}
		outcomes := make([]outcome, workers)
		// Close start to release all worker goroutines simultaneously and maximize contention
		// on the (project_id, idempotency_key) unique index. Errors are captured in outcomes
		// rather than calling t.Fatalf from child goroutines.
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)

		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				raw, err := json.Marshal(runBody)
				if err != nil {
					outcomes[idx] = outcome{err: err}
					return
				}
				req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/runs", bytes.NewReader(raw))
				if err != nil {
					outcomes[idx] = outcome{err: err}
					return
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+apiKey)
				req.Header.Set("Idempotency-Key", headers["Idempotency-Key"])

				<-start
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					outcomes[idx] = outcome{err: err}
					return
				}
				body, err := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if err != nil {
					outcomes[idx] = outcome{status: resp.StatusCode, err: err}
					return
				}
				var r db.Run
				if err := json.Unmarshal(body, &r); err != nil {
					outcomes[idx] = outcome{status: resp.StatusCode, err: err}
					return
				}
				outcomes[idx] = outcome{status: resp.StatusCode, runID: r.ID}
			}(i)
		}

		close(start)
		wg.Wait()

		accepted := 0
		okCount := 0
		var sharedRunID string
		for i, o := range outcomes {
			if o.err != nil {
				t.Fatalf("worker %d error: %v", i, o.err)
			}
			switch o.status {
			case http.StatusAccepted:
				accepted++
			case http.StatusOK:
				okCount++
			default:
				t.Fatalf("worker %d unexpected status %d", i, o.status)
			}
			if sharedRunID == "" {
				sharedRunID = o.runID
			} else if o.runID != sharedRunID {
				t.Fatalf("worker %d got runID %q, want %q", i, o.runID, sharedRunID)
			}
		}
		env.trackRun(sharedRunID)

		if accepted != 1 || okCount != workers-1 {
			t.Fatalf("concurrent statuses: accepted=%d (want 1), ok=%d (want %d)", accepted, okCount, workers-1)
		}

		// Verify only the single 202 winner enqueued jobs (no duplicate entries from the 9x 200 replays).
		raceStreamMsgs := streamMessagesForRun(t, env.redis, queue.EvalJobsStream, sharedRunID)
		if len(raceStreamMsgs) != testCaseCount {
			t.Fatalf("stream entries for concurrent run %s = %d, want %d", sharedRunID, len(raceStreamMsgs), testCaseCount)
		}
	})

	// 6. GET /v1/runs/{id} scoping and retrieval
	t.Run("get_run_and_project_scoping", func(t *testing.T) {
		resp, body := doJSONRequest(t, http.MethodGet, baseURL+"/v1/runs/"+createdRunID, apiKey, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /v1/runs/{id} status = %d, want 200; body = %s", resp.StatusCode, string(body))
		}
		var out db.Run
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode GET run: %v", err)
		}
		if out.ID != createdRunID || len(out.RunResults) != testCaseCount {
			t.Fatalf("unexpected GET run payload: id=%q results=%d", out.ID, len(out.RunResults))
		}

		// Non-existent run UUID -> 404
		resp, _ = doJSONRequest(t, http.MethodGet, baseURL+"/v1/runs/00000000-0000-0000-0000-000000000099", apiKey, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET missing run status = %d, want 404", resp.StatusCode)
		}

		// Another project's API key -> 404
		otherID, otherKey := createTestProject(t, baseURL, "other-project")
		t.Cleanup(func() {
			_, _ = env.store.Pool().Exec(context.Background(), `DELETE FROM projects WHERE id = $1`, otherID)
		})
		resp, _ = doJSONRequest(t, http.MethodGet, baseURL+"/v1/runs/"+createdRunID, otherKey, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET cross-project run status = %d, want 404", resp.StatusCode)
		}
	})
}

type failingEnqueuer struct {
	calls atomic.Int32
	err   error
}

func (f *failingEnqueuer) EnqueueEvalJobs(_ context.Context, _ string, _ []string) error {
	f.calls.Add(1)
	return f.err
}

func TestCreateRunEnqueueFailureReturns503(t *testing.T) {
	if os.Getenv("SKIP_INTEGRATION") == "1" {
		t.Skip("SKIP_INTEGRATION=1")
	}

	fake := &failingEnqueuer{err: errors.New("redis unavailable")}
	env := setupTestEnv(t, api.WithEnqueuer(fake))
	baseURL := env.server.URL

	projectID, apiKey := createTestProject(t, baseURL, "enqueue-fail-project")
	env.project.ID = projectID
	env.project.APIKey = apiKey

	dsResp, dsBody := doJSONRequest(t, http.MethodPost, baseURL+"/v1/datasets", apiKey, nil, map[string]any{
		"name": "ds-fail",
		"test_cases": []map[string]any{
			{"input_json": map[string]string{"q": "hello"}},
		},
	})
	if dsResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/datasets status = %d, want 201; body = %s", dsResp.StatusCode, string(dsBody))
	}
	var ds db.Dataset
	if err := json.Unmarshal(dsBody, &ds); err != nil {
		t.Fatalf("decode dataset: %v", err)
	}

	headers := map[string]string{"Idempotency-Key": "idem-enq-fail-001"}
	runBody := map[string]any{
		"dataset_id":      ds.ID,
		"prompt_template": "Answer: {{q}}",
	}

	// Brand-new run encounters Redis failure after DB commit -> 503 Service Unavailable.
	resp, body := doJSONRequest(t, http.MethodPost, baseURL+"/v1/runs", apiKey, headers, runBody)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/runs with failing enqueuer status = %d, want 503; body = %s", resp.StatusCode, string(body))
	}
	if fake.calls.Load() != 1 {
		t.Fatalf("enqueuer calls = %d, want 1", fake.calls.Load())
	}

	// Subsequent replay finds existing run -> 200 OK without invoking enqueuer again.
	resp2, body2 := doJSONRequest(t, http.MethodPost, baseURL+"/v1/runs", apiKey, headers, runBody)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("replay POST /v1/runs status = %d, want 200; body = %s", resp2.StatusCode, string(body2))
	}
	if fake.calls.Load() != 1 {
		t.Fatalf("enqueuer calls after 200 replay = %d, want still 1", fake.calls.Load())
	}
}
