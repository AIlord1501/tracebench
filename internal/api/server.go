// Package api implements the TraceBench HTTP control-plane handlers, request
// validation, structured logging, panic recovery, and API key authentication
// middleware using standard net/http Go 1.22+ method routing.
package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/AIlord1501/tracebench/internal/db"
	"github.com/AIlord1501/tracebench/internal/queue"
	"github.com/redis/go-redis/v9"
)

// maxRequestBodyBytes caps decoded JSON request bodies at 10 MiB to bound memory
// usage while still accommodating bulk dataset uploads.
const maxRequestBodyBytes = 10 << 20

// JobEnqueuer pushes newly created run_result evaluation jobs onto the queue.
type JobEnqueuer interface {
	EnqueueEvalJobs(ctx context.Context, runID string, runResultIDs []string) error
}

// ServerOption configures optional dependencies on Server.
type ServerOption func(*Server)

// WithEnqueuer overrides the default Redis Streams producer used by POST /v1/runs.
func WithEnqueuer(e JobEnqueuer) ServerOption {
	return func(s *Server) {
		s.enqueuer = e
	}
}

// Server handles TraceBench HTTP control-plane requests.
type Server struct {
	store    *db.Store
	redis    *redis.Client
	logger   *slog.Logger
	enqueuer JobEnqueuer
}

// NewServer constructs an API Server. If logger is nil, slog.Default() is used.
// By default, when redisClient is non-nil, POST /v1/runs enqueues newly created
// jobs onto queue.EvalJobsStream; pass WithEnqueuer to override this behavior.
func NewServer(store *db.Store, redisClient *redis.Client, logger *slog.Logger, opts ...ServerOption) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	var enqueuer JobEnqueuer
	if redisClient != nil {
		enqueuer = queue.NewProducer(redisClient)
	}
	s := &Server{
		store:    store,
		redis:    redisClient,
		logger:   logger,
		enqueuer: enqueuer,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Routes registers all Milestone 1 endpoints using Go 1.22+ method routing.
// Middleware order is outermost recoverMiddleware (protects all handlers and
// middleware) followed by loggingMiddleware (captures every response status,
// including auth failures and 404s).
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("POST /v1/projects", s.handleCreateProject)
	mux.Handle("POST /v1/datasets", s.requireAuth(http.HandlerFunc(s.handleCreateDataset)))
	mux.Handle("POST /v1/runs", s.requireAuth(http.HandlerFunc(s.handleCreateRun)))
	mux.Handle("GET /v1/runs/{id}", s.requireAuth(http.HandlerFunc(s.handleGetRun)))

	return s.recoverMiddleware(s.loggingMiddleware(mux))
}

// errorResponse is the standard JSON error envelope returned by API handlers.
type errorResponse struct {
	Error string `json:"error"`
}

// healthResponse reports overall and per-dependency readiness for GET /health.
type healthResponse struct {
	Status   string `json:"status"`
	Postgres string `json:"postgres"`
	Redis    string `json:"redis"`
}

// handleHealth serves GET /health by pinging PostgreSQL and Redis under a 3-second
// timeout. Returns 200 OK when both dependencies respond, or 503 Service Unavailable
// with status "degraded" if either check fails.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	resp := healthResponse{
		Status:   "ok",
		Postgres: "ok",
		Redis:    "ok",
	}
	statusCode := http.StatusOK

	if err := s.store.Ping(ctx); err != nil {
		s.logger.Warn("health_postgres_error", "error", err)
		resp.Postgres = "error"
		resp.Status = "degraded"
		statusCode = http.StatusServiceUnavailable
	}

	if err := s.redis.Ping(ctx).Err(); err != nil {
		s.logger.Warn("health_redis_error", "error", err)
		resp.Redis = "error"
		resp.Status = "degraded"
		statusCode = http.StatusServiceUnavailable
	}

	writeJSON(w, statusCode, resp)
}

// createProjectRequest is the JSON payload for POST /v1/projects.
type createProjectRequest struct {
	Name string `json:"name"`
}

// createProjectResponse is returned once on project creation and includes the
// plaintext api_key, which is never stored or returned again.
type createProjectResponse struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	APIKey        string    `json:"api_key"`
	BaselineRunID *string   `json:"baseline_run_id"`
	CreatedAt     time.Time `json:"created_at"`
}

// handleCreateProject serves POST /v1/projects. It generates a random API key,
// stores only its SHA-256 hex hash (never logging or persisting the plaintext key),
// and returns 201 Created with the project metadata and raw api_key.
func (s *Server) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	var req createProjectRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "name is required"})
		return
	}

	rawKey, err := generateAPIKey()
	if err != nil {
		s.logger.Error("generate_api_key_failed", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
		return
	}

	project, err := s.store.CreateProject(r.Context(), name, hashAPIKey(rawKey))
	if err != nil {
		s.logger.Error("create_project_failed", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
		return
	}

	writeJSON(w, http.StatusCreated, createProjectResponse{
		ID:            project.ID,
		Name:          project.Name,
		APIKey:        rawKey,
		BaselineRunID: project.BaselineRunID,
		CreatedAt:     project.CreatedAt,
	})
}

// createTestCaseRequest defines one test case entry in POST /v1/datasets.
// It accepts short aliases input and assertions when input_json or assertions_json are omitted.
type createTestCaseRequest struct {
	InputJSON        json.RawMessage `json:"input_json"`
	Input            json.RawMessage `json:"input"`
	ReferenceContext *string         `json:"reference_context"`
	AssertionsJSON   json.RawMessage `json:"assertions_json"`
	Assertions       json.RawMessage `json:"assertions"`
}

// createDatasetRequest is the JSON payload for POST /v1/datasets.
// If project_id is supplied, it must match the authenticated project.
type createDatasetRequest struct {
	ProjectID   *string                 `json:"project_id"`
	Name        string                  `json:"name"`
	Description string                  `json:"description"`
	TestCases   []createTestCaseRequest `json:"test_cases"`
}

// handleCreateDataset serves POST /v1/datasets (API key required). It validates
// all test case JSON payloads before starting a database transaction, persists
// the dataset and bulk-inserts test cases atomically, and returns 201 Created.
func (s *Server) handleCreateDataset(w http.ResponseWriter, r *http.Request) {
	project, ok := projectFromContext(r.Context())
	if !ok {
		writeJSON(w, http.StatusUnauthorized, errorResponse{Error: "unauthorized"})
		return
	}

	var req createDatasetRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}

	if req.ProjectID != nil && strings.TrimSpace(*req.ProjectID) != "" && strings.TrimSpace(*req.ProjectID) != project.ID {
		writeJSON(w, http.StatusForbidden, errorResponse{Error: "project_id does not match authenticated api key"})
		return
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "name is required"})
		return
	}

	// Validate every test case up front so malformed inputs fail with 400 without opening a transaction.
	cases := make([]db.NewTestCase, 0, len(req.TestCases))
	for i, tc := range req.TestCases {
		inputRaw := tc.InputJSON
		if len(bytes.TrimSpace(inputRaw)) == 0 {
			inputRaw = tc.Input
		}
		trimmedInput := bytes.TrimSpace(inputRaw)
		if len(trimmedInput) == 0 || bytes.Equal(trimmedInput, []byte("null")) || !json.Valid(trimmedInput) {
			writeJSON(w, http.StatusBadRequest, errorResponse{
				Error: fmt.Sprintf("test_cases[%d].input_json must be valid non-null JSON", i),
			})
			return
		}

		assertionsRaw := tc.AssertionsJSON
		if len(bytes.TrimSpace(assertionsRaw)) == 0 {
			assertionsRaw = tc.Assertions
		}
		trimmedAssertions := bytes.TrimSpace(assertionsRaw)
		if len(trimmedAssertions) == 0 || bytes.Equal(trimmedAssertions, []byte("null")) {
			trimmedAssertions = []byte("[]")
		} else if !json.Valid(trimmedAssertions) {
			writeJSON(w, http.StatusBadRequest, errorResponse{
				Error: fmt.Sprintf("test_cases[%d].assertions_json must be valid JSON", i),
			})
			return
		}

		cases = append(cases, db.NewTestCase{
			InputJSON:        json.RawMessage(trimmedInput),
			ReferenceContext: tc.ReferenceContext,
			AssertionsJSON:   json.RawMessage(trimmedAssertions),
		})
	}

	dataset, err := s.store.CreateDatasetWithTestCases(
		r.Context(),
		project.ID,
		name,
		strings.TrimSpace(req.Description),
		cases,
	)
	if err != nil {
		s.logger.Error("create_dataset_failed", "project_id", project.ID, "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
		return
	}

	writeJSON(w, http.StatusCreated, dataset)
}

// createRunRequest is the JSON payload for POST /v1/runs.
// It accepts model_config as an alias for model_config_json (defaulting to "{}").
// If project_id is supplied, it must match the authenticated project.
type createRunRequest struct {
	ProjectID       *string         `json:"project_id"`
	DatasetID       string          `json:"dataset_id"`
	PromptTemplate  string          `json:"prompt_template"`
	ModelConfigJSON json.RawMessage `json:"model_config_json"`
	ModelConfig     json.RawMessage `json:"model_config"`
	GitSHA          *string         `json:"git_sha"`
	PRNumber        *int            `json:"pr_number"`
}

// handleCreateRun serves POST /v1/runs (API key and Idempotency-Key header required).
// Returns 202 Accepted when a new queued run and its pending run_results are created,
// or 200 OK with the existing run when (project_id, idempotency_key) already exists.
func (s *Server) handleCreateRun(w http.ResponseWriter, r *http.Request) {
	project, ok := projectFromContext(r.Context())
	if !ok {
		writeJSON(w, http.StatusUnauthorized, errorResponse{Error: "unauthorized"})
		return
	}

	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idempotencyKey == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "Idempotency-Key header is required"})
		return
	}

	var req createRunRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}

	if req.ProjectID != nil && strings.TrimSpace(*req.ProjectID) != "" && strings.TrimSpace(*req.ProjectID) != project.ID {
		writeJSON(w, http.StatusForbidden, errorResponse{Error: "project_id does not match authenticated api key"})
		return
	}

	datasetID := strings.TrimSpace(req.DatasetID)
	if !isValidUUID(datasetID) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "dataset_id must be a valid UUID"})
		return
	}

	modelCfgRaw := req.ModelConfigJSON
	if len(bytes.TrimSpace(modelCfgRaw)) == 0 {
		modelCfgRaw = req.ModelConfig
	}
	trimmedCfg := bytes.TrimSpace(modelCfgRaw)
	if len(trimmedCfg) == 0 || bytes.Equal(trimmedCfg, []byte("null")) {
		trimmedCfg = []byte("{}")
	} else if !json.Valid(trimmedCfg) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "model_config_json must be valid JSON"})
		return
	}

	run, created, err := s.store.CreateOrGetRun(r.Context(), db.CreateRunParams{
		ProjectID:       project.ID,
		DatasetID:       datasetID,
		IdempotencyKey:  idempotencyKey,
		PromptTemplate:  req.PromptTemplate,
		ModelConfigJSON: json.RawMessage(trimmedCfg),
		GitSHA:          req.GitSHA,
		PRNumber:        req.PRNumber,
	})
	if err != nil {
		if errors.Is(err, db.ErrDatasetNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "dataset not found"})
			return
		}
		s.logger.Error("create_run_failed", "project_id", project.ID, "dataset_id", datasetID, "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
		return
	}

	if created {
		// CreateOrGetRun has already committed tx.Commit() before returning created=true.
		// Enqueue strictly on brand-new runs (202 Accepted), never on 200 OK replays.
		if len(run.RunResults) > 0 && s.enqueuer != nil {
			resultIDs := make([]string, len(run.RunResults))
			for i, rr := range run.RunResults {
				resultIDs[i] = rr.ID
			}
			enqCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
			enqErr := s.enqueuer.EnqueueEvalJobs(enqCtx, run.ID, resultIDs)
			cancel()
			if enqErr != nil {
				s.logger.Error(
					"enqueue_eval_jobs_failed",
					"project_id", project.ID,
					"run_id", run.ID,
					"job_count", len(resultIDs),
					"error", enqErr,
				)
				writeJSON(w, http.StatusServiceUnavailable, errorResponse{
					Error: "run created but failed to enqueue evaluation jobs",
				})
				return
			}
		}
		writeJSON(w, http.StatusAccepted, run)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

// handleGetRun serves GET /v1/runs/{id} (API key required). Returns 200 OK with
// run metadata and ordered run_results scoped to the authenticated project,
// 400 Bad Request for malformed UUIDs, or 404 Not Found if missing or unowned.
func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	project, ok := projectFromContext(r.Context())
	if !ok {
		writeJSON(w, http.StatusUnauthorized, errorResponse{Error: "unauthorized"})
		return
	}

	runID := strings.TrimSpace(r.PathValue("id"))
	if !isValidUUID(runID) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "id must be a valid UUID"})
		return
	}

	run, err := s.store.GetRunByID(r.Context(), project.ID, runID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "run not found"})
			return
		}
		s.logger.Error("get_run_failed", "project_id", project.ID, "run_id", runID, "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
		return
	}

	writeJSON(w, http.StatusOK, run)
}

// generateAPIKey creates a prefixed project token ("tb_" + 64 hex chars) backed
// by 32 bytes (256 bits) of cryptographically secure randomness.
func generateAPIKey() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "tb_" + hex.EncodeToString(buf), nil
}

// isValidUUID performs a zero-dependency syntax check for canonical 36-character
// hyphenated hexadecimal UUID strings (8-4-4-4-12).
func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

// decodeJSON reads a single JSON value from r.Body into dst while enforcing
// maxRequestBodyBytes and rejecting trailing non-whitespace tokens.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	// Ensure no trailing JSON values or garbage follow the decoded object.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

// writeJSON sets Content-Type: application/json, writes status, and encodes payload.
func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
