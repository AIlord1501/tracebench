package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrNotFound is returned when a requested record does not exist or belongs
	// to a different project. Treating cross-tenant lookups as not-found avoids
	// leaking resource existence across projects.
	ErrNotFound = errors.New("not found")
	// ErrDatasetNotFound is returned when creating a run for a dataset that does
	// not exist or is not owned by the requesting project.
	ErrDatasetNotFound = errors.New("dataset not found")
)

// testCaseInsertBatchSize caps rows per multi-row INSERT statement. With 4 bind
// parameters per row (4,000 total), each batch stays well below PostgreSQL's
// 65,535 wire-protocol parameter limit.
const testCaseInsertBatchSize = 1000

// Project represents a TraceBench project returned to callers.
// It intentionally omits api_key_hash so credential material never leaves the DB layer.
type Project struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	BaselineRunID *string   `json:"baseline_run_id"` // Nullable until a baseline run is pinned.
	CreatedAt     time.Time `json:"created_at"`
}

// TestCase represents a single evaluation input and assertion bundle in a dataset.
type TestCase struct {
	ID               string          `json:"id"`
	DatasetID        string          `json:"dataset_id"`
	InputJSON        json.RawMessage `json:"input_json"`        // Raw JSONB input payload passed into prompt rendering.
	ReferenceContext *string         `json:"reference_context"` // Optional grounding context for grading.
	AssertionsJSON   json.RawMessage `json:"assertions_json"`   // Raw JSONB list of deterministic/judge assertions.
	CreatedAt        time.Time       `json:"created_at"`
}

// NewTestCase holds validated fields for inserting a test case inside CreateDatasetWithTestCases.
type NewTestCase struct {
	InputJSON        json.RawMessage
	ReferenceContext *string
	AssertionsJSON   json.RawMessage
}

// Dataset represents a named collection of evaluation test cases scoped to a project.
type Dataset struct {
	ID            string     `json:"id"`
	ProjectID     string     `json:"project_id"`
	Name          string     `json:"name"`
	Description   string     `json:"description"`
	TestCaseCount int        `json:"test_case_count"`
	TestCases     []TestCase `json:"test_cases,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
}

// RunResult represents one test case's execution and grading outcome within a run.
// Execution metrics and grading fields remain nil until a worker processes the row.
type RunResult struct {
	ID                string    `json:"id"`
	RunID             string    `json:"run_id"`
	TestCaseID        string    `json:"test_case_id"`
	RawOutput         *string   `json:"raw_output"`
	LatencyMs         *int      `json:"latency_ms"`
	TTFTMs            *int      `json:"ttft_ms"`
	PromptTokens      *int      `json:"prompt_tokens"`
	CompletionTokens  *int      `json:"completion_tokens"`
	CostUSD           *float64  `json:"cost_usd"` // Stored as NUMERIC(12,8) in Postgres and cast to float8 on read.
	DeterministicPass *bool     `json:"deterministic_pass"`
	JudgeScore        *float64  `json:"judge_score"`
	JudgeReasoning    *string   `json:"judge_reasoning"`
	Status            string    `json:"status"`
	AttemptCount      int       `json:"attempt_count"`
	CreatedAt         time.Time `json:"created_at"`
}

// Run represents an evaluation run and its ordered RunResults.
// RunResults is always initialized as a non-nil slice by Store queries so JSON
// serializes [] rather than null when a dataset has no test cases.
type Run struct {
	ID              string          `json:"id"`
	ProjectID       string          `json:"project_id"`
	DatasetID       string          `json:"dataset_id"`
	IdempotencyKey  string          `json:"idempotency_key"`
	PromptTemplate  string          `json:"prompt_template"`
	ModelConfigJSON json.RawMessage `json:"model_config_json"` // Raw JSONB model parameters (defaults to "{}").
	Status          string          `json:"status"`
	SummaryJSON     json.RawMessage `json:"summary_json"` // Aggregate metrics populated upon run completion.
	GitSHA          *string         `json:"git_sha"`
	PRNumber        *int            `json:"pr_number"`
	CreatedAt       time.Time       `json:"created_at"`
	CompletedAt     *time.Time      `json:"completed_at"`
	RunResults      []RunResult     `json:"run_results"`
}

// CreateRunParams carries validated inputs for CreateOrGetRun.
type CreateRunParams struct {
	ProjectID       string
	DatasetID       string
	IdempotencyKey  string
	PromptTemplate  string
	ModelConfigJSON json.RawMessage
	GitSHA          *string
	PRNumber        *int
}

// CreateProject inserts a new project row. Callers must pass the SHA-256 hex
// hash of the generated API key—never the plaintext token.
func (s *Store) CreateProject(ctx context.Context, name, apiKeyHash string) (Project, error) {
	const q = `
INSERT INTO projects (name, api_key_hash)
VALUES ($1, $2)
RETURNING id, name, baseline_run_id, created_at`

	var p Project
	err := s.pool.QueryRow(ctx, q, name, apiKeyHash).Scan(
		&p.ID,
		&p.Name,
		&p.BaselineRunID,
		&p.CreatedAt,
	)
	if err != nil {
		return Project{}, fmt.Errorf("insert project: %w", err)
	}
	return p, nil
}

// GetProjectByAPIKeyHash looks up a project by its SHA-256 API key hash.
// Returns ErrNotFound when no project matches apiKeyHash.
func (s *Store) GetProjectByAPIKeyHash(ctx context.Context, apiKeyHash string) (Project, error) {
	const q = `
SELECT id, name, baseline_run_id, created_at
FROM projects
WHERE api_key_hash = $1`

	var p Project
	err := s.pool.QueryRow(ctx, q, apiKeyHash).Scan(
		&p.ID,
		&p.Name,
		&p.BaselineRunID,
		&p.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Project{}, ErrNotFound
		}
		return Project{}, fmt.Errorf("query project by api key hash: %w", err)
	}
	return p, nil
}

// CreateDatasetWithTestCases creates a dataset and bulk-inserts all provided
// test cases atomically inside a single database transaction.
func (s *Store) CreateDatasetWithTestCases(
	ctx context.Context,
	projectID, name, description string,
	cases []NewTestCase,
) (Dataset, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return Dataset{}, fmt.Errorf("begin tx: %w", err)
	}
	// Safe to defer unconditionally: Rollback is a no-op once Commit succeeds.
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	const insertDataset = `
INSERT INTO datasets (project_id, name, description)
VALUES ($1, $2, $3)
RETURNING id, project_id, name, description, created_at`

	var ds Dataset
	if err := tx.QueryRow(ctx, insertDataset, projectID, name, description).Scan(
		&ds.ID,
		&ds.ProjectID,
		&ds.Name,
		&ds.Description,
		&ds.CreatedAt,
	); err != nil {
		return Dataset{}, fmt.Errorf("insert dataset: %w", err)
	}

	inserted := make([]TestCase, 0, len(cases))
	for start := 0; start < len(cases); start += testCaseInsertBatchSize {
		end := start + testCaseInsertBatchSize
		if end > len(cases) {
			end = len(cases)
		}
		batch := cases[start:end]

		// Build a batched multi-row INSERT ... RETURNING to minimize round-trips within the transaction.
		var sb strings.Builder
		sb.WriteString(`INSERT INTO test_cases (dataset_id, input_json, reference_context, assertions_json) VALUES `)
		args := make([]any, 0, len(batch)*4)
		for i, tc := range batch {
			if i > 0 {
				sb.WriteByte(',')
			}
			base := i*4 + 1
			fmt.Fprintf(&sb, "($%d, $%d, $%d, $%d)", base, base+1, base+2, base+3)
			assertions := tc.AssertionsJSON
			if len(assertions) == 0 {
				assertions = json.RawMessage(`[]`)
			}
			args = append(args, ds.ID, []byte(tc.InputJSON), tc.ReferenceContext, []byte(assertions))
		}
		sb.WriteString(` RETURNING id, dataset_id, input_json, reference_context, assertions_json, created_at`)

		rows, err := tx.Query(ctx, sb.String(), args...)
		if err != nil {
			return Dataset{}, fmt.Errorf("bulk insert test cases: %w", err)
		}
		for rows.Next() {
			var tc TestCase
			if err := rows.Scan(
				&tc.ID,
				&tc.DatasetID,
				&tc.InputJSON,
				&tc.ReferenceContext,
				&tc.AssertionsJSON,
				&tc.CreatedAt,
			); err != nil {
				rows.Close()
				return Dataset{}, fmt.Errorf("scan inserted test case: %w", err)
			}
			inserted = append(inserted, tc)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return Dataset{}, fmt.Errorf("iterate inserted test cases: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return Dataset{}, fmt.Errorf("commit dataset tx: %w", err)
	}

	ds.TestCaseCount = len(inserted)
	ds.TestCases = inserted
	return ds, nil
}

// CreateOrGetRun atomically inserts a queued run and pre-creates pending
// run_results for every test case in the dataset inside one transaction.
//
// It returns (run, true, nil) when a new run was created, or (existingRun, false, nil)
// when (project_id, idempotency_key) already exists. Returns ErrDatasetNotFound
// if the dataset does not exist or belongs to a different project.
func (s *Store) CreateOrGetRun(ctx context.Context, params CreateRunParams) (Run, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return Run{}, false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var datasetProjectID string
	err = tx.QueryRow(ctx, `SELECT project_id FROM datasets WHERE id = $1`, params.DatasetID).Scan(&datasetProjectID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Run{}, false, ErrDatasetNotFound
		}
		return Run{}, false, fmt.Errorf("check dataset ownership: %w", err)
	}
	if datasetProjectID != params.ProjectID {
		return Run{}, false, ErrDatasetNotFound
	}

	modelCfg := params.ModelConfigJSON
	if len(modelCfg) == 0 {
		modelCfg = json.RawMessage(`{}`)
	}

	// ON CONFLICT DO NOTHING keeps the transaction usable (unlike a unique-violation error)
	// and lets PostgreSQL's unique index serialize concurrent duplicate requests.
	const insertRun = `
INSERT INTO runs (
    project_id, dataset_id, idempotency_key, prompt_template,
    model_config_json, status, git_sha, pr_number
)
VALUES ($1, $2, $3, $4, $5, 'queued', $6, $7)
ON CONFLICT (project_id, idempotency_key) DO NOTHING
RETURNING id, project_id, dataset_id, idempotency_key, prompt_template,
          model_config_json, status, summary_json, git_sha, pr_number,
          created_at, completed_at`

	var run Run
	err = tx.QueryRow(
		ctx,
		insertRun,
		params.ProjectID,
		params.DatasetID,
		params.IdempotencyKey,
		params.PromptTemplate,
		[]byte(modelCfg),
		params.GitSHA,
		params.PRNumber,
	).Scan(
		&run.ID,
		&run.ProjectID,
		&run.DatasetID,
		&run.IdempotencyKey,
		&run.PromptTemplate,
		&run.ModelConfigJSON,
		&run.Status,
		&run.SummaryJSON,
		&run.GitSHA,
		&run.PRNumber,
		&run.CreatedAt,
		&run.CompletedAt,
	)

	if err == nil {
		// Pre-seed pending run_results in the same transaction so the run is never visible
		// without its full set of test-case placeholders. Cast cost_usd (NUMERIC) to float8
		// so pgx scans NULL or numeric values directly into *float64.
		const seedResults = `
INSERT INTO run_results (run_id, test_case_id, status, attempt_count)
SELECT $1, id, 'pending', 0
FROM test_cases
WHERE dataset_id = $2
ORDER BY created_at ASC, id ASC
RETURNING id, run_id, test_case_id, raw_output, latency_ms, ttft_ms,
          prompt_tokens, completion_tokens, cost_usd::float8,
          deterministic_pass, judge_score, judge_reasoning,
          status, attempt_count, created_at`

		results, err := scanRunResults(ctx, tx, seedResults, run.ID, params.DatasetID)
		if err != nil {
			return Run{}, false, fmt.Errorf("seed run results: %w", err)
		}
		run.RunResults = results

		if err := tx.Commit(ctx); err != nil {
			return Run{}, false, fmt.Errorf("commit create run tx: %w", err)
		}
		return run, true, nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return Run{}, false, fmt.Errorf("insert run: %w", err)
	}

	// Conflict on (project_id, idempotency_key): PostgreSQL waited for the winning insert
	// to commit before returning zero rows here, so the existing run and its seeded
	// run_results are now visible to this query.
	const selectExistingRun = `
SELECT id, project_id, dataset_id, idempotency_key, prompt_template,
       model_config_json, status, summary_json, git_sha, pr_number,
       created_at, completed_at
FROM runs
WHERE project_id = $1 AND idempotency_key = $2`

	err = tx.QueryRow(ctx, selectExistingRun, params.ProjectID, params.IdempotencyKey).Scan(
		&run.ID,
		&run.ProjectID,
		&run.DatasetID,
		&run.IdempotencyKey,
		&run.PromptTemplate,
		&run.ModelConfigJSON,
		&run.Status,
		&run.SummaryJSON,
		&run.GitSHA,
		&run.PRNumber,
		&run.CreatedAt,
		&run.CompletedAt,
	)
	if err != nil {
		return Run{}, false, fmt.Errorf("select existing run: %w", err)
	}

	// Cast cost_usd (NUMERIC) to float8 for direct *float64 scanning via pgx.
	const selectResults = `
SELECT id, run_id, test_case_id, raw_output, latency_ms, ttft_ms,
       prompt_tokens, completion_tokens, cost_usd::float8,
       deterministic_pass, judge_score, judge_reasoning,
       status, attempt_count, created_at
FROM run_results
WHERE run_id = $1
ORDER BY created_at ASC, id ASC`

	results, err := scanRunResults(ctx, tx, selectResults, run.ID)
	if err != nil {
		return Run{}, false, fmt.Errorf("select existing run results: %w", err)
	}
	run.RunResults = results

	if err := tx.Commit(ctx); err != nil {
		return Run{}, false, fmt.Errorf("commit existing run tx: %w", err)
	}
	return run, false, nil
}

// GetRunByID fetches a run and its ordered run_results scoped to projectID.
// Returns ErrNotFound if the run does not exist or belongs to another project.
func (s *Store) GetRunByID(ctx context.Context, projectID, runID string) (Run, error) {
	const selectRun = `
SELECT id, project_id, dataset_id, idempotency_key, prompt_template,
       model_config_json, status, summary_json, git_sha, pr_number,
       created_at, completed_at
FROM runs
WHERE id = $1 AND project_id = $2`

	var run Run
	err := s.pool.QueryRow(ctx, selectRun, runID, projectID).Scan(
		&run.ID,
		&run.ProjectID,
		&run.DatasetID,
		&run.IdempotencyKey,
		&run.PromptTemplate,
		&run.ModelConfigJSON,
		&run.Status,
		&run.SummaryJSON,
		&run.GitSHA,
		&run.PRNumber,
		&run.CreatedAt,
		&run.CompletedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Run{}, ErrNotFound
		}
		return Run{}, fmt.Errorf("query run by id: %w", err)
	}

	// Cast cost_usd (NUMERIC) to float8 for direct *float64 scanning via pgx.
	const selectResults = `
SELECT id, run_id, test_case_id, raw_output, latency_ms, ttft_ms,
       prompt_tokens, completion_tokens, cost_usd::float8,
       deterministic_pass, judge_score, judge_reasoning,
       status, attempt_count, created_at
FROM run_results
WHERE run_id = $1
ORDER BY created_at ASC, id ASC`

	results, err := scanRunResults(ctx, s.pool, selectResults, run.ID)
	if err != nil {
		return Run{}, fmt.Errorf("query run results: %w", err)
	}
	run.RunResults = results

	return run, nil
}

// querier abstracts *pgxpool.Pool and pgx.Tx so scanRunResults works both inside
// and outside explicit transactions.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// scanRunResults executes a query returning the 15 run_results columns in schema
// order and always returns a non-nil slice so JSON responses emit [] instead of null.
func scanRunResults(ctx context.Context, q querier, sql string, args ...any) ([]RunResult, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	results := make([]RunResult, 0)
	for rows.Next() {
		var res RunResult
		if err := rows.Scan(
			&res.ID,
			&res.RunID,
			&res.TestCaseID,
			&res.RawOutput,
			&res.LatencyMs,
			&res.TTFTMs,
			&res.PromptTokens,
			&res.CompletionTokens,
			&res.CostUSD,
			&res.DeterministicPass,
			&res.JudgeScore,
			&res.JudgeReasoning,
			&res.Status,
			&res.AttemptCount,
			&res.CreatedAt,
		); err != nil {
			return nil, err
		}
		results = append(results, res)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return results, nil
}
