-- TraceBench initial schema (PostgreSQL 16).
-- Uses PostgreSQL's built-in gen_random_uuid() for UUID primary keys and
-- IF NOT EXISTS / pg_constraint guards so the script is safe to re-run.

-- projects stores tenant boundaries and API authentication credentials.
-- Only the lowercase hex SHA-256 hash of the project API key is persisted;
-- baseline_run_id links to runs(id) via a deferred ALTER TABLE constraint below.
CREATE TABLE IF NOT EXISTS projects (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    api_key_hash TEXT NOT NULL UNIQUE,
    baseline_run_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- datasets groups evaluation test cases under a project.
CREATE TABLE IF NOT EXISTS datasets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- test_cases holds individual prompt inputs, optional grounding context, and
-- grader assertions (JSONB array) belonging to a dataset.
CREATE TABLE IF NOT EXISTS test_cases (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id UUID NOT NULL REFERENCES datasets(id) ON DELETE CASCADE,
    input_json JSONB NOT NULL,
    reference_context TEXT,
    assertions_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- runs records each evaluation job triggered against a dataset.
-- uq_runs_project_idempotency enforces per-project idempotent creation and
-- serializes concurrent duplicate POST /v1/runs requests.
CREATE TABLE IF NOT EXISTS runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    dataset_id UUID NOT NULL REFERENCES datasets(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    prompt_template TEXT NOT NULL DEFAULT '',
    model_config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'queued',
    summary_json JSONB,
    git_sha TEXT,
    pr_number INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CONSTRAINT uq_runs_project_idempotency UNIQUE (project_id, idempotency_key)
);

-- run_results stores one execution/grading placeholder per (run, test_case).
-- Rows are pre-created with status = 'pending' when the run is inserted;
-- cost_usd uses NUMERIC(12, 8) to avoid floating-point rounding drift in storage.
CREATE TABLE IF NOT EXISTS run_results (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    test_case_id UUID NOT NULL REFERENCES test_cases(id) ON DELETE CASCADE,
    raw_output TEXT,
    latency_ms INTEGER,
    ttft_ms INTEGER,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    cost_usd NUMERIC(12, 8),
    deterministic_pass BOOLEAN,
    judge_score DOUBLE PRECISION,
    judge_reasoning TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_run_results_run_test_case UNIQUE (run_id, test_case_id)
);

-- Break the circular foreign key between projects.baseline_run_id and
-- runs.project_id by adding fk_projects_baseline_run after runs exists.
-- Check pg_constraint first because PostgreSQL lacks ADD CONSTRAINT IF NOT EXISTS.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_projects_baseline_run'
          AND conrelid = 'projects'::regclass
    ) THEN
        ALTER TABLE projects
            ADD CONSTRAINT fk_projects_baseline_run
            FOREIGN KEY (baseline_run_id) REFERENCES runs(id) ON DELETE SET NULL;
    END IF;
END $$;

-- Indexes supporting project/dataset scoping, run status polling, and result loading.
CREATE INDEX IF NOT EXISTS idx_datasets_project_id ON datasets(project_id);
CREATE INDEX IF NOT EXISTS idx_test_cases_dataset_id ON test_cases(dataset_id);
CREATE INDEX IF NOT EXISTS idx_runs_project_id ON runs(project_id);
CREATE INDEX IF NOT EXISTS idx_runs_dataset_id ON runs(dataset_id);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_run_results_run_id ON run_results(run_id);
