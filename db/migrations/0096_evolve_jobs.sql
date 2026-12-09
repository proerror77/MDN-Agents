-- 0096_evolve_jobs.sql
-- Item #89 (AIP Evolve Autonomous Multi-Round Optimization Engine):
-- Persistent, crash-recoverable evolve_jobs and evolve_job_rounds tables with
-- strict constraint/status checks, unique round numbering, and forced tenant RLS.

CREATE TABLE IF NOT EXISTS evolve_jobs (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    team_id UUID NULL REFERENCES teams(id) ON DELETE SET NULL,
    agent_id UUID NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    baseline_version_id UUID NOT NULL REFERENCES agent_versions(id) ON DELETE RESTRICT,
    eval_suite_id UUID NOT NULL REFERENCES eval_datasets(id) ON DELETE CASCADE,
    holdout_eval_suite_id UUID NULL REFERENCES eval_datasets(id) ON DELETE SET NULL,
    objective TEXT NOT NULL CHECK (
        objective IN ('minimize_cost', 'minimize_latency', 'maximize_quality', 'balanced')
    ),
    constraints_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    execution_config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    allowed_mutation_fields JSONB NOT NULL DEFAULT '["system_prompt"]'::jsonb CHECK (
        jsonb_typeof(allowed_mutation_fields) = 'array'
        AND jsonb_array_length(allowed_mutation_fields) >= 1
    ),
    max_rounds INTEGER NOT NULL CHECK (max_rounds >= 1 AND max_rounds <= 50),
    trials_per_candidate INTEGER NOT NULL DEFAULT 1 CHECK (
        trials_per_candidate >= 1 AND trials_per_candidate <= 10
    ),
    max_token_budget BIGINT NOT NULL CHECK (max_token_budget >= 1),
    max_duration_secs BIGINT NOT NULL CHECK (max_duration_secs >= 1),
    status TEXT NOT NULL CHECK (
        status IN (
            'queued',
            'running',
            'completed_winner',
            'completed_no_better_candidate',
            'budget_exhausted',
            'failed',
            'cancelled'
        )
    ),
    current_round INTEGER NOT NULL DEFAULT 0 CHECK (current_round >= 0),
    tokens_used BIGINT NOT NULL DEFAULT 0 CHECK (tokens_used >= 0),
    baseline_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    baseline_eval_run_ids_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    baseline_aggregate_metrics_json JSONB NULL,
    baseline_holdout_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    winning_version_id UUID NULL REFERENCES agent_versions(id) ON DELETE SET NULL,
    winning_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    winning_holdout_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    winning_candidate_digest TEXT NULL,
    proposal_id UUID NULL REFERENCES eval_evolve_proposals(id) ON DELETE SET NULL,
    stop_reason TEXT NULL,
    post_deploy_observation_json JSONB NULL,
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ NULL,
    CHECK (holdout_eval_suite_id IS NULL OR holdout_eval_suite_id <> eval_suite_id)
);

-- tracked tenant table: 'evolve_jobs'

CREATE INDEX IF NOT EXISTS idx_evolve_jobs_tenant_status
    ON evolve_jobs (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_jobs_tenant_agent
    ON evolve_jobs (tenant_id, agent_id, created_at DESC);

ALTER TABLE evolve_jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_jobs FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_jobs ON evolve_jobs;
CREATE POLICY tenant_isolation_evolve_jobs ON evolve_jobs
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS evolve_job_rounds (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    job_id UUID NOT NULL REFERENCES evolve_jobs(id) ON DELETE CASCADE,
    round_number INTEGER NOT NULL CHECK (round_number >= 1),
    parent_version_id UUID NOT NULL REFERENCES agent_versions(id) ON DELETE RESTRICT,
    candidate_version_id UUID NULL REFERENCES agent_versions(id) ON DELETE SET NULL,
    candidate_digest TEXT NULL,
    mutation_summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    eval_run_ids_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    aggregate_metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    constraints_passed BOOLEAN NOT NULL DEFAULT FALSE,
    constraint_violations_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    objective_delta_vs_baseline DOUBLE PRECISION NULL,
    selected_as_best BOOLEAN NOT NULL DEFAULT FALSE,
    selection_reason TEXT NOT NULL DEFAULT '',
    tokens_used BIGINT NOT NULL DEFAULT 0 CHECK (tokens_used >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ NULL,
    CONSTRAINT uq_evolve_job_rounds_job_round UNIQUE (job_id, round_number)
);

-- tracked tenant table: 'evolve_job_rounds'

CREATE INDEX IF NOT EXISTS idx_evolve_job_rounds_tenant_job
    ON evolve_job_rounds (tenant_id, job_id, round_number ASC);

ALTER TABLE evolve_job_rounds ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_job_rounds FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_job_rounds ON evolve_job_rounds;
CREATE POLICY tenant_isolation_evolve_job_rounds ON evolve_job_rounds
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
