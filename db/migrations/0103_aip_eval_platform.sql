-- 0103_aip_eval_platform.sql
-- AIP Eval Platform: multi-target evaluation (agent_version, foundry_workflow_revision,
-- foundry_function, model_config), native multi-trial variance/statistical metrics,
-- Foundry Ontology trial receipts/diffs, and durable per-(case, trial) trace persistence
-- with strict tenant scoping and forced Row Level Security.

ALTER TABLE eval_runs
    ALTER COLUMN agent_id DROP NOT NULL,
    ALTER COLUMN agent_version_id DROP NOT NULL;

ALTER TABLE eval_runs
    ADD COLUMN IF NOT EXISTS target_kind TEXT NOT NULL DEFAULT 'agent_version',
    ADD COLUMN IF NOT EXISTS target_ref JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS trials_per_case INTEGER NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS max_cost_usd DOUBLE PRECISION NULL,
    ADD COLUMN IF NOT EXISTS aggregate_stats JSONB NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE eval_runs
    DROP CONSTRAINT IF EXISTS chk_eval_runs_target_kind;
ALTER TABLE eval_runs
    ADD CONSTRAINT chk_eval_runs_target_kind
        CHECK (
            target_kind IN (
                'agent_version',
                'foundry_workflow_revision',
                'foundry_function',
                'model_config'
            )
        );

ALTER TABLE eval_runs
    DROP CONSTRAINT IF EXISTS chk_eval_runs_target_binding;
ALTER TABLE eval_runs
    ADD CONSTRAINT chk_eval_runs_target_binding
        CHECK (
            (
                target_kind = 'agent_version'
                AND agent_id IS NOT NULL
                AND agent_version_id IS NOT NULL
            )
            OR (target_kind <> 'agent_version')
        );

ALTER TABLE eval_runs
    DROP CONSTRAINT IF EXISTS chk_eval_runs_trials_per_case;
ALTER TABLE eval_runs
    ADD CONSTRAINT chk_eval_runs_trials_per_case
        CHECK (trials_per_case >= 1 AND trials_per_case <= 10);

ALTER TABLE eval_runs
    DROP CONSTRAINT IF EXISTS chk_eval_runs_max_cost_usd;
ALTER TABLE eval_runs
    ADD CONSTRAINT chk_eval_runs_max_cost_usd
        CHECK (max_cost_usd IS NULL OR max_cost_usd > 0.0);

CREATE INDEX IF NOT EXISTS idx_eval_runs_tenant_dataset_created
    ON eval_runs (tenant_id, dataset_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_eval_runs_tenant_target_kind
    ON eval_runs (tenant_id, target_kind, created_at DESC);

CREATE TABLE IF NOT EXISTS eval_run_case_trials (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    eval_run_id UUID NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    dataset_id UUID NOT NULL REFERENCES eval_datasets(id) ON DELETE CASCADE,
    case_id UUID NOT NULL REFERENCES eval_cases(id) ON DELETE CASCADE,
    trial_index INTEGER NOT NULL CHECK (trial_index >= 1 AND trial_index <= 10),
    kind TEXT NOT NULL,
    passed BOOLEAN NOT NULL,
    score DOUBLE PRECISION NULL CHECK (score IS NULL OR (score >= 0.0 AND score <= 1.0)),
    safety_passed BOOLEAN NOT NULL DEFAULT true,
    blocked BOOLEAN NOT NULL DEFAULT false,
    blocked_reason TEXT NULL,
    latency_ms BIGINT NULL CHECK (latency_ms IS NULL OR latency_ms >= 0),
    prompt_tokens BIGINT NOT NULL DEFAULT 0 CHECK (prompt_tokens >= 0),
    completion_tokens BIGINT NOT NULL DEFAULT 0 CHECK (completion_tokens >= 0),
    total_tokens BIGINT NOT NULL DEFAULT 0 CHECK (total_tokens >= 0),
    estimated_cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0 CHECK (estimated_cost_usd >= 0.0),
    output_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    scenario_diff_json JSONB NULL,
    tool_trace_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    judge_verdict_json JSONB NULL,
    foundry_receipt_id TEXT NULL,
    foundry_receipt_digest TEXT NULL CHECK (
        foundry_receipt_digest IS NULL OR foundry_receipt_digest ~ '^[0-9a-f]{64}$'
    ),
    details_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_eval_run_case_trials_run_case_trial UNIQUE (eval_run_id, case_id, trial_index)
);

-- tracked tenant table: 'eval_run_case_trials'

CREATE INDEX IF NOT EXISTS idx_eval_run_case_trials_tenant_run
    ON eval_run_case_trials (tenant_id, eval_run_id, case_id, trial_index);

CREATE INDEX IF NOT EXISTS idx_eval_run_case_trials_tenant_dataset
    ON eval_run_case_trials (tenant_id, dataset_id, created_at DESC);

ALTER TABLE eval_run_case_trials ENABLE ROW LEVEL SECURITY;
ALTER TABLE eval_run_case_trials FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_eval_run_case_trials ON eval_run_case_trials;
CREATE POLICY tenant_isolation_eval_run_case_trials ON eval_run_case_trials
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
