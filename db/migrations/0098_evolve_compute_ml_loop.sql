-- 0098_evolve_compute_ml_loop.sql
-- Item #109 (MDN-Agents PR-2): Evolve <-> Foundry ComputeRegistry ML/Optimizer Closed Loop.
-- Extends evolve_jobs and evolve_job_rounds polymorphically for compute_ml / compute_optimizer
-- targets, and introduces dedicated forced-RLS evolve_compute_releases governance table.

ALTER TABLE evolve_jobs
    ALTER COLUMN agent_id DROP NOT NULL,
    ALTER COLUMN baseline_version_id DROP NOT NULL,
    ALTER COLUMN eval_suite_id DROP NOT NULL;

ALTER TABLE evolve_jobs
    ADD COLUMN IF NOT EXISTS target_kind TEXT NOT NULL DEFAULT 'agent_behavior',
    ADD COLUMN IF NOT EXISTS foundry_mcp_server_id UUID NULL REFERENCES mcp_servers(id) ON DELETE RESTRICT,
    ADD COLUMN IF NOT EXISTS training_compute_endpoint_id UUID NULL,
    ADD COLUMN IF NOT EXISTS inference_compute_endpoint_id UUID NULL,
    ADD COLUMN IF NOT EXISTS holdout_eval_compute_endpoint_id UUID NULL,
    ADD COLUMN IF NOT EXISTS baseline_model_artifact_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS baseline_model_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS holdout_dataset_config_json JSONB NULL,
    ADD COLUMN IF NOT EXISTS drift_policy_json JSONB NULL,
    ADD COLUMN IF NOT EXISTS max_compute_budget_usd DOUBLE PRECISION NULL,
    ADD COLUMN IF NOT EXISTS compute_cost_used_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    ADD COLUMN IF NOT EXISTS parent_job_id UUID NULL REFERENCES evolve_jobs(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS retrain_chain_depth INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS winning_training_run_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS winning_model_artifact_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS winning_model_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS winning_candidate_bundle_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS compute_release_id UUID NULL,
    ADD COLUMN IF NOT EXISTS active_binding_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS last_feedback_cursor TEXT NULL;

ALTER TABLE evolve_jobs
    DROP CONSTRAINT IF EXISTS chk_evolve_jobs_target_kind;
ALTER TABLE evolve_jobs
    ADD CONSTRAINT chk_evolve_jobs_target_kind
        CHECK (target_kind IN ('agent_behavior', 'compute_ml', 'compute_optimizer'));

ALTER TABLE evolve_jobs
    DROP CONSTRAINT IF EXISTS chk_evolve_jobs_polymorphic_target;
ALTER TABLE evolve_jobs
    ADD CONSTRAINT chk_evolve_jobs_polymorphic_target
        CHECK (
            (
                target_kind = 'agent_behavior'
                AND agent_id IS NOT NULL
                AND baseline_version_id IS NOT NULL
                AND eval_suite_id IS NOT NULL
            )
            OR (
                target_kind IN ('compute_ml', 'compute_optimizer')
                AND foundry_mcp_server_id IS NOT NULL
                AND training_compute_endpoint_id IS NOT NULL
                AND inference_compute_endpoint_id IS NOT NULL
                AND holdout_dataset_config_json IS NOT NULL
                AND delivery_mode = 'artifact_backed'
            )
        );

ALTER TABLE evolve_jobs
    DROP CONSTRAINT IF EXISTS chk_evolve_jobs_compute_budgets;
ALTER TABLE evolve_jobs
    ADD CONSTRAINT chk_evolve_jobs_compute_budgets
        CHECK (
            (max_compute_budget_usd IS NULL OR max_compute_budget_usd > 0)
            AND compute_cost_used_usd >= 0
            AND retrain_chain_depth >= 0
        );

ALTER TABLE evolve_jobs
    DROP CONSTRAINT IF EXISTS chk_evolve_jobs_ml_digests;
ALTER TABLE evolve_jobs
    ADD CONSTRAINT chk_evolve_jobs_ml_digests
        CHECK (
            (baseline_model_digest IS NULL OR baseline_model_digest ~ '^[0-9a-f]{64}$')
            AND (winning_model_digest IS NULL OR winning_model_digest ~ '^[0-9a-f]{64}$')
            AND (
                winning_candidate_bundle_digest IS NULL
                OR winning_candidate_bundle_digest ~ '^[0-9a-f]{64}$'
            )
        );

CREATE INDEX IF NOT EXISTS idx_evolve_jobs_tenant_target_kind
    ON evolve_jobs (tenant_id, target_kind, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_jobs_tenant_parent_job
    ON evolve_jobs (tenant_id, parent_job_id)
    WHERE parent_job_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_evolve_jobs_active_retrain_child
    ON evolve_jobs (tenant_id, parent_job_id)
    WHERE parent_job_id IS NOT NULL AND status IN ('queued', 'running');

ALTER TABLE evolve_job_rounds
    ALTER COLUMN parent_version_id DROP NOT NULL;

ALTER TABLE evolve_job_rounds
    ADD COLUMN IF NOT EXISTS round_state TEXT NOT NULL DEFAULT 'completed',
    ADD COLUMN IF NOT EXISTS training_invocation_id UUID NULL,
    ADD COLUMN IF NOT EXISTS training_run_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS training_idempotency_key TEXT NULL,
    ADD COLUMN IF NOT EXISTS model_artifact_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS model_artifact_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS holdout_invocation_id UUID NULL,
    ADD COLUMN IF NOT EXISTS holdout_metrics_json JSONB NULL,
    ADD COLUMN IF NOT EXISTS candidate_bundle_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS hyperparams_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS compute_cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0;

ALTER TABLE evolve_job_rounds
    DROP CONSTRAINT IF EXISTS chk_evolve_job_rounds_state;
ALTER TABLE evolve_job_rounds
    ADD CONSTRAINT chk_evolve_job_rounds_state
        CHECK (
            round_state IN (
                'synthesizing',
                'training_submitted',
                'training_running',
                'artifact_verified',
                'holdout_evaluating',
                'completed',
                'failed',
                'aborted'
            )
        );

ALTER TABLE evolve_job_rounds
    DROP CONSTRAINT IF EXISTS chk_evolve_job_rounds_parent_or_compute;
ALTER TABLE evolve_job_rounds
    ADD CONSTRAINT chk_evolve_job_rounds_parent_or_compute
        CHECK (parent_version_id IS NOT NULL OR training_idempotency_key IS NOT NULL);

ALTER TABLE evolve_job_rounds
    DROP CONSTRAINT IF EXISTS chk_evolve_job_rounds_cost_and_digests;
ALTER TABLE evolve_job_rounds
    ADD CONSTRAINT chk_evolve_job_rounds_cost_and_digests
        CHECK (
            compute_cost_usd >= 0
            AND (model_artifact_digest IS NULL OR model_artifact_digest ~ '^[0-9a-f]{64}$')
            AND (candidate_bundle_digest IS NULL OR candidate_bundle_digest ~ '^[0-9a-f]{64}$')
        );

CREATE OR REPLACE FUNCTION mandoforge_enforce_evolve_round_target()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    parent_target_kind TEXT;
BEGIN
    SELECT target_kind INTO parent_target_kind
    FROM evolve_jobs
    WHERE id = NEW.job_id;

    IF parent_target_kind = 'agent_behavior' AND NEW.parent_version_id IS NULL THEN
        RAISE EXCEPTION 'parent_version_id is required for agent_behavior evolve_job_rounds'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_evolve_job_rounds_target_check ON evolve_job_rounds;
CREATE TRIGGER trg_evolve_job_rounds_target_check
    BEFORE INSERT OR UPDATE ON evolve_job_rounds
    FOR EACH ROW
    EXECUTE FUNCTION mandoforge_enforce_evolve_round_target();

CREATE TABLE IF NOT EXISTS evolve_compute_releases (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    team_id UUID NULL REFERENCES teams(id) ON DELETE SET NULL,
    evolve_job_id UUID NOT NULL REFERENCES evolve_jobs(id) ON DELETE CASCADE,
    foundry_mcp_server_id UUID NOT NULL REFERENCES mcp_servers(id) ON DELETE RESTRICT,
    inference_compute_endpoint_id UUID NOT NULL,
    training_run_id TEXT NOT NULL,
    model_artifact_id TEXT NOT NULL,
    model_artifact_digest TEXT NOT NULL CHECK (model_artifact_digest ~ '^[0-9a-f]{64}$'),
    candidate_bundle_digest TEXT NOT NULL CHECK (candidate_bundle_digest ~ '^[0-9a-f]{64}$'),
    bundle_policy TEXT NOT NULL,
    environment TEXT NOT NULL,
    delivery_mode TEXT NOT NULL DEFAULT 'artifact_backed' CHECK (delivery_mode = 'artifact_backed'),
    apollo_archive_digest TEXT NOT NULL CHECK (apollo_archive_digest ~ '^[0-9a-f]{64}$'),
    apollo_policy_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    evolve_provenance_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL CHECK (
        status IN (
            'pending_approval',
            'promotion_in_progress',
            'promoted',
            'promotion_failed',
            'rejected',
            'rolled_back',
            'rollback_partial_manual_required'
        )
    ),
    previous_binding_json JSONB NULL,
    active_binding_id TEXT NULL,
    reload_receipt_json JSONB NULL,
    promotion_readback_json JSONB NULL,
    requested_by TEXT NOT NULL,
    approver_subject TEXT NULL,
    decision_by TEXT NULL,
    decided_at TIMESTAMPTZ NULL,
    decision_reason TEXT NULL,
    promoted_by TEXT NULL,
    promoted_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_evolve_compute_releases_four_eyes
        CHECK (
            (decision_by IS NULL OR decision_by <> requested_by)
            AND (promoted_by IS NULL OR promoted_by <> requested_by)
        )
);

-- tracked tenant table: 'evolve_compute_releases'

CREATE INDEX IF NOT EXISTS idx_evolve_compute_releases_tenant_job
    ON evolve_compute_releases (tenant_id, evolve_job_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_compute_releases_tenant_status
    ON evolve_compute_releases (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_compute_releases_tenant_endpoint
    ON evolve_compute_releases (tenant_id, inference_compute_endpoint_id, created_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS uq_evolve_compute_releases_active_per_job
    ON evolve_compute_releases (tenant_id, evolve_job_id)
    WHERE status IN ('pending_approval', 'promotion_in_progress', 'promoted');

ALTER TABLE evolve_jobs
    DROP CONSTRAINT IF EXISTS fk_evolve_jobs_compute_release;
ALTER TABLE evolve_jobs
    ADD CONSTRAINT fk_evolve_jobs_compute_release
        FOREIGN KEY (compute_release_id)
        REFERENCES evolve_compute_releases(id)
        ON DELETE SET NULL;

ALTER TABLE evolve_compute_releases ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_compute_releases FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_compute_releases ON evolve_compute_releases;
CREATE POLICY tenant_isolation_evolve_compute_releases ON evolve_compute_releases
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
