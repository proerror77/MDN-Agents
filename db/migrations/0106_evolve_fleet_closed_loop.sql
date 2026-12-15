-- 0106_evolve_fleet_closed_loop.sql
-- Closed-loop hardening for AIP Evolve Agent Fleet & workflow_revision FDE proposals:
-- 1. Add optimistic CAS version, execution lease, durable checkpoint JSON,
--    linked baseline/candidate EvalRun IDs, explicit candidate staging state,
--    dataset snapshot digest, and verified Foundry receipt refs to evolve_fleet_runs.
-- 2. Extend fde_proposals_status_check with 'awaiting_verification' so workflow_revision
--    apply-receipt transitions never blindly trust caller-reported 'applied' without
--    server-side Foundry publication readback.
-- Strictly additive, idempotent, and collision-free with 0104 (evolve fleet) and 0105 (runtime turns).

ALTER TABLE evolve_fleet_runs
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS execution_lease_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS checkpoint_json JSONB NULL,
    ADD COLUMN IF NOT EXISTS baseline_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS candidate_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS candidate_stage_status TEXT NOT NULL DEFAULT 'none',
    ADD COLUMN IF NOT EXISTS dataset_snapshot_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS foundry_receipt_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS foundry_receipt_digest TEXT NULL;

ALTER TABLE evolve_fleet_runs
    DROP CONSTRAINT IF EXISTS evolve_fleet_runs_version_check;
ALTER TABLE evolve_fleet_runs
    ADD CONSTRAINT evolve_fleet_runs_version_check
    CHECK (version >= 1);

ALTER TABLE evolve_fleet_runs
    DROP CONSTRAINT IF EXISTS evolve_fleet_runs_candidate_stage_status_check;
ALTER TABLE evolve_fleet_runs
    ADD CONSTRAINT evolve_fleet_runs_candidate_stage_status_check
    CHECK (
        candidate_stage_status IN (
            'none',
            'draft_candidate',
            'staging_failed',
            'staged',
            'verified'
        )
    );

ALTER TABLE evolve_fleet_runs
    DROP CONSTRAINT IF EXISTS evolve_fleet_runs_dataset_snapshot_digest_check;
ALTER TABLE evolve_fleet_runs
    ADD CONSTRAINT evolve_fleet_runs_dataset_snapshot_digest_check
    CHECK (
        dataset_snapshot_digest IS NULL
        OR dataset_snapshot_digest ~ '^[0-9a-f]{64}$'
    );

ALTER TABLE evolve_fleet_runs
    DROP CONSTRAINT IF EXISTS evolve_fleet_runs_foundry_receipt_digest_check;
ALTER TABLE evolve_fleet_runs
    ADD CONSTRAINT evolve_fleet_runs_foundry_receipt_digest_check
    CHECK (
        foundry_receipt_digest IS NULL
        OR foundry_receipt_digest ~ '^[0-9a-f]{64}$'
    );

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_runs_tenant_baseline_eval
    ON evolve_fleet_runs (tenant_id, baseline_eval_run_id)
    WHERE baseline_eval_run_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_runs_tenant_candidate_eval
    ON evolve_fleet_runs (tenant_id, candidate_eval_run_id)
    WHERE candidate_eval_run_id IS NOT NULL;

ALTER TABLE fde_proposals
    DROP CONSTRAINT IF EXISTS fde_proposals_status_check;

ALTER TABLE fde_proposals
    ADD CONSTRAINT fde_proposals_status_check
    CHECK (
        status IN (
            'draft',
            'blocked_by_gate',
            'gate_blocked',
            'awaiting_human_approval',
            'approved',
            'rejected',
            'continued',
            'completed',
            'cancelled',
            'awaiting_verification',
            'applied',
            'execution_failed'
        )
    );
