-- 0086_eval_evolve_proposals.sql
-- Phase 5 (AIP Evolve): Durable candidate improvement proposals backed by real-trajectory
-- eval runs, gate-verified before any promotion, with forced tenant RLS isolation.

CREATE TABLE IF NOT EXISTS eval_evolve_proposals (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    dataset_id UUID NOT NULL REFERENCES eval_datasets(id) ON DELETE CASCADE,
    baseline_eval_run_id UUID NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    candidate_eval_run_id UUID NULL REFERENCES eval_runs(id) ON DELETE SET NULL,
    agent_id UUID NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('draft', 'verified', 'rejected_by_gate', 'rejected')
    ),
    proposed_changes JSONB NOT NULL DEFAULT '[]'::jsonb,
    verification_report JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_by TEXT NOT NULL,
    decided_by TEXT NULL,
    decision_reason TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'eval_evolve_proposals'

CREATE INDEX IF NOT EXISTS idx_eval_evolve_proposals_dataset
    ON eval_evolve_proposals (tenant_id, dataset_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_eval_evolve_proposals_status
    ON eval_evolve_proposals (tenant_id, status, created_at DESC);

ALTER TABLE eval_evolve_proposals ENABLE ROW LEVEL SECURITY;
ALTER TABLE eval_evolve_proposals FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_eval_evolve_proposals ON eval_evolve_proposals;
CREATE POLICY tenant_isolation_eval_evolve_proposals ON eval_evolve_proposals
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
