-- 0090_fde_proposals.sql
-- Section IV.2: Persistent AI FDE change proposals with durable four-eyes
-- approval, rejection, cancellation, and verified post-approval continuation
-- readback under forced tenant RLS.

CREATE TABLE IF NOT EXISTS fde_proposals (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    project_id UUID NULL REFERENCES projects(id) ON DELETE SET NULL,
    mcp_server_id UUID NOT NULL REFERENCES mcp_servers(id) ON DELETE CASCADE,
    work_item_id UUID NULL REFERENCES work_items(id) ON DELETE SET NULL,
    approval_id UUID NULL REFERENCES approvals(id) ON DELETE SET NULL,
    agent_release_id UUID NULL REFERENCES agent_releases(id) ON DELETE SET NULL,
    title TEXT NOT NULL,
    goal TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN (
            'blocked_by_gate',
            'awaiting_human_approval',
            'approved',
            'completed',
            'cancelled',
            'rejected'
        )
    ),
    approval_required BOOLEAN NOT NULL DEFAULT TRUE,
    blocking_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    input_samples JSONB NOT NULL DEFAULT '{}'::jsonb,
    generated_changes JSONB NOT NULL DEFAULT '{}'::jsonb,
    catalog_resource_count BIGINT NOT NULL DEFAULT 0,
    impact_plan JSONB NOT NULL,
    sample_diff_digest TEXT NULL,
    sample_diff_response JSONB NULL,
    unified_bundle JSONB NULL,
    evolve_result JSONB NULL,
    approved_by TEXT NULL,
    approved_at TIMESTAMPTZ NULL,
    approval_comment TEXT NULL,
    rejected_by TEXT NULL,
    rejected_at TIMESTAMPTZ NULL,
    rejection_reason TEXT NULL,
    cancelled_by TEXT NULL,
    cancelled_at TIMESTAMPTZ NULL,
    cancel_reason TEXT NULL,
    delivery_readback JSONB NULL,
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'fde_proposals'

CREATE INDEX IF NOT EXISTS ix_fde_proposals_team_status
    ON fde_proposals (tenant_id, team_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS ix_fde_proposals_server
    ON fde_proposals (tenant_id, mcp_server_id, created_at DESC);

ALTER TABLE fde_proposals ENABLE ROW LEVEL SECURITY;
ALTER TABLE fde_proposals FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_fde_proposals ON fde_proposals;
CREATE POLICY tenant_isolation_fde_proposals ON fde_proposals
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
