-- 0088_tenant_policy_runtime_state.sql
-- Phase 7 (Tenant-Scoped & Durable Policy Runtime): Persist per-tenant active and staged
-- policy rollout state in Postgres with forced tenant RLS so policy enforcement, staged
-- canaries, cancellation, and rollback stay isolated per tenant and survive restarts,
-- multiple API replicas, and standalone worker execution.

CREATE TABLE IF NOT EXISTS tenant_policy_runtime_state (
    tenant_id UUID PRIMARY KEY REFERENCES tenants(id) ON DELETE CASCADE,
    active_revision_id UUID NULL REFERENCES policy_revisions(id) ON DELETE SET NULL,
    staged_revision_id UUID NULL REFERENCES policy_revisions(id) ON DELETE SET NULL,
    staged_rollout_percent SMALLINT NULL CHECK (
        staged_rollout_percent IS NULL
        OR (staged_rollout_percent >= 0 AND staged_rollout_percent <= 99)
    ),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (staged_revision_id IS NULL OR staged_rollout_percent IS NOT NULL)
);

-- tracked tenant table: 'tenant_policy_runtime_state'

INSERT INTO tenant_policy_runtime_state (tenant_id, active_revision_id, updated_at)
SELECT DISTINCT ON (tenant_id)
    tenant_id,
    id,
    COALESCE(activated_at, created_at, now())
FROM policy_revisions
WHERE status = 'active'
ORDER BY tenant_id, activated_at DESC NULLS LAST, created_at DESC
ON CONFLICT (tenant_id) DO NOTHING;

ALTER TABLE tenant_policy_runtime_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_policy_runtime_state FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_tenant_policy_runtime_state ON tenant_policy_runtime_state;
CREATE POLICY tenant_isolation_tenant_policy_runtime_state ON tenant_policy_runtime_state
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
