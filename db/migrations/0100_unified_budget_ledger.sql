-- 0100_unified_budget_ledger.sql
-- Wave 1 A2 (P0-1b): Global authoritative five-level atomic PG budget ledger & kill switch
-- (`mdn-budget-ledger-v1`) covering global -> tenant -> agent -> session -> run scopes,
-- strict conservative hold & recoverable reconciliation (`reserved` / `dispatched` /
-- `held_unknown` / `expired_held_unknown` / `settled`), immutable ledger entries,
-- and forced tenant RLS.
-- Note: stacked on PR #126 (`0099_execution_jobs_retry_backoff.sql`); renumber before
-- merging to `main` if other migrations land first.

CREATE TABLE IF NOT EXISTS budget_policies (
    bucket_key TEXT PRIMARY KEY,
    tenant_id UUID NULL REFERENCES tenants(id) ON DELETE CASCADE,
    scope_rank SMALLINT NOT NULL CHECK (scope_rank BETWEEN 0 AND 4),
    scope_level TEXT NOT NULL CHECK (scope_level IN ('global', 'tenant', 'agent', 'session', 'run')),
    scope_key TEXT NOT NULL CHECK (btrim(scope_key) <> ''),
    max_tokens BIGINT NULL CHECK (max_tokens IS NULL OR max_tokens >= 0),
    max_cost_microusd BIGINT NULL CHECK (max_cost_microusd IS NULL OR max_cost_microusd >= 0),
    max_rpm BIGINT NULL CHECK (max_rpm IS NULL OR max_rpm >= 0),
    max_tpm BIGINT NULL CHECK (max_tpm IS NULL OR max_tpm >= 0),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_by TEXT NOT NULL DEFAULT 'system',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_budget_policies_scope_rank_match CHECK (
        (scope_level = 'global' AND scope_rank = 0 AND tenant_id IS NULL AND scope_key = 'global' AND bucket_key = 'global')
        OR (scope_level = 'tenant' AND scope_rank = 1 AND tenant_id IS NOT NULL AND scope_key = tenant_id::text AND bucket_key = 'tenant:' || tenant_id::text)
        OR (scope_level = 'agent' AND scope_rank = 2 AND tenant_id IS NOT NULL AND bucket_key = 'tenant:' || tenant_id::text || ':agent:' || scope_key)
        OR (scope_level = 'session' AND scope_rank = 3 AND tenant_id IS NOT NULL AND bucket_key = 'tenant:' || tenant_id::text || ':session:' || scope_key)
        OR (scope_level = 'run' AND scope_rank = 4 AND tenant_id IS NOT NULL AND bucket_key = 'tenant:' || tenant_id::text || ':run:' || scope_key)
    )
);

CREATE INDEX IF NOT EXISTS idx_budget_policies_tenant_scope
    ON budget_policies (tenant_id, scope_rank, scope_key);

CREATE TABLE IF NOT EXISTS budget_buckets (
    bucket_key TEXT PRIMARY KEY,
    tenant_id UUID NULL REFERENCES tenants(id) ON DELETE CASCADE,
    scope_rank SMALLINT NOT NULL CHECK (scope_rank BETWEEN 0 AND 4),
    scope_level TEXT NOT NULL CHECK (scope_level IN ('global', 'tenant', 'agent', 'session', 'run')),
    scope_key TEXT NOT NULL CHECK (btrim(scope_key) <> ''),
    reserved_tokens BIGINT NOT NULL DEFAULT 0 CHECK (reserved_tokens >= 0),
    settled_tokens BIGINT NOT NULL DEFAULT 0 CHECK (settled_tokens >= 0),
    reserved_cost_microusd BIGINT NOT NULL DEFAULT 0 CHECK (reserved_cost_microusd >= 0),
    settled_cost_microusd BIGINT NOT NULL DEFAULT 0 CHECK (settled_cost_microusd >= 0),
    rate_window_started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    window_requests BIGINT NOT NULL DEFAULT 0 CHECK (window_requests >= 0),
    window_tokens BIGINT NOT NULL DEFAULT 0 CHECK (window_tokens >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_budget_buckets_scope_rank_match CHECK (
        (scope_level = 'global' AND scope_rank = 0 AND tenant_id IS NULL AND scope_key = 'global' AND bucket_key = 'global')
        OR (scope_level = 'tenant' AND scope_rank = 1 AND tenant_id IS NOT NULL AND scope_key = tenant_id::text AND bucket_key = 'tenant:' || tenant_id::text)
        OR (scope_level = 'agent' AND scope_rank = 2 AND tenant_id IS NOT NULL AND bucket_key = 'tenant:' || tenant_id::text || ':agent:' || scope_key)
        OR (scope_level = 'session' AND scope_rank = 3 AND tenant_id IS NOT NULL AND bucket_key = 'tenant:' || tenant_id::text || ':session:' || scope_key)
        OR (scope_level = 'run' AND scope_rank = 4 AND tenant_id IS NOT NULL AND bucket_key = 'tenant:' || tenant_id::text || ':run:' || scope_key)
    )
);

CREATE INDEX IF NOT EXISTS idx_budget_buckets_tenant_rank
    ON budget_buckets (tenant_id, scope_rank, bucket_key);

INSERT INTO budget_buckets (bucket_key, tenant_id, scope_rank, scope_level, scope_key)
VALUES ('global', NULL, 0, 'global', 'global')
ON CONFLICT (bucket_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS budget_kill_switches (
    switch_key TEXT PRIMARY KEY,
    tenant_id UUID NULL REFERENCES tenants(id) ON DELETE CASCADE,
    scope_rank SMALLINT NOT NULL CHECK (scope_rank BETWEEN 0 AND 6),
    scope_level TEXT NOT NULL CHECK (scope_level IN ('global', 'tenant', 'agent', 'session', 'run', 'provider', 'model')),
    scope_key TEXT NOT NULL CHECK (btrim(scope_key) <> ''),
    provider_filter TEXT NULL CHECK (provider_filter IS NULL OR btrim(provider_filter) <> ''),
    model_filter TEXT NULL CHECK (model_filter IS NULL OR btrim(model_filter) <> ''),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    reason TEXT NOT NULL DEFAULT 'kill_switch_active',
    updated_by TEXT NOT NULL DEFAULT 'system',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_budget_kill_switches_scope_match CHECK (
        (scope_level = 'global' AND scope_rank = 0 AND tenant_id IS NULL AND scope_key = 'global')
        OR (scope_level = 'tenant' AND scope_rank = 1 AND tenant_id IS NOT NULL AND scope_key = tenant_id::text)
        OR (scope_level = 'agent' AND scope_rank = 2 AND tenant_id IS NOT NULL)
        OR (scope_level = 'session' AND scope_rank = 3 AND tenant_id IS NOT NULL)
        OR (scope_level = 'run' AND scope_rank = 4 AND tenant_id IS NOT NULL)
        OR (scope_level = 'provider' AND scope_rank = 5 AND tenant_id IS NOT NULL AND provider_filter IS NOT NULL)
        OR (scope_level = 'model' AND scope_rank = 6 AND tenant_id IS NOT NULL AND model_filter IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_budget_kill_switches_enabled_tenant
    ON budget_kill_switches (enabled, tenant_id, scope_rank);

CREATE TABLE IF NOT EXISTS budget_reservations (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL CHECK (btrim(idempotency_key) <> ''),
    request_fingerprint TEXT NOT NULL CHECK (request_fingerprint ~ '^[0-9a-f]{64}$'),
    created_by_subject TEXT NOT NULL DEFAULT 'system' CHECK (btrim(created_by_subject) <> ''),
    created_by_principal_kind TEXT NOT NULL DEFAULT 'service' CHECK (created_by_principal_kind IN ('service', 'internal', 'user')),
    agent_id TEXT NULL CHECK (agent_id IS NULL OR btrim(agent_id) <> ''),
    session_id TEXT NULL CHECK (session_id IS NULL OR btrim(session_id) <> ''),
    run_id TEXT NULL CHECK (run_id IS NULL OR btrim(run_id) <> ''),
    source_service TEXT NOT NULL CHECK (source_service IN ('mdn-foundry', 'mdn-agents', 'external-runtime')),
    ontology_id TEXT NULL,
    workflow_id TEXT NULL,
    step_id TEXT NULL,
    actor_id TEXT NULL,
    provider TEXT NOT NULL CHECK (btrim(provider) <> ''),
    model TEXT NOT NULL CHECK (btrim(model) <> ''),
    route TEXT NULL,
    estimate_input_tokens BIGINT NOT NULL CHECK (estimate_input_tokens >= 0),
    estimate_max_output_tokens BIGINT NOT NULL CHECK (estimate_max_output_tokens >= 0),
    reserved_tokens BIGINT NOT NULL CHECK (reserved_tokens >= 0),
    reserved_cost_microusd BIGINT NOT NULL CHECK (reserved_cost_microusd >= 0),
    lease_ttl_seconds INTEGER NOT NULL CHECK (lease_ttl_seconds BETWEEN 10 AND 3600),
    status TEXT NOT NULL CHECK (status IN ('reserved', 'dispatched', 'held_unknown', 'expired_held_unknown', 'settled')),
    retryable BOOLEAN NOT NULL DEFAULT FALSE,
    expires_at TIMESTAMPTZ NOT NULL,
    dispatched_at TIMESTAMPTZ NULL,
    expired_at TIMESTAMPTZ NULL,
    settled_at TIMESTAMPTZ NULL,
    settled_outcome TEXT NULL CHECK (
        settled_outcome IS NULL
        OR settled_outcome IN ('succeeded', 'unsent', 'failed_unbilled', 'failed', 'canceled', 'outcome_unknown')
    ),
    actual_input_tokens BIGINT NULL CHECK (actual_input_tokens IS NULL OR actual_input_tokens >= 0),
    actual_output_tokens BIGINT NULL CHECK (actual_output_tokens IS NULL OR actual_output_tokens >= 0),
    actual_total_tokens BIGINT NULL CHECK (actual_total_tokens IS NULL OR actual_total_tokens >= 0),
    actual_cost_microusd BIGINT NULL CHECK (actual_cost_microusd IS NULL OR actual_cost_microusd >= 0),
    released_tokens BIGINT NULL CHECK (released_tokens IS NULL OR released_tokens >= 0),
    released_cost_microusd BIGINT NULL CHECK (released_cost_microusd IS NULL OR released_cost_microusd >= 0),
    provider_request_id TEXT NULL CHECK (provider_request_id IS NULL OR btrim(provider_request_id) <> ''),
    provider_request_id_bound BOOLEAN NOT NULL DEFAULT FALSE,
    error_code TEXT NULL,
    settlement_proof JSONB NULL,
    ledger_entry_id UUID NULL,
    effective_limits JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_budget_reservations_provider_request_id_bound CHECK (
        provider_request_id IS NULL OR provider_request_id_bound = TRUE
    ),
    CONSTRAINT chk_budget_reservations_settled_complete CHECK (
        status <> 'settled'
        OR (
            settled_at IS NOT NULL
            AND settled_outcome IS NOT NULL
            AND ledger_entry_id IS NOT NULL
            AND actual_input_tokens IS NOT NULL
            AND actual_output_tokens IS NOT NULL
            AND actual_total_tokens IS NOT NULL
            AND actual_cost_microusd IS NOT NULL
            AND released_tokens IS NOT NULL
            AND released_cost_microusd IS NOT NULL
        )
    ),
    CONSTRAINT uq_budget_reservations_tenant_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_budget_reservations_tenant_status_expires
    ON budget_reservations (tenant_id, status, expires_at);

CREATE INDEX IF NOT EXISTS idx_budget_reservations_tenant_created
    ON budget_reservations (tenant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS budget_ledger_entries (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    reservation_id UUID NULL UNIQUE REFERENCES budget_reservations(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL CHECK (btrim(idempotency_key) <> ''),
    agent_id TEXT NULL,
    session_id TEXT NULL,
    run_id TEXT NULL,
    source_service TEXT NOT NULL CHECK (source_service IN ('mdn-foundry', 'mdn-agents', 'external-runtime')),
    ontology_id TEXT NULL,
    workflow_id TEXT NULL,
    step_id TEXT NULL,
    actor_id TEXT NULL,
    provider TEXT NOT NULL CHECK (btrim(provider) <> ''),
    model TEXT NOT NULL CHECK (btrim(model) <> ''),
    route TEXT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('succeeded', 'unsent', 'failed_unbilled', 'failed', 'canceled')),
    reserved_tokens BIGINT NOT NULL CHECK (reserved_tokens >= 0),
    reserved_cost_microusd BIGINT NOT NULL CHECK (reserved_cost_microusd >= 0),
    input_tokens BIGINT NOT NULL CHECK (input_tokens >= 0),
    output_tokens BIGINT NOT NULL CHECK (output_tokens >= 0),
    total_tokens BIGINT NOT NULL CHECK (total_tokens >= 0),
    actual_cost_microusd BIGINT NOT NULL CHECK (actual_cost_microusd >= 0),
    released_tokens BIGINT NOT NULL CHECK (released_tokens >= 0),
    released_cost_microusd BIGINT NOT NULL CHECK (released_cost_microusd >= 0),
    provider_request_id TEXT NULL,
    error_code TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_budget_ledger_entries_tenant_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_budget_ledger_entries_tenant_created
    ON budget_ledger_entries (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_budget_ledger_entries_tenant_scopes
    ON budget_ledger_entries (tenant_id, agent_id, session_id, run_id);

CREATE OR REPLACE FUNCTION prevent_budget_ledger_entry_update()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'budget_ledger_entries rows are immutable';
END;
$$;

DROP TRIGGER IF EXISTS trg_budget_ledger_entries_immutable ON budget_ledger_entries;
CREATE TRIGGER trg_budget_ledger_entries_immutable
    BEFORE UPDATE ON budget_ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION prevent_budget_ledger_entry_update();

-- tracked tenant tables: 'budget_policies', 'budget_buckets', 'budget_kill_switches',
-- 'budget_reservations', 'budget_ledger_entries'

CREATE OR REPLACE FUNCTION mandoforge_is_platform_admin()
RETURNS BOOLEAN
LANGUAGE sql
STABLE
AS $$
    SELECT COALESCE(NULLIF(current_setting('mandoforge.platform_admin', TRUE), ''), 'false') = 'true'
$$;

ALTER TABLE budget_policies ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_policies FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_budget_policies ON budget_policies;
DROP POLICY IF EXISTS tenant_isolation_budget_policies_select ON budget_policies;
DROP POLICY IF EXISTS tenant_isolation_budget_policies_insert ON budget_policies;
DROP POLICY IF EXISTS tenant_isolation_budget_policies_update ON budget_policies;
DROP POLICY IF EXISTS tenant_isolation_budget_policies_delete ON budget_policies;
CREATE POLICY tenant_isolation_budget_policies_select ON budget_policies
    FOR SELECT
    USING ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_policies_insert ON budget_policies
    FOR INSERT
    WITH CHECK (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );
CREATE POLICY tenant_isolation_budget_policies_update ON budget_policies
    FOR UPDATE
    USING (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    )
    WITH CHECK (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );
CREATE POLICY tenant_isolation_budget_policies_delete ON budget_policies
    FOR DELETE
    USING (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );

ALTER TABLE budget_buckets ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_buckets FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_budget_buckets ON budget_buckets;
DROP POLICY IF EXISTS tenant_isolation_budget_buckets_select ON budget_buckets;
DROP POLICY IF EXISTS tenant_isolation_budget_buckets_insert ON budget_buckets;
DROP POLICY IF EXISTS tenant_isolation_budget_buckets_update ON budget_buckets;
DROP POLICY IF EXISTS tenant_isolation_budget_buckets_delete ON budget_buckets;
CREATE POLICY tenant_isolation_budget_buckets_select ON budget_buckets
    FOR SELECT
    USING ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_buckets_insert ON budget_buckets
    FOR INSERT
    WITH CHECK ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_buckets_update ON budget_buckets
    FOR UPDATE
    USING ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id())
    WITH CHECK ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_buckets_delete ON budget_buckets
    FOR DELETE
    USING (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );

ALTER TABLE budget_kill_switches ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_kill_switches FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_budget_kill_switches ON budget_kill_switches;
DROP POLICY IF EXISTS tenant_isolation_budget_kill_switches_select ON budget_kill_switches;
DROP POLICY IF EXISTS tenant_isolation_budget_kill_switches_insert ON budget_kill_switches;
DROP POLICY IF EXISTS tenant_isolation_budget_kill_switches_update ON budget_kill_switches;
DROP POLICY IF EXISTS tenant_isolation_budget_kill_switches_delete ON budget_kill_switches;
CREATE POLICY tenant_isolation_budget_kill_switches_select ON budget_kill_switches
    FOR SELECT
    USING ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_kill_switches_insert ON budget_kill_switches
    FOR INSERT
    WITH CHECK (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );
CREATE POLICY tenant_isolation_budget_kill_switches_update ON budget_kill_switches
    FOR UPDATE
    USING (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    )
    WITH CHECK (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );
CREATE POLICY tenant_isolation_budget_kill_switches_delete ON budget_kill_switches
    FOR DELETE
    USING (
        (scope_level = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );

ALTER TABLE budget_reservations ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_reservations FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_budget_reservations ON budget_reservations;
CREATE POLICY tenant_isolation_budget_reservations ON budget_reservations
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

ALTER TABLE budget_ledger_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_ledger_entries FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_budget_ledger_entries ON budget_ledger_entries;
DROP POLICY IF EXISTS tenant_isolation_budget_ledger_entries_select ON budget_ledger_entries;
DROP POLICY IF EXISTS tenant_isolation_budget_ledger_entries_insert ON budget_ledger_entries;
DROP POLICY IF EXISTS tenant_isolation_budget_ledger_entries_delete ON budget_ledger_entries;
CREATE POLICY tenant_isolation_budget_ledger_entries_select ON budget_ledger_entries
    FOR SELECT
    USING (tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_ledger_entries_insert ON budget_ledger_entries
    FOR INSERT
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_ledger_entries_delete ON budget_ledger_entries
    FOR DELETE
    USING (mandoforge_is_platform_admin());
