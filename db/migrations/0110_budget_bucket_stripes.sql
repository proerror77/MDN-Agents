-- 0110_budget_bucket_stripes.sql
-- 16-way constant-size O(1) striped delta accumulators for unpolicied budget buckets
-- (`global`, `tenant`, `agent`, `session`, `run`) to eliminate single-row hot locks when
-- no active policy cap is enabled on a scope.
-- Parent `budget_buckets.rate_window_started_at` serves as the single authoritative
-- 60-second window anchor (seeded at `TIMESTAMPTZ 'epoch'` when idle and rotated on
-- `budget_buckets` at most once per 60-second window); stripes accumulate fixed-size
-- scalar deltas `(window_started_at, window_requests, window_tokens)` alongside the 4
-- cumulative token/cost deltas.
-- Note: individual stripe delta columns (`reserved_tokens`, `settled_tokens`,
-- `reserved_cost_microusd`, `settled_cost_microusd`, `window_requests`, `window_tokens`)
-- are intentionally signed `BIGINT` WITHOUT `>= 0` check constraints so a reservation
-- created while a policy was enabled (recorded on `budget_buckets`) and settled/released
-- after the policy was disabled can write negative deltas to a stripe while
-- `budget_buckets + SUM(stripes) >= 0` strictly holds and folds back cleanly on subsequent
-- policy toggles.

ALTER TABLE budget_buckets
    ALTER COLUMN rate_window_started_at SET DEFAULT TIMESTAMPTZ 'epoch';

UPDATE budget_buckets
SET rate_window_started_at = TIMESTAMPTZ 'epoch'
WHERE reserved_tokens = 0
  AND settled_tokens = 0
  AND window_requests = 0
  AND window_tokens = 0;

CREATE TABLE IF NOT EXISTS budget_bucket_stripes (
    bucket_key TEXT NOT NULL REFERENCES budget_buckets(bucket_key) ON DELETE CASCADE,
    stripe_idx SMALLINT NOT NULL CHECK (stripe_idx BETWEEN 0 AND 15),
    tenant_id UUID NULL REFERENCES tenants(id) ON DELETE CASCADE,
    reserved_tokens BIGINT NOT NULL DEFAULT 0,
    settled_tokens BIGINT NOT NULL DEFAULT 0,
    reserved_cost_microusd BIGINT NOT NULL DEFAULT 0,
    settled_cost_microusd BIGINT NOT NULL DEFAULT 0,
    window_started_at TIMESTAMPTZ NOT NULL DEFAULT TIMESTAMPTZ 'epoch',
    window_requests BIGINT NOT NULL DEFAULT 0,
    window_tokens BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (bucket_key, stripe_idx),
    CONSTRAINT chk_budget_bucket_stripes_tenant_match CHECK (
        (bucket_key = 'global' AND tenant_id IS NULL)
        OR (
            tenant_id IS NOT NULL
            AND (
                bucket_key = 'tenant:' || tenant_id::text
                OR bucket_key LIKE 'tenant:' || tenant_id::text || ':%'
            )
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_budget_bucket_stripes_tenant
    ON budget_bucket_stripes (tenant_id, bucket_key);

-- tracked tenant tables: 'budget_bucket_stripes'

ALTER TABLE budget_bucket_stripes ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_bucket_stripes FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_budget_bucket_stripes ON budget_bucket_stripes;
DROP POLICY IF EXISTS tenant_isolation_budget_bucket_stripes_select ON budget_bucket_stripes;
DROP POLICY IF EXISTS tenant_isolation_budget_bucket_stripes_insert ON budget_bucket_stripes;
DROP POLICY IF EXISTS tenant_isolation_budget_bucket_stripes_update ON budget_bucket_stripes;
DROP POLICY IF EXISTS tenant_isolation_budget_bucket_stripes_delete ON budget_bucket_stripes;
CREATE POLICY tenant_isolation_budget_bucket_stripes_select ON budget_bucket_stripes
    FOR SELECT
    USING ((bucket_key = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_bucket_stripes_insert ON budget_bucket_stripes
    FOR INSERT
    WITH CHECK ((bucket_key = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_bucket_stripes_update ON budget_bucket_stripes
    FOR UPDATE
    USING ((bucket_key = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id())
    WITH CHECK ((bucket_key = 'global' AND tenant_id IS NULL) OR tenant_id = mandoforge_current_tenant_id());
CREATE POLICY tenant_isolation_budget_bucket_stripes_delete ON budget_bucket_stripes
    FOR DELETE
    USING (
        (bucket_key = 'global' AND tenant_id IS NULL AND mandoforge_is_platform_admin())
        OR tenant_id = mandoforge_current_tenant_id()
    );
