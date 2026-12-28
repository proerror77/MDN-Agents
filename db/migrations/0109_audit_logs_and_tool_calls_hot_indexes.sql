-- Composite indexes for hot tenant-scoped audit_logs and tool_calls scans (scheduler due-runs,
-- provider policy gate freshness, rollout controller binding, and usage summaries).
CREATE INDEX IF NOT EXISTS idx_audit_logs_tenant_created_at
    ON audit_logs (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_audit_logs_tenant_action_created_at
    ON audit_logs (tenant_id, action, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_tool_calls_tenant_created_at
    ON tool_calls (tenant_id, created_at DESC, id DESC);
