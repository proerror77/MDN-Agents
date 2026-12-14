-- 0109_runtime_turns_projection.sql
-- Durable query projection table for normalized runtime adapter turns.
-- `session_events` remains the append-only source of truth; `runtime_turns`
-- provides indexed, tenant-scoped readback for UI, analytics, and audits
-- (`GET /api/sessions/{id}/runtime-turns`).

CREATE TABLE IF NOT EXISTS runtime_turns (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    profile TEXT NOT NULL,
    runtime_type TEXT NOT NULL,
    turn_id TEXT NULL,
    status TEXT NOT NULL DEFAULT 'completed' CHECK (
        status IN ('running', 'completed', 'failed', 'cancelled', 'interrupted', 'unknown')
    ),
    resume_handle JSONB NULL,
    output_schema JSONB NULL,
    output_schema_validation JSONB NULL,
    usage JSONB NULL,
    timing JSONB NULL,
    duration_ms BIGINT NULL CHECK (duration_ms IS NULL OR duration_ms >= 0),
    item_count INTEGER NOT NULL DEFAULT 0 CHECK (item_count >= 0),
    tool_call_count INTEGER NOT NULL DEFAULT 0 CHECK (tool_call_count >= 0),
    recorded_event_count INTEGER NOT NULL DEFAULT 0 CHECK (recorded_event_count >= 0),
    final_artifact_id UUID NULL REFERENCES artifacts(id) ON DELETE SET NULL,
    started_event_id UUID NULL,
    completed_event_id UUID NULL,
    started_at TIMESTAMPTZ NULL,
    completed_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'runtime_turns'

CREATE INDEX IF NOT EXISTS idx_runtime_turns_tenant_session_created
    ON runtime_turns (tenant_id, session_id, created_at ASC, id ASC);

CREATE INDEX IF NOT EXISTS idx_runtime_turns_tenant_runtime_type
    ON runtime_turns (tenant_id, runtime_type, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_runtime_turns_tenant_turn_id
    ON runtime_turns (tenant_id, session_id, turn_id)
    WHERE turn_id IS NOT NULL;

ALTER TABLE runtime_turns ENABLE ROW LEVEL SECURITY;
ALTER TABLE runtime_turns FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_runtime_turns ON runtime_turns;
CREATE POLICY tenant_isolation_runtime_turns ON runtime_turns
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
