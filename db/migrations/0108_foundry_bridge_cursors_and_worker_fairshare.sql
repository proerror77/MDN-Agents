-- 0108_foundry_bridge_cursors_and_worker_fairshare.sql
-- Wave 2 A4:
-- 1. Durable tenant-scoped Foundry bridge event ingestion cursors & pre-LLM
--    deterministic triage state (FORCE ROW LEVEL SECURITY).
-- 2. Worker fair-share scheduling priority & bulkhead indexes on
--    execution_jobs and session_loop_jobs.

CREATE TABLE IF NOT EXISTS foundry_bridge_cursors (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    mcp_server_id UUID NOT NULL REFERENCES mcp_servers(id) ON DELETE CASCADE,
    stream_kind TEXT NOT NULL CHECK (
        stream_kind IN ('inbound_listeners', 'subscribe_changes', 'watch_machinery_process')
    ),
    stream_key TEXT NOT NULL CHECK (char_length(trim(stream_key)) BETWEEN 1 AND 256),
    session_id UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    cursor_value TEXT NOT NULL DEFAULT '' CHECK (char_length(cursor_value) <= 4096),
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    last_event_id TEXT NULL CHECK (last_event_id IS NULL OR char_length(last_event_id) <= 256),
    last_event_digest TEXT NULL CHECK (last_event_digest IS NULL OR char_length(last_event_digest) <= 128),
    last_triage_verdict TEXT NULL CHECK (
        last_triage_verdict IS NULL
        OR last_triage_verdict IN (
            'dispatch',
            'dropped_allowlist',
            'dropped_predicate',
            'dropped_duplicate',
            'dropped_unchanged',
            'dropped_cooldown',
            'dropped_priority'
        )
    ),
    dispatched_count BIGINT NOT NULL DEFAULT 0 CHECK (dispatched_count >= 0),
    dropped_count BIGINT NOT NULL DEFAULT 0 CHECK (dropped_count >= 0),
    last_accepted_at TIMESTAMPTZ NULL,
    last_polled_at TIMESTAMPTZ NULL,
    triage_state JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_foundry_bridge_cursors_stream
        UNIQUE (tenant_id, mcp_server_id, stream_kind, stream_key, session_id)
);

-- tracked tenant table: 'foundry_bridge_cursors'

CREATE INDEX IF NOT EXISTS idx_foundry_bridge_cursors_tenant_server_stream
    ON foundry_bridge_cursors (tenant_id, mcp_server_id, stream_kind, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_foundry_bridge_cursors_tenant_session
    ON foundry_bridge_cursors (tenant_id, session_id, updated_at DESC);

ALTER TABLE foundry_bridge_cursors ENABLE ROW LEVEL SECURITY;
ALTER TABLE foundry_bridge_cursors FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_foundry_bridge_cursors ON foundry_bridge_cursors;
CREATE POLICY tenant_isolation_foundry_bridge_cursors ON foundry_bridge_cursors
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

ALTER TABLE execution_jobs
    ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;

ALTER TABLE session_loop_jobs
    ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_execution_jobs_tenant_fairshare_queued
    ON execution_jobs (tenant_id, priority DESC, enqueued_at ASC)
    WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS idx_execution_jobs_tenant_inflight
    ON execution_jobs (tenant_id, status, lease_expires_at)
    WHERE status IN ('running', 'executing', 'finalizing', 'cancel_requested');

CREATE INDEX IF NOT EXISTS idx_session_loop_jobs_tenant_fairshare_queued
    ON session_loop_jobs (tenant_id, priority DESC, enqueued_at ASC)
    WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS idx_session_loop_jobs_tenant_inflight
    ON session_loop_jobs (tenant_id, status, lease_expires_at)
    WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_session_events_tenant_event_type_created
    ON session_events (tenant_id, event_type, created_at DESC);
