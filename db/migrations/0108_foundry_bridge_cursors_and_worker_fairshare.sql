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

ALTER TABLE execution_jobs
    ADD COLUMN IF NOT EXISTS active_runner_token UUID NULL;

ALTER TABLE session_loop_jobs
    ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;

ALTER TABLE session_loop_jobs
    ADD COLUMN IF NOT EXISTS active_runner_token UUID NULL;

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

-- Non-tenant-scoped global admission slot tracker: stores ONLY opaque md5 slot keys,
-- queue_kind, and lease_expires_at (zero tenant IDs or row payloads) so global_max_in_flight
-- is counted accurately across all tenants even under FORCE ROW LEVEL SECURITY + NOBYPASSRLS.
CREATE TABLE IF NOT EXISTS worker_global_inflight_slots (
    slot_key TEXT PRIMARY KEY,
    queue_kind TEXT NOT NULL CHECK (queue_kind IN ('execution', 'session_loop')),
    lease_expires_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_worker_global_inflight_slots_kind_lease
    ON worker_global_inflight_slots (queue_kind, lease_expires_at);

CREATE OR REPLACE FUNCTION sync_execution_job_global_inflight_slot()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_key TEXT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM worker_global_inflight_slots
        WHERE slot_key = md5('execution:' || OLD.id::text);
        RETURN OLD;
    END IF;
    v_key := md5('execution:' || NEW.id::text);
    IF NEW.status IN ('running', 'executing', 'finalizing', 'cancel_requested') THEN
        INSERT INTO worker_global_inflight_slots (slot_key, queue_kind, lease_expires_at)
        VALUES (v_key, 'execution', NEW.lease_expires_at)
        ON CONFLICT (slot_key) DO UPDATE
            SET lease_expires_at = EXCLUDED.lease_expires_at;
    ELSE
        DELETE FROM worker_global_inflight_slots WHERE slot_key = v_key;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION clear_execution_jobs_global_inflight_slots()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
BEGIN
    DELETE FROM worker_global_inflight_slots WHERE queue_kind = 'execution';
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_execution_jobs_global_inflight_slot ON execution_jobs;
CREATE TRIGGER trg_execution_jobs_global_inflight_slot
    AFTER INSERT OR UPDATE OF status, lease_expires_at OR DELETE ON execution_jobs
    FOR EACH ROW
    EXECUTE FUNCTION sync_execution_job_global_inflight_slot();

DROP TRIGGER IF EXISTS trg_execution_jobs_truncate_global_inflight_slots ON execution_jobs;
CREATE TRIGGER trg_execution_jobs_truncate_global_inflight_slots
    AFTER TRUNCATE ON execution_jobs
    FOR EACH STATEMENT
    EXECUTE FUNCTION clear_execution_jobs_global_inflight_slots();

CREATE OR REPLACE FUNCTION sync_session_loop_job_global_inflight_slot()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_key TEXT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM worker_global_inflight_slots
        WHERE slot_key = md5('session_loop:' || OLD.id::text);
        RETURN OLD;
    END IF;
    v_key := md5('session_loop:' || NEW.id::text);
    IF NEW.status = 'running' THEN
        INSERT INTO worker_global_inflight_slots (slot_key, queue_kind, lease_expires_at)
        VALUES (v_key, 'session_loop', NEW.lease_expires_at)
        ON CONFLICT (slot_key) DO UPDATE
            SET lease_expires_at = EXCLUDED.lease_expires_at;
    ELSE
        DELETE FROM worker_global_inflight_slots WHERE slot_key = v_key;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION clear_session_loop_jobs_global_inflight_slots()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
BEGIN
    DELETE FROM worker_global_inflight_slots WHERE queue_kind = 'session_loop';
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_session_loop_jobs_global_inflight_slot ON session_loop_jobs;
CREATE TRIGGER trg_session_loop_jobs_global_inflight_slot
    AFTER INSERT OR UPDATE OF status, lease_expires_at OR DELETE ON session_loop_jobs
    FOR EACH ROW
    EXECUTE FUNCTION sync_session_loop_job_global_inflight_slot();

DROP TRIGGER IF EXISTS trg_session_loop_jobs_truncate_global_inflight_slots ON session_loop_jobs;
CREATE TRIGGER trg_session_loop_jobs_truncate_global_inflight_slots
    AFTER TRUNCATE ON session_loop_jobs
    FOR EACH STATEMENT
    EXECUTE FUNCTION clear_session_loop_jobs_global_inflight_slots();

CREATE OR REPLACE FUNCTION mandoforge_global_inflight_count(
    p_queue_kind TEXT,
    p_exclude_job_id UUID DEFAULT NULL
)
RETURNS BIGINT
LANGUAGE SQL
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT COUNT(*)::BIGINT
    FROM worker_global_inflight_slots
    WHERE queue_kind = p_queue_kind
      AND (lease_expires_at IS NULL OR lease_expires_at > now())
      AND (p_exclude_job_id IS NULL OR slot_key <> md5(p_queue_kind || ':' || p_exclude_job_id::text))
$$;

INSERT INTO worker_global_inflight_slots (slot_key, queue_kind, lease_expires_at)
SELECT md5('execution:' || id::text), 'execution', lease_expires_at
FROM execution_jobs
WHERE status IN ('running', 'executing', 'finalizing', 'cancel_requested')
  AND (lease_expires_at IS NULL OR lease_expires_at > now())
ON CONFLICT (slot_key) DO UPDATE
    SET lease_expires_at = EXCLUDED.lease_expires_at;

INSERT INTO worker_global_inflight_slots (slot_key, queue_kind, lease_expires_at)
SELECT md5('session_loop:' || id::text), 'session_loop', lease_expires_at
FROM session_loop_jobs
WHERE status = 'running'
  AND (lease_expires_at IS NULL OR lease_expires_at > now())
ON CONFLICT (slot_key) DO UPDATE
    SET lease_expires_at = EXCLUDED.lease_expires_at;
