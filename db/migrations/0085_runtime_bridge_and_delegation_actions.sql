-- 0085_runtime_bridge_and_delegation_actions.sql
-- Phase 2: Forge Scoped MCP/Tool Governance Bridge credentials, per-session action
-- idempotency ledger, tenant RLS enforcement, and zero-split-brain delegated wakeup guard.

CREATE TABLE IF NOT EXISTS runtime_bridge_tokens (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    token_hash TEXT NOT NULL UNIQUE,
    workflow_run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    workflow_step_run_id UUID NOT NULL REFERENCES workflow_step_runs(id) ON DELETE CASCADE,
    session_id UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    task_grant_id UUID NOT NULL REFERENCES task_grants(id) ON DELETE CASCADE,
    context_packet_id UUID NOT NULL REFERENCES context_packets(id) ON DELETE CASCADE,
    parent_bridge_token_id UUID NULL REFERENCES runtime_bridge_tokens(id) ON DELETE SET NULL,
    attempt_id UUID NOT NULL,
    worker_id TEXT NOT NULL,
    adapter_name TEXT NOT NULL,
    allowed_surface TEXT NOT NULL DEFAULT 'mcp_bridge',
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ NULL,
    revoked_reason TEXT NULL,
    last_used_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'runtime_bridge_tokens'

CREATE INDEX IF NOT EXISTS idx_runtime_bridge_tokens_active_step
    ON runtime_bridge_tokens (tenant_id, workflow_step_run_id, attempt_id)
    WHERE revoked_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_runtime_bridge_tokens_active_run
    ON runtime_bridge_tokens (tenant_id, workflow_run_id)
    WHERE revoked_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_runtime_bridge_tokens_expires
    ON runtime_bridge_tokens (expires_at)
    WHERE revoked_at IS NULL;

ALTER TABLE runtime_bridge_tokens ENABLE ROW LEVEL SECURITY;
ALTER TABLE runtime_bridge_tokens FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_runtime_bridge_tokens ON runtime_bridge_tokens;
CREATE POLICY tenant_isolation_runtime_bridge_tokens ON runtime_bridge_tokens
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS runtime_delegated_actions (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    workflow_run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    workflow_step_run_id UUID NOT NULL REFERENCES workflow_step_runs(id) ON DELETE CASCADE,
    session_id UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    attempt_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL,
    action_kind TEXT NOT NULL CHECK (action_kind IN ('tool', 'subgrant')),
    tool_name TEXT NOT NULL,
    tool_call_id UUID NULL REFERENCES tool_calls(id) ON DELETE SET NULL,
    approval_id UUID NULL REFERENCES approvals(id) ON DELETE SET NULL,
    status TEXT NOT NULL CHECK (
        status IN (
            'pending',
            'completed',
            'waiting_approval',
            'denied',
            'failed',
            'outcome_unknown'
        )
    ),
    response_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, session_id, idempotency_key)
);

-- tracked tenant table: 'runtime_delegated_actions'

CREATE INDEX IF NOT EXISTS idx_runtime_delegated_actions_step_status
    ON runtime_delegated_actions (tenant_id, workflow_step_run_id, status);

ALTER TABLE runtime_delegated_actions ENABLE ROW LEVEL SECURITY;
ALTER TABLE runtime_delegated_actions FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_runtime_delegated_actions ON runtime_delegated_actions;
CREATE POLICY tenant_isolation_runtime_delegated_actions ON runtime_delegated_actions
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

-- Extend session-event -> session-loop projection trigger with a zero-split-brain
-- Delegated Wakeup Guard:
-- 1. Never enqueue a native LLM session_loop_job for delegated_bridge tool results
--    or for sessions actively owned/suspended by a delegated_runtime workflow step.
-- 2. When all blocking approvals, tool_calls, and execution_jobs settle cleanly
--    (and none are outcome_unknown), re-arm the suspended waiting_approval step
--    back to 'queued' and mark workflow_runs.delegation_status = 'resumable'.
CREATE OR REPLACE FUNCTION project_session_event_to_loop_job()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    projection_reason TEXT;
    session_environment_id UUID;
    projected_high_watermark BIGINT;
    cursor_high_watermark BIGINT;
    pending_start BIGINT;
    execution_tool_result_seq BIGINT;
    delegated_step_id UUID;
    delegated_run_id UUID;
    delegated_step_status TEXT;
    delegated_run_delegation_status TEXT;
BEGIN
    IF NEW.event_type = 'tool.result'
      AND NEW.payload ->> 'origin' = 'delegated_bridge' THEN
        RETURN NEW;
    END IF;

    SELECT step.id, step.workflow_run_id, step.status, run.delegation_status
    INTO delegated_step_id, delegated_run_id, delegated_step_status, delegated_run_delegation_status
    FROM workflow_step_runs AS step
    JOIN workflow_runs AS run
      ON run.tenant_id = step.tenant_id
     AND run.id = step.workflow_run_id
    WHERE step.tenant_id = NEW.tenant_id
      AND COALESCE(step.session_id, run.primary_session_id) = NEW.session_id
      AND run.execution_strategy = 'delegated_runtime'
      AND run.status NOT IN ('completed', 'failed', 'cancelled')
      AND (
          step.status IN ('running', 'waiting_approval')
          OR (step.status = 'queued' AND run.delegation_status = 'resumable')
      )
    ORDER BY step.updated_at DESC
    LIMIT 1;

    IF FOUND THEN
        IF delegated_step_status = 'waiting_approval'
          AND NEW.event_type IN (
              'approval.approved',
              'approval.rejected',
              'approval.expired',
              'execution.completed',
              'execution.failed'
          ) THEN
            IF EXISTS (
                SELECT 1
                FROM execution_jobs
                WHERE tenant_id = NEW.tenant_id
                  AND session_id = NEW.session_id
                  AND status = 'outcome_unknown'
            ) THEN
                UPDATE workflow_runs
                SET delegation_status = 'outcome_unknown',
                    updated_at = NOW()
                WHERE tenant_id = NEW.tenant_id
                  AND id = delegated_run_id
                  AND status NOT IN ('completed', 'failed', 'cancelled');
                RETURN NEW;
            END IF;

            IF COALESCE(delegated_run_delegation_status, '') NOT IN ('cancel_requested', 'cancelled', 'outcome_unknown')
              AND NOT EXISTS (
                  SELECT 1
                  FROM approvals
                  WHERE tenant_id = NEW.tenant_id
                    AND session_id = NEW.session_id
                    AND status = 'pending'
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM tool_calls
                  WHERE tenant_id = NEW.tenant_id
                    AND session_id = NEW.session_id
                    AND status IN ('waiting_approval', 'queued', 'running')
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM execution_jobs
                  WHERE tenant_id = NEW.tenant_id
                    AND session_id = NEW.session_id
                    AND status IN ('queued', 'running', 'executing', 'finalizing', 'cancel_requested', 'outcome_unknown')
              ) THEN
                UPDATE workflow_step_runs
                SET status = 'queued',
                    claimed_by_worker = NULL,
                    claim_owner_version = 0,
                    lease_expires_at = NULL,
                    updated_at = NOW()
                WHERE tenant_id = NEW.tenant_id
                  AND id = delegated_step_id
                  AND status = 'waiting_approval'
                  AND claimed_by_worker IS NULL
                  AND claim_owner_version = 0;

                IF FOUND THEN
                    UPDATE workflow_runs
                    SET delegation_status = 'resumable',
                        updated_at = NOW()
                    WHERE tenant_id = NEW.tenant_id
                      AND id = delegated_run_id
                      AND delegation_status = 'waiting_approval'
                      AND status NOT IN ('completed', 'failed', 'cancelled');
                END IF;
            END IF;
        END IF;
        RETURN NEW;
    END IF;

    projection_reason := CASE
        WHEN NEW.event_type IN (
            'user.message',
            'user.custom_tool_result',
            'session.goal.created',
            'session.goal.updated',
            'session.goal.completed',
            'session.goal.blocked'
        ) THEN NEW.event_type
        WHEN NEW.event_type = 'tool.result'
          AND NOT EXISTS (
              SELECT 1
              FROM execution_jobs
              WHERE tenant_id = NEW.tenant_id
                AND session_id = NEW.session_id
                AND tool_call_id = NEW.actor_id
          ) THEN NEW.event_type
        WHEN NEW.event_type = 'approval.rejected' THEN 'approval rejected'
        WHEN NEW.event_type = 'execution.completed'
          AND NEW.actor_type = 'worker'
          AND NEW.actor_id IS NOT NULL
          AND NEW.payload ->> 'status' = 'completed'
          AND NEW.payload ->> 'execution_job_id' = NEW.actor_id::text
          AND EXISTS (
              SELECT 1
              FROM execution_jobs
              WHERE tenant_id = NEW.tenant_id
                AND id = NEW.actor_id
                AND session_id = NEW.session_id
                AND tool_call_id::text = NEW.payload ->> 'tool_call_id'
                AND attempt_count::text = NEW.payload ->> 'attempt_count'
                AND claim_generation::text = NEW.payload ->> 'claim_generation'
                AND status = 'completed'
          ) THEN 'approved execution completed'
        WHEN NEW.event_type = 'execution.failed'
          AND NEW.actor_type = 'worker'
          AND NEW.actor_id IS NOT NULL
          AND NEW.payload ->> 'status' = 'failed'
          AND NEW.payload ->> 'execution_job_id' = NEW.actor_id::text
          AND EXISTS (
              SELECT 1
              FROM execution_jobs
              WHERE tenant_id = NEW.tenant_id
                AND id = NEW.actor_id
                AND session_id = NEW.session_id
                AND tool_call_id::text = NEW.payload ->> 'tool_call_id'
                AND attempt_count::text = NEW.payload ->> 'attempt_count'
                AND claim_generation::text = NEW.payload ->> 'claim_generation'
                AND status = 'failed'
          ) THEN 'approved execution failed'
        ELSE NULL
    END;
    IF projection_reason IS NULL THEN
        RETURN NEW;
    END IF;

    SELECT environment_id
    INTO session_environment_id
    FROM sessions
    WHERE tenant_id = NEW.tenant_id
      AND id = NEW.session_id
      AND status NOT IN ('terminated', 'failed');
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;

    -- Do not advance a session cursor past a result whose execution has not
    -- reached its durable completion boundary. The matching completion event
    -- releases the whole deferred range in one enqueue.
    IF EXISTS (
        SELECT 1
        FROM session_events AS hidden_result
        JOIN execution_jobs AS hidden_job
          ON hidden_job.tenant_id = hidden_result.tenant_id
         AND hidden_job.session_id = hidden_result.session_id
         AND hidden_job.tool_call_id = hidden_result.actor_id
        WHERE hidden_result.tenant_id = NEW.tenant_id
          AND hidden_result.session_id = NEW.session_id
          AND hidden_result.event_type = 'tool.result'
          AND hidden_result.seq <= NEW.seq
          AND (
              hidden_job.status <> 'completed'
              OR NOT EXISTS (
                  SELECT 1
                  FROM session_events AS completion
                  WHERE completion.tenant_id = hidden_job.tenant_id
                    AND completion.session_id = hidden_job.session_id
                    AND completion.event_type = 'execution.completed'
                    AND completion.actor_type = 'worker'
                    AND completion.actor_id = hidden_job.id
                    AND completion.payload ->> 'status' = 'completed'
                    AND completion.payload ->> 'execution_job_id' = hidden_job.id::text
                    AND completion.payload ->> 'tool_call_id' = hidden_job.tool_call_id::text
                    AND completion.payload ->> 'attempt_count' = hidden_job.attempt_count::text
                    AND completion.payload ->> 'claim_generation' = hidden_job.claim_generation::text
              )
          )
    ) THEN
        RETURN NEW;
    END IF;

    SELECT MAX(GREATEST(
        COALESCE(processed_event_seq, 0),
        CASE
            WHEN status IN ('queued', 'running') THEN COALESCE(pending_event_seq_end, 0)
            ELSE 0
        END
    ))
    INTO projected_high_watermark
    FROM session_loop_jobs
    WHERE tenant_id = NEW.tenant_id
      AND session_id = NEW.session_id;

    cursor_high_watermark := projected_high_watermark;

    IF cursor_high_watermark IS NULL OR cursor_high_watermark = 0 THEN
        SELECT MAX(seq)
        INTO cursor_high_watermark
        FROM session_events
        WHERE tenant_id = NEW.tenant_id
          AND session_id = NEW.session_id
          AND seq < NEW.seq;
    END IF;

    pending_start := COALESCE(cursor_high_watermark, 0) + 1;
    IF pending_start > NEW.seq THEN
        pending_start := NULL;
    END IF;

    IF NEW.event_type = 'execution.completed' THEN
        SELECT MIN(result.seq)
        INTO execution_tool_result_seq
        FROM session_events AS result
        JOIN execution_jobs AS completed_job
          ON completed_job.tenant_id = result.tenant_id
         AND completed_job.session_id = result.session_id
         AND completed_job.tool_call_id = result.actor_id
        WHERE result.tenant_id = NEW.tenant_id
          AND result.session_id = NEW.session_id
          AND result.event_type = 'tool.result'
          AND result.seq > COALESCE(projected_high_watermark, 0)
          AND result.seq < NEW.seq
          AND completed_job.status = 'completed'
          AND (
              completed_job.id = NEW.actor_id
              OR EXISTS (
                  SELECT 1
                  FROM session_events AS completion
                  WHERE completion.tenant_id = completed_job.tenant_id
                    AND completion.session_id = completed_job.session_id
                    AND completion.event_type = 'execution.completed'
                    AND completion.actor_type = 'worker'
                    AND completion.actor_id = completed_job.id
                    AND completion.payload ->> 'status' = 'completed'
                    AND completion.payload ->> 'execution_job_id' = completed_job.id::text
                    AND completion.payload ->> 'tool_call_id' = completed_job.tool_call_id::text
                    AND completion.payload ->> 'attempt_count' = completed_job.attempt_count::text
                    AND completion.payload ->> 'claim_generation' = completed_job.claim_generation::text
                    AND completion.seq > result.seq
                    AND completion.seq < NEW.seq
              )
          );

        IF execution_tool_result_seq IS NOT NULL
          AND (pending_start IS NULL OR execution_tool_result_seq < pending_start) THEN
            pending_start := execution_tool_result_seq;
            cursor_high_watermark := execution_tool_result_seq - 1;
        END IF;
    END IF;

    INSERT INTO session_loop_jobs (
        id,
        tenant_id,
        session_id,
        environment_id,
        status,
        trigger_event_id,
        pending_event_seq_start,
        pending_event_seq_end,
        processed_event_seq,
        reason,
        enqueued_at,
        attempt_count,
        max_attempts
    )
    VALUES (
        gen_random_uuid(),
        NEW.tenant_id,
        NEW.session_id,
        session_environment_id,
        'queued',
        NEW.id,
        pending_start,
        NEW.seq,
        cursor_high_watermark,
        projection_reason,
        NOW(),
        0,
        3
    )
    ON CONFLICT (tenant_id, session_id)
    WHERE status = 'queued'
    DO UPDATE SET
        trigger_event_id = EXCLUDED.trigger_event_id,
        pending_event_seq_start = COALESCE(
            session_loop_jobs.pending_event_seq_start,
            EXCLUDED.pending_event_seq_start
        ),
        pending_event_seq_end = NULLIF(GREATEST(
            COALESCE(session_loop_jobs.pending_event_seq_end, 0),
            COALESCE(EXCLUDED.pending_event_seq_end, 0)
        ), 0),
        reason = EXCLUDED.reason;

    RETURN NEW;
END;
$$;
