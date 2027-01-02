-- Interrupted work survives the handler, the worker lease and local settlement.
-- Preserve the creator across publication. A stop can activate a creating turn
-- or a current published one, never a superseded reference on another step.
CREATE TABLE workflow_turn_interrupts (
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    workflow_run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    workflow_step_run_id UUID REFERENCES workflow_step_runs(id) ON DELETE CASCADE,
    -- Cancellation already owns the run lock. Inserting this target must not
    -- take a session FK lock against a session writer waiting for the run.
    session_id UUID,
    attempt_id UUID,
    external_run_ref TEXT NOT NULL CHECK (btrim(external_run_ref) <> ''),
    phase TEXT NOT NULL DEFAULT 'pending' CHECK (phase IN ('creating','published','pending')),
    confirmed BOOLEAN NOT NULL DEFAULT false,
    claim_id UUID,
    claim_expires_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, workflow_run_id, external_run_ref),
    CHECK ((claim_id IS NULL) = (claim_expires_at IS NULL)),
    CHECK ((workflow_step_run_id IS NULL) = (session_id IS NULL)),
    CHECK (workflow_step_run_id IS NOT NULL OR (attempt_id IS NULL AND phase='pending')),
    CHECK (phase='pending' OR (NOT confirmed AND claim_id IS NULL)),
    CHECK (NOT confirmed OR claim_id IS NULL)
);

ALTER TABLE workflow_turn_interrupts ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_turn_interrupts FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_workflow_turn_interrupts ON workflow_turn_interrupts
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

-- Before 0117 the claim could copy either half of the run summary onto a
-- different step. Do not dispatch an ambiguous conversation. Only a provider
-- create receipt or a step/attempt-bound adapter event can establish ownership.
-- A worker parking event after that attempt's dispatch can recover a lost mark.
WITH parallel_runs AS (
    SELECT r.tenant_id, r.id
    FROM workflow_runs r JOIN workflow_step_runs s
      ON s.tenant_id=r.tenant_id AND s.workflow_run_id=r.id
    WHERE r.status IN ('queued','running','requires_action')
      AND COALESCE(r.delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')
      AND (r.execution_strategy='delegated_runtime' OR s.step_type='delegated_runtime')
    GROUP BY r.tenant_id,r.id HAVING count(*)>1
), evidence AS (
    SELECT s.tenant_id,s.id,s.status,s.external_run_ref,s.runtime_event_cursor,
           s.active_attempt_id,s.resume_after_event_seq,s.started_at,
           COALESCE(s.resume_after_event_seq,park.watermark) AS marker,
           EXISTS (
               SELECT FROM codex_app_server_runs c
               WHERE r.runtime_adapter='codex_app_server' AND c.tenant_id=s.tenant_id
                 AND c.operation='delegated_runtime.turn.create'
                 AND c.request #>> '{metadata,workflow_run_id}'=r.id::text
                 AND c.request #>> '{metadata,workflow_step_run_id}'=s.id::text
                 AND c.request #>> '{metadata,attempt_id}'=s.active_attempt_id::text
                 AND c.thread_id || ':' || c.turn_id=s.external_run_ref
           ) AS created,
           EXISTS (
               SELECT FROM session_events e
               WHERE e.tenant_id=s.tenant_id AND e.session_id=COALESCE(s.session_id,r.primary_session_id)
                 AND e.actor_type='runtime_adapter' AND e.actor_id=s.id
                 AND e.payload->>'attempt_id'=s.active_attempt_id::text
                 AND e.payload->>'external_run_ref'=s.external_run_ref
                 AND e.payload->>'runtime_event_cursor' IS NOT DISTINCT FROM s.runtime_event_cursor
           ) AS adapter_pair,
           s.output_payload->'delegated_runtime' AS out
    FROM parallel_runs p
    JOIN workflow_runs r ON r.tenant_id=p.tenant_id AND r.id=p.id
    JOIN workflow_step_runs s ON s.tenant_id=r.tenant_id AND s.workflow_run_id=r.id
    LEFT JOIN LATERAL (
        SELECT min((e.payload->>'resume_after_event_seq')::bigint) AS watermark
        FROM session_events e
        WHERE e.tenant_id=s.tenant_id AND e.session_id=COALESCE(s.session_id,r.primary_session_id)
          AND e.actor_type='worker' AND e.actor_id=s.id
          AND e.event_type='workflow.delegated_runtime.waiting_approval'
          AND e.payload->>'workflow_run_id'=r.id::text AND e.payload->>'workflow_step_run_id'=s.id::text
          AND e.payload->>'resume_after_event_seq' ~ '^[0-9]{1,18}$'
          AND e.seq > (SELECT max(d.seq) FROM session_events d
                       WHERE d.tenant_id=e.tenant_id AND d.session_id=e.session_id
                         AND d.actor_type='worker' AND d.actor_id=s.id
                         AND d.event_type='workflow.delegated_runtime.dispatch_requested'
                         AND d.payload->>'attempt_id'=s.active_attempt_id::text)
    ) park ON s.status='queued' AND s.resume_after_event_seq IS NULL
    WHERE (r.execution_strategy='delegated_runtime' OR s.step_type='delegated_runtime')
      AND s.status IN ('queued','scheduled','waiting_approval','running','requires_action')
), checked AS (
    SELECT *, (created OR adapter_pair) AS owned,
        (adapter_pair OR (created AND (runtime_event_cursor='turn.created' OR
            (out->>'external_run_ref'=external_run_ref AND out->>'runtime_event_cursor'=runtime_event_cursor
             AND out #>> '{poll,turn_id}'=split_part(external_run_ref,':',2)
             AND runtime_event_cursor='turn.poll:' || (out #>> '{poll,status}'))))) IS TRUE AS cursor_owned,
        (status IN ('queued','scheduled') AND started_at IS NULL AND active_attempt_id IS NULL AND marker IS NULL) AS fresh
    FROM evidence
), decisions AS (
    SELECT *, NOT fresh AND (NOT owned OR (status='queued' AND marker IS NULL)) AS hold
    FROM checked
)
UPDATE workflow_step_runs s
SET status=CASE WHEN d.hold THEN 'requires_action' ELSE s.status END,
    external_run_ref=CASE WHEN d.owned AND NOT d.fresh THEN d.external_run_ref END,
    runtime_event_cursor=CASE WHEN d.cursor_owned AND NOT d.fresh THEN d.runtime_event_cursor END,
    resume_after_event_seq=d.marker,
    claimed_by_worker=CASE WHEN d.hold THEN NULL ELSE s.claimed_by_worker END,
    claim_owner_version=CASE WHEN d.hold THEN 0 ELSE s.claim_owner_version END,
    lease_expires_at=CASE WHEN d.hold THEN NULL ELSE s.lease_expires_at END,
    output_payload=CASE WHEN d.hold THEN s.output_payload || '{"reconciliation_required":"unverified_delegated_turn"}'::jsonb ELSE s.output_payload END,
    updated_at=clock_timestamp()
FROM decisions d
WHERE s.tenant_id=d.tenant_id AND s.id=d.id AND
    (d.hold OR d.marker IS DISTINCT FROM s.resume_after_event_seq
     OR (s.external_run_ref IS NOT NULL AND (NOT d.owned OR d.fresh))
     OR (s.runtime_event_cursor IS NOT NULL AND (NOT d.cursor_owned OR d.fresh)));

-- A pre-upgrade operator could commit cancellation and exit before delivery.
-- Recover only exact step/attempt creations with current, nonterminal evidence.
-- A local cancellation alone proves neither delivery nor a pending remote turn.
WITH receipts AS (
    SELECT s.tenant_id,s.workflow_run_id,s.id,COALESCE(s.session_id,r.primary_session_id) AS session_id,
           s.active_attempt_id,s.external_run_ref,
           (r.status IN ('cancelled','canceled','failed','skipped') OR
             COALESCE(r.delegation_status,'') IN ('cancel_requested','cancelled','canceled','outcome_unknown')) AS stopped,
           (s.status IN ('running','waiting_approval')
            OR s.runtime_event_cursor IN ('turn.created','turn.resumed','turn.poll:running','turn.resume_poll:running')
            OR c.response->>'status' IN ('created','queued','pending','submitted','running','in_progress')) AS pending,
           (c.response->>'status' IN ('interrupted','cancelled','canceled','completed','failed')
            OR (s.output_payload #>> '{delegated_runtime,external_run_ref}'=s.external_run_ref
                AND (s.output_payload #>> '{delegated_runtime,cancel_acknowledged}'='true'
                     OR s.output_payload #>> '{delegated_runtime,poll,status}'
                         IN ('interrupted','cancelled','canceled','completed','failed')))
            OR EXISTS (SELECT FROM codex_app_server_runs p
                WHERE p.tenant_id=c.tenant_id AND p.operation='delegated_runtime.turn.poll'
                  AND p.thread_id=c.thread_id AND p.turn_id=c.turn_id AND p.created_at>=c.created_at
                  AND p.response->>'status' IN ('interrupted','cancelled','canceled','completed','failed'))
            OR EXISTS (SELECT FROM audit_logs a
                WHERE a.tenant_id=s.tenant_id AND a.resource_id=r.id
                  AND a.action IN ('workflow.run.cancelled','workflow.run.cancel_requested')
                  AND a.details->>'external_run_ref'=s.external_run_ref
                  AND a.details->>'remote_interrupt_state' IN ('interrupted','cancelled','canceled','completed','failed'))
            OR EXISTS (SELECT FROM session_events e
                WHERE e.tenant_id=s.tenant_id AND e.session_id=r.primary_session_id AND e.actor_id=r.id
                  AND e.event_type IN ('workflow.run.cancelled','workflow.run.cancel_requested')
                  AND e.payload->>'external_run_ref'=s.external_run_ref
                  AND e.payload->>'remote_interrupt_state' IN ('interrupted','cancelled','canceled','completed','failed'))
           ) IS TRUE AS settled
    FROM workflow_runs r
    JOIN workflow_step_runs s ON s.tenant_id=r.tenant_id AND s.workflow_run_id=r.id
    JOIN codex_app_server_runs c ON c.tenant_id=s.tenant_id
        AND c.operation='delegated_runtime.turn.create'
        AND c.request #>> '{metadata,workflow_run_id}'=r.id::text
        AND c.request #>> '{metadata,workflow_step_run_id}'=s.id::text
        AND c.request #>> '{metadata,attempt_id}'=s.active_attempt_id::text
        AND c.thread_id || ':' || c.turn_id=s.external_run_ref
    WHERE r.runtime_adapter='codex_app_server'
      AND (r.execution_strategy='delegated_runtime' OR s.step_type='delegated_runtime')
      AND s.status IN ('running','waiting_approval','queued','requires_action','cancelled','canceled')
), targets AS (
    SELECT tenant_id,workflow_run_id,external_run_ref,stopped,
           count(DISTINCT id)=1 AS unique_owner,
           (array_agg(id))[1] AS step_id,(array_agg(session_id))[1] AS session_id,
           (array_agg(active_attempt_id))[1] AS attempt_id,
           bool_or(pending) AS pending,bool_or(settled) AS settled
    FROM receipts GROUP BY tenant_id,workflow_run_id,external_run_ref,stopped
)
INSERT INTO workflow_turn_interrupts
    (tenant_id,workflow_run_id,external_run_ref,workflow_step_run_id,session_id,attempt_id,phase,confirmed)
SELECT tenant_id,workflow_run_id,external_run_ref,
       CASE WHEN unique_owner THEN step_id END, CASE WHEN unique_owner THEN session_id END,
       CASE WHEN unique_owner THEN attempt_id END,
       CASE WHEN stopped THEN 'pending' ELSE 'published' END, stopped AND settled
FROM targets WHERE (stopped AND (pending OR settled)) OR (NOT stopped AND unique_owner AND NOT settled);

-- The run lock orders cancellation with registration. A published turn remains
-- attributable to its original creator regardless of poll attempts or UUID order.
CREATE FUNCTION capture_workflow_turn_interrupts() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    UPDATE workflow_turn_interrupts t SET phase='pending'
    WHERE t.tenant_id=NEW.tenant_id AND t.workflow_run_id=NEW.id
      AND (t.phase='creating' OR (t.phase='published' AND EXISTS (
          SELECT FROM workflow_step_runs s WHERE s.tenant_id=t.tenant_id
            AND s.workflow_run_id=t.workflow_run_id AND s.id=t.workflow_step_run_id
            AND s.external_run_ref=t.external_run_ref
            AND s.status NOT IN ('completed','failed','cancelled','canceled','skipped'))));

    -- Without trusted creation evidence a shared reference still gets one
    -- transport target but no step-scoped retry or session-visible audit.
    INSERT INTO workflow_turn_interrupts
        (tenant_id,workflow_run_id,workflow_step_run_id,session_id,attempt_id,external_run_ref)
    SELECT NEW.tenant_id,NEW.id,
        CASE WHEN count(*)=1 THEN (array_agg(s.id))[1] END,
        CASE WHEN count(*)=1 THEN COALESCE((array_agg(s.session_id))[1],NEW.primary_session_id) END,
        CASE WHEN count(*)=1 THEN (array_agg(s.active_attempt_id))[1] END,s.external_run_ref
    FROM workflow_step_runs s
    WHERE s.tenant_id=NEW.tenant_id AND s.workflow_run_id=NEW.id
      AND (NEW.execution_strategy='delegated_runtime' OR s.step_type='delegated_runtime')
      AND s.status NOT IN ('completed','failed','cancelled','canceled','skipped')
      AND btrim(s.external_run_ref)<>''
    GROUP BY s.external_run_ref
    ON CONFLICT (tenant_id,workflow_run_id,external_run_ref) DO NOTHING;
    RETURN NEW;
END;
$$;
CREATE TRIGGER workflow_turn_stop AFTER UPDATE OF status,delegation_status ON workflow_runs
FOR EACH ROW WHEN (
    NEW.runtime_adapter='codex_app_server' AND (
       (NEW.status IN ('completed','failed','cancelled','canceled','skipped')
          AND OLD.status NOT IN ('completed','failed','cancelled','canceled','skipped'))
       OR (NEW.delegation_status IN ('outcome_unknown','cancel_requested','cancelled','canceled')
           AND COALESCE(OLD.delegation_status,'') NOT IN ('outcome_unknown','cancel_requested','cancelled','canceled'))
    )
) EXECUTE FUNCTION capture_workflow_turn_interrupts();

-- The evidence event is appended before execution commits. Only the owned
-- job transition is authoritative. Capture siblings in this transaction,
-- then allow the execution worker to reconcile after commit.
CREATE FUNCTION delegated_runs_for_execution(
    target_tenant UUID, target_session UUID, target_approval UUID, target_call UUID
) RETURNS SETOF UUID LANGUAGE sql STABLE AS $$
    SELECT DISTINCT r.id FROM workflow_step_runs s JOIN workflow_runs r
      ON r.tenant_id=s.tenant_id AND r.id=s.workflow_run_id
    WHERE s.tenant_id=target_tenant AND COALESCE(s.session_id,r.primary_session_id)=target_session
      AND (s.step_type='delegated_runtime' OR r.execution_strategy='delegated_runtime')
      AND s.status IN ('running','waiting_approval','queued','requires_action')
      AND s.approval_ids ? target_approval::text AND s.tool_call_ids ? target_call::text;
$$;

CREATE FUNCTION stop_delegation_on_execution_unknown() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    UPDATE workflow_runs r SET delegation_status='outcome_unknown',updated_at=now()
    WHERE r.tenant_id=NEW.tenant_id AND r.status IN ('queued','running','requires_action')
      AND COALESCE(r.delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')
      AND r.id IN (SELECT * FROM delegated_runs_for_execution(
          NEW.tenant_id,NEW.session_id,NEW.approval_id,NEW.tool_call_id));
    RETURN NEW;
END;
$$;
CREATE TRIGGER delegated_execution_unknown AFTER UPDATE OF status ON execution_jobs
FOR EACH ROW WHEN (NEW.status='outcome_unknown' AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION stop_delegation_on_execution_unknown();

-- A sibling's latest report cannot close this input window or identify a resume.
-- A delegated adapter accepts inputs before its next claim or while waiting for approval.
-- A running adapter can finish without another turn, so it cannot acknowledge new input.
CREATE OR REPLACE FUNCTION session_interaction_owner(target_tenant UUID, target_session UUID)
RETURNS TEXT LANGUAGE sql STABLE AS $$
    WITH owners AS (
        SELECT r.status AS run_status, r.delegation_status, r.runtime_adapter,
               s.id AS step_id, s.status AS step_status, s.claimed_by_worker,
               (s.status='waiting_approval' OR s.resume_after_event_seq IS NOT NULL) AS reserved
        FROM workflow_runs r LEFT JOIN workflow_step_runs s
          ON s.tenant_id = r.tenant_id AND s.workflow_run_id = r.id
         AND COALESCE(s.session_id, r.primary_session_id) = target_session
        WHERE r.tenant_id = target_tenant
          AND ((r.execution_strategy = 'delegated_runtime' AND (r.primary_session_id = target_session OR s.id IS NOT NULL))
               OR (s.step_type = 'delegated_runtime' AND (
                    s.status NOT IN ('completed','failed','skipped')
                    OR r.status IN ('failed','cancelled','canceled','skipped')
                    OR (r.status <> 'completed' AND r.delegation_status IN ('cancel_requested','cancelled','canceled','outcome_unknown')))))
    ), windows AS (
        SELECT *, run_status IN ('queued','running','requires_action')
             AND COALESCE(delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown') AS live,
             step_status IN ('queued','scheduled','waiting_approval') AND claimed_by_worker IS NULL AS accepts
        FROM owners
    ), candidates AS (
        SELECT * FROM windows WHERE accepts
          AND (reserved OR NOT EXISTS (SELECT FROM windows WHERE accepts AND reserved))
    )
    SELECT CASE
        WHEN NOT EXISTS (SELECT FROM windows) THEN 'native'
        WHEN EXISTS (SELECT FROM windows WHERE NOT live
                     OR step_status IN ('running','requires_action','cancelled','canceled')
                     OR (step_status='waiting_approval' AND claimed_by_worker IS NOT NULL)) THEN 'busy'
        WHEN count(*)=1 THEN COALESCE('delegated:' || NULLIF(min(runtime_adapter),'') || ':' || min(step_id::text), 'busy')
        ELSE 'busy'
    END FROM candidates;
$$;

CREATE OR REPLACE FUNCTION project_session_event_to_loop_job()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    projection_reason TEXT;
    session_environment_id UUID;
    session_status TEXT;
    projected_high_watermark BIGINT;
    cursor_high_watermark BIGINT;
    pending_start BIGINT;
    execution_tool_result_seq BIGINT;
    delegated_step_id UUID;
    delegated_run_id UUID;
    delegated_step_status TEXT;
    delegated_owners BIGINT;
    delegated_run_delegation_status TEXT;
    delegated_run_status TEXT;
BEGIN
    -- A business interaction does not claim a delegated session or resolve an approval.
    IF NEW.event_type = 'session.interaction.applied'
        AND session_interaction_owner(NEW.tenant_id, NEW.session_id) <> 'native' THEN
        RETURN NEW;
    END IF;

    -- Never project delegated_bridge results or synthetic internal complete_task
    -- control-tool results back into the native session loop.
    IF NEW.event_type = 'tool.result'
      AND (
          NEW.payload ->> 'origin' = 'delegated_bridge'
          OR LOWER(COALESCE(NEW.payload ->> 'tool', '')) = 'complete_task'
      ) THEN
        RETURN NEW;
    END IF;

    SELECT step.id, step.workflow_run_id, step.status, run.status, run.delegation_status, count(*) OVER ()
    INTO delegated_step_id, delegated_run_id, delegated_step_status, delegated_run_status, delegated_run_delegation_status, delegated_owners
    FROM workflow_step_runs AS step
    JOIN workflow_runs AS run
      ON run.tenant_id = step.tenant_id
     AND run.id = step.workflow_run_id
    WHERE step.tenant_id = NEW.tenant_id
      AND COALESCE(step.session_id, run.primary_session_id) = NEW.session_id
      AND (run.execution_strategy = 'delegated_runtime' OR step.step_type = 'delegated_runtime')
      AND (step.status IN ('running','waiting_approval','cancelled','canceled')
           OR (step.status = 'queued' AND step.resume_after_event_seq IS NOT NULL)
           OR (step.status='requires_action' AND step.output_payload->>'reconciliation_required'='unverified_delegated_turn')
           OR run.status IN ('cancelled','canceled','failed','skipped')
           OR (run.status<>'completed' AND run.delegation_status IN ('cancel_requested','cancelled','canceled'))
           OR (run.status<>'completed' AND run.delegation_status='outcome_unknown'
               AND (step.status<>'requires_action' OR step.lease_expires_at IS NOT NULL)))
    LIMIT 1;

    IF FOUND THEN
        -- Never choose between multiple owners or project a stopped step as native.
        IF delegated_owners <> 1 OR delegated_step_status IN ('cancelled','canceled','requires_action')
           OR delegated_run_status NOT IN ('queued','running','requires_action')
           OR delegated_run_delegation_status IN ('cancel_requested','cancelled','canceled','outcome_unknown') THEN
            RETURN NEW;
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM sessions
            WHERE tenant_id = NEW.tenant_id AND id = NEW.session_id
              AND status NOT IN ('terminated', 'failed')
        ) THEN
            RETURN NEW;
        END IF;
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
                FROM execution_jobs j
                JOIN workflow_step_runs owner ON owner.tenant_id=j.tenant_id AND owner.id=delegated_step_id
                WHERE j.tenant_id = NEW.tenant_id AND j.session_id = NEW.session_id
                  AND j.status = 'outcome_unknown'
                  AND owner.approval_ids ? j.approval_id::text AND owner.tool_call_ids ? j.tool_call_id::text
            ) THEN
                UPDATE workflow_runs
                SET delegation_status = 'outcome_unknown',
                    updated_at = NOW()
                WHERE tenant_id = NEW.tenant_id
                  AND id = delegated_run_id
                  AND status IN ('queued','running','requires_action')
                  AND COALESCE(delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown');
                RETURN NEW;
            END IF;

            IF COALESCE(delegated_run_delegation_status, '') NOT IN ('cancel_requested', 'cancelled', 'canceled', 'outcome_unknown')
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
                -- Cancellation and the worker requeue also lock the run before the step.
                PERFORM 1 FROM workflow_runs
                WHERE tenant_id = NEW.tenant_id AND id = delegated_run_id
                  AND status IN ('queued', 'running', 'requires_action')
                  AND COALESCE(delegation_status, '') NOT IN ('cancel_requested', 'cancelled', 'canceled', 'outcome_unknown')
                FOR NO KEY UPDATE;
                IF NOT FOUND THEN
                    RETURN NEW;
                END IF;

                UPDATE workflow_step_runs
                SET status = 'queued',
                    resume_after_event_seq = COALESCE(resume_after_event_seq, 0),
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
                      AND status NOT IN ('completed', 'failed', 'cancelled', 'canceled', 'skipped');
                END IF;
            END IF;
        END IF;
        RETURN NEW;
    END IF;

    -- Goal completion/blocked markers (session.goal.completed, session.goal.blocked)
    -- are terminal/handoff outcomes, never automatic re-enqueue triggers.
    projection_reason := CASE
        WHEN NEW.event_type IN (
            'user.message',
            'session.interaction.applied',
            'user.custom_tool_result',
            'session.goal.created',
            'session.goal.updated',
            'foundry.ontology_changes',
            'foundry.machinery_replanned'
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

    SELECT environment_id, status
    INTO session_environment_id, session_status
    FROM sessions
    WHERE tenant_id = NEW.tenant_id
      AND id = NEW.session_id
      AND status NOT IN ('terminated', 'failed');
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;

    -- While a session is parked in requires_action, internal session_loop tool
    -- results must never automatically schedule another turn; wait for explicit
    -- user input, approval resolution, or manual/external resume events.
    IF session_status = 'requires_action'
      AND NEW.event_type = 'tool.result'
      AND COALESCE(NEW.payload ->> 'origin', '') = 'session_loop' THEN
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
