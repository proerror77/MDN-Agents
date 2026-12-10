ALTER TABLE sessions ADD COLUMN IF NOT EXISTS origin TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS origin_ref TEXT;

ALTER TABLE sessions DROP CONSTRAINT IF EXISTS chk_sessions_origin;
ALTER TABLE sessions ADD CONSTRAINT chk_sessions_origin CHECK (
    (origin IN ('api', 'unknown') AND origin_ref IS NULL)
    OR (origin IN ('workflow', 'handoff') AND origin_ref IS NOT NULL)
);

-- A session with multiple distinct candidate origins is ambiguous. Keep it unknown.
WITH candidates AS (
    SELECT run.tenant_id, run.primary_session_id AS session_id,
           'workflow' AS origin, run.workflow_definition_id::text AS origin_ref
    FROM workflow_runs AS run
    JOIN workflow_definitions AS definition
      ON definition.id = run.workflow_definition_id AND definition.tenant_id = run.tenant_id
    UNION
    SELECT step.tenant_id, step.session_id, 'workflow', run.workflow_definition_id::text
    FROM workflow_step_runs AS step
    JOIN workflow_runs AS run
      ON run.id = step.workflow_run_id AND run.tenant_id = step.tenant_id
    JOIN workflow_definitions AS definition
      ON definition.id = run.workflow_definition_id AND definition.tenant_id = run.tenant_id
    WHERE step.session_id IS NOT NULL
    UNION
    SELECT assignment.tenant_id, assignment.specialist_session_id,
           'handoff', assignment.source_session_id::text
    FROM agent_handoff_assignments AS assignment
    JOIN sessions AS source
      ON source.id = assignment.source_session_id AND source.tenant_id = assignment.tenant_id
    JOIN sessions AS specialist
      ON specialist.id = assignment.specialist_session_id AND specialist.tenant_id = assignment.tenant_id
    JOIN agent_handoff_events AS event
      ON event.id = assignment.agent_handoff_event_id AND event.tenant_id = assignment.tenant_id
     AND event.source_session_id = source.id
    -- A session that already existed when the handoff began was reused.
    WHERE specialist.created_at >= event.created_at AND specialist.id <> source.id
), unambiguous AS (
    SELECT tenant_id, session_id, min(origin) AS origin, min(origin_ref) AS origin_ref
    FROM candidates
    GROUP BY tenant_id, session_id
    HAVING count(*) = 1
)
UPDATE sessions AS session
SET origin = matched.origin, origin_ref = matched.origin_ref
FROM unambiguous AS matched
WHERE session.origin = 'unknown'
  AND session.tenant_id = matched.tenant_id AND session.id = matched.session_id;
