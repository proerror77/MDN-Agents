ALTER TABLE sessions ADD COLUMN IF NOT EXISTS origin TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS origin_ref TEXT;

ALTER TABLE sessions DROP CONSTRAINT IF EXISTS chk_sessions_origin;
ALTER TABLE sessions ADD CONSTRAINT chk_sessions_origin CHECK (
    (origin IN ('api', 'unknown') AND origin_ref IS NULL)
    OR (origin IN ('workflow', 'handoff') AND origin_ref IS NOT NULL AND btrim(origin_ref) <> '')
);

CREATE INDEX IF NOT EXISTS idx_sessions_tenant_origin_created
    ON sessions (tenant_id, origin, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_tenant_agent_version
    ON sessions (tenant_id, agent_version_id)
    WHERE agent_version_id IS NOT NULL;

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
    -- Exclude handoff-linked workflow steps and any session referenced as a handoff specialist
    -- so workflow-backed handoffs are attributed via the handoff branch (or stay unknown if reused).
    WHERE step.session_id IS NOT NULL
      AND step.handoff_id IS NULL
      AND step.step_type <> 'handoff'
      AND NOT EXISTS (
          SELECT 1
          FROM agent_handoff_assignments AS handoff_assignment
          WHERE handoff_assignment.tenant_id = step.tenant_id
            AND handoff_assignment.specialist_session_id = step.session_id
      )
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
    -- A session that already existed when the handoff began, has an explicit FDE mode, or was
    -- reused across multiple handoff assignments cannot be unambiguously attributed to one handoff.
    WHERE specialist.created_at >= event.created_at
      AND specialist.id <> source.id
      AND specialist.fde_mode IS NULL
      AND NOT EXISTS (
          SELECT 1
          FROM workflow_step_runs AS other_step
          WHERE other_step.tenant_id = assignment.tenant_id
            AND other_step.session_id = assignment.specialist_session_id
            AND (
                other_step.handoff_id IS DISTINCT FROM assignment.agent_handoff_event_id
                OR other_step.step_type <> 'handoff'
            )
      )
      AND (
          SELECT count(*)
          FROM agent_handoff_assignments AS all_assignments
          WHERE all_assignments.tenant_id = assignment.tenant_id
            AND all_assignments.specialist_session_id = assignment.specialist_session_id
      ) = 1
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
