ALTER TABLE agent_handoff_events
    ADD COLUMN IF NOT EXISTS result_schema jsonb,
    ADD COLUMN IF NOT EXISTS completion jsonb,
    ADD COLUMN IF NOT EXISTS assignment_init_lock_token uuid,
    ADD COLUMN IF NOT EXISTS assignment_init_lock_expires_at timestamptz;

ALTER TABLE agent_handoff_assignments
    ADD COLUMN IF NOT EXISTS request_digest text,
    ADD COLUMN IF NOT EXISTS initial_message text;

CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_step_runs_tenant_handoff
    ON workflow_step_runs (tenant_id, handoff_id)
    WHERE handoff_id IS NOT NULL;
