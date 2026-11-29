-- 0083_runtime_adapter_delegation_state.sql
-- Unify delegated runtime status constraints and step-level external handle,
-- event cursor, resume watermark, and attempt fencing state.

UPDATE workflow_runs
SET delegation_status = CASE
    WHEN delegation_status IS NULL THEN NULL
    WHEN delegation_status IN (
        'submitted',
        'running',
        'waiting_approval',
        'resumable',
        'cancel_requested',
        'cancelled',
        'completed',
        'failed',
        'outcome_unknown'
    ) THEN delegation_status
    ELSE 'outcome_unknown'
END;

ALTER TABLE workflow_runs
    DROP CONSTRAINT IF EXISTS workflow_runs_delegation_status_check;

ALTER TABLE workflow_runs
    ADD CONSTRAINT workflow_runs_delegation_status_check
    CHECK (
        delegation_status IS NULL
        OR delegation_status IN (
            'submitted',
            'running',
            'waiting_approval',
            'resumable',
            'cancel_requested',
            'cancelled',
            'completed',
            'failed',
            'outcome_unknown'
        )
    );

ALTER TABLE workflow_step_runs
    ADD COLUMN IF NOT EXISTS external_run_ref TEXT,
    ADD COLUMN IF NOT EXISTS runtime_event_cursor TEXT,
    ADD COLUMN IF NOT EXISTS resume_after_event_seq BIGINT,
    ADD COLUMN IF NOT EXISTS active_attempt_id UUID;

CREATE INDEX IF NOT EXISTS idx_workflow_step_runs_tenant_external_ref
    ON workflow_step_runs (tenant_id, external_run_ref)
    WHERE external_run_ref IS NOT NULL;
