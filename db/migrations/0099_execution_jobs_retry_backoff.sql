ALTER TABLE execution_jobs
    ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_execution_jobs_tenant_status_available_at
    ON execution_jobs (tenant_id, status, available_at, enqueued_at);
