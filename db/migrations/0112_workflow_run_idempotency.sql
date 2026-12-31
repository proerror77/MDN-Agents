-- Old runs and starts without a key have no entry in the index.
ALTER TABLE workflow_runs
    ADD COLUMN idempotency_subject TEXT,
    ADD COLUMN idempotency_key TEXT,
    ADD COLUMN idempotency_digest TEXT,
    ADD CONSTRAINT workflow_run_key_complete CHECK (
        num_nonnulls(idempotency_subject, idempotency_key, idempotency_digest) IN (0, 3)
    );

CREATE UNIQUE INDEX workflow_runs_caller_key
    ON workflow_runs (tenant_id, idempotency_subject, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
