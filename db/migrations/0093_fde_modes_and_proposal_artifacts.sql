-- 0093_fde_modes_and_proposal_artifacts.sql
-- P0: Palantir-aligned Multi-Mode AI FDE profiles and structured, digest-verified
-- Proposal Artifacts. Strictly additive, idempotent, backward-compatible with
-- legacy sessions and fde_proposals rows (NULL defaults), and reversible for
-- online Apollo rollbacks.

ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS fde_mode TEXT NULL;

ALTER TABLE sessions
    DROP CONSTRAINT IF EXISTS sessions_fde_mode_check;

ALTER TABLE sessions
    ADD CONSTRAINT sessions_fde_mode_check
    CHECK (
        fde_mode IS NULL
        OR fde_mode IN (
            'data_integration',
            'ontology_editing',
            'governance_triage',
            'exploration',
            'functions_editing',
            'workshop_builder'
        )
    );

CREATE INDEX IF NOT EXISTS ix_sessions_tenant_fde_mode
    ON sessions (tenant_id, fde_mode, created_at DESC)
    WHERE fde_mode IS NOT NULL;

ALTER TABLE fde_proposals
    ADD COLUMN IF NOT EXISTS mode TEXT NULL,
    ADD COLUMN IF NOT EXISTS artifact JSONB NULL,
    ADD COLUMN IF NOT EXISTS artifact_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS diff_summary JSONB NULL,
    ADD COLUMN IF NOT EXISTS verification_receipt JSONB NULL;

ALTER TABLE fde_proposals
    DROP CONSTRAINT IF EXISTS fde_proposals_mode_check;

ALTER TABLE fde_proposals
    ADD CONSTRAINT fde_proposals_mode_check
    CHECK (
        mode IS NULL
        OR mode IN (
            'data_integration',
            'ontology_editing',
            'governance_triage',
            'exploration',
            'functions_editing',
            'workshop_builder'
        )
    );

CREATE INDEX IF NOT EXISTS ix_fde_proposals_team_mode
    ON fde_proposals (tenant_id, team_id, mode, created_at DESC)
    WHERE mode IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_fde_proposals_artifact_digest
    ON fde_proposals (tenant_id, artifact_digest)
    WHERE artifact_digest IS NOT NULL;
