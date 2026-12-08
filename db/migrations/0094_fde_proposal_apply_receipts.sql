-- 0094_fde_proposal_apply_receipts.sql
-- P1: Anti-TOCTOU execution receipts, authoritative apply actor metadata, and
-- expanded lifecycle status constraint for FDE proposals.
-- Strictly additive, idempotent, backward-compatible with legacy rows
-- (NULL defaults), and reversible for online Apollo rollbacks.

ALTER TABLE fde_proposals
    ADD COLUMN IF NOT EXISTS applied_by TEXT NULL,
    ADD COLUMN IF NOT EXISTS applied_at TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS execution_receipt JSONB NULL;

ALTER TABLE fde_proposals
    DROP CONSTRAINT IF EXISTS fde_proposals_status_check;

ALTER TABLE fde_proposals
    ADD CONSTRAINT fde_proposals_status_check
    CHECK (
        status IN (
            'draft',
            'blocked_by_gate',
            'gate_blocked',
            'awaiting_human_approval',
            'approved',
            'rejected',
            'continued',
            'completed',
            'cancelled',
            'applied',
            'execution_failed'
        )
    );

CREATE INDEX IF NOT EXISTS ix_fde_proposals_team_applied
    ON fde_proposals (tenant_id, team_id, applied_at DESC)
    WHERE applied_at IS NOT NULL;
