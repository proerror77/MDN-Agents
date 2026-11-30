-- 0087_eval_evolve_proposal_links.sql
-- Phase 6 (Approval-Gated Evolve Governance Bridge): Link durable Evolve proposals
-- to draft PolicyRevisions and pending_approval AgentRelease requests without
-- auto-activating policy or auto-promoting releases.

ALTER TABLE eval_evolve_proposals
    ADD COLUMN IF NOT EXISTS policy_revision_id UUID NULL REFERENCES policy_revisions(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS release_request_id UUID NULL REFERENCES agent_releases(id) ON DELETE SET NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_eval_evolve_proposals_policy_revision
    ON eval_evolve_proposals (tenant_id, policy_revision_id)
    WHERE policy_revision_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_eval_evolve_proposals_release_request
    ON eval_evolve_proposals (tenant_id, release_request_id)
    WHERE release_request_id IS NOT NULL;
