-- 0097_evolve_release_identity_and_readback.sql
-- Item #91 Phase 2: Evolve release delivery mode classification, candidate digest
-- identity binding, Apollo archive digest binding, canonical provenance & readback receipts.

ALTER TABLE evolve_jobs
    ADD COLUMN IF NOT EXISTS delivery_mode TEXT NOT NULL DEFAULT 'behavior_config_only'
        CHECK (delivery_mode IN ('behavior_config_only', 'artifact_backed'));

ALTER TABLE agent_releases
    ADD COLUMN IF NOT EXISTS delivery_mode TEXT NOT NULL DEFAULT 'behavior_config_only'
        CHECK (delivery_mode IN ('behavior_config_only', 'artifact_backed')),
    ADD COLUMN IF NOT EXISTS candidate_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS apollo_archive_digest TEXT NULL,
    ADD COLUMN IF NOT EXISTS evolve_provenance_json JSONB NULL,
    ADD COLUMN IF NOT EXISTS promotion_readback_json JSONB NULL;

ALTER TABLE agent_releases
    DROP CONSTRAINT IF EXISTS chk_agent_releases_artifact_backed_digest;
ALTER TABLE agent_releases
    ADD CONSTRAINT chk_agent_releases_artifact_backed_digest
        CHECK (
            (apollo_archive_digest IS NULL OR apollo_archive_digest ~ '^[0-9a-f]{64}$')
            AND (delivery_mode <> 'artifact_backed' OR apollo_archive_digest IS NOT NULL)
        );

CREATE INDEX IF NOT EXISTS idx_agent_releases_tenant_candidate_digest
    ON agent_releases (tenant_id, candidate_digest)
    WHERE candidate_digest IS NOT NULL;
