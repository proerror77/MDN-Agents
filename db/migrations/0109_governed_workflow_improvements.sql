-- 0109_governed_workflow_improvements.sql
-- Evolve Phase 2+ Managed Runtime: Governed Ontology Workflow Improvement (#163)
-- 1. Durable tenant-scoped governed workflow improvement lifecycle records with
--    zero-training observation diagnosis, four-eyes/three-party separation,
--    optimistic CAS versioning, independent promotion policy state, and
--    explicit 3-way evidence separation (simulation vs real_readback vs deployment).
-- 2. Paired isolated trial records (train + holdout veto, competing whole-workflow
--    deterministic and mixed variants, Wave 1 A2 budget ledger linkage).
-- 3. Post-adoption independent outcome verification & guarded regression response
--    records (quarantine + four-eyes rollback FDE proposal without silent mutation).
-- Strictly additive, idempotent, and protected by ENABLE + FORCE ROW LEVEL SECURITY.

CREATE TABLE IF NOT EXISTS evolve_workflow_improvements (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    mcp_server_id UUID NOT NULL REFERENCES mcp_servers(id) ON DELETE RESTRICT,
    session_id UUID NULL REFERENCES sessions(id) ON DELETE SET NULL,
    ontology TEXT NOT NULL CHECK (char_length(trim(ontology)) BETWEEN 1 AND 128),
    owner_scope TEXT NOT NULL CHECK (char_length(trim(owner_scope)) BETWEEN 1 AND 256),
    workflow_id TEXT NOT NULL CHECK (char_length(trim(workflow_id)) BETWEEN 1 AND 128),
    target_type TEXT NOT NULL CHECK (char_length(trim(target_type)) BETWEEN 1 AND 128),
    base_revision BIGINT NOT NULL CHECK (base_revision > 0),
    expected_generation TEXT NOT NULL CHECK (expected_generation ~ '^(0|[1-9][0-9]{0,18})$'),
    release_digest TEXT NOT NULL CHECK (release_digest ~ '^[0-9a-f]{64}$'),
    base_body_digest TEXT NOT NULL CHECK (base_body_digest ~ '^[0-9a-f]{64}$'),
    allow_training BOOLEAN NOT NULL DEFAULT FALSE CHECK (allow_training = FALSE),
    status TEXT NOT NULL CHECK (
        status IN (
            'diagnosed',
            'trial_completed',
            'no_improvement',
            'blocked_unsafe',
            'blocked_stale',
            'awaiting_promotion_approval',
            'promotion_approved',
            'promotion_dispatched',
            'promoted',
            'outcome_pending',
            'outcome_verified_benefit',
            'regression_quarantined',
            'cancelled'
        )
    ),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
    proposer_subject TEXT NOT NULL CHECK (char_length(trim(proposer_subject)) BETWEEN 1 AND 256),
    evaluator_subject TEXT NULL CHECK (
        evaluator_subject IS NULL OR char_length(trim(evaluator_subject)) BETWEEN 1 AND 256
    ),
    approver_subject TEXT NULL CHECK (
        approver_subject IS NULL OR char_length(trim(approver_subject)) BETWEEN 1 AND 256
    ),
    publisher_subject TEXT NULL CHECK (
        publisher_subject IS NULL OR char_length(trim(publisher_subject)) BETWEEN 1 AND 256
    ),
    diagnosis_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    catalog_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    winning_variant TEXT NULL CHECK (
        winning_variant IS NULL OR char_length(trim(winning_variant)) BETWEEN 1 AND 80
    ),
    winning_candidate_digest TEXT NULL CHECK (
        winning_candidate_digest IS NULL OR winning_candidate_digest ~ '^[0-9a-f]{64}$'
    ),
    active_trial_id UUID NULL,
    promotion_policy_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    fde_proposal_id UUID NULL REFERENCES fde_proposals(id) ON DELETE SET NULL,
    promoted_generation TEXT NULL CHECK (
        promoted_generation IS NULL OR promoted_generation ~ '^[1-9][0-9]{0,18}$'
    ),
    promoted_revision BIGINT NULL CHECK (promoted_revision IS NULL OR promoted_revision > 0),
    promotion_receipt_json JSONB NULL,
    latest_outcome_id UUID NULL,
    regression_response_json JSONB NULL,
    rollback_fde_proposal_id UUID NULL REFERENCES fde_proposals(id) ON DELETE SET NULL,
    evidence_separation_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    stop_reason TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    promoted_at TIMESTAMPTZ NULL,
    completed_at TIMESTAMPTZ NULL,
    CONSTRAINT chk_evolve_workflow_improvements_four_eyes
        CHECK (
            approver_subject IS NULL
            OR (
                lower(trim(approver_subject)) <> lower(trim(proposer_subject))
                AND (
                    evaluator_subject IS NULL
                    OR lower(trim(approver_subject)) <> lower(trim(evaluator_subject))
                )
            )
        )
);

-- tracked tenant table: 'evolve_workflow_improvements'

CREATE INDEX IF NOT EXISTS idx_evolve_workflow_improvements_tenant_status
    ON evolve_workflow_improvements (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_workflow_improvements_tenant_workflow
    ON evolve_workflow_improvements (tenant_id, mcp_server_id, workflow_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_workflow_improvements_tenant_team
    ON evolve_workflow_improvements (tenant_id, team_id, created_at DESC);

ALTER TABLE evolve_workflow_improvements ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_workflow_improvements FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_workflow_improvements ON evolve_workflow_improvements;
CREATE POLICY tenant_isolation_evolve_workflow_improvements ON evolve_workflow_improvements
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS evolve_workflow_improvement_trials (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    improvement_id UUID NOT NULL REFERENCES evolve_workflow_improvements(id) ON DELETE CASCADE,
    trial_mode TEXT NOT NULL CHECK (
        trial_mode IN ('deterministic_graph', 'mixed_full_workflow')
    ),
    status TEXT NOT NULL CHECK (
        status IN ('completed', 'no_improvement', 'blocked_unsafe', 'blocked_stale')
    ),
    evidence_class TEXT NOT NULL DEFAULT 'simulation' CHECK (evidence_class = 'simulation'),
    evaluator_subject TEXT NOT NULL CHECK (char_length(trim(evaluator_subject)) BETWEEN 1 AND 256),
    foundry_receipt_id TEXT NULL,
    foundry_receipt_digest TEXT NULL CHECK (
        foundry_receipt_digest IS NULL OR foundry_receipt_digest ~ '^[0-9a-f]{64}$'
    ),
    dataset_snapshot_digest TEXT NOT NULL CHECK (dataset_snapshot_digest ~ '^[0-9a-f]{64}$'),
    train_case_count INTEGER NOT NULL CHECK (train_case_count >= 0),
    holdout_case_count INTEGER NOT NULL CHECK (holdout_case_count >= 0),
    competing_variants_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    train_rankings_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    holdout_verification_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    safety_gate_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    budget_reservation_id UUID NULL REFERENCES budget_reservations(id) ON DELETE SET NULL,
    settled_cost_micros BIGINT NOT NULL DEFAULT 0 CHECK (settled_cost_micros >= 0),
    winning_variant TEXT NULL CHECK (
        winning_variant IS NULL OR char_length(trim(winning_variant)) BETWEEN 1 AND 80
    ),
    winning_candidate_digest TEXT NULL CHECK (
        winning_candidate_digest IS NULL OR winning_candidate_digest ~ '^[0-9a-f]{64}$'
    ),
    block_reason TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'evolve_workflow_improvement_trials'

CREATE INDEX IF NOT EXISTS idx_evolve_workflow_improvement_trials_tenant_improvement
    ON evolve_workflow_improvement_trials (tenant_id, improvement_id, created_at ASC);

ALTER TABLE evolve_workflow_improvement_trials ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_workflow_improvement_trials FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_workflow_improvement_trials
    ON evolve_workflow_improvement_trials;
CREATE POLICY tenant_isolation_evolve_workflow_improvement_trials
    ON evolve_workflow_improvement_trials
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS evolve_workflow_improvement_outcomes (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    improvement_id UUID NOT NULL REFERENCES evolve_workflow_improvements(id) ON DELETE CASCADE,
    trial_id UUID NOT NULL REFERENCES evolve_workflow_improvement_trials(id) ON DELETE RESTRICT,
    observed_generation TEXT NOT NULL CHECK (observed_generation ~ '^[1-9][0-9]{0,18}$'),
    baseline_generation TEXT NOT NULL CHECK (baseline_generation ~ '^(0|[1-9][0-9]{0,18})$'),
    verdict TEXT NOT NULL CHECK (
        verdict IN (
            'awaiting_execution',
            'awaiting_independent_outcomes',
            'replay_only_overlap',
            'verified_benefit',
            'regressed_quarantined'
        )
    ),
    evidence_class TEXT NOT NULL CHECK (
        evidence_class IN ('simulation', 'real_readback', 'deployment')
    ),
    paired_object_count INTEGER NOT NULL DEFAULT 0 CHECK (paired_object_count >= 0),
    consumed_run_count INTEGER NOT NULL DEFAULT 0 CHECK (consumed_run_count >= 0),
    fixes_count INTEGER NOT NULL DEFAULT 0 CHECK (fixes_count >= 0),
    regressions_count INTEGER NOT NULL DEFAULT 0 CHECK (regressions_count >= 0),
    execution_failures_count INTEGER NOT NULL DEFAULT 0 CHECK (execution_failures_count >= 0),
    latency_regression_detected BOOLEAN NOT NULL DEFAULT FALSE,
    outcome_summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    regression_action_json JSONB NULL,
    evidence_layers_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    verified_by TEXT NOT NULL CHECK (char_length(trim(verified_by)) BETWEEN 1 AND 256),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'evolve_workflow_improvement_outcomes'

CREATE INDEX IF NOT EXISTS idx_evolve_workflow_improvement_outcomes_tenant_improvement
    ON evolve_workflow_improvement_outcomes (tenant_id, improvement_id, created_at ASC);

ALTER TABLE evolve_workflow_improvement_outcomes ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_workflow_improvement_outcomes FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_workflow_improvement_outcomes
    ON evolve_workflow_improvement_outcomes;
CREATE POLICY tenant_isolation_evolve_workflow_improvement_outcomes
    ON evolve_workflow_improvement_outcomes
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
