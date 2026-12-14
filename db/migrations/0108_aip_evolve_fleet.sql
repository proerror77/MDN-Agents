-- 0108_aip_evolve_fleet.sql
-- Palantir-aligned AIP Evolve Phase 2 & Phase 4:
-- 1. Extend canonical FDE mode CHECK constraints on sessions and fde_proposals to include 'evolve'.
-- 2. Create tenant-scoped, forced-RLS tables for AIP Evolve multi-specialist Agent Fleet runs,
--    Agent Graph nodes, insights, and artifacts.
-- Strictly additive, idempotent, and reversible for online Apollo rollbacks.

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
            'workshop_builder',
            'ontology_assistant',
            'evolve'
        )
    );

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
            'workshop_builder',
            'ontology_assistant',
            'evolve'
        )
    );

CREATE TABLE IF NOT EXISTS evolve_fleet_runs (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    session_id UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    manager_plan_id UUID NULL REFERENCES manager_agent_plans(id) ON DELETE SET NULL,
    mcp_server_id UUID NOT NULL REFERENCES mcp_servers(id) ON DELETE RESTRICT,
    workflow_id TEXT NOT NULL,
    base_revision TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN (
            'created',
            'running',
            'proposal_ready',
            'completed_no_improvement',
            'budget_exhausted',
            'stale_base',
            'applied',
            'failed',
            'cancelled'
        )
    ),
    target_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    goal_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    engine_objective TEXT NOT NULL CHECK (
        engine_objective IN ('minimize_cost', 'minimize_latency', 'maximize_quality', 'balanced')
    ),
    validation_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    limits_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    constraints_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    brief TEXT NOT NULL,
    data_classification TEXT NULL,
    current_iteration INTEGER NOT NULL DEFAULT 0 CHECK (current_iteration >= 0),
    total_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0 CHECK (total_spend_usd >= 0.0),
    total_tokens BIGINT NOT NULL DEFAULT 0 CHECK (total_tokens >= 0),
    blocked_cases_count INTEGER NOT NULL DEFAULT 0 CHECK (blocked_cases_count >= 0),
    eval_dataset_id UUID NULL REFERENCES eval_datasets(id) ON DELETE SET NULL,
    baseline_metrics_json JSONB NULL,
    best_candidate_json JSONB NULL,
    evidence_summary_json JSONB NULL,
    fde_proposal_id UUID NULL REFERENCES fde_proposals(id) ON DELETE SET NULL,
    resume_count INTEGER NOT NULL DEFAULT 0 CHECK (resume_count >= 0),
    resume_instructions_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    stop_reason TEXT NULL,
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ NULL
);

-- tracked tenant table: 'evolve_fleet_runs'

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_runs_tenant_status
    ON evolve_fleet_runs (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_runs_tenant_workflow
    ON evolve_fleet_runs (tenant_id, mcp_server_id, workflow_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_runs_tenant_proposal
    ON evolve_fleet_runs (tenant_id, fde_proposal_id)
    WHERE fde_proposal_id IS NOT NULL;

ALTER TABLE evolve_fleet_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_fleet_runs FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_fleet_runs ON evolve_fleet_runs;
CREATE POLICY tenant_isolation_evolve_fleet_runs ON evolve_fleet_runs
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS evolve_fleet_nodes (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES evolve_fleet_runs(id) ON DELETE CASCADE,
    parent_node_id UUID NULL REFERENCES evolve_fleet_nodes(id) ON DELETE SET NULL,
    role TEXT NOT NULL CHECK (
        role IN (
            'orchestrator',
            'analysis',
            'test_creation',
            'model_swapping',
            'prompt_engineering',
            'evaluation',
            'proposal_writing'
        )
    ),
    iteration INTEGER NOT NULL DEFAULT 0 CHECK (iteration >= 0),
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'running', 'completed', 'blocked', 'failed', 'skipped')
    ),
    goal TEXT NOT NULL,
    session_thread_id UUID NULL REFERENCES session_threads(id) ON DELETE SET NULL,
    handoff_event_id UUID NULL REFERENCES agent_handoff_events(id) ON DELETE SET NULL,
    specialist_session_id UUID NULL REFERENCES sessions(id) ON DELETE SET NULL,
    summary TEXT NULL,
    metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ NULL
);

-- tracked tenant table: 'evolve_fleet_nodes'

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_nodes_tenant_run
    ON evolve_fleet_nodes (tenant_id, run_id, iteration ASC, started_at ASC);

ALTER TABLE evolve_fleet_nodes ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_fleet_nodes FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_fleet_nodes ON evolve_fleet_nodes;
CREATE POLICY tenant_isolation_evolve_fleet_nodes ON evolve_fleet_nodes
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS evolve_fleet_insights (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES evolve_fleet_runs(id) ON DELETE CASCADE,
    node_id UUID NULL REFERENCES evolve_fleet_nodes(id) ON DELETE SET NULL,
    iteration INTEGER NOT NULL DEFAULT 0 CHECK (iteration >= 0),
    category TEXT NOT NULL,
    title TEXT NOT NULL,
    detail TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'error', 'positive')),
    evidence_ref_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'evolve_fleet_insights'

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_insights_tenant_run
    ON evolve_fleet_insights (tenant_id, run_id, iteration ASC, created_at ASC);

ALTER TABLE evolve_fleet_insights ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_fleet_insights FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_fleet_insights ON evolve_fleet_insights;
CREATE POLICY tenant_isolation_evolve_fleet_insights ON evolve_fleet_insights
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());

CREATE TABLE IF NOT EXISTS evolve_fleet_artifacts (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES evolve_fleet_runs(id) ON DELETE CASCADE,
    node_id UUID NULL REFERENCES evolve_fleet_nodes(id) ON DELETE SET NULL,
    iteration INTEGER NOT NULL DEFAULT 0 CHECK (iteration >= 0),
    artifact_kind TEXT NOT NULL,
    title TEXT NOT NULL,
    digest TEXT NOT NULL,
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'evolve_fleet_artifacts'

CREATE INDEX IF NOT EXISTS idx_evolve_fleet_artifacts_tenant_run
    ON evolve_fleet_artifacts (tenant_id, run_id, iteration ASC, created_at ASC);

ALTER TABLE evolve_fleet_artifacts ENABLE ROW LEVEL SECURITY;
ALTER TABLE evolve_fleet_artifacts FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_evolve_fleet_artifacts ON evolve_fleet_artifacts;
CREATE POLICY tenant_isolation_evolve_fleet_artifacts ON evolve_fleet_artifacts
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
