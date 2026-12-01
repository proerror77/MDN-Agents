-- 0089_foundry_ontology_dependencies.sql
-- Phase 1 (Cross-Repo Impact -> Eval Linkage): Persist explicit tenant-scoped
-- dependency bindings between MDN Foundry Ontology resources (object types,
-- properties, interfaces, functions, actions, data sources, processes, and
-- agent profiles) and MandoForge WorkflowDefinitions / EvalDatasets with
-- forced tenant RLS.

CREATE TABLE IF NOT EXISTS foundry_ontology_dependencies (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    mcp_server_id UUID NOT NULL REFERENCES mcp_servers(id) ON DELETE CASCADE,
    ontology_name TEXT NOT NULL CHECK (char_length(trim(ontology_name)) BETWEEN 1 AND 80),
    target_kind TEXT NOT NULL CHECK (target_kind IN ('workflow_definition', 'eval_dataset')),
    target_id UUID NOT NULL,
    resource_kind TEXT NOT NULL CHECK (
        resource_kind IN (
            'object_type',
            'property',
            'derived_property',
            'interface',
            'function',
            'action',
            'data_source',
            'pipeline',
            'compute_endpoint',
            'process',
            'agent_profile',
            'decision_policy',
            'automation_rule'
        )
    ),
    resource_ref TEXT NOT NULL CHECK (char_length(trim(resource_ref)) BETWEEN 1 AND 256),
    required_for_gate BOOLEAN NOT NULL DEFAULT TRUE,
    policy_name TEXT NULL CHECK (
        policy_name IS NULL OR char_length(trim(policy_name)) BETWEEN 1 AND 80
    ),
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- tracked tenant table: 'foundry_ontology_dependencies'

CREATE UNIQUE INDEX IF NOT EXISTS uq_foundry_ontology_dependencies_binding
    ON foundry_ontology_dependencies (
        tenant_id,
        mcp_server_id,
        ontology_name,
        target_kind,
        target_id,
        resource_kind,
        resource_ref
    );

CREATE INDEX IF NOT EXISTS ix_foundry_ontology_dependencies_lookup
    ON foundry_ontology_dependencies (tenant_id, mcp_server_id, ontology_name, target_kind);

CREATE INDEX IF NOT EXISTS ix_foundry_ontology_dependencies_target
    ON foundry_ontology_dependencies (tenant_id, target_kind, target_id);

ALTER TABLE foundry_ontology_dependencies ENABLE ROW LEVEL SECURITY;
ALTER TABLE foundry_ontology_dependencies FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_foundry_ontology_dependencies
    ON foundry_ontology_dependencies;
CREATE POLICY tenant_isolation_foundry_ontology_dependencies
    ON foundry_ontology_dependencies
    USING (tenant_id = mandoforge_current_tenant_id())
    WITH CHECK (tenant_id = mandoforge_current_tenant_id());
