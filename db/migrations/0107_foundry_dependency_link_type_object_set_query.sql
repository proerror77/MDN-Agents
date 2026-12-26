-- 0107_foundry_dependency_link_type_object_set_query.sql
-- P1-04: Extend foundry_ontology_dependencies.resource_kind to allow
-- link_type, object_set, and query dependencies alongside existing resource kinds.

ALTER TABLE foundry_ontology_dependencies
    DROP CONSTRAINT IF EXISTS foundry_ontology_dependencies_resource_kind_check;

ALTER TABLE foundry_ontology_dependencies
    ADD CONSTRAINT foundry_ontology_dependencies_resource_kind_check
    CHECK (
        resource_kind IN (
            'object_type',
            'link_type',
            'property',
            'derived_property',
            'interface',
            'object_set',
            'query',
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
    );
