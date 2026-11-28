-- Drop legacy built-in Ontology Engine, Onboarding, Release Triggers, and OSDK tables.
-- Historical migrations 0001..0082 remain immutable for checksum verification; external
-- domain ontologies integrate via governed MCP / Tool adapters rather than a built-in engine.

DROP TRIGGER IF EXISTS trg_prevent_ontology_sdk_application_mutation ON ontology_sdk_applications;
DROP TRIGGER IF EXISTS trg_check_ontology_sdk_application_tenant ON ontology_sdk_applications;
DROP TABLE IF EXISTS ontology_sdk_applications;
DROP FUNCTION IF EXISTS mandoforge_prevent_ontology_sdk_application_mutation();
DROP FUNCTION IF EXISTS mandoforge_check_ontology_sdk_application_tenant();

DROP INDEX IF EXISTS idx_workflow_runs_ontology_release_trigger;
DROP TABLE IF EXISTS ontology_release_workflow_triggers;
DROP TABLE IF EXISTS ontology_onboarding_runs;
DROP TABLE IF EXISTS ontology_releases;
