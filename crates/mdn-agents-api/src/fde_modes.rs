use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{AppError, CreateAgent};

pub(crate) const FDE_MODES_REGISTRY_VERSION: &str = "fde-modes-v1";
pub(crate) const FOUNDRY_FDE_AGENT_PROFILE: &str = "foundry_fde";

pub(crate) const CANONICAL_FDE_MODE_IDS: &[&str] = &[
    "data_integration",
    "ontology_editing",
    "governance_triage",
    "exploration",
    "functions_editing",
    "workshop_builder",
    "ontology_assistant",
    "evolve",
];

pub(crate) const CANONICAL_FDE_ARTIFACT_KINDS: &[&str] = &[
    "pipeline_draft",
    "ontology_branch",
    "wasm_function",
    "workshop_view",
    "read_only_analysis",
    "workflow_revision",
];

pub(crate) const CANONICAL_VERIFICATION_STATUSES: &[&str] = &["passed", "failed", "skipped"];

pub(crate) const FOUNDRY_FDE_BASE_SYSTEM_PROMPT: &str = "\
You are a Foundry AI Forward-Deployed Engineer (AI FDE) operating inside MDN Agents. \
Follow Palantir-aligned governed engineering discipline at all times:\n\
1. Mode Awareness: Operate strictly within the active FDE mode (data_integration, ontology_editing, \
governance_triage, exploration, functions_editing, workshop_builder, ontology_assistant, or evolve) and obey its tool scope \
and output JSON contract.\n\
2. Read / Dry-Run / Branch-Only Execution: Inspect resources, lineage, schemas, and impact graphs \
first. Draft pipelines, ontology branches, functions, or Workshop views strictly in isolated drafts \
or branches and validate via dry-run previews and regression checks. NEVER mutate production state directly.\n\
3. Structured Proposal Artifacts: Package every proposed change as a deterministic, digest-verified \
FDE Proposal (`POST /api/fde/proposals`) containing `mode`, `artifact` (with canonical `kind` and spec), \
human-reviewable `diff_summary` (`added`, `modified`, `removed`), and `verification_receipt` \
(`status`, `iterations`, `preview_metrics`, `validation_errors`, `checked_at`).\n\
4. Four-Eyes Governance: Every non-trivial change requires independent human review and approval \
by a distinct principal before any downstream continuation or production apply.";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FdeModeSafetyBoundaries {
    pub(crate) mutates_production: bool,
    pub(crate) branch_or_draft_only: bool,
    pub(crate) requires_four_eyes_approval: bool,
    pub(crate) allow_auto_apply: bool,
    pub(crate) forbidden_operations: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct FdeModeProfile {
    pub(crate) id: String,
    pub(crate) label: String,
    pub(crate) description: String,
    pub(crate) status: String,
    pub(crate) default_artifact_kind: String,
    pub(crate) allowed_artifact_kinds: Vec<String>,
    pub(crate) supported_artifact_kinds: Vec<String>,
    pub(crate) output_schema_summary: String,
    pub(crate) sandbox_only: bool,
    pub(crate) system_prompt_overlay: String,
    pub(crate) output_contract: Value,
    pub(crate) allowed_tool_scopes: Vec<String>,
    pub(crate) allowed_tool_patterns: Vec<String>,
    pub(crate) blocked_tools: Vec<String>,
    pub(crate) safety_boundaries: FdeModeSafetyBoundaries,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct FdeAgentProfileSpec {
    pub(crate) id: String,
    pub(crate) label: String,
    pub(crate) description: String,
    pub(crate) default_mode: String,
    pub(crate) supported_modes: Vec<String>,
    pub(crate) default_system_prompt: String,
    pub(crate) default_tool_policy: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct FdeModesRegistryResponse {
    pub(crate) version: String,
    pub(crate) default_mode: String,
    pub(crate) modes: Vec<FdeModeProfile>,
    pub(crate) artifact_kinds: Vec<String>,
    pub(crate) agent_profiles: Vec<FdeAgentProfileSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct FdeModeRuntimeContext {
    pub(crate) mode: String,
    pub(crate) label: String,
    pub(crate) status: String,
    pub(crate) default_artifact_kind: String,
    pub(crate) allowed_artifact_kinds: Vec<String>,
    pub(crate) supported_artifact_kinds: Vec<String>,
    pub(crate) output_schema_summary: String,
    pub(crate) sandbox_only: bool,
    pub(crate) allowed_tool_scopes: Vec<String>,
    pub(crate) allowed_tool_patterns: Vec<String>,
    pub(crate) blocked_tools: Vec<String>,
    pub(crate) safety_boundaries: FdeModeSafetyBoundaries,
    pub(crate) output_contract: Value,
}

impl From<&FdeModeProfile> for FdeModeRuntimeContext {
    fn from(profile: &FdeModeProfile) -> Self {
        Self {
            mode: profile.id.clone(),
            label: profile.label.clone(),
            status: profile.status.clone(),
            default_artifact_kind: profile.default_artifact_kind.clone(),
            allowed_artifact_kinds: profile.allowed_artifact_kinds.clone(),
            supported_artifact_kinds: profile.supported_artifact_kinds.clone(),
            output_schema_summary: profile.output_schema_summary.clone(),
            sandbox_only: profile.sandbox_only,
            allowed_tool_scopes: profile.allowed_tool_scopes.clone(),
            allowed_tool_patterns: profile.allowed_tool_patterns.clone(),
            blocked_tools: profile.blocked_tools.clone(),
            safety_boundaries: profile.safety_boundaries.clone(),
            output_contract: profile.output_contract.clone(),
        }
    }
}

fn functions_editing_output_contract() -> Value {
    json!({
        "type": "object",
        "required": ["mode", "title", "goal", "artifact", "diff_summary", "verification_receipt"],
        "properties": {
            "mode": { "type": "string", "const": "functions_editing" },
            "title": { "type": "string", "minLength": 1, "maxLength": 160 },
            "goal": { "type": "string", "minLength": 1, "maxLength": 2000 },
            "artifact": {
                "type": "object",
                "required": ["kind", "spec"],
                "properties": {
                    "kind": { "type": "string", "const": "wasm_function" },
                    "target_ontology": { "type": "string" },
                    "base_release_digest": { "type": "string" },
                    "branch_id": { "type": "string" },
                    "function_name": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "function_id": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "spec": {
                        "type": "object",
                        "required": ["artifact_kind", "name", "kind", "language", "source", "test_cases"],
                        "properties": {
                            "artifact_kind": { "type": "string", "const": "wasm_function" },
                            "name": { "type": "string", "minLength": 1, "maxLength": 128 },
                            "kind": { "type": "string", "enum": ["row_transform", "query_function"] },
                            "language": { "type": "string", "enum": ["javascript", "typescript"] },
                            "source": {
                                "type": "string",
                                "minLength": 1,
                                "description": "Pure deterministic sandbox-safe function source; strictly forbids process, fs, fetch, eval, Function, require, and side effects"
                            },
                            "test_cases": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "required": ["name", "input", "expected"],
                                    "properties": {
                                        "name": { "type": "string" },
                                        "input": {},
                                        "expected": {}
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "diff_summary": {
                "type": "object",
                "properties": {
                    "summary": { "type": "string" },
                    "added": { "type": "array" },
                    "modified": { "type": "array" },
                    "removed": { "type": "array" }
                }
            },
            "verification_receipt": {
                "type": "object",
                "required": ["status"],
                "properties": {
                    "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                    "iterations": { "type": "integer", "minimum": 0 },
                    "preview_metrics": { "type": "object" },
                    "validation_errors": { "type": "array" },
                    "checked_at": { "type": "string", "format": "date-time" }
                }
            }
        },
        "sandbox_rules": {
            "pure_function_only": true,
            "forbidden_globals": ["process", "fs", "fetch", "eval", "Function", "require", "child_process", "XMLHttpRequest", "WebSocket"]
        },
        "self_repair": {
            "enabled": true,
            "instructions": "When sandbox execution or test diagnostics are fed back, inspect failing assertions or compile errors, patch source/test_cases deterministically without introducing forbidden APIs, increment verification_receipt.iterations, and re-verify before submitting."
        }
    })
}

fn workshop_builder_output_contract() -> Value {
    json!({
        "type": "object",
        "required": ["mode", "title", "goal", "artifact", "diff_summary", "verification_receipt"],
        "properties": {
            "mode": { "type": "string", "const": "workshop_builder" },
            "title": { "type": "string", "minLength": 1, "maxLength": 160 },
            "goal": { "type": "string", "minLength": 1, "maxLength": 2000 },
            "artifact": {
                "type": "object",
                "required": ["kind", "spec"],
                "properties": {
                    "kind": { "type": "string", "const": "workshop_view" },
                    "target_ontology": { "type": "string" },
                    "base_release_digest": { "type": "string" },
                    "branch_id": { "type": "string" },
                    "view_id": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "installation_id": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "spec": {
                        "type": "object",
                        "required": ["artifact_kind", "view_id", "title", "object_type", "kpis", "columns", "filters", "actions"],
                        "properties": {
                            "artifact_kind": { "type": "string", "const": "workshop_view" },
                            "view_id": { "type": "string", "minLength": 1, "maxLength": 128 },
                            "title": { "type": "string", "minLength": 1, "maxLength": 160 },
                            "object_type": {
                                "type": "string",
                                "minLength": 1,
                                "maxLength": 128,
                                "description": "Observed Ontology ObjectType name verified via describe_ontology"
                            },
                            "kpis": { "type": "array", "items": { "type": "object" } },
                            "columns": { "type": "array" },
                            "filters": { "type": "array" },
                            "actions": { "type": "array" }
                        }
                    }
                }
            },
            "diff_summary": {
                "type": "object",
                "properties": {
                    "summary": { "type": "string" },
                    "added": { "type": "array" },
                    "modified": { "type": "array" },
                    "removed": { "type": "array" }
                }
            },
            "verification_receipt": {
                "type": "object",
                "required": ["status"],
                "properties": {
                    "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                    "iterations": { "type": "integer", "minimum": 0 },
                    "preview_metrics": { "type": "object" },
                    "validation_errors": { "type": "array" },
                    "checked_at": { "type": "string", "format": "date-time" }
                }
            }
        },
        "grounding_rules": {
            "require_observed_ontology_schema": true,
            "no_hallucinated_properties_or_actions": true
        },
        "self_repair": {
            "enabled": true,
            "instructions": "When Ontology schema validation errors are fed back (unknown object_type, invalid property in kpis/columns/filters, or unknown/ungoverned action), re-inspect the observed Ontology schema, replace or prune invalid bindings, increment verification_receipt.iterations, and re-validate until zero errors remain."
        }
    })
}

fn ontology_assistant_output_contract() -> Value {
    json!({
        "type": "object",
        "required": ["mode", "title", "goal", "artifact", "diff_summary", "verification_receipt"],
        "properties": {
            "mode": { "type": "string", "const": "ontology_assistant" },
            "title": { "type": "string", "minLength": 1, "maxLength": 160 },
            "goal": { "type": "string", "minLength": 1, "maxLength": 2000 },
            "artifact": {
                "type": "object",
                "required": ["kind"],
                "properties": {
                    "kind": { "type": "string", "const": "read_only_analysis" },
                    "target_ontology": { "type": "string" },
                    "spec": { "description": "Observed object/link lookup findings or governed Action draft awaiting explicit user confirmation" }
                }
            },
            "diff_summary": {
                "type": "object",
                "properties": {
                    "summary": { "type": "string" },
                    "added": { "type": "array" },
                    "modified": { "type": "array" },
                    "removed": { "type": "array" }
                }
            },
            "verification_receipt": {
                "type": "object",
                "required": ["status"],
                "properties": {
                    "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                    "iterations": { "type": "integer", "minimum": 0 },
                    "preview_metrics": { "type": "object" },
                    "validation_errors": { "type": "array" },
                    "checked_at": { "type": "string", "format": "date-time" }
                }
            }
        },
        "assistant_rules": {
            "strict_mcp_server_allowlist": true,
            "require_explicit_user_confirmation_for_mutations": true,
            "no_silent_state_mutation": true,
            "no_platform_schema_or_pipeline_writes": true
        }
    })
}

fn evolve_output_contract() -> Value {
    json!({
        "type": "object",
        "required": ["mode", "title", "goal", "artifact", "diff_summary", "verification_receipt"],
        "properties": {
            "mode": { "type": "string", "const": "evolve" },
            "title": { "type": "string", "minLength": 1, "maxLength": 160 },
            "goal": { "type": "string", "minLength": 1, "maxLength": 2000 },
            "artifact": {
                "type": "object",
                "required": ["kind", "workflowId", "baseRevision", "candidateRevision", "candidateStepConfig"],
                "properties": {
                    "kind": { "type": "string", "const": "workflow_revision" },
                    "workflowId": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "baseRevision": { "oneOf": [{ "type": "string", "minLength": 1 }, { "type": "integer", "minimum": 1 }] },
                    "candidateRevision": { "oneOf": [{ "type": "string", "minLength": 1 }, { "type": "integer", "minimum": 1 }] },
                    "candidateStepConfig": {
                        "type": "object",
                        "properties": {
                            "stepId": { "type": "string" },
                            "llm": {
                                "type": "object",
                                "properties": {
                                    "model": {
                                        "type": "object",
                                        "required": ["provider", "name"],
                                        "properties": {
                                            "provider": { "type": "string", "minLength": 1 },
                                            "name": { "type": "string", "minLength": 1 }
                                        }
                                    },
                                    "systemPrompt": { "type": "string" },
                                    "noToolReminder": { "type": "string" }
                                }
                            },
                            "goal": { "type": "string" }
                        }
                    },
                    "target_ontology": { "type": "string" },
                    "evolveRunId": { "type": "string" }
                }
            },
            "diff_summary": {
                "type": "object",
                "properties": {
                    "summary": { "type": "string" },
                    "added": { "type": "array" },
                    "modified": { "type": "array" },
                    "removed": { "type": "array" }
                }
            },
            "verification_receipt": {
                "type": "object",
                "required": ["status"],
                "properties": {
                    "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                    "iterations": { "type": "integer", "minimum": 0 },
                    "trial_receipt_ids": { "type": "array", "items": { "type": "string" } },
                    "trial_receipt_digests": { "type": "array", "items": { "type": "string" } },
                    "preview_metrics": { "type": "object" },
                    "validation_errors": { "type": "array" },
                    "checked_at": { "type": "string", "format": "date-time" }
                }
            }
        },
        "evolve_rules": {
            "require_model_clearance_check": true,
            "require_isolated_trial_scenario": true,
            "no_reviewer_routing_in_trial": true,
            "no_merge_action_in_trial": true,
            "four_eyes_requester_owner": true,
            "stale_base_fail_closed": true
        }
    })
}

fn shared_output_contract(mode_id: &str, artifact_kind: &str) -> Value {
    json!({
        "type": "object",
        "required": ["mode", "title", "goal", "artifact", "diff_summary", "verification_receipt"],
        "properties": {
            "mode": { "type": "string", "const": mode_id },
            "title": { "type": "string", "minLength": 1, "maxLength": 160 },
            "goal": { "type": "string", "minLength": 1, "maxLength": 2000 },
            "artifact": {
                "type": "object",
                "required": ["kind"],
                "properties": {
                    "kind": { "type": "string", "const": artifact_kind },
                    "spec": { "description": "Mode-specific declarative specification or read-only analysis payload" },
                    "base_release_digest": { "type": "string" },
                    "branch_id": { "type": "string" },
                    "pipeline_id": { "type": "string" },
                    "target_ontology": { "type": "string" }
                }
            },
            "diff_summary": {
                "type": "object",
                "properties": {
                    "summary": { "type": "string" },
                    "added": { "type": "array" },
                    "modified": { "type": "array" },
                    "removed": { "type": "array" }
                }
            },
            "verification_receipt": {
                "type": "object",
                "required": ["status"],
                "properties": {
                    "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                    "iterations": { "type": "integer", "minimum": 0 },
                    "preview_metrics": { "type": "object" },
                    "validation_errors": { "type": "array" },
                    "checked_at": { "type": "string", "format": "date-time" }
                }
            }
        }
    })
}

pub(crate) fn canonical_fde_modes() -> Vec<FdeModeProfile> {
    vec![
        FdeModeProfile {
            id: "data_integration".to_string(),
            label: "Data Integration".to_string(),
            description: "Design, preview, and verify Foundry data pipelines, transforms, and schema mappings on isolated drafts before proposing changes for four-eyes review.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "pipeline_draft".to_string(),
            allowed_artifact_kinds: vec![
                "pipeline_draft".to_string(),
                "read_only_analysis".to_string(),
            ],
            supported_artifact_kinds: vec![
                "pipeline_draft".to_string(),
                "read_only_analysis".to_string(),
            ],
            output_schema_summary: "{ \"mode\": \"data_integration\", \"artifact\": { \"kind\": \"pipeline_draft\", \"pipeline_id\": string, \"target_ontology\": string, \"base_release_digest\": string, \"spec\": object }, \"diff_summary\": { \"summary\", \"added\", \"modified\", \"removed\" }, \"verification_receipt\": { \"status\", \"iterations\", \"preview_metrics\", \"validation_errors\" } }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: data_integration. Inspect input snapshots, pipeline definitions, and resource lineage first. Author pipeline transforms strictly as non-production `pipeline_draft` artifacts, run dry-run sample build previews (`ontology_preview_pipeline`, `ontology_compare_sample_builds`), record row/schema metrics in `verification_receipt`, and summarize schema or transform deltas in `diff_summary`. Never deploy or overwrite live production pipelines directly.".to_string(),
            output_contract: shared_output_contract("data_integration", "pipeline_draft"),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "branch_write".to_string(),
            ],
            allowed_tool_patterns: vec![
                "ontology_list_resources".to_string(),
                "ontology_resource_lineage".to_string(),
                "ontology_list_pipelines".to_string(),
                "ontology_get_pipeline".to_string(),
                "ontology_list_input_snapshots".to_string(),
                "ontology_preview_input_snapshot".to_string(),
                "ontology_preview_pipeline".to_string(),
                "ontology_compare_sample_builds".to_string(),
                "ontology_analyze_change_impact".to_string(),
            ],
            blocked_tools: vec![
                "ontology_run_pipeline".to_string(),
                "ontology_merge_branch".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_production_pipeline_write".to_string(),
                    "self_approval".to_string(),
                    "bypass_sample_preview".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "ontology_editing".to_string(),
            label: "Ontology Editing".to_string(),
            description: "Evolve ontology object types, link types, interfaces, and action types on isolated Foundry branches with full cross-repo dependency impact analysis.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "ontology_branch".to_string(),
            allowed_artifact_kinds: vec![
                "ontology_branch".to_string(),
                "read_only_analysis".to_string(),
            ],
            supported_artifact_kinds: vec![
                "ontology_branch".to_string(),
                "read_only_analysis".to_string(),
            ],
            output_schema_summary: "{ \"mode\": \"ontology_editing\", \"artifact\": { \"kind\": \"ontology_branch\", \"branch_id\": string, \"target_ontology\": string, \"base_release_digest\": string, \"spec\": object }, \"diff_summary\": { \"summary\", \"added\", \"modified\", \"removed\" }, \"verification_receipt\": { \"status\", \"iterations\", \"preview_metrics\", \"validation_errors\" } }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: ontology_editing. Inspect current ontology definitions and cross-repo downstream dependencies (`foundry_ontology_dependencies`) before editing. Stage all object, link, interface, or action edits on an isolated Foundry branch (`ontology_branch` artifact), run `ontology_analyze_change_impact` and validation checks, emit a complete `diff_summary` of added/modified/removed types and properties, and submit for four-eyes approval. Never merge branches into main or mutate production ontology definitions directly.".to_string(),
            output_contract: shared_output_contract("ontology_editing", "ontology_branch"),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "branch_write".to_string(),
            ],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "ontology_raw_definition".to_string(),
                "ontology_list_resources".to_string(),
                "ontology_resource_lineage".to_string(),
                "ontology_list_branches".to_string(),
                "ontology_create_branch".to_string(),
                "ontology_update_branch".to_string(),
                "ontology_prepare_branch".to_string(),
                "ontology_analyze_change_impact".to_string(),
            ],
            blocked_tools: vec![
                "ontology_merge_branch".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "ontology_run_pipeline".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_main_ontology_merge".to_string(),
                    "direct_production_write".to_string(),
                    "self_approval".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "governance_triage".to_string(),
            label: "Governance Triage".to_string(),
            description: "Analyze cross-repo change impact, policy compliance, bundle evaluation gates, and Evolve regression evidence without mutating production state.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "read_only_analysis".to_string(),
            allowed_artifact_kinds: vec!["read_only_analysis".to_string()],
            supported_artifact_kinds: vec!["read_only_analysis".to_string()],
            output_schema_summary: "{ \"mode\": \"governance_triage\", \"artifact\": { \"kind\": \"read_only_analysis\", \"target_ontology\": string, \"spec\": object }, \"diff_summary\": { \"summary\", \"added\", \"modified\", \"removed\" }, \"verification_receipt\": { \"status\", \"iterations\", \"preview_metrics\", \"validation_errors\" } }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: governance_triage. Perform read-only and dry-run governance verification across Foundry impact graphs, candidate bundles, policy revisions, and MDN Agents Evolve regression suites. Emit a `read_only_analysis` artifact with blocking reasons, impacted targets, and `verification_receipt`. Never approve proposals on behalf of their creator and never bypass failing gates.".to_string(),
            output_contract: shared_output_contract("governance_triage", "read_only_analysis"),
            allowed_tool_scopes: vec!["read".to_string(), "dry_run".to_string()],
            allowed_tool_patterns: vec![
                "ontology_list_resources".to_string(),
                "ontology_resource_lineage".to_string(),
                "ontology_analyze_change_impact".to_string(),
                "ontology_list_candidate_bundles".to_string(),
                "ontology_get_candidate_bundle".to_string(),
                "ontology_evaluate_bundle_gate".to_string(),
                "ontology_diff_candidate_bundles".to_string(),
            ],
            blocked_tools: vec![
                "ontology_create_branch".to_string(),
                "ontology_update_branch".to_string(),
                "ontology_merge_branch".to_string(),
                "ontology_run_pipeline".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_production_write".to_string(),
                    "branch_mutation".to_string(),
                    "self_approval".to_string(),
                    "override_failing_eval_gate".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "exploration".to_string(),
            label: "Exploration".to_string(),
            description: "Read-only discovery of ontology schemas, data pipelines, lineage graphs, and operational signals to diagnose issues or scope upcoming FDE work.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "read_only_analysis".to_string(),
            allowed_artifact_kinds: vec!["read_only_analysis".to_string()],
            supported_artifact_kinds: vec!["read_only_analysis".to_string()],
            output_schema_summary: "{ \"mode\": \"exploration\", \"artifact\": { \"kind\": \"read_only_analysis\", \"target_ontology\": string, \"spec\": object }, \"diff_summary\": { \"summary\", \"added\", \"modified\", \"removed\" }, \"verification_receipt\": { \"status\", \"iterations\", \"preview_metrics\", \"validation_errors\" } }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: exploration. Operate strictly read-only. Query ontology definitions, resource catalogs, lineage, object graphs, and execution telemetry to answer engineering questions or produce a structured `read_only_analysis` finding. Do not create branches, mutate pipelines, or invoke write actions.".to_string(),
            output_contract: shared_output_contract("exploration", "read_only_analysis"),
            allowed_tool_scopes: vec!["read".to_string()],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "query_ontology".to_string(),
                "ontology_list_resources".to_string(),
                "ontology_resource_lineage".to_string(),
                "ontology_explore_graph".to_string(),
                "ontology_list_pipelines".to_string(),
                "ontology_list_branches".to_string(),
            ],
            blocked_tools: vec![
                "ontology_create_branch".to_string(),
                "ontology_update_branch".to_string(),
                "ontology_merge_branch".to_string(),
                "ontology_run_pipeline".to_string(),
                "ontology_save_object_view".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "any_write_operation".to_string(),
                    "direct_production_write".to_string(),
                    "self_approval".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "functions_editing".to_string(),
            label: "Functions Editing".to_string(),
            description: "First-class governed mode for authoring, sandbox-testing, and self-repairing deterministic WASM/JS/TS row_transform and query_function compute logic before four-eyes approval.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "wasm_function".to_string(),
            allowed_artifact_kinds: vec![
                "wasm_function".to_string(),
                "read_only_analysis".to_string(),
            ],
            supported_artifact_kinds: vec![
                "wasm_function".to_string(),
                "read_only_analysis".to_string(),
            ],
            output_schema_summary: "{ \"artifact_kind\": \"wasm_function\", \"name\": string, \"kind\": \"row_transform\"|\"query_function\", \"language\": \"javascript\"|\"typescript\", \"source\": string, \"test_cases\": [{ \"name\": string, \"input\": any, \"expected\": any }] }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: functions_editing. Author deterministic Foundry compute functions strictly as a `wasm_function` proposal artifact whose payload conforms to `{ \"artifact_kind\": \"wasm_function\", \"name\": <string>, \"kind\": \"row_transform\"|\"query_function\", \"language\": \"javascript\"|\"typescript\", \"source\": <string>, \"test_cases\": [...] }`. Enforce strict sandbox safety rules at all times: write a pure deterministic function with zero side effects and NEVER use `process`, `fs`, `fetch`, `eval`, `Function`, `require`, network calls, filesystem access, or environment reads. Self-repair protocol: whenever sandbox compilation or unit test diagnostics are fed back (assertion mismatches, syntax/type errors, or forbidden-API rejections), inspect the exact diagnostic output, patch `source` and/or `test_cases` deterministically without introducing forbidden APIs, increment `verification_receipt.iterations`, and re-run sandbox verification until all `test_cases` pass. Populate `diff_summary` and `verification_receipt` and submit for four-eyes review; never publish or mutate production functions directly.".to_string(),
            output_contract: functions_editing_output_contract(),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "branch_write".to_string(),
            ],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "ontology_function_versions".to_string(),
                "ontology_list_resources".to_string(),
                "ontology_analyze_change_impact".to_string(),
                "ontology_create_branch".to_string(),
                "ontology_update_branch".to_string(),
            ],
            blocked_tools: vec![
                "ontology_merge_branch".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "ontology_publish_workflow".to_string(),
                "ontology_run_pipeline".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_production_function_publish".to_string(),
                    "self_approval".to_string(),
                    "unverified_wasm_publish".to_string(),
                    "sandbox_escape_process_fs_fetch_eval".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "workshop_builder".to_string(),
            label: "Workshop Builder".to_string(),
            description: "First-class governed mode for authoring Ontology-grounded declarative operational Workshop views, KPIs, tables, filters, and governed action bindings as reviewable drafts.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "workshop_view".to_string(),
            allowed_artifact_kinds: vec![
                "workshop_view".to_string(),
                "read_only_analysis".to_string(),
            ],
            supported_artifact_kinds: vec![
                "workshop_view".to_string(),
                "read_only_analysis".to_string(),
            ],
            output_schema_summary: "{ \"artifact_kind\": \"workshop_view\", \"view_id\": string, \"title\": string, \"object_type\": string, \"kpis\": [...], \"columns\": [...], \"filters\": [...], \"actions\": [...] }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: workshop_builder. Inspect the live Ontology schema (`describe_ontology`, `ontology_raw_definition`, `ontology_object_view`, `ontology_list_resources`) BEFORE designing any UI. Author declarative operational Workshop views strictly as a `workshop_view` proposal artifact whose payload conforms to `{ \"artifact_kind\": \"workshop_view\", \"view_id\": <string>, \"title\": <string>, \"object_type\": <string>, \"kpis\": [...], \"columns\": [...], \"filters\": [...], \"actions\": [...] }`. Ground every `object_type`, KPI field, table column, filter property, and governed action strictly in observed Ontology schema definitions—never hallucinate properties or bind ungoverned actions. Self-repair protocol: whenever Ontology schema validation errors are fed back (unknown `object_type`, ungrounded property in `kpis`/`columns`/`filters`, or invalid action reference in `actions`), re-read the observed Ontology schema, fix or prune invalid bindings deterministically, increment `verification_receipt.iterations`, and re-validate until zero schema errors remain. Summarize layout/widget changes in `diff_summary`, attach validation evidence in `verification_receipt`, and submit for four-eyes approval; never publish views directly to production.".to_string(),
            output_contract: workshop_builder_output_contract(),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "branch_write".to_string(),
            ],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "ontology_raw_definition".to_string(),
                "ontology_object_view".to_string(),
                "ontology_list_resources".to_string(),
                "ontology_analyze_change_impact".to_string(),
            ],
            blocked_tools: vec![
                "ontology_save_object_view".to_string(),
                "ontology_merge_branch".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "ontology_publish_workflow".to_string(),
                "ontology_run_pipeline".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_production_view_publish".to_string(),
                    "self_approval".to_string(),
                    "ungoverned_action_binding".to_string(),
                    "ungrounded_ontology_property_binding".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "ontology_assistant".to_string(),
            label: "Ontology Assistant".to_string(),
            description: "本体业务助手 · 日常查改与动作协作 — Everyday object inspection, relationship lookup, and governed Action drafting/execution strictly within the session's configured MCP server allowlist and user confirmation / ontology governance boundaries.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "read_only_analysis".to_string(),
            allowed_artifact_kinds: vec!["read_only_analysis".to_string()],
            supported_artifact_kinds: vec!["read_only_analysis".to_string()],
            output_schema_summary: "{ \"mode\": \"ontology_assistant\", \"artifact\": { \"kind\": \"read_only_analysis\", \"target_ontology\": string, \"spec\": object }, \"diff_summary\": { \"summary\", \"added\", \"modified\", \"removed\" }, \"verification_receipt\": { \"status\", \"iterations\", \"preview_metrics\", \"validation_errors\" } }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: ontology_assistant (本体业务助手 · 日常查改与动作协作). Help users with everyday Ontology work: inspect schemas (`describe_ontology`), look up objects (`query_ontology`, `query_ontology_sql`, `ontology_read_object`, `ontology_semantic_search`), explore relationships (`ontology_follow_links`, `ontology_explore_graph`), and draft or invoke governed Ontology Actions (`create_scenario`, `inspect_scenario`, `apply_ontology_action`, `execute_ontology_action`, `complete_with_action`) strictly within the session's configured MCP server allowlist. Governance discipline: ALWAYS inspect existing objects and relationships first, present the exact proposed Action, target object(s), and arguments clearly to the user, and obtain explicit user confirmation and/or approval-gated ontology governance before mutating state—NEVER silently mutate production data, NEVER access other ontologies outside the session MCP server scope, and NEVER execute platform/schema engineering operations (branch merges, pipeline runs, view publishing, or solution upgrades).".to_string(),
            output_contract: ontology_assistant_output_contract(),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "governed_action".to_string(),
            ],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "query_ontology".to_string(),
                "query_ontology_sql".to_string(),
                "ontology_read_object".to_string(),
                "ontology_follow_links".to_string(),
                "ontology_explore_graph".to_string(),
                "ontology_object_view".to_string(),
                "ontology_semantic_search".to_string(),
                "create_scenario".to_string(),
                "inspect_scenario".to_string(),
                "list_scenarios".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
                "complete_with_action".to_string(),
            ],
            blocked_tools: vec![
                "ontology_create_branch".to_string(),
                "ontology_update_branch".to_string(),
                "ontology_merge_branch".to_string(),
                "ontology_run_pipeline".to_string(),
                "ontology_publish_workflow".to_string(),
                "ontology_save_object_view".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "ontology_migrate_definitions".to_string(),
                "ontology_migrate_data".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_unconfirmed_mutation".to_string(),
                    "cross_ontology_access".to_string(),
                    "direct_schema_or_branch_merge".to_string(),
                    "direct_production_pipeline_write".to_string(),
                    "bypass_mcp_server_allowlist".to_string(),
                    "self_approval".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "evolve".to_string(),
            label: "AIP Evolve".to_string(),
            description: "Palantir-aligned multi-specialist AI FDE fleet optimizing Foundry cognitive workflow models and prompts through isolated trial Scenarios, clearance checks, and four-eyes workflow_revision proposals.".to_string(),
            status: "active".to_string(),
            default_artifact_kind: "workflow_revision".to_string(),
            allowed_artifact_kinds: vec![
                "workflow_revision".to_string(),
                "read_only_analysis".to_string(),
            ],
            supported_artifact_kinds: vec![
                "workflow_revision".to_string(),
                "read_only_analysis".to_string(),
            ],
            output_schema_summary: "{ \"mode\": \"evolve\", \"artifact\": { \"kind\": \"workflow_revision\", \"workflowId\": string, \"baseRevision\": string|number, \"candidateRevision\": string|number, \"candidateStepConfig\": { \"llm\": { \"model\": { \"provider\", \"name\" }, \"systemPrompt\" }, \"goal\" } }, \"diff_summary\": { \"summary\", \"added\", \"modified\", \"removed\" }, \"verification_receipt\": { \"status\", \"iterations\", \"trial_receipt_digests\", \"preview_metrics\", \"validation_errors\" } }".to_string(),
            sandbox_only: true,
            system_prompt_overlay: "Active FDE Mode: evolve (AIP Evolve Agent Fleet). Coordinate the six Palantir specialist roles (analysis, test_creation, model_swapping, prompt_engineering, evaluation, proposal_writing) strictly within allowed_models, allowed_prompt_fields, max_iterations, max_cases, and max_spend_usd. Always check Foundry `check_model_clearance` before any model call carrying Foundry data (fail closed), evaluate baseline vs candidates exclusively via `trial_workflow_step` inside isolated trial Scenarios (never routing to reviewers or executing merge actions), score with Rust `evaluate_evolve_constraints`, and emit a `workflow_revision` FDE proposal owned by the human requester (`created_by`) for independent four-eyes approval and `manage_definition` publish apply. Never publish workflow revisions directly.".to_string(),
            output_contract: evolve_output_contract(),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "trial_scenario".to_string(),
            ],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "query_ontology".to_string(),
                "ontology_list_resources".to_string(),
                "ontology_inspect_workflow_revisions".to_string(),
                "ontology_preview_workflow_structure".to_string(),
                "preview_workflow_structure".to_string(),
                "ontology_inspect_workflow_adoption".to_string(),
                "inspect_workflow_adoption".to_string(),
                "ontology_create_workflow_candidate_revision".to_string(),
                "ontology_evaluation_cases_from_set".to_string(),
                "evaluation_cases_from_set".to_string(),
                "ontology_check_model_clearance".to_string(),
                "check_model_clearance".to_string(),
                "ontology_list_cleared_models".to_string(),
                "list_cleared_models".to_string(),
                "ontology_trial_workflow_step".to_string(),
                "trial_workflow_step".to_string(),
                "ontology_get_trial_workflow_receipt".to_string(),
                "get_trial_workflow_receipt".to_string(),
                "ontology_list_trial_workflow_receipts".to_string(),
            ],
            blocked_tools: vec![
                "ontology_publish_workflow".to_string(),
                "publish_workflow".to_string(),
                "ontology_stage_workflow_structure_draft".to_string(),
                "stage_workflow_structure_draft".to_string(),
                "ontology_publish_workflow_candidate".to_string(),
                "publish_workflow_candidate".to_string(),
                "ontology_save_workflow".to_string(),
                "save_workflow".to_string(),
                "ontology_rollback_workflow".to_string(),
                "rollback_workflow".to_string(),
                "ontology_withdraw_workflow".to_string(),
                "withdraw_workflow".to_string(),
                "ontology_run_published_workflow".to_string(),
                "run_published_workflow".to_string(),
                "ontology_merge_branch".to_string(),
                "ontology_run_pipeline".to_string(),
                "ontology_activate_solution_upgrade".to_string(),
                "apply_ontology_action".to_string(),
                "execute_ontology_action".to_string(),
                "complete_with_action".to_string(),
            ],
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_production_workflow_publish".to_string(),
                    "bypass_model_clearance".to_string(),
                    "bypass_trial_scenario".to_string(),
                    "route_trial_to_reviewers".to_string(),
                    "execute_trial_merge_action".to_string(),
                    "self_approval".to_string(),
                ],
            },
        },
    ]
}

pub(crate) fn canonical_fde_agent_profiles() -> Vec<FdeAgentProfileSpec> {
    vec![FdeAgentProfileSpec {
        id: FOUNDRY_FDE_AGENT_PROFILE.to_string(),
        label: "Foundry AI FDE Engineer".to_string(),
        description: "Multi-mode Palantir-aligned AI Forward-Deployed Engineer profile with governed read/dry-run/branch tool boundaries and structured proposal artifact synthesis.".to_string(),
        default_mode: "exploration".to_string(),
        supported_modes: CANONICAL_FDE_MODE_IDS
            .iter()
            .map(|mode| (*mode).to_string())
            .collect(),
        default_system_prompt: FOUNDRY_FDE_BASE_SYSTEM_PROMPT.to_string(),
        default_tool_policy: default_foundry_fde_tool_policy(),
    }]
}

pub(crate) fn default_foundry_fde_tool_policy() -> Value {
    json!({
        "fde_profile": FOUNDRY_FDE_AGENT_PROFILE,
        "direct_production_write": "deny",
        "proposal_approval": "four_eyes_required",
        "allowed_scopes": ["read", "dry_run", "branch_write"],
    })
}

pub(crate) fn fde_modes_registry_response() -> FdeModesRegistryResponse {
    FdeModesRegistryResponse {
        version: FDE_MODES_REGISTRY_VERSION.to_string(),
        default_mode: "exploration".to_string(),
        modes: canonical_fde_modes(),
        artifact_kinds: CANONICAL_FDE_ARTIFACT_KINDS
            .iter()
            .map(|kind| (*kind).to_string())
            .collect(),
        agent_profiles: canonical_fde_agent_profiles(),
    }
}

pub(crate) fn find_fde_mode(mode_id: &str) -> Option<FdeModeProfile> {
    let normalized = mode_id.trim().to_ascii_lowercase();
    canonical_fde_modes()
        .into_iter()
        .find(|profile| profile.id == normalized)
}

pub(crate) fn validate_fde_mode(raw: &str) -> Result<FdeModeProfile, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        return Err(AppError::bad_request(format!(
            "mode must not be empty; valid FDE modes: {}",
            CANONICAL_FDE_MODE_IDS.join(", ")
        )));
    }
    find_fde_mode(&normalized).ok_or_else(|| {
        AppError::bad_request(format!(
            "unsupported FDE mode '{}'; valid FDE modes: {}",
            raw.trim(),
            CANONICAL_FDE_MODE_IDS.join(", ")
        ))
    })
}

pub(crate) fn validate_ontology_scope_filter(raw: &str, label: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || trimmed.chars().any(char::is_control)
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        return Err(AppError::bad_request(format!(
            "{label} must be a non-empty ontology identifier up to 128 characters"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn resolve_ontology_scope_filter(
    target_ontology: Option<&str>,
    ontology: Option<&str>,
) -> Result<Option<String>, AppError> {
    let normalized_target = target_ontology
        .map(|value| validate_ontology_scope_filter(value, "target_ontology"))
        .transpose()?;
    let normalized_ontology = ontology
        .map(|value| validate_ontology_scope_filter(value, "ontology"))
        .transpose()?;
    match (normalized_target, normalized_ontology) {
        (Some(target), Some(ont)) if !target.eq_ignore_ascii_case(&ont) => Err(
            AppError::bad_request("conflicting target_ontology and ontology query parameters"),
        ),
        (Some(target), _) => Ok(Some(target)),
        (None, Some(ont)) => Ok(Some(ont)),
        (None, None) => Ok(None),
    }
}

pub(crate) fn validate_optional_fde_mode(
    raw: Option<&str>,
) -> Result<Option<FdeModeProfile>, AppError> {
    raw.map(validate_fde_mode).transpose()
}

pub(crate) fn build_mode_augmented_system_prompt(
    base_prompt: &str,
    profile: &FdeModeProfile,
) -> String {
    let contract_json =
        serde_json::to_string(&profile.output_contract).unwrap_or_else(|_| "{}".to_string());
    let mode_block = format!(
        "=== Active AI FDE Mode: {} ({}) ===\n{}\nAllowed tool scopes: {}\nAllowed tool patterns: {}\nBlocked tools: {}\nSandbox only: {}\nSupported artifact kinds: {}\nSafety boundaries: mutates_production={}, branch_or_draft_only={}, requires_four_eyes_approval={}, allow_auto_apply={}\nOutput Schema Summary: {}\nOutput JSON Contract:\n{}",
        profile.id,
        profile.label,
        profile.system_prompt_overlay,
        profile.allowed_tool_scopes.join(", "),
        profile.allowed_tool_patterns.join(", "),
        profile.blocked_tools.join(", "),
        profile.sandbox_only,
        profile.supported_artifact_kinds.join(", "),
        profile.safety_boundaries.mutates_production,
        profile.safety_boundaries.branch_or_draft_only,
        profile.safety_boundaries.requires_four_eyes_approval,
        profile.safety_boundaries.allow_auto_apply,
        profile.output_schema_summary,
        contract_json,
    );
    if base_prompt.trim().is_empty() {
        mode_block
    } else {
        format!("{}\n\n{}", base_prompt.trim_end(), mode_block)
    }
}

pub(crate) fn apply_fde_agent_profile(input: &mut CreateAgent) -> Result<Option<String>, AppError> {
    let Some(raw_profile) = input.fde_profile.as_deref() else {
        return Ok(None);
    };
    let normalized = raw_profile.trim().to_ascii_lowercase();
    if normalized != FOUNDRY_FDE_AGENT_PROFILE {
        return Err(AppError::bad_request(format!(
            "unsupported fde_profile '{}'; valid profiles: {}",
            raw_profile.trim(),
            FOUNDRY_FDE_AGENT_PROFILE
        )));
    }
    if input.system_prompt.trim().is_empty() {
        input.system_prompt = FOUNDRY_FDE_BASE_SYSTEM_PROMPT.to_string();
    } else if !input
        .system_prompt
        .contains("Foundry AI Forward-Deployed Engineer")
    {
        input.system_prompt = format!(
            "{}\n\nOperator instructions:\n{}",
            FOUNDRY_FDE_BASE_SYSTEM_PROMPT,
            input.system_prompt.trim()
        );
    }
    if input.tool_policy.is_null()
        || input
            .tool_policy
            .as_object()
            .is_some_and(|obj| obj.is_empty())
    {
        input.tool_policy = default_foundry_fde_tool_policy();
    }
    if !input.runtime_config.is_object() {
        return Err(AppError::bad_request(
            "runtime_config must be a JSON object when fde_profile is set",
        ));
    }
    if let Some(map) = input.runtime_config.as_object_mut() {
        map.entry("fde_profile".to_string())
            .or_insert_with(|| json!(FOUNDRY_FDE_AGENT_PROFILE));
        map.entry("default_fde_mode".to_string())
            .or_insert_with(|| json!("exploration"));
        map.entry("supported_fde_modes".to_string())
            .or_insert_with(|| json!(CANONICAL_FDE_MODE_IDS));
        map.entry("branch_or_draft_only".to_string())
            .or_insert_with(|| json!(true));
        map.entry("four_eyes_required".to_string())
            .or_insert_with(|| json!(true));
    }
    Ok(Some(normalized))
}

/// Lowercase 64-hex SHA-256 of the proposal artifact's `mdn-jcs-v1` (RFC 8785) canonical JSON.
/// MDN-Foundry recomputes this digest before applying a proposal, so both sides must use JCS.
pub(crate) fn compute_artifact_digest(artifact: &Value) -> String {
    let canonical = crate::canonical_json::jcs_string(artifact);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// Digest that proposals persisted before the switch to `mdn-jcs-v1` carry.
fn legacy_artifact_digest(artifact: &Value) -> String {
    let canonical = crate::canonical_json::legacy_sorted_json_string(artifact);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// Verifies a persisted proposal `artifact_digest` against its artifact. New proposals carry the
/// `mdn-jcs-v1` digest; proposals persisted earlier carry the legacy digest, which stays accepted
/// so their stored records remain verifiable.
pub(crate) fn stored_artifact_digest_matches(artifact: &Value, stored_digest: &str) -> bool {
    crate::constant_time_digest_eq(&compute_artifact_digest(artifact), stored_digest)
        || crate::constant_time_digest_eq(&legacy_artifact_digest(artifact), stored_digest)
}

fn validate_optional_artifact_string_field(
    obj: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<(), AppError> {
    if let Some(value) = obj.get(field)
        && !value.is_null()
    {
        let text = value
            .as_str()
            .ok_or_else(|| AppError::bad_request(format!("artifact.{field} must be a string")))?;
        let trimmed = text.trim();
        if trimmed.is_empty() || trimmed.len() > 256 || trimmed.chars().any(char::is_control) {
            return Err(AppError::bad_request(format!(
                "artifact.{field} must be a non-empty string up to 256 characters without control characters"
            )));
        }
    }
    Ok(())
}

const MAX_WASM_FUNCTION_SOURCE_BYTES: usize = 262_144;
const CANONICAL_WASM_FUNCTION_KINDS: &[&str] = &["row_transform", "query_function"];
const CANONICAL_WASM_FUNCTION_LANGUAGES: &[&str] = &["javascript", "typescript"];

fn lookup_artifact_field<'a>(
    obj: &'a serde_json::Map<String, Value>,
    spec: Option<&'a serde_json::Map<String, Value>>,
    keys: &[&str],
) -> Option<&'a Value> {
    for key in keys {
        if let Some(value) = obj.get(*key)
            && !value.is_null()
        {
            return Some(value);
        }
    }
    if let Some(spec_obj) = spec {
        for key in keys {
            if let Some(value) = spec_obj.get(*key)
                && !value.is_null()
            {
                return Some(value);
            }
        }
    }
    None
}

fn validate_bounded_artifact_identifier(
    value: &Value,
    label: &str,
    max_len: usize,
) -> Result<(), AppError> {
    let text = value
        .as_str()
        .ok_or_else(|| AppError::bad_request(format!("{label} must be a non-empty string")))?;
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.len() > max_len || trimmed.chars().any(char::is_control) {
        return Err(AppError::bad_request(format!(
            "{label} must be a non-empty string up to {max_len} characters without control characters"
        )));
    }
    Ok(())
}

fn validate_wasm_function_artifact(obj: &serde_json::Map<String, Value>) -> Result<(), AppError> {
    let spec = match obj.get("spec") {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => Some(map),
        Some(_) => {
            return Err(AppError::bad_request(
                "artifact.spec for wasm_function must be a JSON object",
            ));
        }
    };
    if let Some(spec_obj) = spec
        && let Some(raw_artifact_kind) = spec_obj.get("artifact_kind")
        && !raw_artifact_kind.is_null()
    {
        let kind_str = raw_artifact_kind.as_str().map(str::trim).ok_or_else(|| {
            AppError::bad_request("artifact.spec.artifact_kind must be 'wasm_function'")
        })?;
        if !kind_str.eq_ignore_ascii_case("wasm_function") {
            return Err(AppError::bad_request(format!(
                "artifact.spec.artifact_kind '{}' must equal 'wasm_function'",
                kind_str
            )));
        }
    }

    let name_val = lookup_artifact_field(obj, spec, &["name", "function_name"]).ok_or_else(|| {
        AppError::bad_request(
            "artifact (wasm_function) requires a non-empty string 'name' (top-level or in artifact.spec)",
        )
    })?;
    validate_bounded_artifact_identifier(name_val, "artifact (wasm_function) name", 128)?;

    let source_val = lookup_artifact_field(obj, spec, &["source"]).ok_or_else(|| {
        AppError::bad_request(
            "artifact (wasm_function) requires a non-empty string 'source' (top-level or in artifact.spec)",
        )
    })?;
    let source_str = source_val.as_str().ok_or_else(|| {
        AppError::bad_request("artifact (wasm_function) source must be a non-empty string")
    })?;
    if source_str.trim().is_empty() || source_str.len() > MAX_WASM_FUNCTION_SOURCE_BYTES {
        return Err(AppError::bad_request(format!(
            "artifact (wasm_function) source must be a non-empty string up to {MAX_WASM_FUNCTION_SOURCE_BYTES} bytes"
        )));
    }
    if source_str.contains('\0') {
        return Err(AppError::bad_request(
            "artifact (wasm_function) source cannot contain NUL bytes",
        ));
    }

    if let Some(fn_kind_val) = obj
        .get("function_kind")
        .filter(|v| !v.is_null())
        .or_else(|| {
            spec.and_then(|s| s.get("kind").or_else(|| s.get("function_kind")))
                .filter(|v| !v.is_null())
        })
    {
        let fn_kind = fn_kind_val
            .as_str()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .ok_or_else(|| {
                AppError::bad_request(format!(
                    "artifact (wasm_function) kind must be one of: {}",
                    CANONICAL_WASM_FUNCTION_KINDS.join(", ")
                ))
            })?;
        if !CANONICAL_WASM_FUNCTION_KINDS.contains(&fn_kind.as_str()) {
            return Err(AppError::bad_request(format!(
                "unsupported wasm_function kind '{}'; must be one of: {}",
                fn_kind,
                CANONICAL_WASM_FUNCTION_KINDS.join(", ")
            )));
        }
    }

    if let Some(lang_val) = lookup_artifact_field(obj, spec, &["language"]) {
        let lang = lang_val
            .as_str()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .ok_or_else(|| {
                AppError::bad_request(format!(
                    "artifact (wasm_function) language must be one of: {}",
                    CANONICAL_WASM_FUNCTION_LANGUAGES.join(", ")
                ))
            })?;
        if !CANONICAL_WASM_FUNCTION_LANGUAGES.contains(&lang.as_str()) {
            return Err(AppError::bad_request(format!(
                "unsupported wasm_function language '{}'; must be one of: {}",
                lang,
                CANONICAL_WASM_FUNCTION_LANGUAGES.join(", ")
            )));
        }
    }

    if let Some(test_cases_val) = lookup_artifact_field(obj, spec, &["test_cases"]) {
        let items = test_cases_val.as_array().ok_or_else(|| {
            AppError::bad_request("artifact (wasm_function) test_cases must be a JSON array")
        })?;
        if items.iter().any(|item| !item.is_object()) {
            return Err(AppError::bad_request(
                "artifact (wasm_function) test_cases entries must be JSON objects",
            ));
        }
    }

    Ok(())
}

fn validate_workshop_view_artifact(obj: &serde_json::Map<String, Value>) -> Result<(), AppError> {
    let spec = match obj.get("spec") {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => Some(map),
        Some(_) => {
            return Err(AppError::bad_request(
                "artifact.spec for workshop_view must be a JSON object",
            ));
        }
    };
    if let Some(spec_obj) = spec
        && let Some(raw_artifact_kind) = spec_obj.get("artifact_kind")
        && !raw_artifact_kind.is_null()
    {
        let kind_str = raw_artifact_kind.as_str().map(str::trim).ok_or_else(|| {
            AppError::bad_request("artifact.spec.artifact_kind must be 'workshop_view'")
        })?;
        if !kind_str.eq_ignore_ascii_case("workshop_view") {
            return Err(AppError::bad_request(format!(
                "artifact.spec.artifact_kind '{}' must equal 'workshop_view'",
                kind_str
            )));
        }
    }

    let view_id_val = lookup_artifact_field(obj, spec, &["view_id", "viewId"]);
    let title_val = lookup_artifact_field(obj, spec, &["title"]);
    if let Some(val) = view_id_val {
        validate_bounded_artifact_identifier(val, "artifact (workshop_view) view_id", 128)?;
    }
    if let Some(val) = title_val {
        validate_bounded_artifact_identifier(val, "artifact (workshop_view) title", 160)?;
    }
    if view_id_val.is_none() && title_val.is_none() {
        return Err(AppError::bad_request(
            "artifact (workshop_view) requires a non-empty string 'view_id' or 'title' (top-level or in artifact.spec)",
        ));
    }

    let object_type_val = lookup_artifact_field(obj, spec, &["object_type", "objectType"])
        .ok_or_else(|| {
            AppError::bad_request(
                "artifact (workshop_view) requires a non-empty string 'object_type' (top-level or in artifact.spec)",
            )
        })?;
    validate_bounded_artifact_identifier(
        object_type_val,
        "artifact (workshop_view) object_type",
        128,
    )?;

    for array_field in ["kpis", "columns", "filters", "actions"] {
        if let Some(val) = lookup_artifact_field(obj, spec, &[array_field])
            && !val.is_array()
        {
            return Err(AppError::bad_request(format!(
                "artifact (workshop_view) {array_field} must be a JSON array"
            )));
        }
    }

    Ok(())
}

const MAX_WORKFLOW_PROMPT_BYTES: usize = 65_536;

fn validate_revision_identifier(value: &Value, label: &str) -> Result<(), AppError> {
    if let Some(num) = value.as_u64() {
        if num == 0 {
            return Err(AppError::bad_request(format!(
                "{label} must be a positive revision number or non-empty string"
            )));
        }
        return Ok(());
    }
    validate_bounded_artifact_identifier(value, label, 128)
}

fn validate_workflow_revision_artifact(
    obj: &serde_json::Map<String, Value>,
) -> Result<(), AppError> {
    let spec = match obj.get("spec") {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => Some(map),
        Some(_) => {
            return Err(AppError::bad_request(
                "artifact.spec for workflow_revision must be a JSON object",
            ));
        }
    };
    if let Some(spec_obj) = spec
        && let Some(raw_artifact_kind) = spec_obj.get("artifact_kind")
        && !raw_artifact_kind.is_null()
    {
        let kind_str = raw_artifact_kind.as_str().map(str::trim).ok_or_else(|| {
            AppError::bad_request("artifact.spec.artifact_kind must be 'workflow_revision'")
        })?;
        if !kind_str.eq_ignore_ascii_case("workflow_revision") {
            return Err(AppError::bad_request(format!(
                "artifact.spec.artifact_kind '{}' must equal 'workflow_revision'",
                kind_str
            )));
        }
    }

    let workflow_id_val = lookup_artifact_field(obj, spec, &["workflowId", "workflow_id"])
        .ok_or_else(|| {
            AppError::bad_request(
                "artifact (workflow_revision) requires non-empty string 'workflowId' (top-level or in artifact.spec)",
            )
        })?;
    validate_bounded_artifact_identifier(
        workflow_id_val,
        "artifact (workflow_revision) workflowId",
        128,
    )?;

    let base_rev_val = lookup_artifact_field(obj, spec, &["baseRevision", "base_revision"])
        .ok_or_else(|| {
            AppError::bad_request(
                "artifact (workflow_revision) requires 'baseRevision' (top-level or in artifact.spec)",
            )
        })?;
    validate_revision_identifier(base_rev_val, "artifact (workflow_revision) baseRevision")?;

    let candidate_rev_val =
        lookup_artifact_field(obj, spec, &["candidateRevision", "candidate_revision"]).ok_or_else(
            || {
                AppError::bad_request(
                    "artifact (workflow_revision) requires 'candidateRevision' (top-level or in artifact.spec)",
                )
            },
        )?;
    validate_revision_identifier(
        candidate_rev_val,
        "artifact (workflow_revision) candidateRevision",
    )?;

    let step_cfg_val = lookup_artifact_field(
        obj,
        spec,
        &["candidateStepConfig", "candidate_step_config"],
    )
    .ok_or_else(|| {
        AppError::bad_request(
            "artifact (workflow_revision) requires JSON object 'candidateStepConfig' (top-level or in artifact.spec)",
        )
    })?;
    let step_cfg = step_cfg_val.as_object().ok_or_else(|| {
        AppError::bad_request(
            "artifact (workflow_revision) candidateStepConfig must be a JSON object",
        )
    })?;
    if step_cfg.is_empty() {
        return Err(AppError::bad_request(
            "artifact (workflow_revision) candidateStepConfig must not be empty",
        ));
    }
    if let Some(step_id) = step_cfg.get("stepId").or_else(|| step_cfg.get("step_id"))
        && !step_id.is_null()
    {
        validate_bounded_artifact_identifier(
            step_id,
            "artifact (workflow_revision) candidateStepConfig.stepId",
            128,
        )?;
    }
    if let Some(llm_val) = step_cfg.get("llm")
        && !llm_val.is_null()
    {
        let llm_obj = llm_val.as_object().ok_or_else(|| {
            AppError::bad_request(
                "artifact (workflow_revision) candidateStepConfig.llm must be a JSON object",
            )
        })?;
        if let Some(model_val) = llm_obj.get("model")
            && !model_val.is_null()
        {
            if let Some(model_obj) = model_val.as_object() {
                let provider = model_obj.get("provider").ok_or_else(|| {
                    AppError::bad_request(
                        "artifact (workflow_revision) candidateStepConfig.llm.model.provider is required",
                    )
                })?;
                validate_bounded_artifact_identifier(
                    provider,
                    "artifact (workflow_revision) candidateStepConfig.llm.model.provider",
                    128,
                )?;
                let name = model_obj.get("name").ok_or_else(|| {
                    AppError::bad_request(
                        "artifact (workflow_revision) candidateStepConfig.llm.model.name is required",
                    )
                })?;
                validate_bounded_artifact_identifier(
                    name,
                    "artifact (workflow_revision) candidateStepConfig.llm.model.name",
                    128,
                )?;
            } else {
                validate_bounded_artifact_identifier(
                    model_val,
                    "artifact (workflow_revision) candidateStepConfig.llm.model",
                    128,
                )?;
            }
        }
        for prompt_key in [
            "systemPrompt",
            "system_prompt",
            "noToolReminder",
            "no_tool_reminder",
        ] {
            if let Some(prompt_val) = llm_obj.get(prompt_key)
                && !prompt_val.is_null()
            {
                let prompt_str = prompt_val.as_str().ok_or_else(|| {
                    AppError::bad_request(format!(
                        "artifact (workflow_revision) candidateStepConfig.llm.{prompt_key} must be a string"
                    ))
                })?;
                if prompt_str.len() > MAX_WORKFLOW_PROMPT_BYTES || prompt_str.contains('\0') {
                    return Err(AppError::bad_request(format!(
                        "artifact (workflow_revision) candidateStepConfig.llm.{prompt_key} exceeds {MAX_WORKFLOW_PROMPT_BYTES} bytes or contains NUL"
                    )));
                }
            }
        }
    }
    if let Some(goal_val) = step_cfg.get("goal")
        && !goal_val.is_null()
    {
        let goal_str = goal_val.as_str().ok_or_else(|| {
            AppError::bad_request(
                "artifact (workflow_revision) candidateStepConfig.goal must be a string",
            )
        })?;
        if goal_str.len() > MAX_WORKFLOW_PROMPT_BYTES || goal_str.contains('\0') {
            return Err(AppError::bad_request(format!(
                "artifact (workflow_revision) candidateStepConfig.goal exceeds {MAX_WORKFLOW_PROMPT_BYTES} bytes or contains NUL"
            )));
        }
    }

    Ok(())
}

pub(crate) fn validate_fde_proposal_artifact(value: &Value) -> Result<(Value, String), AppError> {
    let obj = value
        .as_object()
        .ok_or_else(|| AppError::bad_request("artifact must be a JSON object"))?;
    let raw_kind = obj
        .get("kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AppError::bad_request(format!(
                "artifact.kind is required and must be one of: {}",
                CANONICAL_FDE_ARTIFACT_KINDS.join(", ")
            ))
        })?;
    let normalized_kind = raw_kind.to_ascii_lowercase();
    if !CANONICAL_FDE_ARTIFACT_KINDS.contains(&normalized_kind.as_str()) {
        return Err(AppError::bad_request(format!(
            "unsupported artifact.kind '{}'; must be one of: {}",
            raw_kind,
            CANONICAL_FDE_ARTIFACT_KINDS.join(", ")
        )));
    }
    for field in [
        "base_release_digest",
        "branch_id",
        "pipeline_id",
        "target_ontology",
        "function_name",
        "function_id",
        "view_id",
        "installation_id",
        "workflow_id",
        "workflowId",
        "target_type",
        "targetType",
        "evolve_run_id",
        "evolveRunId",
        "step_id",
        "stepId",
    ] {
        validate_optional_artifact_string_field(obj, field)?;
    }
    match normalized_kind.as_str() {
        "wasm_function" => validate_wasm_function_artifact(obj)?,
        "workshop_view" => validate_workshop_view_artifact(obj)?,
        "workflow_revision" => validate_workflow_revision_artifact(obj)?,
        _ => {}
    }
    let mut normalized_obj = obj.clone();
    normalized_obj.insert("kind".to_string(), Value::String(normalized_kind));
    let normalized = Value::Object(normalized_obj);
    let digest = compute_artifact_digest(&normalized);
    Ok((normalized, digest))
}

pub(crate) fn validate_fde_proposal_diff_summary(value: &Value) -> Result<Value, AppError> {
    let obj = value
        .as_object()
        .ok_or_else(|| AppError::bad_request("diff_summary must be a JSON object"))?;
    for key in ["added", "modified", "removed"] {
        if let Some(items) = obj.get(key)
            && !items.is_null()
            && !items.is_array()
        {
            return Err(AppError::bad_request(format!(
                "diff_summary.{key} must be a JSON array"
            )));
        }
    }
    if let Some(summary) = obj.get("summary")
        && !summary.is_null()
    {
        let text = summary
            .as_str()
            .ok_or_else(|| AppError::bad_request("diff_summary.summary must be a string"))?;
        if text.len() > 2000 {
            return Err(AppError::bad_request(
                "diff_summary.summary must be at most 2000 characters",
            ));
        }
    }
    Ok(value.clone())
}

pub(crate) fn validate_fde_proposal_verification_receipt(
    value: &Value,
) -> Result<(Value, String), AppError> {
    let obj = value
        .as_object()
        .ok_or_else(|| AppError::bad_request("verification_receipt must be a JSON object"))?;
    let raw_status = obj
        .get("status")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AppError::bad_request(format!(
                "verification_receipt.status is required and must be one of: {}",
                CANONICAL_VERIFICATION_STATUSES.join(", ")
            ))
        })?;
    let normalized_status = raw_status.to_ascii_lowercase();
    if !CANONICAL_VERIFICATION_STATUSES.contains(&normalized_status.as_str()) {
        return Err(AppError::bad_request(format!(
            "unsupported verification_receipt.status '{}'; must be one of: {}",
            raw_status,
            CANONICAL_VERIFICATION_STATUSES.join(", ")
        )));
    }
    if let Some(iterations) = obj.get("iterations")
        && !iterations.is_null()
        && iterations.as_u64().is_none()
    {
        return Err(AppError::bad_request(
            "verification_receipt.iterations must be a non-negative integer",
        ));
    }
    if let Some(preview_metrics) = obj.get("preview_metrics")
        && !preview_metrics.is_null()
        && !preview_metrics.is_object()
    {
        return Err(AppError::bad_request(
            "verification_receipt.preview_metrics must be a JSON object",
        ));
    }
    if let Some(validation_errors) = obj.get("validation_errors")
        && !validation_errors.is_null()
        && !validation_errors.is_array()
    {
        return Err(AppError::bad_request(
            "verification_receipt.validation_errors must be a JSON array",
        ));
    }
    if let Some(checked_at) = obj.get("checked_at")
        && !checked_at.is_null()
    {
        let text = checked_at.as_str().ok_or_else(|| {
            AppError::bad_request("verification_receipt.checked_at must be a string")
        })?;
        if text.trim().is_empty() || text.len() > 128 {
            return Err(AppError::bad_request(
                "verification_receipt.checked_at must be a non-empty timestamp string",
            ));
        }
    }
    let mut normalized_obj = obj.clone();
    normalized_obj.insert(
        "status".to_string(),
        Value::String(normalized_status.clone()),
    );
    Ok((Value::Object(normalized_obj), normalized_status))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_digest_is_jcs_for_integral_floats_and_integer_like_keys() {
        let artifact: Value =
            serde_json::from_str(r#"{"threshold":1.0,"steps":{"9":"a","10":"b"}}"#)
                .expect("artifact parses");
        let expected = hex::encode(Sha256::digest(
            br#"{"steps":{"10":"b","9":"a"},"threshold":1}"#,
        ));
        assert_eq!(compute_artifact_digest(&artifact), expected);
    }

    #[test]
    fn stored_artifact_digest_accepts_jcs_and_legacy_digests_but_rejects_tampering() {
        let artifact: Value =
            serde_json::from_str(r#"{"threshold":1.0,"steps":{"9":"a","10":"b"}}"#)
                .expect("artifact parses");
        let jcs = compute_artifact_digest(&artifact);
        let legacy = legacy_artifact_digest(&artifact);
        assert_ne!(jcs, legacy, "fixture must exercise a JCS/legacy difference");
        assert!(stored_artifact_digest_matches(&artifact, &jcs));
        assert!(stored_artifact_digest_matches(&artifact, &legacy));
        assert!(!stored_artifact_digest_matches(&artifact, &"0".repeat(64)));
        let other: Value = serde_json::from_str(r#"{"threshold":2.0}"#).expect("parses");
        assert!(!stored_artifact_digest_matches(&other, &legacy));
    }

    #[test]
    fn canonical_artifact_digest_is_deterministic_across_key_orders() {
        let first = json!({
            "kind": "pipeline_draft",
            "target_ontology": "supply_chain",
            "spec": {
                "z_step": 2,
                "a_step": {"b": true, "a": [1, 2, 3]}
            }
        });
        let second = json!({
            "spec": {
                "a_step": {"a": [1, 2, 3], "b": true},
                "z_step": 2
            },
            "target_ontology": "supply_chain",
            "kind": "pipeline_draft"
        });
        let d1 = compute_artifact_digest(&first);
        let d2 = compute_artifact_digest(&second);
        assert_eq!(d1, d2);
        assert_eq!(d1.len(), 64);
        assert!(
            d1.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
    }

    #[test]
    fn canonical_fde_modes_cover_all_eight_profiles_with_safe_boundaries() {
        let registry = fde_modes_registry_response();
        assert_eq!(registry.modes.len(), 8);
        assert_eq!(registry.artifact_kinds.len(), 6);
        assert!(
            registry
                .artifact_kinds
                .iter()
                .any(|k| k == "workflow_revision")
        );
        let ids: Vec<&str> = registry.modes.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, CANONICAL_FDE_MODE_IDS);
        for mode in &registry.modes {
            assert_eq!(mode.status, "active");
            assert!(mode.sandbox_only);
            assert!(!mode.supported_artifact_kinds.is_empty());
            assert_eq!(mode.supported_artifact_kinds, mode.allowed_artifact_kinds);
            assert!(!mode.output_schema_summary.trim().is_empty());
            assert!(!mode.blocked_tools.is_empty());
            assert!(!mode.safety_boundaries.mutates_production);
            assert!(mode.safety_boundaries.branch_or_draft_only);
            assert!(mode.safety_boundaries.requires_four_eyes_approval);
            assert!(!mode.safety_boundaries.allow_auto_apply);
            assert!(!mode.system_prompt_overlay.trim().is_empty());
            assert!(mode.output_contract.is_object());
        }

        let fn_mode = registry
            .modes
            .iter()
            .find(|m| m.id == "functions_editing")
            .expect("functions_editing mode");
        assert!(fn_mode.system_prompt_overlay.contains("row_transform"));
        assert!(fn_mode.system_prompt_overlay.contains("query_function"));
        assert!(fn_mode.system_prompt_overlay.contains("process"));
        assert!(fn_mode.system_prompt_overlay.contains("fetch"));
        assert!(fn_mode.system_prompt_overlay.contains("eval"));
        assert!(fn_mode.system_prompt_overlay.contains("Self-repair"));
        assert_eq!(
            fn_mode.output_contract["properties"]["artifact"]["properties"]["spec"]["properties"]["artifact_kind"]
                ["const"],
            json!("wasm_function")
        );

        let ws_mode = registry
            .modes
            .iter()
            .find(|m| m.id == "workshop_builder")
            .expect("workshop_builder mode");
        assert!(ws_mode.system_prompt_overlay.contains("workshop_view"));
        assert!(ws_mode.system_prompt_overlay.contains("object_type"));
        assert!(ws_mode.system_prompt_overlay.contains("describe_ontology"));
        assert!(ws_mode.system_prompt_overlay.contains("Self-repair"));
        assert_eq!(
            ws_mode.output_contract["properties"]["artifact"]["properties"]["spec"]["properties"]["artifact_kind"]
                ["const"],
            json!("workshop_view")
        );

        let oa_mode = registry
            .modes
            .iter()
            .find(|m| m.id == "ontology_assistant")
            .expect("ontology_assistant mode");
        assert_eq!(oa_mode.label, "Ontology Assistant");
        assert!(oa_mode.description.contains("本体业务助手"));
        assert!(oa_mode.system_prompt_overlay.contains("ontology_assistant"));
        assert!(oa_mode.system_prompt_overlay.contains("query_ontology"));
        assert!(
            oa_mode
                .system_prompt_overlay
                .contains("ontology_follow_links")
        );
        assert!(
            oa_mode
                .system_prompt_overlay
                .contains("explicit user confirmation")
        );
        assert!(
            oa_mode
                .allowed_tool_scopes
                .contains(&"governed_action".to_string())
        );
        assert!(
            oa_mode
                .allowed_tool_patterns
                .contains(&"apply_ontology_action".to_string())
        );
        assert!(
            oa_mode
                .blocked_tools
                .contains(&"ontology_merge_branch".to_string())
        );
        assert!(
            oa_mode
                .blocked_tools
                .contains(&"ontology_run_pipeline".to_string())
        );
        assert_eq!(
            oa_mode.output_contract["assistant_rules"]["strict_mcp_server_allowlist"],
            json!(true)
        );
        assert_eq!(
            oa_mode.output_contract["assistant_rules"]["no_silent_state_mutation"],
            json!(true)
        );

        let ev_mode = registry
            .modes
            .iter()
            .find(|m| m.id == "evolve")
            .expect("evolve mode");
        assert_eq!(ev_mode.label, "AIP Evolve");
        assert_eq!(ev_mode.default_artifact_kind, "workflow_revision");
        assert!(
            ev_mode
                .allowed_artifact_kinds
                .contains(&"workflow_revision".to_string())
        );
        assert!(
            ev_mode
                .allowed_tool_patterns
                .contains(&"trial_workflow_step".to_string())
        );
        assert!(
            ev_mode
                .allowed_tool_patterns
                .contains(&"check_model_clearance".to_string())
        );
        assert!(
            ev_mode
                .blocked_tools
                .contains(&"ontology_publish_workflow".to_string())
        );
        assert_eq!(
            ev_mode.output_contract["evolve_rules"]["require_model_clearance_check"],
            json!(true)
        );
        assert_eq!(
            ev_mode.output_contract["evolve_rules"]["stale_base_fail_closed"],
            json!(true)
        );
    }

    #[test]
    fn validate_wasm_function_and_workshop_view_artifacts_fail_closed_and_compute_deterministic_digest()
     {
        // Valid spec-nested wasm_function artifact
        let fn_a = json!({
            "kind": "wasm_function",
            "target_ontology": "SupplyOps",
            "spec": {
                "artifact_kind": "wasm_function",
                "name": "normalize_eta_utc",
                "kind": "row_transform",
                "language": "typescript",
                "source": "export function transform(row: { eta: string }) {\n  return { ...row, eta: row.eta.trim() };\n}",
                "test_cases": [
                    { "name": "trims whitespace", "input": { "eta": " 2026-12-08Z " }, "expected": { "eta": "2026-12-08Z" } }
                ]
            }
        });
        let fn_b = json!({
            "spec": {
                "test_cases": [
                    { "expected": { "eta": "2026-12-08Z" }, "input": { "eta": " 2026-12-08Z " }, "name": "trims whitespace" }
                ],
                "source": "export function transform(row: { eta: string }) {\n  return { ...row, eta: row.eta.trim() };\n}",
                "language": "typescript",
                "kind": "row_transform",
                "name": "normalize_eta_utc",
                "artifact_kind": "wasm_function"
            },
            "target_ontology": "SupplyOps",
            "kind": "WASM_FUNCTION"
        });
        let (norm_a, dig_a) = validate_fde_proposal_artifact(&fn_a).expect("valid wasm_function");
        let (norm_b, dig_b) =
            validate_fde_proposal_artifact(&fn_b).expect("valid reordered wasm_function");
        assert_eq!(norm_a["kind"], "wasm_function");
        assert_eq!(norm_b["kind"], "wasm_function");
        assert_eq!(dig_a, dig_b);
        assert_eq!(dig_a.len(), 64);

        // Valid top-level wasm_function artifact
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "wasm_function",
                "name": "risk_score",
                "source": "function run(x) { return x * 2; }"
            }))
            .is_ok()
        );

        // Malformed wasm_function artifacts fail closed
        assert!(validate_fde_proposal_artifact(&json!({ "kind": "wasm_function" })).is_err());
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "wasm_function",
                "name": "   ",
                "source": "return 1;"
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "wasm_function",
                "name": "ok_fn",
                "source": "   "
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "wasm_function",
                "name": "ok_fn",
                "source": "return 1;",
                "language": "python"
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "wasm_function",
                "spec": {
                    "name": "ok_fn",
                    "kind": "arbitrary_exec",
                    "source": "return 1;"
                }
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "wasm_function",
                "name": "ok_fn",
                "source": "return 1;",
                "test_cases": "not-an-array"
            }))
            .is_err()
        );

        // Valid workshop_view artifacts (spec-nested & top-level)
        let ws_a = json!({
            "kind": "workshop_view",
            "target_ontology": "SupplyOps",
            "spec": {
                "artifact_kind": "workshop_view",
                "view_id": "shipment-control-tower",
                "title": "Shipment Control Tower",
                "object_type": "Shipment",
                "kpis": [{ "id": "late_count", "label": "Late Shipments", "property": "status" }],
                "columns": [{ "property": "shipment_id" }, { "property": "eta" }],
                "filters": [{ "property": "status" }],
                "actions": [{ "action_type": "ExpediteShipment" }]
            }
        });
        let ws_b = json!({
            "spec": {
                "actions": [{ "action_type": "ExpediteShipment" }],
                "filters": [{ "property": "status" }],
                "columns": [{ "property": "shipment_id" }, { "property": "eta" }],
                "kpis": [{ "property": "status", "label": "Late Shipments", "id": "late_count" }],
                "object_type": "Shipment",
                "title": "Shipment Control Tower",
                "view_id": "shipment-control-tower",
                "artifact_kind": "workshop_view"
            },
            "target_ontology": "SupplyOps",
            "kind": "workshop_view"
        });
        let (_, ws_dig_a) = validate_fde_proposal_artifact(&ws_a).expect("valid workshop_view");
        let (_, ws_dig_b) =
            validate_fde_proposal_artifact(&ws_b).expect("valid reordered workshop_view");
        assert_eq!(ws_dig_a, ws_dig_b);

        // Title-only (without view_id) + object_type is valid
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workshop_view",
                "title": "Ops Triage",
                "object_type": "Incident"
            }))
            .is_ok()
        );
        // view_id-only (without title) + object_type is valid
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workshop_view",
                "view_id": "ops-triage",
                "object_type": "Incident"
            }))
            .is_ok()
        );

        // Malformed workshop_view artifacts fail closed
        assert!(validate_fde_proposal_artifact(&json!({ "kind": "workshop_view" })).is_err());
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workshop_view",
                "title": "Missing Object Type"
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workshop_view",
                "object_type": "Shipment"
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workshop_view",
                "view_id": "bad-kpis",
                "object_type": "Shipment",
                "kpis": "not-an-array"
            }))
            .is_err()
        );
    }

    #[test]
    fn validate_fde_mode_rejects_invalid_and_normalizes_valid() {
        let ok = validate_fde_mode("  Data_Integration ").expect("valid mode");
        assert_eq!(ok.id, "data_integration");
        assert!(validate_fde_mode("production_destroy").is_err());
        assert!(validate_fde_mode("   ").is_err());
    }

    #[test]
    fn validate_artifact_diff_summary_and_verification_receipt_fail_closed() {
        let (art, digest) = validate_fde_proposal_artifact(&json!({
            "kind": "ontology_branch",
            "branch_id": "br-001",
            "target_ontology": "ops",
            "spec": {"object_types": ["Incident"]}
        }))
        .expect("valid artifact");
        assert_eq!(art["kind"], "ontology_branch");
        assert_eq!(digest.len(), 64);

        assert!(validate_fde_proposal_artifact(&json!({"kind": "unknown_kind"})).is_err());
        assert!(validate_fde_proposal_artifact(&json!("not-an-object")).is_err());

        assert!(
            validate_fde_proposal_diff_summary(&json!({
                "summary": "Added Incident type",
                "added": [{"type": "object_type", "name": "Incident"}],
                "modified": [],
                "removed": []
            }))
            .is_ok()
        );
        assert!(validate_fde_proposal_diff_summary(&json!({"added": "not-array"})).is_err());

        let (receipt, status) = validate_fde_proposal_verification_receipt(&json!({
            "status": "passed",
            "iterations": 2,
            "preview_metrics": {"rows": 120},
            "validation_errors": [],
            "checked_at": "2026-12-08T10:00:00Z"
        }))
        .expect("valid receipt");
        assert_eq!(status, "passed");
        assert_eq!(receipt["status"], "passed");

        assert!(validate_fde_proposal_verification_receipt(&json!({"status": "maybe"})).is_err());
        assert!(
            validate_fde_proposal_verification_receipt(&json!({
                "status": "passed",
                "iterations": -1
            }))
            .is_err()
        );
    }

    #[test]
    fn validate_workflow_revision_artifact_enforces_schema_and_jcs_determinism() {
        let wr_a = json!({
            "kind": "workflow_revision",
            "workflowId": "OutreachFollowUpProposalWorkflow",
            "baseRevision": 3,
            "candidateRevision": "cand-rev-4",
            "candidateStepConfig": {
                "stepId": "proposal",
                "llm": {
                    "model": { "provider": "deepseek", "name": "deepseek-flash" },
                    "systemPrompt": "Be concise and grounded."
                },
                "goal": "Draft follow-up outreach proposal"
            },
            "target_ontology": "MDNCompany"
        });
        let wr_b = json!({
            "target_ontology": "MDNCompany",
            "candidateStepConfig": {
                "goal": "Draft follow-up outreach proposal",
                "llm": {
                    "systemPrompt": "Be concise and grounded.",
                    "model": { "name": "deepseek-flash", "provider": "deepseek" }
                },
                "stepId": "proposal"
            },
            "candidateRevision": "cand-rev-4",
            "baseRevision": 3,
            "workflowId": "OutreachFollowUpProposalWorkflow",
            "kind": "WORKFLOW_REVISION"
        });
        let (norm_a, dig_a) =
            validate_fde_proposal_artifact(&wr_a).expect("valid workflow_revision");
        let (norm_b, dig_b) =
            validate_fde_proposal_artifact(&wr_b).expect("valid reordered workflow_revision");
        assert_eq!(norm_a["kind"], "workflow_revision");
        assert_eq!(norm_b["kind"], "workflow_revision");
        assert_eq!(dig_a, dig_b);
        assert_eq!(dig_a.len(), 64);

        // Missing required fields fail closed
        assert!(validate_fde_proposal_artifact(&json!({ "kind": "workflow_revision" })).is_err());
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workflow_revision",
                "workflowId": "Wf",
                "baseRevision": 0,
                "candidateRevision": "c1",
                "candidateStepConfig": { "goal": "x" }
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workflow_revision",
                "workflowId": "Wf",
                "baseRevision": "1",
                "candidateRevision": "c1",
                "candidateStepConfig": {}
            }))
            .is_err()
        );
        assert!(
            validate_fde_proposal_artifact(&json!({
                "kind": "workflow_revision",
                "workflowId": "Wf",
                "baseRevision": "1",
                "candidateRevision": "c1",
                "candidateStepConfig": {
                    "llm": { "model": { "provider": "deepseek" } }
                }
            }))
            .is_err()
        );
    }
}
