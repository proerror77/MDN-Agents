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
];

pub(crate) const CANONICAL_FDE_ARTIFACT_KINDS: &[&str] = &[
    "pipeline_draft",
    "ontology_branch",
    "wasm_function",
    "workshop_view",
    "read_only_analysis",
];

pub(crate) const CANONICAL_VERIFICATION_STATUSES: &[&str] = &["passed", "failed", "skipped"];

pub(crate) const FOUNDRY_FDE_BASE_SYSTEM_PROMPT: &str = "\
You are a Foundry AI Forward-Deployed Engineer (AI FDE) operating inside MDN Agents. \
Follow Palantir-aligned governed engineering discipline at all times:\n\
1. Mode Awareness: Operate strictly within the active FDE mode (data_integration, ontology_editing, \
governance_triage, exploration, functions_editing, or workshop_builder) and obey its tool scope \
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
    pub(crate) system_prompt_overlay: String,
    pub(crate) output_contract: Value,
    pub(crate) allowed_tool_scopes: Vec<String>,
    pub(crate) allowed_tool_patterns: Vec<String>,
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
    pub(crate) allowed_tool_scopes: Vec<String>,
    pub(crate) allowed_tool_patterns: Vec<String>,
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
            allowed_tool_scopes: profile.allowed_tool_scopes.clone(),
            allowed_tool_patterns: profile.allowed_tool_patterns.clone(),
            safety_boundaries: profile.safety_boundaries.clone(),
            output_contract: profile.output_contract.clone(),
        }
    }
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
            description: "Forward-compatible mode for drafting, compiling, and dry-run verifying ontology/WASM compute functions on isolated branches before governed promotion.".to_string(),
            status: "preview".to_string(),
            default_artifact_kind: "wasm_function".to_string(),
            allowed_artifact_kinds: vec![
                "wasm_function".to_string(),
                "read_only_analysis".to_string(),
            ],
            system_prompt_overlay: "Active FDE Mode: functions_editing. Draft ontology or WASM compute function logic strictly as a `wasm_function` proposal artifact targeting an isolated branch. Verify type signatures, deterministic execution, and unit/eval dry-run tests before populating `verification_receipt` and `diff_summary`. Never publish or bind unapproved function versions in production.".to_string(),
            output_contract: shared_output_contract("functions_editing", "wasm_function"),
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
            safety_boundaries: FdeModeSafetyBoundaries {
                mutates_production: false,
                branch_or_draft_only: true,
                requires_four_eyes_approval: true,
                allow_auto_apply: false,
                forbidden_operations: vec![
                    "direct_production_function_publish".to_string(),
                    "self_approval".to_string(),
                    "unverified_wasm_publish".to_string(),
                ],
            },
        },
        FdeModeProfile {
            id: "workshop_builder".to_string(),
            label: "Workshop Builder".to_string(),
            description: "Forward-compatible mode for authoring declarative operational Workshop views, layouts, and ontology-backed widgets as reviewable drafts.".to_string(),
            status: "preview".to_string(),
            default_artifact_kind: "workshop_view".to_string(),
            allowed_artifact_kinds: vec![
                "workshop_view".to_string(),
                "read_only_analysis".to_string(),
            ],
            system_prompt_overlay: "Active FDE Mode: workshop_builder. Draft declarative operational Workshop views and widget bindings strictly as a `workshop_view` artifact referencing verified ontology object types, properties, and governed actions. Validate bindings against the current ontology schema, summarize UI/widget changes in `diff_summary`, and attach validation evidence in `verification_receipt`. Never publish views directly to production.".to_string(),
            output_contract: shared_output_contract("workshop_builder", "workshop_view"),
            allowed_tool_scopes: vec![
                "read".to_string(),
                "dry_run".to_string(),
                "branch_write".to_string(),
            ],
            allowed_tool_patterns: vec![
                "describe_ontology".to_string(),
                "ontology_object_view".to_string(),
                "ontology_list_resources".to_string(),
                "ontology_analyze_change_impact".to_string(),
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
        "=== Active AI FDE Mode: {} ({}) ===\n{}\nAllowed tool scopes: {}\nAllowed tool patterns: {}\nSafety boundaries: mutates_production={}, branch_or_draft_only={}, requires_four_eyes_approval={}, allow_auto_apply={}\nOutput JSON Contract:\n{}",
        profile.id,
        profile.label,
        profile.system_prompt_overlay,
        profile.allowed_tool_scopes.join(", "),
        profile.allowed_tool_patterns.join(", "),
        profile.safety_boundaries.mutates_production,
        profile.safety_boundaries.branch_or_draft_only,
        profile.safety_boundaries.requires_four_eyes_approval,
        profile.safety_boundaries.allow_auto_apply,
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

/// Deterministic canonical JSON serialization with recursively sorted object keys
/// (matching `canonicalJson` in `scripts/pack-apollo-release.mjs` and MDN-Apollo).
pub(crate) fn canonical_json_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string()),
        Value::Array(items) => {
            let rendered: Vec<String> = items.iter().map(canonical_json_string).collect();
            format!("[{}]", rendered.join(","))
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let rendered: Vec<String> = keys
                .into_iter()
                .map(|key| {
                    let encoded_key =
                        serde_json::to_string(key).unwrap_or_else(|_| "\"\"".to_string());
                    let encoded_val = canonical_json_string(&map[key]);
                    format!("{encoded_key}:{encoded_val}")
                })
                .collect();
            format!("{{{}}}", rendered.join(","))
        }
    }
}

/// Computes the deterministic lowercase 64-character SHA-256 hex digest of a
/// canonical JSON representation of a proposal artifact.
pub(crate) fn compute_artifact_digest(artifact: &Value) -> String {
    let canonical = canonical_json_string(artifact);
    hex::encode(Sha256::digest(canonical.as_bytes()))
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
    ] {
        validate_optional_artifact_string_field(obj, field)?;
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
    fn canonical_fde_modes_cover_all_six_profiles_with_safe_boundaries() {
        let registry = fde_modes_registry_response();
        assert_eq!(registry.modes.len(), 6);
        let ids: Vec<&str> = registry.modes.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, CANONICAL_FDE_MODE_IDS);
        for mode in &registry.modes {
            assert!(!mode.safety_boundaries.mutates_production);
            assert!(mode.safety_boundaries.branch_or_draft_only);
            assert!(mode.safety_boundaries.requires_four_eyes_approval);
            assert!(!mode.safety_boundaries.allow_auto_apply);
            assert!(!mode.system_prompt_overlay.trim().is_empty());
            assert!(mode.output_contract.is_object());
        }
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
}
