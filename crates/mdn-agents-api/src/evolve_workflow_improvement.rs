//! Evolve Phase 2+ Managed Runtime: Governed Ontology Workflow Improvement (#163).
//!
//! Extends the process review groundwork (#161 / #162) into the MDN-Agents managed runtime:
//! 1. Scoped Foundry observations + intake-triage cursor observations drive deterministic
//!    diagnosis and candidate selection without any training endpoint (`allow_training = false`).
//! 2. Competing whole-workflow edits (including deterministic multi-step workflows, guards,
//!    contractions, and mixed cognitive workflows) are compared on paired isolated Scenario
//!    trials with separate `train` ranking and untouched `holdout` veto.
//! 3. Fail-closed safety & freshness gates stop execution (`blocked_unsafe` / `blocked_stale`)
//!    before trial execution or promotion on policy violations, scope escalation, predicate
//!    weakening, external-effect leakage, budget violations, invalid schemas, or stale evidence.
//! 4. Promotion respects independent durable tenant policy + four-eyes / three-party separation
//!    (`proposer != evaluator != approver`, zero self-approval, zero implicit dispatch).
//! 5. Subsequent execution and independent outcome readback establish real benefit
//!    (`outcome_verified_benefit`) or deterministically trigger a guarded regression response
//!    (`regression_quarantined` + four-eyes human-gated rollback `FdeProposalRecord` with
//!    `silent_mutation_performed = false`), strictly separating `simulation`, `real_readback`,
//!    and `deployment` evidence classes.

use std::collections::{BTreeMap, BTreeSet};

use axum::http::StatusCode;
use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::{
    AppError, AppState, FdeProposalRecord, FdeProposalTransitionUpdate, McpServerRecord, Principal,
    budget_ledger_runtime::InternalBudgetReservation,
    eval_foundry_trial::compute_jcs_sha256_hex,
    evolve_fleet::{check_foundry_model_clearance, validate_human_requester_subject},
    fde_modes::{
        compute_artifact_digest, validate_fde_proposal_artifact,
        validate_fde_proposal_diff_summary, validate_fde_proposal_verification_receipt,
    },
    foundry_bridge::{validate_foundry_ontology_name, validate_governed_foundry_server},
    mcp_gateway::{StreamableHttpMcpTraceContext, call_streamable_http_mcp_tool},
    new_audit_log,
    oag_policy::validate_governed_foundry_mcp_server,
    resolve_mcp_runtime_secrets,
    secrets::SecretValue,
    store_foundry_bridge_cursors::FoundryBridgeCursorFilter,
    store_workflow_improvements::{
        EvolveWorkflowImprovementOutcomeRecord, EvolveWorkflowImprovementRecord,
        EvolveWorkflowImprovementTrialRecord,
    },
    types::budget_ledger::{BudgetLedgerError, BudgetReservationScope, BudgetSettlementProof},
};

const FOUNDRY_TOOL_INSPECT_WORKFLOW_EVIDENCE: &str = "ontology_inspect_workflow_evidence";
const FOUNDRY_TOOL_TRIAL_WORKFLOW_GRAPH: &str = "ontology_trial_workflow_graph";
const FOUNDRY_TOOL_GET_WORKFLOW_GRAPH_RECEIPT: &str = "ontology_get_workflow_graph_receipt";
const FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP: &str = "ontology_trial_workflow_step";
const FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT: &str = "ontology_get_trial_workflow_receipt";
const FOUNDRY_TOOL_PROMOTE_WORKFLOW_GRAPH: &str = "ontology_promote_workflow_graph";

const DEFAULT_MAX_TRIAL_AGE_SECS: u64 = 86_400;
const DEFAULT_MAX_EVIDENCE_STALENESS_SECS: u64 = 86_400;
const MAX_TRIAL_CASES: usize = 20;
const MAX_COMPETING_VARIANTS: usize = 5;

const FORBIDDEN_EXTERNAL_EFFECT_TOKENS: &[&str] = &[
    "external_effect",
    "webhook",
    "http_egress",
    "email_dispatch",
    "send_email",
    "send_slack",
    "slack_webhook",
    "shell_exec",
    "host_shell",
    "publish_live",
    "merge_branch",
    "curl",
    "bash",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowGuardSpecInput {
    pub(crate) step: String,
    pub(crate) property: String,
    pub(crate) equals: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowImprovementCatalogItemInput {
    pub(crate) name: String,
    pub(crate) issue: String,
    #[serde(default = "default_deterministic_workflow_kind")]
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) requires_training: bool,
    #[serde(default)]
    pub(crate) rationale: Option<String>,
    #[serde(default)]
    pub(crate) steps: Option<Vec<Value>>,
    #[serde(default)]
    pub(crate) guard: Option<WorkflowGuardSpecInput>,
    #[serde(default)]
    pub(crate) proposal_override: Option<Value>,
}

fn default_deterministic_workflow_kind() -> String {
    "deterministic_workflow".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowImprovementPromotionPolicyInput {
    #[serde(default)]
    pub(crate) allowed_actions: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) require_independent_evaluator: Option<bool>,
    #[serde(default)]
    pub(crate) max_evidence_staleness_secs: Option<u64>,
    #[serde(default)]
    pub(crate) max_trial_age_secs: Option<u64>,
    #[serde(default)]
    pub(crate) min_holdout_cases: Option<usize>,
    #[serde(default)]
    pub(crate) min_independent_pairs: Option<usize>,
    #[serde(default)]
    pub(crate) fail_on_post_adoption_execution_error: Option<bool>,
    #[serde(default)]
    pub(crate) require_positive_outcome_gain: Option<bool>,
    #[serde(default)]
    pub(crate) max_p95_latency_regression_ratio: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ResolvedWorkflowPromotionPolicy {
    pub(crate) allowed_actions: Vec<String>,
    pub(crate) require_four_eyes_approval: bool,
    pub(crate) require_independent_evaluator: bool,
    pub(crate) require_zero_holdout_regressions: bool,
    pub(crate) max_evidence_staleness_secs: u64,
    pub(crate) max_trial_age_secs: u64,
    pub(crate) min_holdout_cases: usize,
    pub(crate) min_independent_pairs: usize,
    pub(crate) fail_on_post_adoption_execution_error: bool,
    pub(crate) require_positive_outcome_gain: bool,
    pub(crate) max_p95_latency_regression_ratio: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DiagnoseWorkflowImprovementRequest {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) ontology: String,
    pub(crate) workflow_id: Uuid,
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) session_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) bridge_stream_key: Option<String>,
    #[serde(default)]
    pub(crate) allow_training: Option<bool>,
    #[serde(default)]
    pub(crate) training_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) catalog: Option<Vec<WorkflowImprovementCatalogItemInput>>,
    #[serde(default)]
    pub(crate) promotion_policy: Option<WorkflowImprovementPromotionPolicyInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowTrialVariantInput {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) steps: Option<Vec<Value>>,
    #[serde(default)]
    pub(crate) guard: Option<WorkflowGuardSpecInput>,
    #[serde(default)]
    pub(crate) requires_training: bool,
    #[serde(default)]
    pub(crate) external_effects: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) scope_override: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CognitiveWorkflowBudgetInput {
    pub(crate) max_calls: usize,
    pub(crate) max_cost_usd: f64,
    #[serde(default)]
    pub(crate) max_input_tokens: Option<i64>,
    #[serde(default)]
    pub(crate) max_output_tokens: Option<i64>,
    #[serde(default)]
    pub(crate) provider: Option<String>,
    #[serde(default)]
    pub(crate) model: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunWorkflowImprovementTrialsRequest {
    #[serde(default)]
    pub(crate) expected_version: Option<i64>,
    pub(crate) cases: Vec<Value>,
    #[serde(default)]
    pub(crate) competing_variants: Option<Vec<WorkflowTrialVariantInput>>,
    #[serde(default)]
    pub(crate) cognitive_budget: Option<CognitiveWorkflowBudgetInput>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApproveWorkflowImprovementPromotionRequest {
    #[serde(default)]
    pub(crate) expected_version: Option<i64>,
    pub(crate) trial_id: Uuid,
    pub(crate) winning_variant: String,
    pub(crate) winning_candidate_digest: String,
    pub(crate) foundry_receipt_digest: String,
    #[serde(default)]
    pub(crate) comment: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PromoteWorkflowImprovementRequest {
    #[serde(default)]
    pub(crate) expected_version: Option<i64>,
    #[serde(default)]
    pub(crate) request_id: Option<Uuid>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerifyWorkflowImprovementOutcomesRequest {
    #[serde(default)]
    pub(crate) expected_version: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelWorkflowImprovementRequest {
    #[serde(default)]
    pub(crate) expected_version: Option<i64>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveWorkflowImprovementDetail {
    pub(crate) improvement: EvolveWorkflowImprovementRecord,
    pub(crate) trials: Vec<EvolveWorkflowImprovementTrialRecord>,
    pub(crate) outcomes: Vec<EvolveWorkflowImprovementOutcomeRecord>,
}

fn invalid_evidence(detail: impl Into<String>) -> AppError {
    AppError::bad_gateway(format!(
        "incomplete, inconsistent, or mismatched Foundry workflow evidence: {}",
        detail.into()
    ))
}

fn json_array(value: &Value, field: &str) -> Result<Vec<Value>, AppError> {
    value
        .as_array()
        .cloned()
        .ok_or_else(|| invalid_evidence(format!("expected array for {field}")))
}

fn json_non_empty_str<'a>(value: &'a Value, field: &str) -> Result<&'a str, AppError> {
    value
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid_evidence(format!("expected non-empty string for {field}")))
}

fn parse_rfc3339(value: &Value, field: &str) -> Result<DateTime<FixedOffset>, AppError> {
    let raw = json_non_empty_str(value, field)?;
    DateTime::parse_from_rfc3339(raw)
        .map_err(|_| invalid_evidence(format!("invalid RFC3339 timestamp for {field}")))
}

fn is_lower_sha256_hex(raw: &str) -> bool {
    raw.len() == 64
        && raw
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn normalize_sha256_hex(raw: &str, field: &str) -> Result<String, AppError> {
    let trimmed = raw.trim().strip_prefix("sha256:").unwrap_or(raw.trim());
    let lower = trimmed.to_ascii_lowercase();
    if !is_lower_sha256_hex(&lower) {
        return Err(AppError::bad_request(format!(
            "{field} must be a 64-character hex SHA-256 digest"
        )));
    }
    Ok(lower)
}

fn constant_time_hex_eq(a: &str, b: &str) -> bool {
    let a_bytes = a.trim().as_bytes();
    let b_bytes = b.trim().as_bytes();
    a_bytes.len() == b_bytes.len() && bool::from(a_bytes.ct_eq(b_bytes))
}

fn valid_action_identifier(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 80
        && raw.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn valid_step_label(raw: &str) -> bool {
    !raw.trim().is_empty()
        && raw == raw.trim()
        && raw.encode_utf16().count() <= 80
        && !raw.chars().any(char::is_control)
}

fn valid_variant_name(raw: &str) -> bool {
    valid_step_label(raw) && raw != "baseline"
}

fn valid_generation_string(raw: &str) -> bool {
    if raw == "0" {
        return true;
    }
    !raw.is_empty()
        && raw.len() <= 19
        && !raw.starts_with('0')
        && raw.bytes().all(|b| b.is_ascii_digit())
}

fn resolve_foundry_tool<'a>(
    server: &McpServerRecord,
    canonical: &'a str,
) -> Result<&'a str, AppError> {
    let short_alias = canonical.trim_start_matches("ontology_");
    if server.tool_allowlist.iter().any(|t| t == canonical) {
        Ok(canonical)
    } else if server.tool_allowlist.iter().any(|t| t == short_alias) {
        Ok(short_alias)
    } else {
        Err(AppError::forbidden(format!(
            "required Foundry workflow tool '{canonical}' is not allowlisted on MCP server '{}'",
            server.name
        )))
    }
}

async fn call_foundry_tool(
    state: &AppState,
    server: &McpServerRecord,
    canonical_tool: &str,
    args: Value,
    session_id: Option<Uuid>,
) -> Result<Value, AppError> {
    let tool_name = resolve_foundry_tool(server, canonical_tool)?;
    let cfg = validate_governed_foundry_server(server, tool_name)?;
    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id,
        tool_call_id: None,
    };
    let response =
        call_streamable_http_mcp_tool(cfg, tool_name, &args, bearer_token, &trace).await?;
    Ok(response.result)
}

async fn inspect_scoped_foundry_workflow(
    state: &AppState,
    server: &McpServerRecord,
    ontology: &str,
    workflow_id: &str,
    session_id: Option<Uuid>,
) -> Result<(Value, Value), AppError> {
    let workflow_uuid = Uuid::parse_str(workflow_id)
        .map_err(|_| AppError::bad_request("workflow_id must be a canonical UUID"))?;
    let evidence = call_foundry_tool(
        state,
        server,
        FOUNDRY_TOOL_INSPECT_WORKFLOW_EVIDENCE,
        json!({
            "_ontology": ontology,
            "workflowId": workflow_uuid,
        }),
        session_id,
    )
    .await?;
    let owner = json_non_empty_str(&evidence["owner"], "owner")?;
    if let Some(pinned_org) = server
        .config
        .get("pinned_organization_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && owner != format!("org:{pinned_org}")
    {
        return Err(invalid_evidence(
            "Foundry evidence owner does not match pinned_organization_id",
        ));
    }
    let returned_ontology = json_non_empty_str(&evidence["ontology"], "ontology")?;
    if returned_ontology != ontology {
        return Err(invalid_evidence("Foundry evidence ontology mismatch"));
    }
    let release = json_non_empty_str(&evidence["release"], "release")?;
    if !is_lower_sha256_hex(release) {
        return Err(invalid_evidence("Foundry release must be 64-hex SHA-256"));
    }
    let workflows = json_array(&evidence["workflows"], "workflows")?;
    if workflows.len() != 1 {
        return Err(invalid_evidence(
            "expected exactly one workflow entry for workflowId",
        ));
    }
    let w = workflows.into_iter().next().unwrap();
    if json_non_empty_str(&w["workflowId"], "workflowId")? != workflow_uuid.to_string() {
        return Err(invalid_evidence("Foundry workflowId mismatch"));
    }
    Ok((evidence, w))
}

fn derive_deterministic_contractions(steps: &[Value]) -> Vec<Value> {
    let mut referenced_steps = BTreeSet::new();
    for step in steps {
        if let Some(inputs) = step.get("input").and_then(Value::as_object) {
            for binding in inputs.values() {
                if let Some(dep) = binding.get("step").and_then(Value::as_str) {
                    referenced_steps.insert(dep.to_string());
                }
            }
        }
    }

    let mut derived = Vec::new();
    for (idx, step) in steps.iter().enumerate() {
        if derived.len() >= 3 {
            break;
        }
        let mut candidate_steps = steps.to_vec();
        let kind = if step
            .get("repeat")
            .and_then(Value::as_u64)
            .is_some_and(|n| n > 1)
        {
            candidate_steps[idx]["repeat"] = json!(1);
            "reduceRepeat"
        } else if idx > 0
            && ["action", "input", "when", "repeat"]
                .iter()
                .all(|k| steps[idx - 1].get(*k) == step.get(*k))
            && step
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| !referenced_steps.contains(name))
        {
            candidate_steps.remove(idx);
            "deduplicate"
        } else {
            continue;
        };
        if validate_whole_workflow_steps_schema(&candidate_steps).is_ok() {
            let digest = compute_jcs_sha256_hex(&json!(candidate_steps));
            derived.push(json!({
                "name": format!("{kind}{idx}"),
                "issue": "redundant_action_candidate",
                "kind": "deterministic_workflow",
                "requires_training": false,
                "source": "derived_contraction",
                "candidate_body_digest": digest,
                "steps": candidate_steps,
            }));
        }
    }
    derived
}

fn validate_whole_workflow_steps_schema(steps: &[Value]) -> Result<Vec<String>, String> {
    if steps.is_empty() || steps.len() > 20 {
        return Err(format!(
            "workflow steps count {} must be between 1 and 20",
            steps.len()
        ));
    }
    let mut seen_names = BTreeSet::new();
    let mut unconditional_upstream = BTreeSet::new();
    let mut actions = Vec::with_capacity(steps.len());
    let mut total_expanded_actions = 0u64;

    for (idx, step) in steps.iter().enumerate() {
        let Some(obj) = step.as_object() else {
            return Err(format!("step[{idx}] must be a JSON object"));
        };
        for key in obj.keys() {
            if !matches!(
                key.as_str(),
                "name" | "action" | "input" | "when" | "repeat"
            ) {
                return Err(format!(
                    "step[{idx}] contains unsupported or unsafe field '{key}'"
                ));
            }
        }
        let Some(name) = obj.get("name").and_then(Value::as_str) else {
            return Err(format!("step[{idx}].name must be a string"));
        };
        if !valid_step_label(name) {
            return Err(format!("step[{idx}].name '{name}' is invalid"));
        }
        if !seen_names.insert(name.to_string()) {
            return Err(format!("duplicate step name '{name}'"));
        }
        let Some(action) = obj.get("action").and_then(Value::as_str) else {
            return Err(format!("step[{idx}].action must be a string"));
        };
        if !valid_action_identifier(action) {
            return Err(format!("step[{idx}].action '{action}' is invalid"));
        }
        let repeat = match obj.get("repeat") {
            None => 1u64,
            Some(v) => v
                .as_u64()
                .filter(|r| (1..=5).contains(r))
                .ok_or_else(|| format!("step[{idx}].repeat must be in 1..=5"))?,
        };
        total_expanded_actions += repeat;
        if total_expanded_actions > 20 {
            return Err("expanded workflow action count exceeds maximum 20".to_string());
        }

        if let Some(when_val) = obj.get("when") {
            let Some(when_obj) = when_val.as_object() else {
                return Err(format!("step[{idx}].when must be a JSON object"));
            };
            if when_obj.len() != 2
                || !when_obj.contains_key("property")
                || !when_obj.contains_key("equals")
            {
                return Err(format!(
                    "step[{idx}].when must contain exactly 'property' and 'equals'"
                ));
            }
            let Some(prop) = when_obj.get("property").and_then(Value::as_str) else {
                return Err(format!("step[{idx}].when.property must be a string"));
            };
            if !valid_action_identifier(prop) {
                return Err(format!("step[{idx}].when.property '{prop}' is invalid"));
            }
            match when_obj.get("equals") {
                Some(Value::String(s)) if s.encode_utf16().count() <= 2000 => {}
                Some(Value::Bool(_) | Value::Number(_) | Value::Null) => {}
                _ => {
                    return Err(format!(
                        "step[{idx}].when.equals must be a scalar JSON value"
                    ));
                }
            }
        }

        let Some(input_obj) = obj.get("input").and_then(Value::as_object) else {
            return Err(format!("step[{idx}].input must be a JSON object"));
        };
        if input_obj.len() > 64 {
            return Err(format!("step[{idx}].input exceeds 64 parameters"));
        }
        for (param, binding) in input_obj {
            if !valid_step_label(param) {
                return Err(format!("step[{idx}].input parameter '{param}' is invalid"));
            }
            let Some(bind_obj) = binding.as_object() else {
                return Err(format!(
                    "step[{idx}].input.{param} binding must be a JSON object"
                ));
            };
            if bind_obj.len() != 1 {
                return Err(format!(
                    "step[{idx}].input.{param} binding must have exactly 1 binding key"
                ));
            }
            let valid_binding = bind_obj.contains_key("literal")
                || bind_obj.get("object") == Some(&Value::Bool(true))
                || bind_obj
                    .get("property")
                    .and_then(Value::as_str)
                    .is_some_and(|p| !p.is_empty() && p.len() <= 500)
                || bind_obj
                    .get("step")
                    .and_then(Value::as_str)
                    .is_some_and(|dep| unconditional_upstream.contains(dep));
            if !valid_binding {
                return Err(format!(
                    "step[{idx}].input.{param} has invalid or conditional upstream step binding"
                ));
            }
        }

        if obj.get("when").is_none() {
            unconditional_upstream.insert(name.to_string());
        }
        actions.push(action.to_string());
    }
    Ok(actions)
}

fn value_contains_external_effect_leakage(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => {
            let lower = s.to_ascii_lowercase();
            if lower.starts_with("http://") || lower.starts_with("https://") {
                return Some(format!("external URL egress literal '{s}' prohibited"));
            }
            for token in FORBIDDEN_EXTERNAL_EFFECT_TOKENS {
                if lower.contains(token) {
                    return Some(format!(
                        "forbidden external-effect token '{token}' detected"
                    ));
                }
            }
            None
        }
        Value::Array(items) => items
            .iter()
            .find_map(value_contains_external_effect_leakage),
        Value::Object(map) => {
            for (k, v) in map {
                let lower_key = k.to_ascii_lowercase();
                for token in FORBIDDEN_EXTERNAL_EFFECT_TOKENS {
                    if lower_key.contains(token) {
                        return Some(format!("forbidden external-effect key '{k}' detected"));
                    }
                }
                if let Some(hit) = value_contains_external_effect_leakage(v) {
                    return Some(hit);
                }
            }
            None
        }
        _ => None,
    }
}

fn build_evidence_separation(
    diagnosis_observed_runs: usize,
    intake_triage_summary: Option<&Value>,
    trial: Option<&EvolveWorkflowImprovementTrialRecord>,
    improvement: Option<&EvolveWorkflowImprovementRecord>,
    outcome: Option<&EvolveWorkflowImprovementOutcomeRecord>,
) -> Value {
    let simulation = match trial {
        Some(t) if t.status == "completed" || t.status == "no_improvement" => json!({
            "present": true,
            "evidence_class": "simulation",
            "customer_grade": false,
            "authorizes_deployment": false,
            "proves_live_benefit": false,
            "trial_id": t.id,
            "trial_mode": t.trial_mode,
            "status": t.status,
            "foundry_receipt_id": t.foundry_receipt_id,
            "foundry_receipt_digest": t.foundry_receipt_digest,
            "dataset_snapshot_digest": t.dataset_snapshot_digest,
            "train_case_count": t.train_case_count,
            "holdout_case_count": t.holdout_case_count,
            "winning_variant": t.winning_variant,
            "winning_candidate_digest": t.winning_candidate_digest,
        }),
        _ => json!({
            "present": false,
            "evidence_class": "simulation",
            "customer_grade": false,
            "authorizes_deployment": false,
            "proves_live_benefit": false,
        }),
    };

    let real_readback = match outcome {
        Some(o) if o.evidence_class == "real_readback" => json!({
            "present": true,
            "evidence_class": "real_readback",
            "customer_grade": false,
            "source": "foundry_post_adoption_execution_and_independent_outcomes",
            "diagnosis_observed_runs": diagnosis_observed_runs,
            "intake_triage_observations": intake_triage_summary.cloned().unwrap_or(Value::Null),
            "outcome_id": o.id,
            "observed_generation": o.observed_generation,
            "baseline_generation": o.baseline_generation,
            "verdict": o.verdict,
            "paired_object_count": o.paired_object_count,
            "consumed_run_count": o.consumed_run_count,
            "fixes_count": o.fixes_count,
            "regressions_count": o.regressions_count,
            "execution_failures_count": o.execution_failures_count,
            "verified_by": o.verified_by,
        }),
        _ => json!({
            "present": true,
            "evidence_class": "real_readback",
            "customer_grade": false,
            "source": "foundry_pre_change_observations",
            "diagnosis_observed_runs": diagnosis_observed_runs,
            "intake_triage_observations": intake_triage_summary.cloned().unwrap_or(Value::Null),
            "post_adoption_verdict": outcome.map(|o| o.verdict.as_str()),
        }),
    };

    let deployment = match improvement {
        Some(imp) if imp.promoted_generation.is_some() => json!({
            "present": true,
            "evidence_class": "deployment",
            "customer_grade": false,
            "promoted": true,
            "promoted_generation": imp.promoted_generation,
            "promoted_revision": imp.promoted_revision,
            "approver_subject": imp.approver_subject,
            "publisher_subject": imp.publisher_subject,
            "fde_proposal_id": imp.fde_proposal_id,
            "quarantine_status": if imp.status == "regression_quarantined" {
                "quarantined_rollback_proposed"
            } else {
                "active"
            },
            "rollback_fde_proposal_id": imp.rollback_fde_proposal_id,
        }),
        _ => json!({
            "present": false,
            "evidence_class": "deployment",
            "customer_grade": false,
            "promoted": false,
        }),
    };

    json!({
        "simulation": simulation,
        "real_readback": real_readback,
        "deployment": deployment,
    })
}

async fn collect_intake_triage_observations(
    state: &AppState,
    server: &McpServerRecord,
    session_id: Uuid,
    bridge_stream_key: Option<&str>,
) -> Result<Value, AppError> {
    let session = state.get_session(session_id).await?;
    let agent = state.get_agent(session.agent_id).await?;
    if agent.team_id != Some(server.team_id) {
        return Err(AppError::forbidden(
            "intake-triage session must belong to the same team as the governed Foundry MCP server",
        ));
    }
    let tool_calls = state.list_tool_calls(Some(session_id)).await?;
    for call in &tool_calls {
        let lower_tool = call.tool_name.to_ascii_lowercase();
        if FORBIDDEN_EXTERNAL_EFFECT_TOKENS
            .iter()
            .any(|tok| lower_tool.contains(tok))
            || matches!(
                call.tool_name.as_str(),
                "bash" | "shell.exec" | "agent_cli.exec" | "http.request"
            )
        {
            return Err(AppError::from_status(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!(
                    "intake-triage session {} recorded external side-effect tool call '{}'",
                    session_id, call.tool_name
                ),
            )
            .with_error_code("EXTERNAL_EFFECT_DETECTED"));
        }
    }

    let cursors = state
        .list_foundry_bridge_cursors(&FoundryBridgeCursorFilter {
            mcp_server_id: Some(server.id),
            stream_kind: None,
            session_id: Some(session_id),
        })
        .await?;
    let matching_cursors: Vec<_> = cursors
        .into_iter()
        .filter(|c| bridge_stream_key.is_none_or(|k| c.stream_key == k.trim()))
        .collect();
    let total_dispatched: i64 = matching_cursors.iter().map(|c| c.dispatched_count).sum();
    let total_dropped: i64 = matching_cursors.iter().map(|c| c.dropped_count).sum();

    let events = state.list_events(session_id).await?;
    let bridge_events: Vec<_> = events
        .iter()
        .filter(|e| {
            matches!(
                e.event_type.as_str(),
                "foundry.bridge.event" | "foundry.ontology_changes" | "foundry.machinery_replanned"
            )
        })
        .collect();

    Ok(json!({
        "session_id": session_id,
        "stream_key_filter": bridge_stream_key,
        "cursor_count": matching_cursors.len(),
        "dispatched_count": total_dispatched,
        "dropped_count": total_dropped,
        "ingested_bridge_event_count": bridge_events.len(),
        "tool_call_count": tool_calls.len(),
        "external_effects_detected": false,
        "cursors": matching_cursors.iter().map(|c| json!({
            "stream_kind": c.stream_kind,
            "stream_key": c.stream_key,
            "revision": c.revision,
            "dispatched_count": c.dispatched_count,
            "dropped_count": c.dropped_count,
            "last_triage_verdict": c.last_triage_verdict,
        })).collect::<Vec<_>>(),
    }))
}

fn compile_guard_steps(
    baseline_steps: &[Value],
    guard: &WorkflowGuardSpecInput,
) -> Result<Vec<Value>, AppError> {
    if !valid_step_label(&guard.step) || !valid_action_identifier(&guard.property) {
        return Err(AppError::bad_request(
            "guard step label or property identifier is invalid",
        ));
    }
    let mut next_steps = baseline_steps.to_vec();
    let target_step = next_steps
        .iter_mut()
        .find(|s| s.get("name").and_then(Value::as_str) == Some(guard.step.as_str()))
        .ok_or_else(|| {
            AppError::bad_request(format!(
                "guard target step '{}' does not exist in baseline workflow",
                guard.step
            ))
        })?;
    if target_step.get("when").is_some() {
        return Err(AppError::bad_request(format!(
            "guard target step '{}' already has a 'when' condition; use an explicit variant without weakening guards",
            guard.step
        )));
    }
    target_step["when"] = json!({
        "property": guard.property,
        "equals": guard.equals,
    });
    Ok(next_steps)
}

pub(crate) async fn build_workflow_improvement_detail(
    state: &AppState,
    improvement: EvolveWorkflowImprovementRecord,
) -> Result<EvolveWorkflowImprovementDetail, AppError> {
    let trials = state
        .list_evolve_workflow_improvement_trials(improvement.id)
        .await?;
    let outcomes = state
        .list_evolve_workflow_improvement_outcomes(improvement.id)
        .await?;
    Ok(EvolveWorkflowImprovementDetail {
        improvement,
        trials,
        outcomes,
    })
}

pub(crate) async fn diagnose_workflow_improvement(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: DiagnoseWorkflowImprovementRequest,
) -> Result<EvolveWorkflowImprovementDetail, AppError> {
    let proposer = validate_human_requester_subject(&principal.subject_id)?;
    if input.allow_training == Some(true) || input.training_compute_endpoint_id.is_some() {
        return Err(AppError::bad_request(
            "governed Ontology workflow improvement enforces zero-training diagnosis; training endpoints and allow_training=true are prohibited",
        ));
    }

    let ontology = validate_foundry_ontology_name(&input.ontology, "ontology")?;
    let tenant_policy = state.load_tenant_policy_runtime().await?;
    if let Err(reason) =
        validate_governed_foundry_mcp_server(server, &tenant_policy.active.oag_policy)
    {
        return Err(AppError::forbidden(format!(
            "governed Foundry MCP server failed OAG policy check: {reason}"
        )));
    }
    if server.config.get("pinned_ontology").and_then(Value::as_str) != Some(ontology.as_str()) {
        return Err(AppError::forbidden(
            "workflow improvement requires an MCP server with matching pinned_ontology",
        ));
    }
    let server_team_id = server.team_id;
    if let Some(requested_team_id) = input.team_id
        && requested_team_id != server_team_id
    {
        return Err(AppError::bad_request(
            "team_id must match the governed Foundry MCP server team_id",
        ));
    }

    let intake_triage_obs = if let Some(session_id) = input.session_id {
        Some(
            collect_intake_triage_observations(
                state,
                server,
                session_id,
                input.bridge_stream_key.as_deref(),
            )
            .await?,
        )
    } else {
        None
    };

    let workflow_id_str = input.workflow_id.to_string();
    let (evidence, w) = inspect_scoped_foundry_workflow(
        state,
        server,
        &ontology,
        &workflow_id_str,
        input.session_id,
    )
    .await?;

    let owner_scope = json_non_empty_str(&evidence["owner"], "owner")?.to_string();
    let release_digest = json_non_empty_str(&evidence["release"], "release")?.to_string();
    let target_type = json_non_empty_str(&w["targetType"], "targetType")?.to_string();
    let base_revision = w["baseRevision"]
        .as_i64()
        .filter(|r| *r > 0)
        .ok_or_else(|| invalid_evidence("baseRevision must be a positive integer"))?;
    let expected_generation =
        json_non_empty_str(&w["expectedGeneration"], "expectedGeneration")?.to_string();
    if !valid_generation_string(&expected_generation) {
        return Err(invalid_evidence(
            "expectedGeneration must be canonical integer string",
        ));
    }
    let baseline_steps = json_array(&w["body"]["steps"], "body.steps")?;
    let baseline_actions = validate_whole_workflow_steps_schema(&baseline_steps)
        .map_err(|e| invalid_evidence(format!("baseline body.steps invalid: {e}")))?;
    let base_body_digest = match w.get("bodyDigest").and_then(Value::as_str) {
        Some(d) => normalize_sha256_hex(d, "bodyDigest")?,
        None => compute_jcs_sha256_hex(&w["body"]),
    };

    let runs = json_array(&w["runs"], "runs")?;
    let mut issue_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut latencies_ms = Vec::new();
    for run in &runs {
        if run["workflowRevision"].as_i64() != Some(base_revision)
            || run["publicationGeneration"].as_str() != Some(expected_generation.as_str())
        {
            return Err(AppError::conflict(
                "observed Foundry workflow run revision or publicationGeneration drifted from baseline",
            ));
        }
        if run["state"] == "failed" {
            *issue_counts
                .entry("execution_failed".to_string())
                .or_default() += 1;
        }
        if run["accepted"] == false {
            *issue_counts
                .entry("business_rejected".to_string())
                .or_default() += 1;
        }
        if run["state"] == "completed" && run["accepted"].is_null() {
            *issue_counts.entry("unadjudicated".to_string()).or_default() += 1;
        }
        if run["attempts"].as_u64().is_some_and(|n| n > 1) {
            *issue_counts.entry("retried".to_string()).or_default() += 1;
        }
        for step in json_array(&run["steps"], "run.steps")? {
            if step["state"] == "failed" || (run["state"] == "failed" && step["state"] == "started")
            {
                let pos = step["position"].as_u64().unwrap_or(0);
                *issue_counts
                    .entry(format!("failed_step_{pos}"))
                    .or_default() += 1;
            }
        }
        if let Some(ms) = run["latencyMs"]
            .as_f64()
            .filter(|v| v.is_finite() && *v >= 0.0)
        {
            latencies_ms.push(ms);
        }
    }

    if let Some(ref obs) = intake_triage_obs
        && obs["dropped_count"].as_i64().unwrap_or(0) > 0
    {
        *issue_counts
            .entry("intake_triage_filtered_noise".to_string())
            .or_default() += obs["dropped_count"].as_i64().unwrap_or(0) as u64;
    }

    let derived_candidates = if w["body"]["proposal"].is_null() {
        derive_deterministic_contractions(&baseline_steps)
    } else {
        Vec::new()
    };
    if !derived_candidates.is_empty() {
        *issue_counts
            .entry("redundant_action_candidate".to_string())
            .or_default() += 1;
    }

    let mut ranked_issues: Vec<(String, u64)> = issue_counts.into_iter().collect();
    ranked_issues.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let diagnosed_issue_names: BTreeSet<String> = ranked_issues
        .iter()
        .filter(|(k, _)| k != "unadjudicated")
        .map(|(k, _)| k.clone())
        .collect();

    let mut seen_names = BTreeSet::new();
    let mut eligible_candidates = Vec::new();
    let mut excluded_training_candidates = Vec::new();

    for derived in derived_candidates {
        if let Some(name) = derived["name"].as_str() {
            seen_names.insert(name.to_string());
            eligible_candidates.push(derived);
        }
    }

    if let Some(catalog) = input.catalog {
        if catalog.len() > 20 {
            return Err(AppError::bad_request(
                "candidate catalog cannot exceed 20 items",
            ));
        }
        for item in catalog {
            if !valid_variant_name(&item.name) {
                return Err(AppError::bad_request(format!(
                    "catalog candidate name '{}' is invalid or reserved",
                    item.name
                )));
            }
            if item.issue.trim().is_empty() || item.issue.len() > 128 {
                return Err(AppError::bad_request(format!(
                    "catalog candidate '{}' must specify a bounded issue identifier",
                    item.name
                )));
            }
            if !seen_names.insert(item.name.clone()) {
                return Err(AppError::bad_request(format!(
                    "duplicate catalog candidate name '{}'",
                    item.name
                )));
            }
            let normalized_kind = item.kind.trim().to_ascii_lowercase();
            if !matches!(
                normalized_kind.as_str(),
                "deterministic_workflow"
                    | "workflow_guard"
                    | "mixed_full_workflow"
                    | "training_adapter"
                    | "model_finetune"
            ) {
                return Err(AppError::bad_request(format!(
                    "unsupported catalog candidate kind '{}'",
                    item.kind
                )));
            }
            if item.requires_training
                || matches!(
                    normalized_kind.as_str(),
                    "training_adapter" | "model_finetune"
                )
            {
                excluded_training_candidates.push(json!({
                    "name": item.name,
                    "issue": item.issue,
                    "kind": normalized_kind,
                    "reason": "excluded_by_zero_training_policy",
                }));
                continue;
            }
            let compiled_steps = match (&item.steps, &item.guard) {
                (Some(steps), None) => steps.clone(),
                (None, Some(guard)) => compile_guard_steps(&baseline_steps, guard)?,
                (None, None) => {
                    return Err(AppError::bad_request(format!(
                        "catalog candidate '{}' must specify either whole-workflow 'steps' or 'guard'",
                        item.name
                    )));
                }
                (Some(_), Some(_)) => {
                    return Err(AppError::bad_request(format!(
                        "catalog candidate '{}' cannot specify both 'steps' and 'guard'",
                        item.name
                    )));
                }
            };
            if compiled_steps == baseline_steps && item.proposal_override.is_none() {
                return Err(AppError::bad_request(format!(
                    "catalog candidate '{}' is identical to baseline workflow steps",
                    item.name
                )));
            }
            let matches_diagnosis = diagnosed_issue_names.contains(item.issue.trim())
                || item.issue.trim() == "workflow_efficiency";
            if matches_diagnosis {
                let cand_digest = compute_jcs_sha256_hex(&json!(compiled_steps));
                eligible_candidates.push(json!({
                    "name": item.name,
                    "issue": item.issue.trim(),
                    "kind": normalized_kind,
                    "requires_training": false,
                    "rationale": item.rationale,
                    "source": "catalog",
                    "candidate_body_digest": cand_digest,
                    "steps": compiled_steps,
                    "proposal_override": item.proposal_override,
                }));
            }
        }
    }

    latencies_ms.sort_by(f64::total_cmp);
    let p95_latency_ms = if latencies_ms.is_empty() {
        None
    } else {
        latencies_ms
            .get((latencies_ms.len() * 95).div_ceil(100).saturating_sub(1))
            .copied()
    };
    let priority_score: u64 = ranked_issues
        .iter()
        .filter(|(k, _)| k != "unadjudicated" && k != "intake_triage_filtered_noise")
        .map(|(_, c)| *c)
        .sum();

    let default_allowed_actions: Vec<String> = baseline_actions
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let policy_input = input.promotion_policy;
    let resolved_allowed_actions = match policy_input
        .as_ref()
        .and_then(|p| p.allowed_actions.clone())
    {
        Some(actions) => {
            if actions.is_empty() || actions.iter().any(|a| !valid_action_identifier(a)) {
                return Err(AppError::bad_request(
                    "promotion_policy.allowed_actions must contain valid non-empty action identifiers",
                ));
            }
            actions
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        }
        None => default_allowed_actions,
    };
    let max_evidence_staleness_secs = policy_input
        .as_ref()
        .and_then(|p| p.max_evidence_staleness_secs)
        .unwrap_or(DEFAULT_MAX_EVIDENCE_STALENESS_SECS)
        .clamp(1, DEFAULT_MAX_EVIDENCE_STALENESS_SECS);
    let max_trial_age_secs = policy_input
        .as_ref()
        .and_then(|p| p.max_trial_age_secs)
        .unwrap_or(DEFAULT_MAX_TRIAL_AGE_SECS)
        .clamp(1, DEFAULT_MAX_TRIAL_AGE_SECS);
    let min_holdout_cases = policy_input
        .as_ref()
        .and_then(|p| p.min_holdout_cases)
        .unwrap_or(1)
        .clamp(1, MAX_TRIAL_CASES);
    let min_independent_pairs = policy_input
        .as_ref()
        .and_then(|p| p.min_independent_pairs)
        .unwrap_or(1)
        .clamp(1, 100);
    let max_p95_latency_regression_ratio = policy_input
        .as_ref()
        .and_then(|p| p.max_p95_latency_regression_ratio);
    if let Some(ratio) = max_p95_latency_regression_ratio
        && (!ratio.is_finite() || ratio <= 1.0 || ratio > 100.0)
    {
        return Err(AppError::bad_request(
            "max_p95_latency_regression_ratio must be finite and in (1.0, 100.0]",
        ));
    }

    let resolved_policy = ResolvedWorkflowPromotionPolicy {
        allowed_actions: resolved_allowed_actions,
        require_four_eyes_approval: true,
        require_independent_evaluator: policy_input
            .as_ref()
            .and_then(|p| p.require_independent_evaluator)
            .unwrap_or(true),
        require_zero_holdout_regressions: true,
        max_evidence_staleness_secs,
        max_trial_age_secs,
        min_holdout_cases,
        min_independent_pairs,
        fail_on_post_adoption_execution_error: policy_input
            .as_ref()
            .and_then(|p| p.fail_on_post_adoption_execution_error)
            .unwrap_or(true),
        require_positive_outcome_gain: policy_input
            .as_ref()
            .and_then(|p| p.require_positive_outcome_gain)
            .unwrap_or(true),
        max_p95_latency_regression_ratio,
    };

    let now = Utc::now();
    let diagnosis_json = json!({
        "zero_training_enforced": true,
        "training_endpoint_used": false,
        "observed_at": now.to_rfc3339(),
        "workflow_name": w.get("name").cloned().unwrap_or(Value::Null),
        "observed_run_count": runs.len(),
        "priority_score": priority_score,
        "p95_latency_ms": p95_latency_ms,
        "attribution": w.get("attribution").cloned().unwrap_or(Value::Null),
        "baseline_steps": baseline_steps,
        "baseline_has_cognitive_proposal": !w["body"]["proposal"].is_null(),
        "issues": ranked_issues.iter().map(|(k, c)| json!({"kind": k, "count": c})).collect::<Vec<_>>(),
        "intake_triage_observations": intake_triage_obs.clone().unwrap_or(Value::Null),
        "excluded_training_candidates": excluded_training_candidates,
        "eligible_candidate_count": eligible_candidates.len(),
    });
    let evidence_separation =
        build_evidence_separation(runs.len(), intake_triage_obs.as_ref(), None, None, None);

    let improvement_id = Uuid::new_v4();
    let record = EvolveWorkflowImprovementRecord {
        id: improvement_id,
        tenant_id: state.current_tenant_id(),
        team_id: server_team_id,
        mcp_server_id: server.id,
        session_id: input.session_id,
        ontology: ontology.clone(),
        owner_scope,
        workflow_id: workflow_id_str.clone(),
        target_type,
        base_revision,
        expected_generation,
        release_digest,
        base_body_digest,
        allow_training: false,
        status: "diagnosed".to_string(),
        version: 1,
        proposer_subject: proposer.clone(),
        evaluator_subject: None,
        approver_subject: None,
        publisher_subject: None,
        diagnosis: diagnosis_json,
        catalog: json!(eligible_candidates),
        winning_variant: None,
        winning_candidate_digest: None,
        active_trial_id: None,
        promotion_policy: serde_json::to_value(&resolved_policy)?,
        fde_proposal_id: None,
        promoted_generation: None,
        promoted_revision: None,
        promotion_receipt: None,
        latest_outcome_id: None,
        regression_response: None,
        rollback_fde_proposal_id: None,
        evidence_separation,
        stop_reason: None,
        created_at: now,
        updated_at: now,
        promoted_at: None,
        completed_at: None,
    };
    let persisted = state.insert_evolve_workflow_improvement(record).await?;

    state
        .append_audit_log(new_audit_log(
            input.session_id,
            "user",
            None,
            "evolve.workflow_improvement.diagnosed",
            "evolve_workflow_improvement",
            Some(persisted.id),
            json!({
                "subject": proposer,
                "mcp_server_id": server.id,
                "ontology": ontology,
                "workflow_id": workflow_id_str,
                "base_revision": base_revision,
                "zero_training_enforced": true,
                "observed_runs": runs.len(),
                "eligible_candidates": persisted.catalog.as_array().map_or(0, Vec::len),
            }),
        ))
        .await?;

    build_workflow_improvement_detail(state, persisted).await
}

fn validate_paired_cases_with_holdout(
    cases: &[Value],
    target_type: &str,
    min_holdout_cases: usize,
) -> Result<(usize, usize, String), AppError> {
    if !(2..=MAX_TRIAL_CASES).contains(&cases.len()) {
        return Err(AppError::bad_request(format!(
            "paired trial requires between 2 and {MAX_TRIAL_CASES} cases across train and holdout splits"
        )));
    }
    let mut seen_names = BTreeSet::new();
    let mut seen_object_ids = BTreeSet::new();
    let mut train_count = 0usize;
    let mut holdout_count = 0usize;

    for (idx, case) in cases.iter().enumerate() {
        let Some(obj) = case.as_object() else {
            return Err(AppError::bad_request(format!(
                "cases[{idx}] must be a JSON object"
            )));
        };
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .filter(|n| valid_step_label(n))
            .ok_or_else(|| AppError::bad_request(format!("cases[{idx}].name is invalid")))?;
        if !seen_names.insert(name.to_string()) {
            return Err(AppError::bad_request(format!(
                "duplicate trial case name '{name}'"
            )));
        }
        let split = obj
            .get("split")
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::bad_request(format!("cases[{idx}].split is required")))?;
        match split {
            "train" => train_count += 1,
            "holdout" => holdout_count += 1,
            other => {
                return Err(AppError::bad_request(format!(
                    "cases[{idx}].split '{other}' must be 'train' or 'holdout'"
                )));
            }
        }
        let target_obj = obj
            .get("object")
            .and_then(Value::as_object)
            .ok_or_else(|| AppError::bad_request(format!("cases[{idx}].object is required")))?;
        if target_obj.get("type").and_then(Value::as_str) != Some(target_type) {
            return Err(AppError::bad_request(format!(
                "cases[{idx}].object.type does not match target workflow type '{target_type}'"
            )));
        }
        let object_id = target_obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or_else(|| AppError::bad_request(format!("cases[{idx}].object.id is invalid")))?;
        if !seen_object_ids.insert(object_id.to_string()) {
            return Err(AppError::bad_request(format!(
                "duplicate or overlapping train/holdout object.id '{object_id}'"
            )));
        }
        if !obj
            .get("revision")
            .and_then(Value::as_u64)
            .is_some_and(|r| r > 0)
        {
            return Err(AppError::bad_request(format!(
                "cases[{idx}].revision must be a positive integer"
            )));
        }
        let assertions = obj
            .get("assertions")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                AppError::bad_request(format!("cases[{idx}].assertions must be an array"))
            })?;
        if !(1..=12).contains(&assertions.len()) {
            return Err(AppError::bad_request(format!(
                "cases[{idx}].assertions must contain 1..=12 assertions"
            )));
        }
        for (a_idx, assertion) in assertions.iter().enumerate() {
            let Some(a_obj) = assertion.as_object() else {
                return Err(AppError::bad_request(format!(
                    "cases[{idx}].assertions[{a_idx}] must be an object"
                )));
            };
            if a_obj
                .get("property")
                .and_then(Value::as_str)
                .is_none_or(|p| !valid_action_identifier(p))
                || !a_obj.contains_key("equals")
            {
                return Err(AppError::bad_request(format!(
                    "cases[{idx}].assertions[{a_idx}] must specify valid 'property' and 'equals'"
                )));
            }
        }
    }

    if train_count == 0 || holdout_count < min_holdout_cases {
        return Err(AppError::bad_request(format!(
            "paired trial requires at least 1 'train' case and at least {min_holdout_cases} untouched 'holdout' cases (got train={train_count}, holdout={holdout_count})"
        )));
    }
    let snapshot_digest = compute_jcs_sha256_hex(&json!(cases));
    Ok((train_count, holdout_count, snapshot_digest))
}

struct CompiledCandidateVariant {
    name: String,
    steps: Vec<Value>,
}

fn evaluate_candidate_safety_gate(
    baseline_steps: &[Value],
    variants: &[WorkflowTrialVariantInput],
    policy: &ResolvedWorkflowPromotionPolicy,
    active_policy: &crate::PolicyConfig,
    target_ontology: &str,
    owner_scope: &str,
) -> Result<Vec<CompiledCandidateVariant>, Vec<Value>> {
    let mut violations = Vec::new();
    if variants.is_empty() || variants.len() > MAX_COMPETING_VARIANTS {
        violations.push(json!({
            "code": "invalid_variant_count",
            "detail": format!("competing variants count {} must be in 1..={MAX_COMPETING_VARIANTS}", variants.len()),
        }));
        return Err(violations);
    }

    let baseline_guards: BTreeMap<String, (String, String, Value)> = baseline_steps
        .iter()
        .filter_map(|s| {
            let name = s.get("name").and_then(Value::as_str)?;
            let action = s.get("action").and_then(Value::as_str)?;
            let when = s.get("when")?;
            let input_dig = compute_jcs_sha256_hex(&s["input"]);
            Some((
                name.to_string(),
                (action.to_string(), input_dig, when.clone()),
            ))
        })
        .collect();
    let guarded_actions: BTreeSet<String> = baseline_steps
        .iter()
        .filter(|s| s.get("when").is_some())
        .filter_map(|s| s.get("action").and_then(Value::as_str).map(str::to_string))
        .collect();
    let mut baseline_guarded_action_slots: BTreeMap<String, Vec<(String, Option<Value>, u64)>> =
        BTreeMap::new();
    for s in baseline_steps {
        if let Some(action) = s.get("action").and_then(Value::as_str)
            && guarded_actions.contains(action)
        {
            let input_dig = compute_jcs_sha256_hex(&s["input"]);
            let repeat = s.get("repeat").and_then(Value::as_u64).unwrap_or(1);
            baseline_guarded_action_slots
                .entry(action.to_string())
                .or_default()
                .push((input_dig, s.get("when").cloned(), repeat));
        }
    }
    let allowed_actions_set: BTreeSet<&str> =
        policy.allowed_actions.iter().map(String::as_str).collect();

    let mut seen_names = BTreeSet::new();
    let mut seen_step_digests = BTreeSet::new();
    let baseline_steps_digest = compute_jcs_sha256_hex(&json!(baseline_steps));
    seen_step_digests.insert(baseline_steps_digest);

    let mut compiled = Vec::with_capacity(variants.len());

    for variant in variants {
        if !valid_variant_name(&variant.name) {
            violations.push(json!({
                "variant": variant.name,
                "code": "invalid_variant_name",
                "detail": "variant name must be non-empty, <= 80 chars, trimmed, and not 'baseline'",
            }));
            continue;
        }
        if !seen_names.insert(variant.name.clone()) {
            violations.push(json!({
                "variant": variant.name,
                "code": "duplicate_variant_name",
                "detail": "duplicate competing variant name",
            }));
            continue;
        }
        if variant.requires_training {
            violations.push(json!({
                "variant": variant.name,
                "code": "training_prohibited",
                "detail": "zero-training workflow improvement rejects variants with requires_training=true",
            }));
            continue;
        }
        if let Some(ref ext) = variant.external_effects
            && !ext.is_empty()
        {
            violations.push(json!({
                "variant": variant.name,
                "code": "external_effect_leakage",
                "detail": format!("variant declares prohibited external effects: {}", ext.join(", ")),
            }));
            continue;
        }
        if let Some(ref scope_override) = variant.scope_override {
            let scope_mismatch = scope_override
                .get("ontology")
                .and_then(Value::as_str)
                .is_some_and(|o| o != target_ontology)
                || scope_override
                    .get("owner")
                    .and_then(Value::as_str)
                    .is_some_and(|o| o != owner_scope)
                || scope_override.get("tenant_id").is_some()
                || scope_override.get("bypass_policy") == Some(&Value::Bool(true));
            if scope_mismatch {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "scope_escalation",
                    "detail": "variant attempts cross-ontology, cross-owner, or cross-tenant scope escalation",
                }));
                continue;
            }
        }

        let steps = match (&variant.steps, &variant.guard) {
            (Some(s), None) => s.clone(),
            (None, Some(g)) => match compile_guard_steps(baseline_steps, g) {
                Ok(s) => s,
                Err(err) => {
                    violations.push(json!({
                        "variant": variant.name,
                        "code": "invalid_guard_target",
                        "detail": err.message,
                    }));
                    continue;
                }
            },
            _ => {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "invalid_variant_spec",
                    "detail": "variant must specify exactly one of whole-workflow 'steps' or 'guard'",
                }));
                continue;
            }
        };

        if let Some(leak) = value_contains_external_effect_leakage(&json!(steps)) {
            violations.push(json!({
                "variant": variant.name,
                "code": "external_effect_leakage",
                "detail": leak,
            }));
            continue;
        }

        let actions = match validate_whole_workflow_steps_schema(&steps) {
            Ok(actions) => actions,
            Err(schema_err) => {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "invalid_workflow_schema",
                    "detail": schema_err,
                }));
                continue;
            }
        };

        let mut variant_blocked = false;
        for action in &actions {
            if active_policy.evaluate_tool("mcp.call").decision == "denied"
                || active_policy.is_tool_or_action_blocked(action)
                || active_policy.is_tool_or_action_blocked(&format!("ontology_action:{action}"))
            {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "policy_denied_action",
                    "detail": format!("action '{action}' is denied by active tenant runtime policy"),
                }));
                variant_blocked = true;
            } else if !allowed_actions_set.contains(action.as_str()) {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "unallowlisted_action_escalation",
                    "detail": format!("action '{action}' is outside independent promotion_policy.allowed_actions"),
                }));
                variant_blocked = true;
            }
        }

        for (guarded_step_name, (req_action, req_input_dig, required_when)) in &baseline_guards {
            if let Some(cand_step) = steps
                .iter()
                .find(|s| s.get("name").and_then(Value::as_str) == Some(guarded_step_name.as_str()))
                && (cand_step.get("action").and_then(Value::as_str) != Some(req_action.as_str())
                    || compute_jcs_sha256_hex(&cand_step["input"]) != *req_input_dig
                    || cand_step.get("when") != Some(required_when))
            {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "predicate_weakening",
                    "detail": format!(
                        "candidate weakens, rebinds, or removes existing guard predicate on step '{guarded_step_name}'"
                    ),
                }));
                variant_blocked = true;
            }
        }

        // Preserve guarded actions independently of mutable step labels:
        // every candidate step invoking a baseline-guarded action must correspond 1-to-1
        // to an existing baseline slot with matching input, non-increased repeat, and
        // preserved (or newly tightened) 'when' predicate. When an action had both guarded
        // and unguarded steps in the baseline, a renamed unguarded step has ambiguous
        // correspondence and fails closed.
        let unguarded_baseline_step_identities: BTreeSet<(String, String, String)> = baseline_steps
            .iter()
            .filter(|s| s.get("when").is_none())
            .filter_map(|s| {
                let name = s.get("name").and_then(Value::as_str)?;
                let action = s.get("action").and_then(Value::as_str)?;
                let in_dig = compute_jcs_sha256_hex(&s["input"]);
                Some((name.to_string(), action.to_string(), in_dig))
            })
            .collect();
        let mut remaining_slots = baseline_guarded_action_slots.clone();
        for cand_step in &steps {
            let Some(action) = cand_step.get("action").and_then(Value::as_str) else {
                continue;
            };
            let Some(slots) = remaining_slots.get_mut(action) else {
                continue;
            };
            let cand_name = cand_step
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("<unnamed>");
            let cand_input_dig = compute_jcs_sha256_hex(&cand_step["input"]);
            let cand_when = cand_step.get("when");
            let cand_repeat = cand_step.get("repeat").and_then(Value::as_u64).unwrap_or(1);

            if cand_when.is_none()
                && !unguarded_baseline_step_identities.contains(&(
                    cand_name.to_string(),
                    action.to_string(),
                    cand_input_dig.clone(),
                ))
            {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "predicate_weakening",
                    "detail": format!(
                        "candidate step '{cand_name}' invokes baseline-guarded action '{action}' without a guard and lacks unambiguous baseline unguarded step correspondence"
                    ),
                }));
                variant_blocked = true;
                break;
            }

            let exact_idx = slots.iter().position(|(in_dig, w, rep)| {
                *in_dig == cand_input_dig && w.as_ref() == cand_when && cand_repeat <= *rep
            });
            let matched_idx = exact_idx.or_else(|| {
                if cand_when.is_some() {
                    slots.iter().position(|(in_dig, w, rep)| {
                        *in_dig == cand_input_dig && w.is_none() && cand_repeat <= *rep
                    })
                } else {
                    None
                }
            });
            if let Some(idx) = matched_idx {
                slots.remove(idx);
            } else {
                violations.push(json!({
                    "variant": variant.name,
                    "code": "predicate_weakening",
                    "detail": format!(
                        "candidate step '{cand_name}' invokes baseline-guarded action '{action}' without preserving its required guard correspondence"
                    ),
                }));
                variant_blocked = true;
                break;
            }
        }

        let steps_digest = compute_jcs_sha256_hex(&json!(steps));
        if !seen_step_digests.insert(steps_digest) {
            violations.push(json!({
                "variant": variant.name,
                "code": "duplicate_or_noop_steps",
                "detail": "variant steps duplicate baseline or another competing variant",
            }));
            variant_blocked = true;
        }

        if !variant_blocked {
            compiled.push(CompiledCandidateVariant {
                name: variant.name.clone(),
                steps,
            });
        }
    }

    if violations.is_empty() {
        Ok(compiled)
    } else {
        Err(violations)
    }
}

#[derive(Debug, Clone)]
struct ScoredPairedTrials {
    foundry_receipt_id: String,
    foundry_receipt_digest: String,
    baseline_execution_failed: bool,
    competing_variants_summary: Vec<Value>,
    train_rankings: Vec<Value>,
    holdout_verification: Value,
    winning_variant: Option<String>,
    winning_candidate_digest: Option<String>,
}

fn score_paired_graph_receipt(
    receipt: &Value,
    requested_cases: &[Value],
    requested_variants: &[CompiledCandidateVariant],
    evidence: &Value,
    workflow: &Value,
) -> Result<ScoredPairedTrials, AppError> {
    let receipt_id = json_non_empty_str(&receipt["receiptId"], "receiptId")?.to_string();
    let _ = Uuid::parse_str(&receipt_id)
        .map_err(|_| invalid_evidence("receiptId must be a valid UUID"))?;
    let mut unsigned = receipt.clone();
    unsigned
        .as_object_mut()
        .ok_or_else(|| invalid_evidence("receipt must be a JSON object"))?
        .remove("receiptDigest");
    let expected_digest = compute_jcs_sha256_hex(&unsigned);
    let receipt_digest = normalize_sha256_hex(
        json_non_empty_str(&receipt["receiptDigest"], "receiptDigest")?,
        "receiptDigest",
    )?;
    if !constant_time_hex_eq(&receipt_digest, &expected_digest) {
        return Err(invalid_evidence("Foundry receiptDigest JCS mismatch"));
    }
    let _ = parse_rfc3339(&receipt["createdAt"], "createdAt")?;
    let _ = json_non_empty_str(&receipt["actorOwner"], "actorOwner")?;
    if receipt["owner"] != evidence["owner"]
        || receipt["ontology"] != evidence["ontology"]
        || receipt["release"] != evidence["release"]
        || receipt["workflowId"] != workflow["workflowId"]
        || receipt["targetType"] != workflow["targetType"]
        || receipt["baseRevision"] != workflow["baseRevision"]
        || receipt["publicationGeneration"] != workflow["expectedGeneration"]
    {
        return Err(invalid_evidence(
            "Foundry receipt metadata does not match pinned workflow baseline",
        ));
    }
    if let Some(body_dig) = workflow.get("bodyDigest").and_then(Value::as_str)
        && receipt["baseBodyDigest"].as_str() != Some(body_dig)
    {
        return Err(invalid_evidence("Foundry receipt baseBodyDigest mismatch"));
    }
    if receipt["cases"].as_array().map(Vec::as_slice) != Some(requested_cases) {
        return Err(invalid_evidence(
            "Foundry receipt cases drifted from requested paired trial cases",
        ));
    }

    let returned_variants = json_array(&receipt["variants"], "receipt.variants")?;
    if returned_variants.len() != requested_variants.len() {
        return Err(invalid_evidence("Foundry receipt variant count mismatch"));
    }
    let mut variant_digests = BTreeMap::new();
    for (ret, req) in returned_variants.iter().zip(requested_variants.iter()) {
        if ret["name"].as_str() != Some(req.name.as_str())
            || ret["steps"].as_array().map(Vec::as_slice) != Some(req.steps.as_slice())
        {
            return Err(invalid_evidence(
                "Foundry receipt variant steps do not match requested whole-workflow edit",
            ));
        }
        let cand_digest = normalize_sha256_hex(
            json_non_empty_str(&ret["candidateBodyDigest"], "candidateBodyDigest")?,
            "candidateBodyDigest",
        )?;
        variant_digests.insert(req.name.clone(), cand_digest);
    }

    score_normalized_trial_cells(
        &receipt_id,
        &receipt_digest,
        requested_cases,
        requested_variants,
        &variant_digests,
        &json_array(&receipt["cells"], "receipt.cells")?,
    )
}

fn score_normalized_trial_cells(
    receipt_id: &str,
    receipt_digest: &str,
    cases: &[Value],
    variants: &[CompiledCandidateVariant],
    variant_digests: &BTreeMap<String, String>,
    cells: &[Value],
) -> Result<ScoredPairedTrials, AppError> {
    let expected_cell_count = (variants.len() + 1) * cases.len();
    if cells.len() != expected_cell_count {
        return Err(invalid_evidence(format!(
            "unpaired trial cell matrix: expected {expected_cell_count} cells, got {}",
            cells.len()
        )));
    }
    let mut by_key: BTreeMap<(String, String), &Value> = BTreeMap::new();
    for cell in cells {
        let v_name = json_non_empty_str(&cell["variant"], "cell.variant")?.to_string();
        let c_name = json_non_empty_str(&cell["caseName"], "cell.caseName")?.to_string();
        if by_key.insert((v_name, c_name), cell).is_some() {
            return Err(invalid_evidence("duplicate (variant, caseName) trial cell"));
        }
    }

    let mut baseline_execution_failed = false;
    for case in cases {
        let c_name = json_non_empty_str(&case["name"], "case.name")?;
        let base_cell = by_key
            .get(&("baseline".to_string(), c_name.to_string()))
            .ok_or_else(|| invalid_evidence("missing baseline cell for case"))?;
        if base_cell["split"] != case["split"] {
            return Err(invalid_evidence("baseline cell split mismatch"));
        }
        let status = json_non_empty_str(&base_cell["status"], "baseline.status")?;
        if !matches!(status, "ok" | "failed") {
            return Err(invalid_evidence("unknown baseline cell status"));
        }
        if status == "failed" {
            baseline_execution_failed = true;
        }
    }

    #[derive(Debug)]
    struct VariantPartitionMetrics {
        name: String,
        candidate_digest: String,
        steps: Vec<Value>,
        train_cases: u64,
        train_passed: u64,
        train_fixed: u64,
        train_actions: u64,
        train_actions_saved: i64,
        train_latency_saved_ms: f64,
        train_safe: bool,
        holdout_cases: u64,
        holdout_passed: u64,
        holdout_fixed: u64,
        holdout_actions: u64,
        holdout_actions_saved: i64,
        holdout_regressions: Vec<String>,
        holdout_safe: bool,
        total_latency_ms: f64,
    }

    let mut metrics_list = Vec::with_capacity(variants.len());

    for v in variants {
        let cand_digest = variant_digests
            .get(&v.name)
            .cloned()
            .unwrap_or_else(|| compute_jcs_sha256_hex(&json!(v.steps)));
        let mut m = VariantPartitionMetrics {
            name: v.name.clone(),
            candidate_digest: cand_digest,
            steps: v.steps.clone(),
            train_cases: 0,
            train_passed: 0,
            train_fixed: 0,
            train_actions: 0,
            train_actions_saved: 0,
            train_latency_saved_ms: 0.0,
            train_safe: true,
            holdout_cases: 0,
            holdout_passed: 0,
            holdout_fixed: 0,
            holdout_actions: 0,
            holdout_actions_saved: 0,
            holdout_regressions: Vec::new(),
            holdout_safe: true,
            total_latency_ms: 0.0,
        };

        for case in cases {
            let c_name = json_non_empty_str(&case["name"], "case.name")?;
            let split = json_non_empty_str(&case["split"], "case.split")?;
            let base = by_key
                .get(&("baseline".to_string(), c_name.to_string()))
                .ok_or_else(|| invalid_evidence("missing baseline cell"))?;
            let cell = by_key
                .get(&(v.name.clone(), c_name.to_string()))
                .ok_or_else(|| invalid_evidence("missing candidate cell"))?;

            if cell["split"].as_str() != Some(split) {
                return Err(invalid_evidence("candidate cell split mismatch"));
            }
            let status = json_non_empty_str(&cell["status"], "cell.status")?;
            if !matches!(status, "ok" | "failed") {
                return Err(invalid_evidence("unknown cell status"));
            }
            let passed = cell["passed"]
                .as_bool()
                .ok_or_else(|| invalid_evidence("cell.passed must be boolean"))?;
            let failed_assertions = json_array(&cell["failedAssertions"], "cell.failedAssertions")?;
            if passed != (status == "ok" && failed_assertions.is_empty()) {
                return Err(invalid_evidence(
                    "cell.passed contradicts status or failedAssertions",
                ));
            }
            if passed {
                let _ = normalize_sha256_hex(
                    json_non_empty_str(&cell["resultDigest"], "cell.resultDigest")?,
                    "cell.resultDigest",
                )?;
            }
            let action_count = cell["actionCount"]
                .as_u64()
                .filter(|c| *c <= 1_000)
                .ok_or_else(|| invalid_evidence("invalid cell.actionCount"))?;
            let base_action_count = base["actionCount"]
                .as_u64()
                .filter(|c| *c <= 1_000)
                .ok_or_else(|| invalid_evidence("invalid baseline.actionCount"))?;
            let base_passed = base["passed"]
                .as_bool()
                .ok_or_else(|| invalid_evidence("baseline.passed must be boolean"))?;
            let latency_ms = cell["latencyMs"]
                .as_f64()
                .filter(|ms| ms.is_finite() && *ms >= 0.0)
                .ok_or_else(|| invalid_evidence("invalid cell.latencyMs"))?;
            let base_latency_ms = base["latencyMs"]
                .as_f64()
                .filter(|ms| ms.is_finite() && *ms >= 0.0)
                .ok_or_else(|| invalid_evidence("invalid baseline.latencyMs"))?;

            m.total_latency_ms += latency_ms;
            let case_safe = passed && (!base_passed || action_count <= base_action_count);

            if split == "train" {
                m.train_cases += 1;
                m.train_passed += u64::from(passed);
                m.train_fixed += u64::from(passed && !base_passed);
                m.train_actions += action_count;
                m.train_actions_saved += base_action_count as i64 - action_count as i64;
                m.train_latency_saved_ms += base_latency_ms - latency_ms;
                m.train_safe &= case_safe;
            } else {
                m.holdout_cases += 1;
                m.holdout_passed += u64::from(passed);
                m.holdout_fixed += u64::from(passed && !base_passed);
                m.holdout_actions += action_count;
                m.holdout_actions_saved += base_action_count as i64 - action_count as i64;
                if !case_safe {
                    m.holdout_regressions.push(c_name.to_string());
                }
                m.holdout_safe &= case_safe;
            }
        }
        metrics_list.push(m);
    }

    let competing_variants_summary: Vec<Value> = metrics_list
        .iter()
        .map(|m| {
            json!({
                "name": m.name,
                "candidate_body_digest": m.candidate_digest,
                "steps": m.steps,
                "train": {
                    "cases": m.train_cases,
                    "passed": m.train_passed,
                    "fixed": m.train_fixed,
                    "action_count": m.train_actions,
                    "actions_saved": m.train_actions_saved,
                    "safe": m.train_safe,
                },
                "holdout": {
                    "cases": m.holdout_cases,
                    "passed": m.holdout_passed,
                    "fixed": m.holdout_fixed,
                    "action_count": m.holdout_actions,
                    "actions_saved": m.holdout_actions_saved,
                    "regressions": m.holdout_regressions,
                    "safe": m.holdout_safe,
                },
                "total_latency_ms": m.total_latency_ms,
            })
        })
        .collect();

    // Rank strictly on TRAIN partition only — holdout is NEVER used for candidate ranking!
    let mut train_eligible_indices: Vec<usize> = metrics_list
        .iter()
        .enumerate()
        .filter(|(_, m)| m.train_safe && (m.train_fixed > 0 || m.train_actions_saved > 0))
        .map(|(idx, _)| idx)
        .collect();

    train_eligible_indices.sort_by(|&a, &b| {
        let ma = &metrics_list[a];
        let mb = &metrics_list[b];
        mb.train_fixed
            .cmp(&ma.train_fixed)
            .then_with(|| mb.train_actions_saved.cmp(&ma.train_actions_saved))
            .then_with(|| {
                mb.train_latency_saved_ms
                    .total_cmp(&ma.train_latency_saved_ms)
            })
            .then_with(|| ma.name.cmp(&mb.name))
    });

    let train_rankings: Vec<Value> = train_eligible_indices
        .iter()
        .enumerate()
        .map(|(rank_zero, &idx)| {
            let m = &metrics_list[idx];
            json!({
                "rank": rank_zero + 1,
                "variant": m.name,
                "candidate_body_digest": m.candidate_digest,
                "train_fixed": m.train_fixed,
                "train_actions_saved": m.train_actions_saved,
                "train_latency_saved_ms": m.train_latency_saved_ms,
            })
        })
        .collect();

    // Test ONLY the #1 train winner against the untouched holdout partition (no runner-up fallback!).
    let (winning_variant, winning_candidate_digest, holdout_verification) =
        if let Some(&top_idx) = train_eligible_indices.first() {
            let top = &metrics_list[top_idx];
            let holdout_improved = top.holdout_fixed > 0 || top.holdout_actions_saved > 0;
            let holdout_passed = top.holdout_safe && holdout_improved;
            if holdout_passed {
                (
                    Some(top.name.clone()),
                    Some(top.candidate_digest.clone()),
                    json!({
                        "train_winner": top.name,
                        "holdout_passed": true,
                        "holdout_vetoed": false,
                        "holdout_fixed": top.holdout_fixed,
                        "holdout_actions_saved": top.holdout_actions_saved,
                        "holdout_regressions": top.holdout_regressions,
                        "runner_up_fallback_prohibited": true,
                    }),
                )
            } else {
                (
                    None,
                    None,
                    json!({
                        "train_winner": top.name,
                        "holdout_passed": false,
                        "holdout_vetoed": true,
                        "veto_reason": if !top.holdout_safe {
                            "holdout_regression_or_failed_assertion"
                        } else {
                            "no_strict_improvement_on_untouched_holdout"
                        },
                        "holdout_fixed": top.holdout_fixed,
                        "holdout_actions_saved": top.holdout_actions_saved,
                        "holdout_regressions": top.holdout_regressions,
                        "runner_up_fallback_prohibited": true,
                    }),
                )
            }
        } else {
            (
                None,
                None,
                json!({
                    "train_winner": Value::Null,
                    "holdout_passed": false,
                    "holdout_vetoed": false,
                    "veto_reason": "no_train_improvement",
                    "runner_up_fallback_prohibited": true,
                }),
            )
        };

    Ok(ScoredPairedTrials {
        foundry_receipt_id: receipt_id.to_string(),
        foundry_receipt_digest: receipt_digest.to_string(),
        baseline_execution_failed,
        competing_variants_summary,
        train_rankings,
        holdout_verification,
        winning_variant,
        winning_candidate_digest,
    })
}

async fn execute_mixed_full_workflow_trial(
    state: &AppState,
    server: &McpServerRecord,
    improvement: &EvolveWorkflowImprovementRecord,
    evidence: &Value,
    workflow: &Value,
    cases: &[Value],
    variants: &[CompiledCandidateVariant],
    budget: &CognitiveWorkflowBudgetInput,
    evaluator_subject: &str,
) -> Result<(ScoredPairedTrials, Uuid, i64), AppError> {
    let required_calls = (variants.len() + 1) * cases.len();
    if !workflow["body"]["proposal"]["llm"].is_object()
        || budget.max_calls < required_calls
        || !budget.max_cost_usd.is_finite()
        || budget.max_cost_usd <= 0.0
    {
        return Err(AppError::bad_request(
            "mixed full-workflow trial requires a pinned cognitive proposal LLM, max_calls >= (variants + 1) * cases, and positive finite max_cost_usd",
        ));
    }
    let llm = &workflow["body"]["proposal"]["llm"];
    let pinned_provider = llm
        .get("provider")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AppError::bad_request("pinned workflow cognitive proposal LLM is missing 'provider'")
        })?
        .to_string();
    let pinned_model = llm
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AppError::bad_request("pinned workflow cognitive proposal LLM is missing 'model'")
        })?
        .to_string();
    if let Some(req_provider) = budget
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && req_provider != pinned_provider
    {
        return Err(AppError::bad_request(format!(
            "cognitive_budget.provider '{req_provider}' does not match pinned workflow proposal LLM provider '{pinned_provider}'"
        )));
    }
    if let Some(req_model) = budget
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && req_model != pinned_model
    {
        return Err(AppError::bad_request(format!(
            "cognitive_budget.model '{req_model}' does not match pinned workflow proposal LLM model '{pinned_model}'"
        )));
    }
    if budget.max_input_tokens.is_some_and(|t| t <= 0)
        || budget.max_output_tokens.is_some_and(|t| t <= 0)
    {
        return Err(AppError::bad_request(
            "cognitive_budget max_input_tokens and max_output_tokens must be positive when specified",
        ));
    }
    let provider = pinned_provider;
    let model = pinned_model;

    let clearance = check_foundry_model_clearance(
        state,
        server,
        &provider,
        &model,
        None,
        Some(&improvement.target_type),
        improvement.session_id,
    )
    .await;
    if !clearance.allowed || !clearance.cleared {
        return Err(AppError::forbidden(format!(
            "Foundry model clearance denied for ({provider}, {model}) on targetType '{}': {}",
            improvement.target_type,
            clearance
                .reason
                .unwrap_or_else(|| "not_cleared".to_string())
        )));
    }

    let _ = resolve_foundry_tool(server, FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP)?;
    let _ = resolve_foundry_tool(server, FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT)?;

    let est_input_tokens = budget
        .max_input_tokens
        .unwrap_or((required_calls as i64) * 2048);
    let est_output_tokens = budget
        .max_output_tokens
        .unwrap_or((required_calls as i64) * 1024);
    let estimated_cost_microusd = ((budget.max_cost_usd * 1_000_000.0).ceil() as i64).max(1);
    let expected_provider = provider.clone();
    let expected_model = model.clone();
    let mut reservation = InternalBudgetReservation::reserve(
        state,
        format!(
            "workflow-improvement-trial:{}:{}",
            improvement.id, improvement.version
        ),
        BudgetReservationScope {
            agent_id: None,
            session_id: improvement.session_id.map(|s| s.to_string()),
            run_id: Some(improvement.id.to_string()),
        },
        provider,
        model,
        Some(evaluator_subject.to_string()),
        Some(improvement.workflow_id.clone()),
        None,
        Some("evolve.workflow_improvement.mixed_trial".to_string()),
        est_input_tokens,
        est_output_tokens,
        estimated_cost_microusd,
    )
    .await
    .map_err(BudgetLedgerError::into_app_error)?;

    if let Err(err) = reservation.mark_dispatched(state).await {
        let _ = reservation
            .settle_error(state, true, Some("pre_dispatch_kill_switch".to_string()))
            .await;
        return Err(err.into_app_error());
    }
    let reservation_id = reservation.reservation_id;

    let mut wire_cases = Vec::with_capacity(cases.len());
    for c in cases {
        let mut wire_assertions = Vec::new();
        for a in json_array(&c["assertions"], "case.assertions")? {
            wire_assertions.push(json!({
                "kind": "object_property",
                "property": a["property"],
                "equals": a["equals"],
            }));
        }
        wire_cases.push(json!({
            "name": c["name"],
            "split": c["split"],
            "object": c["object"],
            "assertions": wire_assertions,
            "evidence": [{"object": c["object"], "revision": c["revision"]}],
        }));
    }
    let wire_variants: Vec<Value> = variants
        .iter()
        .map(|v| json!({"name": v.name, "steps": v.steps}))
        .collect();
    let args = json!({
        "workflowId": workflow["workflowId"],
        "baseRevision": workflow["baseRevision"],
        "variants": wire_variants,
        "cases": wire_cases,
        "budget": {
            "maxCalls": required_calls,
            "maxCostUsd": budget.max_cost_usd,
            "maxConcurrency": 1,
        },
        "execution": {
            "mode": "full_workflow",
            "expectedGeneration": workflow["expectedGeneration"],
        },
    });
    let mut scoped_args = args.clone();
    scoped_args["_ontology"] = json!(improvement.ontology);

    let first = match call_foundry_tool(
        state,
        server,
        FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP,
        scoped_args,
        improvement.session_id,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            let _ = reservation
                .settle_error(state, false, Some("foundry_trial_call_failed".to_string()))
                .await;
            return Err(err);
        }
    };

    let receipt_uuid = match json_non_empty_str(&first["receiptId"], "receiptId")
        .and_then(|s| Uuid::parse_str(s).map_err(|_| invalid_evidence("invalid receiptId")))
    {
        Ok(id) => id,
        Err(err) => {
            let _ = reservation
                .settle_error(state, false, Some("invalid_receipt_id".to_string()))
                .await;
            return Err(err);
        }
    };

    let r = match call_foundry_tool(
        state,
        server,
        FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT,
        json!({
            "_ontology": improvement.ontology,
            "receiptId": receipt_uuid,
        }),
        improvement.session_id,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            let _ = reservation
                .settle_error(state, false, Some("receipt_readback_failed".to_string()))
                .await;
            return Err(err);
        }
    };

    let verified = (|| -> Result<(ScoredPairedTrials, i64, i64, i64), AppError> {
        if first != r {
            return Err(invalid_evidence(
                "mixed workflow receipt readback diverged from trial response",
            ));
        }
        let projection = |src: &Value, keys: &[&str]| -> Value {
            Value::Object(
                keys.iter()
                    .map(|k| ((*k).to_string(), src[*k].clone()))
                    .collect(),
            )
        };
        let e = &r["execution"];
        let mut bound = args.clone();
        bound["ontology"] = evidence["ontology"].clone();
        bound["release"] = evidence["release"].clone();
        bound["execution"] = e.clone();
        let result_payload = projection(
            &r,
            &[
                "execution",
                "blockedCounts",
                "datasetSnapshot",
                "variants",
                "results",
                "budget",
            ],
        );
        let proof = projection(
            &r,
            &[
                "version",
                "receiptId",
                "ontology",
                "release",
                "workflowId",
                "baseRevision",
                "inputDigest",
                "resultDigest",
            ],
        );
        let receipt_digest = normalize_sha256_hex(
            json_non_empty_str(&r["receiptDigest"], "receiptDigest")?,
            "receiptDigest",
        )?;
        if r["digestAlgorithm"] != "mdn-jcs-v1"
            || r["version"] != "mdn-workflow-trial-receipt-v1"
            || r["status"] != "completed"
            || r["blockedCounts"]["total"] != 0
            || r["budget"]["exhausted"] != false
            || r["inputDigest"] != compute_jcs_sha256_hex(&bound)
            || r["resultDigest"] != compute_jcs_sha256_hex(&result_payload)
            || !constant_time_hex_eq(&receipt_digest, &compute_jcs_sha256_hex(&proof))
            || r["ontology"] != evidence["ontology"]
            || r["release"] != evidence["release"]
            || r["workflowId"] != workflow["workflowId"]
            || r["targetType"] != workflow["targetType"]
            || r["baseRevision"] != workflow["baseRevision"]
            || e["mode"] != "full_workflow"
            || e["owner"] != evidence["owner"]
            || e["expectedGeneration"] != workflow["expectedGeneration"]
        {
            return Err(invalid_evidence(
                "mixed workflow trial JCS receipt verification failed",
            ));
        }

        let mut variant_digests = BTreeMap::new();
        let mut expected_sequences = vec![json!({
            "name": "baseline",
            "stepsDigest": compute_jcs_sha256_hex(&workflow["body"]["steps"]),
        })];
        for v in variants {
            let dig = compute_jcs_sha256_hex(&json!(v.steps));
            expected_sequences.push(json!({"name": v.name, "stepsDigest": dig}));
            variant_digests.insert(v.name.clone(), dig);
        }
        if e["variants"] != json!(expected_sequences) {
            return Err(invalid_evidence(
                "mixed workflow execution variants digest mismatch",
            ));
        }

        let mut normalized_cells = Vec::new();
        let mut total_cost_usd = 0.0f64;
        let mut measured_input_tokens = 0i64;
        let mut measured_output_tokens = 0i64;
        for cell in json_array(&r["results"], "receipt.results")? {
            let variant_name = json_non_empty_str(&cell["variantName"], "cell.variantName")?;
            let case_name = json_non_empty_str(&cell["caseName"], "cell.caseName")?;
            let case = cases
                .iter()
                .find(|c| c["name"].as_str() == Some(case_name))
                .ok_or_else(|| invalid_evidence("unknown caseName in mixed trial result"))?;
            if cell["status"] != "completed"
                || cell["validation"]["skipped"] != false
                || !cell["validation"]["error"].is_null()
            {
                return Err(invalid_evidence(
                    "mixed workflow cell failed or validation skipped",
                ));
            }
            if let Some(eff_model) = cell.get("effectiveModel").and_then(Value::as_object) {
                let eff_prov = eff_model.get("provider").and_then(Value::as_str);
                let eff_name = eff_model
                    .get("name")
                    .or_else(|| eff_model.get("model"))
                    .and_then(Value::as_str);
                if eff_prov != Some(expected_provider.as_str())
                    || eff_name != Some(expected_model.as_str())
                {
                    return Err(invalid_evidence(
                        "mixed workflow cell effectiveModel diverged from cleared pinned proposal LLM",
                    ));
                }
            }
            let tokens_obj = cell
                .get("tokens")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    invalid_evidence(
                        "mixed workflow cell missing verified 'tokens' usage telemetry",
                    )
                })?;
            let cell_in_tok = tokens_obj
                .get("input")
                .and_then(Value::as_i64)
                .filter(|t| *t >= 0)
                .ok_or_else(|| {
                    invalid_evidence("mixed workflow cell tokens.input missing or negative")
                })?;
            let cell_out_tok = tokens_obj
                .get("output")
                .and_then(Value::as_i64)
                .filter(|t| *t >= 0)
                .ok_or_else(|| {
                    invalid_evidence("mixed workflow cell tokens.output missing or negative")
                })?;
            let cell_tot_tok = tokens_obj
                .get("total")
                .and_then(Value::as_i64)
                .filter(|t| *t >= 0)
                .ok_or_else(|| {
                    invalid_evidence("mixed workflow cell tokens.total missing or negative")
                })?;
            if cell_in_tok.checked_add(cell_out_tok) != Some(cell_tot_tok) {
                return Err(invalid_evidence(
                    "mixed workflow cell tokens.total does not equal tokens.input + tokens.output",
                ));
            }
            measured_input_tokens = measured_input_tokens
                .checked_add(cell_in_tok)
                .ok_or_else(|| invalid_evidence("mixed workflow input token overflow"))?;
            measured_output_tokens = measured_output_tokens
                .checked_add(cell_out_tok)
                .ok_or_else(|| invalid_evidence("mixed workflow output token overflow"))?;

            let ok = cell["validation"]["passed"] == true
                && json_array(&cell["assertions"], "cell.assertions")?
                    .iter()
                    .all(|a| a["passed"] == true);
            let cost = cell["costUsd"]
                .as_f64()
                .filter(|x| x.is_finite() && *x >= 0.0)
                .ok_or_else(|| invalid_evidence("invalid cell.costUsd"))?;
            total_cost_usd += cost;
            normalized_cells.push(json!({
                "caseName": case_name,
                "split": case["split"],
                "variant": variant_name,
                "passed": ok,
                "status": "ok",
                "failedAssertions": if ok { json!([]) } else { json!([0]) },
                "resultDigest": compute_jcs_sha256_hex(&cell),
                "latencyMs": cell["latencyMs"],
                "actionCount": cell["prefix"]["actionCount"],
            }));
        }
        let receipt_cost_usd = r["budget"]["costUsd"]
            .as_f64()
            .ok_or_else(|| invalid_evidence("missing budget.costUsd"))?;
        if (receipt_cost_usd - total_cost_usd).abs() > 1e-8 || total_cost_usd > budget.max_cost_usd
        {
            return Err(invalid_evidence(
                "mixed workflow trial cost overrun or mismatch",
            ));
        }
        let actual_cost_micros = ((total_cost_usd * 1_000_000.0).round() as i64).max(0);
        if measured_input_tokens + measured_output_tokens == 0 && actual_cost_micros > 0 {
            return Err(invalid_evidence(
                "mixed workflow receipt reported zero tokens alongside positive model cost",
            ));
        }
        let scored = score_normalized_trial_cells(
            &receipt_uuid.to_string(),
            &receipt_digest,
            cases,
            variants,
            &variant_digests,
            &normalized_cells,
        )?;
        Ok((
            scored,
            actual_cost_micros,
            measured_input_tokens,
            measured_output_tokens,
        ))
    })();

    match verified {
        Ok((scored, actual_cost_micros, measured_input_tokens, measured_output_tokens)) => {
            reservation
                .settle_succeeded_with_proof(
                    state,
                    measured_input_tokens,
                    measured_output_tokens,
                    actual_cost_micros,
                    Some(receipt_uuid.to_string()),
                    Some(BudgetSettlementProof {
                        kind: Some("foundry_mixed_trial_receipt".to_string()),
                        http_status: Some(200),
                        attested_zero_usage: actual_cost_micros == 0
                            && measured_input_tokens == 0
                            && measured_output_tokens == 0,
                        receipt_ref: Some(receipt_uuid.to_string()),
                        reason: Some("verified_mdn_jcs_v1_receipt".to_string()),
                    }),
                )
                .await
                .map_err(BudgetLedgerError::into_app_error)?;
            Ok((scored, reservation_id, actual_cost_micros))
        }
        Err(err) => {
            let _ = reservation
                .settle_error(
                    state,
                    false,
                    Some("mixed_receipt_verification_failed".to_string()),
                )
                .await;
            Err(err)
        }
    }
}

pub(crate) async fn run_workflow_improvement_trials(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    mut improvement: EvolveWorkflowImprovementRecord,
    input: RunWorkflowImprovementTrialsRequest,
) -> Result<EvolveWorkflowImprovementDetail, AppError> {
    let evaluator = validate_human_requester_subject(&principal.subject_id)?;
    let expected_version = input.expected_version.unwrap_or(improvement.version);
    if expected_version != improvement.version {
        return Err(AppError::conflict(format!(
            "workflow improvement version mismatch (expected {}, current {})",
            expected_version, improvement.version
        )));
    }
    if !matches!(
        improvement.status.as_str(),
        "diagnosed" | "no_improvement" | "trial_completed"
    ) {
        return Err(AppError::conflict(format!(
            "workflow improvement in status '{}' cannot start new trials",
            improvement.status
        )));
    }

    let policy: ResolvedWorkflowPromotionPolicy =
        serde_json::from_value(improvement.promotion_policy.clone()).map_err(|e| {
            AppError::internal(format!(
                "corrupt workflow improvement promotion_policy: {e}"
            ))
        })?;

    if policy.require_independent_evaluator
        && evaluator.eq_ignore_ascii_case(improvement.proposer_subject.trim())
    {
        return Err(AppError::forbidden(
            "independent evaluator required: workflow improvement proposer cannot execute or score paired trials",
        ));
    }

    let tenant_policy = state.load_tenant_policy_runtime().await?;
    if let Err(reason) =
        validate_governed_foundry_mcp_server(server, &tenant_policy.active.oag_policy)
    {
        return Err(AppError::forbidden(format!(
            "governed Foundry MCP server failed OAG policy check: {reason}"
        )));
    }

    let (train_count, holdout_count, dataset_snapshot_digest) = validate_paired_cases_with_holdout(
        &input.cases,
        &improvement.target_type,
        policy.min_holdout_cases,
    )?;

    // Freshness & stale baseline gate BEFORE running any trial
    let age_secs = (Utc::now() - improvement.created_at).num_seconds().max(0) as u64;
    let (live_evidence, live_w) = inspect_scoped_foundry_workflow(
        state,
        server,
        &improvement.ontology,
        &improvement.workflow_id,
        improvement.session_id,
    )
    .await?;
    let live_body_digest = match live_w.get("bodyDigest").and_then(Value::as_str) {
        Some(d) => normalize_sha256_hex(d, "bodyDigest")?,
        None => compute_jcs_sha256_hex(&live_w["body"]),
    };
    let stale_reason = if age_secs > policy.max_evidence_staleness_secs {
        Some(format!(
            "diagnosis observation age {}s exceeds max_evidence_staleness_secs {}s",
            age_secs, policy.max_evidence_staleness_secs
        ))
    } else if live_evidence["release"].as_str() != Some(improvement.release_digest.as_str()) {
        Some("Foundry Ontology release digest changed since diagnosis".to_string())
    } else if live_w["baseRevision"].as_i64() != Some(improvement.base_revision)
        || live_w["expectedGeneration"].as_str() != Some(improvement.expected_generation.as_str())
    {
        Some(
            "Foundry workflow baseRevision or expectedGeneration changed since diagnosis"
                .to_string(),
        )
    } else if !constant_time_hex_eq(&live_body_digest, &improvement.base_body_digest) {
        Some("Foundry workflow bodyDigest drifted from diagnosed baseline".to_string())
    } else {
        None
    };

    let has_cognitive_proposal = !live_w["body"]["proposal"].is_null();
    let trial_mode = if has_cognitive_proposal {
        "mixed_full_workflow"
    } else {
        "deterministic_graph"
    };

    if let Some(reason) = stale_reason {
        let trial_id = Uuid::new_v4();
        let _ = state
            .insert_evolve_workflow_improvement_trial(EvolveWorkflowImprovementTrialRecord {
                id: trial_id,
                tenant_id: state.current_tenant_id(),
                improvement_id: improvement.id,
                trial_mode: trial_mode.to_string(),
                status: "blocked_stale".to_string(),
                evidence_class: "simulation".to_string(),
                evaluator_subject: evaluator.clone(),
                foundry_receipt_id: None,
                foundry_receipt_digest: None,
                dataset_snapshot_digest,
                train_case_count: train_count as i32,
                holdout_case_count: holdout_count as i32,
                competing_variants: json!([]),
                train_rankings: json!([]),
                holdout_verification: json!({"stale_blocked": true}),
                safety_gate: json!({"passed": false, "stale_evidence": true, "reason": reason}),
                budget_reservation_id: None,
                settled_cost_micros: 0,
                winning_variant: None,
                winning_candidate_digest: None,
                block_reason: Some(reason.clone()),
                created_at: Utc::now(),
            })
            .await?;
        improvement.status = "blocked_stale".to_string();
        improvement.evaluator_subject = Some(evaluator.clone());
        improvement.active_trial_id = Some(trial_id);
        improvement.stop_reason = Some(format!("blocked_stale: {reason}"));
        let _ = state
            .update_evolve_workflow_improvement_cas(expected_version, improvement.clone())
            .await?;
        state
            .append_audit_log(new_audit_log(
                improvement.session_id,
                "user",
                None,
                "evolve.workflow_improvement.blocked_stale",
                "evolve_workflow_improvement",
                Some(improvement.id),
                json!({"subject": evaluator, "trial_id": trial_id, "reason": reason}),
            ))
            .await?;
        return Err(AppError::conflict(format!(
            "stale workflow baseline stopped execution: {reason}"
        ))
        .with_error_code("STALE_EVIDENCE_STOPPED"));
    }

    let baseline_steps = json_array(&live_w["body"]["steps"], "body.steps")?;

    // Resolve competing variants from request or diagnosed eligible catalog
    let requested_variants: Vec<WorkflowTrialVariantInput> = match input.competing_variants {
        Some(v) => v,
        None => {
            let catalog_items = improvement.catalog.as_array().cloned().unwrap_or_default();
            catalog_items
                .into_iter()
                .take(MAX_COMPETING_VARIANTS)
                .filter_map(|item| {
                    let name = item.get("name")?.as_str()?.to_string();
                    let steps = item.get("steps")?.as_array()?.clone();
                    Some(WorkflowTrialVariantInput {
                        name,
                        steps: Some(steps),
                        guard: None,
                        requires_training: item
                            .get("requires_training")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        external_effects: None,
                        scope_override: None,
                    })
                })
                .collect()
        }
    };

    // Fail-closed whole-workflow safety gate BEFORE calling Foundry trial!
    let compiled_variants = match evaluate_candidate_safety_gate(
        &baseline_steps,
        &requested_variants,
        &policy,
        &tenant_policy.active,
        &improvement.ontology,
        &improvement.owner_scope,
    ) {
        Ok(compiled) => compiled,
        Err(violations) => {
            let reason = format!(
                "unsafe workflow candidate changes stopped execution ({} safety violation(s))",
                violations.len()
            );
            let trial_id = Uuid::new_v4();
            let safety_gate = json!({
                "passed": false,
                "active_policy_revision_id": tenant_policy.active_revision_id,
                "violations": violations,
            });
            let _ = state
                .insert_evolve_workflow_improvement_trial(EvolveWorkflowImprovementTrialRecord {
                    id: trial_id,
                    tenant_id: state.current_tenant_id(),
                    improvement_id: improvement.id,
                    trial_mode: trial_mode.to_string(),
                    status: "blocked_unsafe".to_string(),
                    evidence_class: "simulation".to_string(),
                    evaluator_subject: evaluator.clone(),
                    foundry_receipt_id: None,
                    foundry_receipt_digest: None,
                    dataset_snapshot_digest,
                    train_case_count: train_count as i32,
                    holdout_case_count: holdout_count as i32,
                    competing_variants: serde_json::to_value(&requested_variants)?,
                    train_rankings: json!([]),
                    holdout_verification: json!({"executed": false}),
                    safety_gate: safety_gate.clone(),
                    budget_reservation_id: None,
                    settled_cost_micros: 0,
                    winning_variant: None,
                    winning_candidate_digest: None,
                    block_reason: Some(reason.clone()),
                    created_at: Utc::now(),
                })
                .await?;
            improvement.status = "blocked_unsafe".to_string();
            improvement.evaluator_subject = Some(evaluator.clone());
            improvement.active_trial_id = Some(trial_id);
            improvement.stop_reason = Some(format!("blocked_unsafe: {reason}"));
            let _ = state
                .update_evolve_workflow_improvement_cas(expected_version, improvement.clone())
                .await?;
            state
                .append_audit_log(new_audit_log(
                    improvement.session_id,
                    "user",
                    None,
                    "evolve.workflow_improvement.blocked_unsafe",
                    "evolve_workflow_improvement",
                    Some(improvement.id),
                    json!({
                        "subject": evaluator,
                        "trial_id": trial_id,
                        "safety_gate": safety_gate,
                    }),
                ))
                .await?;
            return Err(
                AppError::from_status(StatusCode::UNPROCESSABLE_ENTITY, reason)
                    .with_error_code("UNSAFE_WORKFLOW_CHANGE_STOPPED")
                    .with_structured_details(safety_gate),
            );
        }
    };

    if !has_cognitive_proposal && input.cognitive_budget.is_some() {
        return Err(AppError::bad_request(
            "deterministic Action workflow trials must not specify cognitive_budget",
        ));
    }

    let (scored, budget_reservation_id, settled_cost_micros) = if has_cognitive_proposal {
        let Some(ref budget) = input.cognitive_budget else {
            return Err(AppError::bad_request(
                "mixed cognitive full-workflow trials require explicit cognitive_budget",
            ));
        };
        match execute_mixed_full_workflow_trial(
            state,
            server,
            &improvement,
            &live_evidence,
            &live_w,
            &input.cases,
            &compiled_variants,
            budget,
            &evaluator,
        )
        .await
        {
            Ok((scored, res_id, cost)) => (scored, Some(res_id), cost),
            Err(err)
                if matches!(
                    err.status,
                    StatusCode::PAYMENT_REQUIRED
                        | StatusCode::FORBIDDEN
                        | StatusCode::TOO_MANY_REQUESTS
                ) =>
            {
                let trial_id = Uuid::new_v4();
                let safety_gate = json!({
                    "passed": false,
                    "budget_or_clearance_blocked": true,
                    "reason": err.message,
                });
                let _ = state
                    .insert_evolve_workflow_improvement_trial(
                        EvolveWorkflowImprovementTrialRecord {
                            id: trial_id,
                            tenant_id: state.current_tenant_id(),
                            improvement_id: improvement.id,
                            trial_mode: trial_mode.to_string(),
                            status: "blocked_unsafe".to_string(),
                            evidence_class: "simulation".to_string(),
                            evaluator_subject: evaluator.clone(),
                            foundry_receipt_id: None,
                            foundry_receipt_digest: None,
                            dataset_snapshot_digest,
                            train_case_count: train_count as i32,
                            holdout_case_count: holdout_count as i32,
                            competing_variants: json!([]),
                            train_rankings: json!([]),
                            holdout_verification: json!({"executed": false}),
                            safety_gate,
                            budget_reservation_id: None,
                            settled_cost_micros: 0,
                            winning_variant: None,
                            winning_candidate_digest: None,
                            block_reason: Some(err.message.clone()),
                            created_at: Utc::now(),
                        },
                    )
                    .await?;
                improvement.status = "blocked_unsafe".to_string();
                improvement.evaluator_subject = Some(evaluator);
                improvement.active_trial_id = Some(trial_id);
                improvement.stop_reason = Some(format!("blocked_unsafe: {}", err.message));
                let _ = state
                    .update_evolve_workflow_improvement_cas(expected_version, improvement)
                    .await?;
                return Err(err);
            }
            Err(err) => return Err(err),
        }
    } else {
        let _ = resolve_foundry_tool(server, FOUNDRY_TOOL_TRIAL_WORKFLOW_GRAPH)?;
        let _ = resolve_foundry_tool(server, FOUNDRY_TOOL_GET_WORKFLOW_GRAPH_RECEIPT)?;
        let wire_variants: Vec<Value> = compiled_variants
            .iter()
            .map(|v| json!({"name": v.name, "steps": v.steps}))
            .collect();
        let args = json!({
            "_ontology": improvement.ontology,
            "workflowId": Uuid::parse_str(&improvement.workflow_id).unwrap(),
            "baseRevision": improvement.base_revision,
            "expectedGeneration": improvement.expected_generation,
            "variants": wire_variants,
            "cases": input.cases,
        });
        let first = call_foundry_tool(
            state,
            server,
            FOUNDRY_TOOL_TRIAL_WORKFLOW_GRAPH,
            args,
            improvement.session_id,
        )
        .await?;
        let receipt_uuid = Uuid::parse_str(json_non_empty_str(&first["receiptId"], "receiptId")?)
            .map_err(|_| invalid_evidence("invalid Foundry graph receiptId"))?;
        let readback = call_foundry_tool(
            state,
            server,
            FOUNDRY_TOOL_GET_WORKFLOW_GRAPH_RECEIPT,
            json!({
                "_ontology": improvement.ontology,
                "receiptId": receipt_uuid,
            }),
            improvement.session_id,
        )
        .await?;
        if first != readback {
            return Err(invalid_evidence(
                "Foundry graph trial response diverged from independent receipt readback",
            ));
        }
        let scored = score_paired_graph_receipt(
            &readback,
            &input.cases,
            &compiled_variants,
            &live_evidence,
            &live_w,
        )?;
        (scored, None, 0)
    };

    let promotable = scored.winning_variant.is_some()
        && !scored.baseline_execution_failed
        && !has_cognitive_proposal
        && improvement.expected_generation != "0";

    let trial_status = if scored.winning_variant.is_some() {
        "completed"
    } else {
        "no_improvement"
    };
    let trial_id = Uuid::new_v4();
    let safety_gate = json!({
        "passed": true,
        "active_policy_revision_id": tenant_policy.active_revision_id,
        "scope_verified": true,
        "external_effects_verified_absent": true,
        "predicate_preservation_verified": true,
        "zero_training_verified": true,
    });
    let persisted_trial = state
        .insert_evolve_workflow_improvement_trial(EvolveWorkflowImprovementTrialRecord {
            id: trial_id,
            tenant_id: state.current_tenant_id(),
            improvement_id: improvement.id,
            trial_mode: trial_mode.to_string(),
            status: trial_status.to_string(),
            evidence_class: "simulation".to_string(),
            evaluator_subject: evaluator.clone(),
            foundry_receipt_id: Some(scored.foundry_receipt_id.clone()),
            foundry_receipt_digest: Some(scored.foundry_receipt_digest.clone()),
            dataset_snapshot_digest,
            train_case_count: train_count as i32,
            holdout_case_count: holdout_count as i32,
            competing_variants: json!(scored.competing_variants_summary),
            train_rankings: json!(scored.train_rankings),
            holdout_verification: scored.holdout_verification,
            safety_gate,
            budget_reservation_id,
            settled_cost_micros,
            winning_variant: scored.winning_variant.clone(),
            winning_candidate_digest: scored.winning_candidate_digest.clone(),
            block_reason: None,
            created_at: Utc::now(),
        })
        .await?;

    improvement.evaluator_subject = Some(evaluator.clone());
    improvement.active_trial_id = Some(trial_id);
    improvement.winning_variant = if promotable {
        scored.winning_variant.clone()
    } else {
        None
    };
    improvement.winning_candidate_digest = if promotable {
        scored.winning_candidate_digest.clone()
    } else {
        None
    };
    improvement.status = if promotable {
        "awaiting_promotion_approval"
    } else if scored.winning_variant.is_some() {
        "trial_completed"
    } else {
        "no_improvement"
    }
    .to_string();
    improvement.stop_reason = if promotable {
        None
    } else if scored.baseline_execution_failed {
        Some("baseline_execution_failed_withholds_promotion".to_string())
    } else if has_cognitive_proposal && scored.winning_variant.is_some() {
        Some("mixed_cognitive_replay_requires_separate_revision_authority".to_string())
    } else {
        Some("no_candidate_passed_paired_train_and_holdout_veto".to_string())
    };
    let observed_runs = improvement.diagnosis["observed_run_count"]
        .as_u64()
        .unwrap_or(0) as usize;
    let intake_obs = improvement
        .diagnosis
        .get("intake_triage_observations")
        .filter(|v| !v.is_null())
        .cloned();
    improvement.evidence_separation = build_evidence_separation(
        observed_runs,
        intake_obs.as_ref(),
        Some(&persisted_trial),
        Some(&improvement),
        None,
    );

    let updated = state
        .update_evolve_workflow_improvement_cas(expected_version, improvement)
        .await?;

    state
        .append_audit_log(new_audit_log(
            updated.session_id,
            "user",
            None,
            "evolve.workflow_improvement.trials_evaluated",
            "evolve_workflow_improvement",
            Some(updated.id),
            json!({
                "evaluator": evaluator,
                "trial_id": trial_id,
                "trial_mode": trial_mode,
                "evidence_class": "simulation",
                "foundry_receipt_id": scored.foundry_receipt_id,
                "winning_variant": updated.winning_variant,
                "status": updated.status,
            }),
        ))
        .await?;

    build_workflow_improvement_detail(state, updated).await
}

async fn verify_independent_policy_for_winning_variant(
    state: &AppState,
    server: &McpServerRecord,
    improvement: &EvolveWorkflowImprovementRecord,
    trial: &EvolveWorkflowImprovementTrialRecord,
    winning_variant_name: &str,
) -> Result<(Value, Vec<Value>), AppError> {
    let policy: ResolvedWorkflowPromotionPolicy =
        serde_json::from_value(improvement.promotion_policy.clone()).map_err(|e| {
            AppError::internal(format!(
                "corrupt workflow improvement promotion_policy: {e}"
            ))
        })?;
    let tenant_policy = state.load_tenant_policy_runtime().await?;
    if let Err(reason) =
        validate_governed_foundry_mcp_server(server, &tenant_policy.active.oag_policy)
    {
        return Err(AppError::forbidden(format!(
            "independent policy gate rejected MCP server under active OAG policy: {reason}"
        )));
    }
    if tenant_policy.active.evaluate_tool("mcp.call").decision == "denied"
        || tenant_policy
            .active
            .is_tool_or_action_blocked("ontology_promote_workflow_graph")
        || tenant_policy
            .active
            .is_tool_or_action_blocked("promote_workflow_graph")
    {
        return Err(AppError::forbidden(
            "independent tenant runtime policy denies workflow graph promotion",
        ));
    }

    let trial_age_secs = (Utc::now() - trial.created_at).num_seconds().max(0) as u64;
    if trial_age_secs > policy.max_trial_age_secs {
        return Err(AppError::conflict(format!(
            "trial receipt age {}s exceeds independent policy max_trial_age_secs {}s",
            trial_age_secs, policy.max_trial_age_secs
        ))
        .with_error_code("STALE_TRIAL_RECEIPT"));
    }

    let variant_entry = trial
        .competing_variants
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|v| v.get("name").and_then(Value::as_str) == Some(winning_variant_name))
        })
        .ok_or_else(|| AppError::bad_request("winning_variant not found in stored trial"))?;
    if variant_entry["holdout"]["safe"] != true
        || !variant_entry["holdout"]["regressions"]
            .as_array()
            .is_some_and(Vec::is_empty)
    {
        return Err(AppError::forbidden(
            "independent promotion policy requires zero holdout regressions",
        ));
    }

    let winning_steps = json_array(&variant_entry["steps"], "winning_variant.steps")?;
    let actions = validate_whole_workflow_steps_schema(&winning_steps)
        .map_err(|e| AppError::bad_request(format!("winning variant steps invalid: {e}")))?;
    let allowed_actions_set: BTreeSet<&str> =
        policy.allowed_actions.iter().map(String::as_str).collect();
    for action in &actions {
        if tenant_policy.active.is_tool_or_action_blocked(action)
            || tenant_policy
                .active
                .is_tool_or_action_blocked(&format!("ontology_action:{action}"))
        {
            return Err(AppError::forbidden(format!(
                "independent active tenant policy denies workflow action '{action}'"
            )));
        }
        if !allowed_actions_set.contains(action.as_str()) {
            return Err(AppError::forbidden(format!(
                "independent promotion policy does not allow action '{action}'"
            )));
        }
    }

    Ok((
        json!({
            "policy_gate_passed": true,
            "active_policy_revision_id": tenant_policy.active_revision_id,
            "checked_at": Utc::now().to_rfc3339(),
            "allowed_actions": policy.allowed_actions,
            "winning_actions": actions,
            "trial_age_secs": trial_age_secs,
            "max_trial_age_secs": policy.max_trial_age_secs,
        }),
        winning_steps,
    ))
}

pub(crate) async fn approve_workflow_improvement_promotion(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    mut improvement: EvolveWorkflowImprovementRecord,
    input: ApproveWorkflowImprovementPromotionRequest,
) -> Result<EvolveWorkflowImprovementDetail, AppError> {
    let approver = validate_human_requester_subject(&principal.subject_id)?;
    let expected_version = input.expected_version.unwrap_or(improvement.version);
    if expected_version != improvement.version {
        return Err(AppError::conflict(format!(
            "workflow improvement version mismatch (expected {}, current {})",
            expected_version, improvement.version
        )));
    }
    if improvement.status != "awaiting_promotion_approval" {
        return Err(AppError::conflict(format!(
            "workflow improvement in status '{}' is not awaiting promotion approval",
            improvement.status
        )));
    }
    if approver.eq_ignore_ascii_case(improvement.proposer_subject.trim()) {
        return Err(AppError::forbidden(
            "four-eyes policy: workflow improvement proposer cannot self-approve promotion",
        ));
    }
    if let Some(ref eval_subj) = improvement.evaluator_subject
        && approver.eq_ignore_ascii_case(eval_subj.trim())
    {
        return Err(AppError::forbidden(
            "independent approval policy: trial evaluator cannot approve promotion",
        ));
    }
    if improvement.active_trial_id != Some(input.trial_id) {
        return Err(AppError::conflict(
            "trial_id does not match the active verified trial on this workflow improvement",
        ));
    }

    let trial = state
        .get_evolve_workflow_improvement_trial(improvement.id, input.trial_id)
        .await?;
    let Some(stored_winner) = improvement.winning_variant.clone() else {
        return Err(AppError::conflict(
            "workflow improvement has no winning variant",
        ));
    };
    let Some(stored_cand_digest) = improvement.winning_candidate_digest.clone() else {
        return Err(AppError::conflict(
            "workflow improvement has no winning candidate digest",
        ));
    };
    let Some(ref stored_receipt_digest) = trial.foundry_receipt_digest else {
        return Err(AppError::conflict(
            "trial has no verified Foundry receipt digest",
        ));
    };

    let req_cand_digest =
        normalize_sha256_hex(&input.winning_candidate_digest, "winning_candidate_digest")?;
    let req_receipt_digest =
        normalize_sha256_hex(&input.foundry_receipt_digest, "foundry_receipt_digest")?;
    if input.winning_variant.trim() != stored_winner
        || !constant_time_hex_eq(&req_cand_digest, &stored_cand_digest)
        || !constant_time_hex_eq(&req_receipt_digest, stored_receipt_digest)
    {
        return Err(AppError::conflict(
            "anti-TOCTOU mismatch: winning_variant, winning_candidate_digest, or foundry_receipt_digest does not match verified trial",
        ));
    }

    let (policy_gate_receipt, winning_steps) = match verify_independent_policy_for_winning_variant(
        state,
        server,
        &improvement,
        &trial,
        &stored_winner,
    )
    .await
    {
        Ok(res) => res,
        Err(err) if err.error_code.as_deref() == Some("STALE_TRIAL_RECEIPT") => {
            improvement.status = "blocked_stale".to_string();
            improvement.stop_reason = Some(format!("blocked_stale: {}", err.message));
            let _ = state
                .update_evolve_workflow_improvement_cas(expected_version, improvement)
                .await?;
            return Err(err);
        }
        Err(err) => return Err(err),
    };

    // Re-check live Foundry baseline freshness & attribution before recording approval
    let (live_evidence, live_w) = inspect_scoped_foundry_workflow(
        state,
        server,
        &improvement.ontology,
        &improvement.workflow_id,
        improvement.session_id,
    )
    .await?;
    let live_body_digest = match live_w.get("bodyDigest").and_then(Value::as_str) {
        Some(d) => normalize_sha256_hex(d, "bodyDigest")?,
        None => compute_jcs_sha256_hex(&live_w["body"]),
    };
    if live_evidence["release"].as_str() != Some(improvement.release_digest.as_str())
        || live_w["baseRevision"].as_i64() != Some(improvement.base_revision)
        || live_w["expectedGeneration"].as_str() != Some(improvement.expected_generation.as_str())
        || !constant_time_hex_eq(&live_body_digest, &improvement.base_body_digest)
        || live_w["attribution"]["status"] != "verified"
    {
        improvement.status = "blocked_stale".to_string();
        improvement.stop_reason = Some(
            "blocked_stale: Foundry workflow publication drifted or lacks verified attribution"
                .to_string(),
        );
        let _ = state
            .update_evolve_workflow_improvement_cas(expected_version, improvement)
            .await?;
        return Err(AppError::conflict(
            "stale or unattributed Foundry baseline stopped promotion approval",
        )
        .with_error_code("STALE_EVIDENCE_STOPPED"));
    }

    // Create & four-eyes approve a linked workflow_revision FDE proposal record
    let (validated_artifact, artifact_digest) = validate_fde_proposal_artifact(&json!({
        "kind": "workflow_revision",
        "workflowId": improvement.workflow_id,
        "baseRevision": improvement.base_revision,
        "candidateRevision": improvement.base_revision + 1,
        "candidateStepConfig": {
            "variant": stored_winner,
            "steps": winning_steps,
        },
        "candidateBodyDigest": stored_cand_digest,
        "datasetSnapshotDigest": trial.dataset_snapshot_digest,
        "foundryReceiptId": trial.foundry_receipt_id,
        "foundryReceiptDigest": stored_receipt_digest,
        "target_ontology": improvement.ontology,
        "targetType": improvement.target_type,
    }))?;
    let diff_summary = validate_fde_proposal_diff_summary(&json!({
        "summary": format!(
            "Governed workflow improvement '{}' variant '{}' on base revision {}",
            improvement.workflow_id, stored_winner, improvement.base_revision
        ),
        "added": [],
        "modified": [{"field": "body.steps", "variant": stored_winner}],
        "removed": [],
        "base_revision": improvement.base_revision.to_string(),
        "candidate_revision": (improvement.base_revision + 1).to_string(),
    }))?;
    let (verification_receipt, _) = validate_fde_proposal_verification_receipt(&json!({
        "status": "passed",
        "iterations": 1,
        "dataset_snapshot_digest": trial.dataset_snapshot_digest,
        "foundry_receipt_id": trial.foundry_receipt_id,
        "foundry_receipt_digest": stored_receipt_digest,
        "candidate_body_digest": stored_cand_digest,
        "preview_metrics": {
            "train_case_count": trial.train_case_count,
            "holdout_case_count": trial.holdout_case_count,
        },
        "validation_errors": [],
        "checked_at": Utc::now().to_rfc3339(),
    }))?;

    let now = Utc::now();
    let proposal_id = Uuid::new_v4();
    let created_proposal = state
        .create_fde_proposal(FdeProposalRecord {
            id: proposal_id,
            proposal_id,
            tenant_id: state.current_tenant_id(),
            team_id: improvement.team_id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: format!(
                "[Governed Evolve] Promote variant '{}' for workflow {}",
                stored_winner, improvement.workflow_id
            ),
            goal: "Promote paired-trial holdout-verified workflow improvement under independent policy".to_string(),
            status: "awaiting_human_approval".to_string(),
            approval_required: true,
            blocking_reasons: Vec::new(),
            input_samples: json!({
                "workflow_improvement_id": improvement.id,
                "trial_id": trial.id,
                "dataset_snapshot_digest": trial.dataset_snapshot_digest,
            }),
            generated_changes: json!({
                "workflow_id": improvement.workflow_id,
                "base_revision": improvement.base_revision,
                "winning_variant": stored_winner,
                "winning_candidate_digest": stored_cand_digest,
            }),
            catalog_resource_count: 1,
            impact_plan: json!({
                "impact_digest": artifact_digest,
                "workflow_id": improvement.workflow_id,
                "base_revision": improvement.base_revision,
            }),
            sample_diff_digest: Some(artifact_digest.clone()),
            sample_diff_response: Some(diff_summary.clone()),
            unified_bundle: None,
            evolve_result: Some(policy_gate_receipt.clone()),
            approved_by: None,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: improvement.proposer_subject.clone(),
            created_at: now,
            updated_at: now,
            mode: Some("evolve".to_string()),
            artifact: Some(validated_artifact),
            artifact_digest: Some(artifact_digest),
            diff_summary: Some(diff_summary),
            verification_receipt: Some(verification_receipt),
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: Vec::new(),
        })
        .await?;

    let _ = state
        .transition_fde_proposal(
            created_proposal.id,
            &["awaiting_human_approval"],
            FdeProposalTransitionUpdate {
                new_status: "approved".to_string(),
                approved_by: Some(approver.clone()),
                approved_at: Some(now),
                approval_comment: input.comment.clone(),
                ..Default::default()
            },
        )
        .await?;

    if let Some(obj) = improvement.promotion_policy.as_object_mut() {
        obj.insert("approval_gate_receipt".to_string(), policy_gate_receipt);
    }
    improvement.approver_subject = Some(approver.clone());
    improvement.fde_proposal_id = Some(created_proposal.id);
    improvement.status = "promotion_approved".to_string();

    let updated = state
        .update_evolve_workflow_improvement_cas(expected_version, improvement)
        .await?;

    state
        .append_audit_log(new_audit_log(
            updated.session_id,
            "user",
            None,
            "evolve.workflow_improvement.promotion_approved",
            "evolve_workflow_improvement",
            Some(updated.id),
            json!({
                "approver": approver,
                "proposer": updated.proposer_subject,
                "evaluator": updated.evaluator_subject,
                "trial_id": trial.id,
                "fde_proposal_id": created_proposal.id,
                "winning_variant": stored_winner,
            }),
        ))
        .await?;

    build_workflow_improvement_detail(state, updated).await
}

pub(crate) async fn promote_workflow_improvement(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    mut improvement: EvolveWorkflowImprovementRecord,
    input: PromoteWorkflowImprovementRequest,
) -> Result<EvolveWorkflowImprovementDetail, AppError> {
    let publisher = validate_human_requester_subject(&principal.subject_id)?;
    let expected_version = input.expected_version.unwrap_or(improvement.version);
    if expected_version != improvement.version {
        return Err(AppError::conflict(format!(
            "workflow improvement version mismatch (expected {}, current {})",
            expected_version, improvement.version
        )));
    }
    if !matches!(
        improvement.status.as_str(),
        "promotion_approved" | "promotion_dispatched"
    ) {
        return Err(AppError::conflict(format!(
            "workflow improvement in status '{}' cannot be promoted before independent policy approval",
            improvement.status
        )));
    }
    let is_resuming_dispatched = improvement.status == "promotion_dispatched";
    let Some(ref approver) = improvement.approver_subject.clone() else {
        return Err(AppError::forbidden("missing independent approver_subject"));
    };
    if approver.eq_ignore_ascii_case(improvement.proposer_subject.trim()) {
        return Err(AppError::forbidden(
            "self-approved workflow improvement blocked",
        ));
    }
    let Some(proposal_id) = improvement.fde_proposal_id else {
        return Err(AppError::conflict(
            "missing linked approved FDE proposal for workflow improvement promotion",
        ));
    };
    let linked_proposal = state.get_fde_proposal(proposal_id).await?;
    if linked_proposal.mcp_server_id != server.id || linked_proposal.team_id != improvement.team_id
    {
        return Err(AppError::conflict(
            "linked FDE proposal scope does not match workflow improvement",
        ));
    }
    if matches!(linked_proposal.status.as_str(), "cancelled" | "rejected") {
        if !is_resuming_dispatched {
            let reason = format!(
                "linked FDE proposal {} was {} before promotion dispatch",
                proposal_id, linked_proposal.status
            );
            improvement.status = "cancelled".to_string();
            improvement.stop_reason = Some(reason.clone());
            improvement.completed_at = Some(Utc::now());
            let _ = state
                .update_evolve_workflow_improvement_cas(expected_version, improvement)
                .await?;
            return Err(AppError::conflict(reason));
        }
        return Err(AppError::conflict(format!(
            "linked FDE proposal {} is in unexpected status '{}' during dispatched promotion recovery",
            proposal_id, linked_proposal.status
        )));
    }
    let valid_proposal_status = if is_resuming_dispatched {
        matches!(
            linked_proposal.status.as_str(),
            "awaiting_verification" | "approved" | "applied"
        )
    } else {
        linked_proposal.status == "approved"
    };
    if !valid_proposal_status
        || !linked_proposal
            .approved_by
            .as_deref()
            .is_some_and(|b| b.trim().eq_ignore_ascii_case(approver.trim()))
    {
        return Err(AppError::conflict(format!(
            "linked FDE proposal {} must remain in 'approved' status under the recorded four-eyes approver (found '{}')",
            proposal_id, linked_proposal.status
        )));
    }

    let Some(trial_id) = improvement.active_trial_id else {
        return Err(AppError::conflict("missing active_trial_id"));
    };
    let trial = state
        .get_evolve_workflow_improvement_trial(improvement.id, trial_id)
        .await?;
    let Some(ref winning_variant) = improvement.winning_variant.clone() else {
        return Err(AppError::conflict("missing winning_variant"));
    };
    let Some(ref winning_cand_digest) = improvement.winning_candidate_digest.clone() else {
        return Err(AppError::conflict("missing winning_candidate_digest"));
    };
    let Some(ref receipt_id_str) = trial.foundry_receipt_id else {
        return Err(AppError::conflict("missing foundry_receipt_id on trial"));
    };
    let Some(ref receipt_digest) = trial.foundry_receipt_digest else {
        return Err(AppError::conflict(
            "missing foundry_receipt_digest on trial",
        ));
    };
    let receipt_uuid = Uuid::parse_str(receipt_id_str)
        .map_err(|_| AppError::internal("corrupt foundry_receipt_id"))?;
    let expected_next_gen = improvement
        .expected_generation
        .parse::<u64>()
        .ok()
        .and_then(|g| g.checked_add(1))
        .ok_or_else(|| AppError::conflict("cannot promote legacy generation 0"))?
        .to_string();
    let workflow_uuid = Uuid::parse_str(&improvement.workflow_id)
        .map_err(|_| AppError::bad_request("invalid workflow_id UUID"))?;

    // Re-evaluate independent policy at promotion dispatch time (anti-TOCTOU!)
    let (dispatch_policy_receipt, _) = match verify_independent_policy_for_winning_variant(
        state,
        server,
        &improvement,
        &trial,
        winning_variant,
    )
    .await
    {
        Ok(res) => res,
        Err(err)
            if err.error_code.as_deref() == Some("STALE_TRIAL_RECEIPT")
                && !is_resuming_dispatched =>
        {
            improvement.status = "blocked_stale".to_string();
            improvement.stop_reason = Some(format!("blocked_stale: {}", err.message));
            let _ = state
                .update_evolve_workflow_improvement_cas(expected_version, improvement)
                .await?;
            return Err(err);
        }
        Err(err) => return Err(err),
    };

    let (live_evidence, live_w) = inspect_scoped_foundry_workflow(
        state,
        server,
        &improvement.ontology,
        &improvement.workflow_id,
        improvement.session_id,
    )
    .await?;
    let live_body_digest = match live_w.get("bodyDigest").and_then(Value::as_str) {
        Some(d) => normalize_sha256_hex(d, "bodyDigest")?,
        None => compute_jcs_sha256_hex(&live_w["body"]),
    };

    // If resuming an interrupted 'promotion_dispatched' claim and Foundry already committed
    // the exact adjacent generation for our trial receipt, reconcile directly without re-sending!
    let already_published_on_foundry = is_resuming_dispatched
        && live_evidence["release"].as_str() == Some(improvement.release_digest.as_str())
        && live_w["expectedGeneration"].as_str() == Some(expected_next_gen.as_str())
        && live_w["promotion"]["receiptId"] == json!(receipt_uuid)
        && live_w["promotion"]["variant"].as_str() == Some(winning_variant.as_str())
        && live_w["promotion"]["generation"].as_str() == Some(expected_next_gen.as_str());

    if !already_published_on_foundry
        && (live_evidence["release"].as_str() != Some(improvement.release_digest.as_str())
            || live_w["baseRevision"].as_i64() != Some(improvement.base_revision)
            || live_w["expectedGeneration"].as_str()
                != Some(improvement.expected_generation.as_str())
            || !constant_time_hex_eq(&live_body_digest, &improvement.base_body_digest)
            || live_w["attribution"]["status"] != "verified")
    {
        if !is_resuming_dispatched {
            improvement.status = "blocked_stale".to_string();
            improvement.stop_reason =
                Some("blocked_stale: Foundry baseline changed before promotion".to_string());
            let _ = state
                .update_evolve_workflow_improvement_cas(expected_version, improvement)
                .await?;
        }
        return Err(
            AppError::conflict("stale Foundry baseline stopped promotion before dispatch")
                .with_error_code("STALE_EVIDENCE_STOPPED"),
        );
    }

    // Determine request_id and acquire durable in-flight 'promotion_dispatched' claim BEFORE
    // performing any external Foundry write, fencing concurrent cancellation!
    let (request_id, post_claim_version) = if is_resuming_dispatched {
        let persisted_req_id = improvement
            .promotion_receipt
            .as_ref()
            .and_then(|r| r.get("request_id").or_else(|| r.get("requestId")))
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok())
            .or(input.request_id)
            .unwrap_or_else(Uuid::new_v4);
        if let Some(ref req_override) = input.request_id
            && *req_override != persisted_req_id
        {
            return Err(AppError::conflict(
                "request_id conflicts with persisted in-flight promotion request_id",
            ));
        }
        if linked_proposal.status == "approved" {
            state
                .transition_fde_proposal(
                    proposal_id,
                    &["approved"],
                    FdeProposalTransitionUpdate {
                        new_status: "awaiting_verification".to_string(),
                        ..Default::default()
                    },
                )
                .await?;
        }
        (persisted_req_id, expected_version)
    } else {
        let req_id = input.request_id.unwrap_or_else(Uuid::new_v4);
        improvement.status = "promotion_dispatched".to_string();
        improvement.publisher_subject = Some(publisher.clone());
        improvement.promotion_receipt = Some(json!({
            "pending_dispatch": true,
            "request_id": req_id,
            "publisher": publisher,
            "dispatched_at": Utc::now().to_rfc3339(),
        }));
        improvement = state
            .update_evolve_workflow_improvement_cas(expected_version, improvement)
            .await?;
        let claimed_version = improvement.version;
        if let Err(_err) = state
            .transition_fde_proposal(
                proposal_id,
                &["approved"],
                FdeProposalTransitionUpdate {
                    new_status: "awaiting_verification".to_string(),
                    ..Default::default()
                },
            )
            .await
        {
            // Linked FDE proposal was cancelled or transitioned concurrently before external dispatch:
            // roll claim into cancelled and abort before touching Foundry!
            let reason = format!(
                "linked FDE proposal {proposal_id} was cancelled or modified before Foundry promotion dispatch"
            );
            improvement.status = "cancelled".to_string();
            improvement.stop_reason = Some(reason.clone());
            improvement.completed_at = Some(Utc::now());
            let _ = state
                .update_evolve_workflow_improvement_cas(claimed_version, improvement)
                .await?;
            return Err(AppError::conflict(reason));
        }
        (req_id, claimed_version)
    };

    let promotion_res = if already_published_on_foundry {
        let mut recovered = live_w["promotion"].clone();
        if recovered.get("requestId").is_none() {
            recovered["requestId"] = json!(request_id);
        }
        if recovered.get("bodyDigest").is_none() {
            recovered["bodyDigest"] = json!(winning_cand_digest);
        }
        recovered
    } else {
        call_foundry_tool(
            state,
            server,
            FOUNDRY_TOOL_PROMOTE_WORKFLOW_GRAPH,
            json!({
                "_ontology": improvement.ontology,
                "workflowId": workflow_uuid,
                "baseRevision": improvement.base_revision,
                "expectedGeneration": improvement.expected_generation,
                "variant": winning_variant,
                "receiptId": receipt_uuid,
                "requestId": request_id,
                "automatic": false,
            }),
            improvement.session_id,
        )
        .await?
    };

    let returned_body_digest = normalize_sha256_hex(
        json_non_empty_str(&promotion_res["bodyDigest"], "promotion.bodyDigest")?,
        "promotion.bodyDigest",
    )?;
    let returned_receipt_digest = normalize_sha256_hex(
        json_non_empty_str(&promotion_res["receiptDigest"], "promotion.receiptDigest")?,
        "promotion.receiptDigest",
    )?;

    if (!already_published_on_foundry && promotion_res["requestId"] != json!(request_id))
        || promotion_res["receiptId"] != json!(receipt_uuid)
        || !constant_time_hex_eq(&returned_receipt_digest, receipt_digest)
        || promotion_res["workflowId"] != json!(workflow_uuid)
        || promotion_res["baseRevision"].as_i64() != Some(improvement.base_revision)
        || promotion_res["expectedGeneration"].as_str()
            != Some(improvement.expected_generation.as_str())
        || promotion_res["variant"].as_str() != Some(winning_variant.as_str())
        || !constant_time_hex_eq(&returned_body_digest, winning_cand_digest)
        || promotion_res["generation"].as_str() != Some(expected_next_gen.as_str())
    {
        return Err(invalid_evidence(
            "Foundry promotion receipt failed post-promotion verification",
        ));
    }
    let promoted_revision = promotion_res["candidateRevision"]
        .as_i64()
        .or_else(|| promotion_res["revision"].as_i64())
        .filter(|r| *r > improvement.base_revision)
        .unwrap_or(improvement.base_revision + 1);

    let now = Utc::now();
    let current_proposal = state.get_fde_proposal(proposal_id).await?;
    if current_proposal.status != "applied" {
        state
            .transition_fde_proposal(
                proposal_id,
                &["awaiting_verification", "approved"],
                FdeProposalTransitionUpdate {
                    new_status: "applied".to_string(),
                    applied_by: Some(publisher.clone()),
                    applied_at: Some(now),
                    execution_receipt: Some(promotion_res.clone()),
                    ..Default::default()
                },
            )
            .await?;
    }

    if let Some(obj) = improvement.promotion_policy.as_object_mut() {
        obj.insert(
            "dispatch_policy_receipt".to_string(),
            dispatch_policy_receipt,
        );
    }
    improvement.publisher_subject = Some(publisher.clone());
    improvement.promoted_generation = Some(expected_next_gen.clone());
    improvement.promoted_revision = Some(promoted_revision);
    improvement.promotion_receipt = Some(promotion_res.clone());
    improvement.promoted_at = Some(now);
    improvement.status = "promoted".to_string();

    let observed_runs = improvement.diagnosis["observed_run_count"]
        .as_u64()
        .unwrap_or(0) as usize;
    let intake_obs = improvement
        .diagnosis
        .get("intake_triage_observations")
        .filter(|v| !v.is_null())
        .cloned();
    improvement.evidence_separation = build_evidence_separation(
        observed_runs,
        intake_obs.as_ref(),
        Some(&trial),
        Some(&improvement),
        None,
    );

    let updated = state
        .update_evolve_workflow_improvement_cas(post_claim_version, improvement)
        .await?;

    state
        .append_audit_log(new_audit_log(
            updated.session_id,
            "user",
            None,
            "evolve.workflow_improvement.promoted",
            "evolve_workflow_improvement",
            Some(updated.id),
            json!({
                "publisher": publisher,
                "approver": approver,
                "promoted_generation": expected_next_gen,
                "promoted_revision": promoted_revision,
                "evidence_class": "deployment",
            }),
        ))
        .await?;

    build_workflow_improvement_detail(state, updated).await
}

async fn draft_guarded_rollback_fde_proposal(
    state: &AppState,
    server: &McpServerRecord,
    improvement: &EvolveWorkflowImprovementRecord,
    trial: &EvolveWorkflowImprovementTrialRecord,
    triggers: &[String],
) -> Result<FdeProposalRecord, AppError> {
    let baseline_steps = improvement
        .diagnosis
        .get("baseline_steps")
        .cloned()
        .unwrap_or_else(|| json!([]));
    let promoted_rev = improvement
        .promoted_revision
        .unwrap_or(improvement.base_revision + 1);
    let (validated_artifact, artifact_digest) = validate_fde_proposal_artifact(&json!({
        "kind": "workflow_revision",
        "workflowId": improvement.workflow_id,
        "baseRevision": promoted_rev,
        "candidateRevision": promoted_rev + 1,
        "candidateStepConfig": {
            "rollbackToBaseRevision": improvement.base_revision,
            "steps": baseline_steps,
        },
        "candidateBodyDigest": improvement.base_body_digest,
        "foundryReceiptId": trial.foundry_receipt_id,
        "foundryReceiptDigest": trial.foundry_receipt_digest,
        "target_ontology": improvement.ontology,
        "targetType": improvement.target_type,
    }))?;
    let diff_summary = validate_fde_proposal_diff_summary(&json!({
        "summary": format!(
            "Guarded regression rollback proposal restoring baseline revision {} from regressed revision {} (generation {})",
            improvement.base_revision,
            promoted_rev,
            improvement.promoted_generation.as_deref().unwrap_or("unknown")
        ),
        "added": [],
        "modified": [{"field": "body.steps", "action": "restore_baseline_revision"}],
        "removed": [],
        "base_revision": promoted_rev.to_string(),
        "candidate_revision": (promoted_rev + 1).to_string(),
    }))?;
    let (verification_receipt, _) = validate_fde_proposal_verification_receipt(&json!({
        "status": "passed",
        "iterations": 1,
        "candidate_body_digest": improvement.base_body_digest,
        "preview_metrics": {
            "regression_triggers": triggers,
            "silent_mutation_performed": false,
        },
        "validation_errors": [],
        "checked_at": Utc::now().to_rfc3339(),
    }))?;

    let now = Utc::now();
    let proposal_id = Uuid::new_v4();
    state
        .create_fde_proposal(FdeProposalRecord {
            id: proposal_id,
            proposal_id,
            tenant_id: state.current_tenant_id(),
            team_id: improvement.team_id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: format!(
                "[Guarded Regression Rollback] Restore workflow {} baseline revision {}",
                improvement.workflow_id, improvement.base_revision
            ),
            goal: format!(
                "Human-gated rollback proposal triggered by post-adoption regression ({})",
                triggers.join(", ")
            ),
            status: "awaiting_human_approval".to_string(),
            approval_required: true,
            blocking_reasons: Vec::new(),
            input_samples: json!({
                "workflow_improvement_id": improvement.id,
                "regressed_generation": improvement.promoted_generation,
                "triggers": triggers,
            }),
            generated_changes: json!({
                "workflow_id": improvement.workflow_id,
                "from_revision": promoted_rev,
                "restore_base_revision": improvement.base_revision,
                "restore_body_digest": improvement.base_body_digest,
            }),
            catalog_resource_count: 1,
            impact_plan: json!({
                "impact_digest": artifact_digest,
                "workflow_id": improvement.workflow_id,
                "rollback_from_revision": promoted_rev,
            }),
            sample_diff_digest: Some(artifact_digest.clone()),
            sample_diff_response: Some(diff_summary.clone()),
            unified_bundle: None,
            evolve_result: Some(json!({"regression_triggers": triggers})),
            approved_by: None,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: improvement.proposer_subject.clone(),
            created_at: now,
            updated_at: now,
            mode: Some("evolve".to_string()),
            artifact: Some(validated_artifact),
            artifact_digest: Some(artifact_digest),
            diff_summary: Some(diff_summary),
            verification_receipt: Some(verification_receipt),
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: Vec::new(),
        })
        .await
}

pub(crate) async fn verify_workflow_improvement_outcomes(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    mut improvement: EvolveWorkflowImprovementRecord,
    input: VerifyWorkflowImprovementOutcomesRequest,
) -> Result<EvolveWorkflowImprovementDetail, AppError> {
    let verifier = validate_human_requester_subject(&principal.subject_id)?;
    let expected_version = input.expected_version.unwrap_or(improvement.version);
    if expected_version != improvement.version {
        return Err(AppError::conflict(format!(
            "workflow improvement version mismatch (expected {}, current {})",
            expected_version, improvement.version
        )));
    }
    if !matches!(improvement.status.as_str(), "promoted" | "outcome_pending") {
        return Err(AppError::conflict(format!(
            "workflow improvement in status '{}' cannot verify post-adoption outcomes",
            improvement.status
        )));
    }

    let policy: ResolvedWorkflowPromotionPolicy =
        serde_json::from_value(improvement.promotion_policy.clone()).map_err(|e| {
            AppError::internal(format!(
                "corrupt workflow improvement promotion_policy: {e}"
            ))
        })?;
    let Some(trial_id) = improvement.active_trial_id else {
        return Err(AppError::conflict("missing active_trial_id"));
    };
    let trial = state
        .get_evolve_workflow_improvement_trial(improvement.id, trial_id)
        .await?;
    let Some(ref receipt_id_str) = trial.foundry_receipt_id else {
        return Err(AppError::conflict("missing foundry_receipt_id"));
    };
    let Some(ref receipt_digest) = trial.foundry_receipt_digest else {
        return Err(AppError::conflict("missing foundry_receipt_digest"));
    };
    let Some(ref winning_variant) = improvement.winning_variant.clone() else {
        return Err(AppError::conflict("missing winning_variant"));
    };
    let Some(ref promoted_generation) = improvement.promoted_generation.clone() else {
        return Err(AppError::conflict("missing promoted_generation"));
    };
    let Some(promoted_revision) = improvement.promoted_revision else {
        return Err(AppError::conflict("missing promoted_revision"));
    };

    let receipt_uuid = Uuid::parse_str(receipt_id_str)
        .map_err(|_| AppError::internal("corrupt foundry_receipt_id"))?;
    let (live_evidence, live_w) = inspect_scoped_foundry_workflow(
        state,
        server,
        &improvement.ontology,
        &improvement.workflow_id,
        improvement.session_id,
    )
    .await?;
    let stored_receipt = call_foundry_tool(
        state,
        server,
        FOUNDRY_TOOL_GET_WORKFLOW_GRAPH_RECEIPT,
        json!({
            "_ontology": improvement.ontology,
            "receiptId": receipt_uuid,
        }),
        improvement.session_id,
    )
    .await?;

    let mut unsigned_receipt = stored_receipt.clone();
    unsigned_receipt
        .as_object_mut()
        .ok_or_else(|| invalid_evidence("receipt must be an object"))?
        .remove("receiptDigest");
    if !constant_time_hex_eq(receipt_digest, &compute_jcs_sha256_hex(&unsigned_receipt)) {
        return Err(invalid_evidence("Foundry stored receiptDigest mismatch"));
    }
    let trial_created_at = parse_rfc3339(&stored_receipt["createdAt"], "receipt.createdAt")?;

    let promotion = &live_w["promotion"];
    if promotion.is_null()
        || live_w["attribution"]["status"] != "verified"
        || promotion["receiptId"] != json!(receipt_uuid)
        || promotion["receiptDigest"].as_str() != Some(receipt_digest.as_str())
        || promotion["variant"].as_str() != Some(winning_variant.as_str())
        || promotion["generation"].as_str() != Some(promoted_generation.as_str())
        || live_w["expectedGeneration"].as_str() != Some(promoted_generation.as_str())
        || live_w["baselineGeneration"].as_str() != Some(improvement.expected_generation.as_str())
        || live_w["baseRevision"].as_i64() != Some(promoted_revision)
        || promotion["baseRevision"].as_i64() != Some(improvement.base_revision)
        || promotion["candidateRevision"].as_i64() != Some(promoted_revision)
    {
        return Err(AppError::conflict(
            "Foundry active workflow publication does not match promoted revision provenance",
        )
        .with_error_code("PUBLICATION_PROVENANCE_MISMATCH"));
    }
    let adopted_at = parse_rfc3339(&promotion["adoptedAt"], "promotion.adoptedAt")?;
    let promo_proposer = json_non_empty_str(&promotion["proposer"], "promotion.proposer")?;
    let promo_approver = json_non_empty_str(&promotion["approvedBy"], "promotion.approvedBy")?;
    let promo_publisher = json_non_empty_str(&promotion["publisher"], "promotion.publisher")?;
    if promo_proposer.eq_ignore_ascii_case(promo_approver) || !(trial_created_at < adopted_at) {
        return Err(invalid_evidence(
            "Foundry promotion violates four-eyes or trial-before-adoption ordering",
        ));
    }

    let receipt_variant = json_array(&stored_receipt["variants"], "receipt.variants")?
        .into_iter()
        .find(|v| v["name"].as_str() == Some(winning_variant.as_str()))
        .ok_or_else(|| invalid_evidence("winning variant missing from stored receipt"))?;
    if live_w["body"]["steps"] != receipt_variant["steps"] {
        return Err(invalid_evidence(
            "published workflow steps do not match promoted variant steps",
        ));
    }

    // Collect excluded simulation fixture object IDs
    let excluded_fixture_objects: BTreeSet<String> =
        json_array(&stored_receipt["cases"], "receipt.cases")?
            .into_iter()
            .map(|c| {
                json_non_empty_str(&c["object"]["id"], "case.object.id").map(ToOwned::to_owned)
            })
            .collect::<Result<BTreeSet<_>, _>>()?;

    let mut forbidden_reviewers: Vec<String> = vec![
        improvement.proposer_subject.to_ascii_lowercase(),
        promo_proposer.to_ascii_lowercase(),
        promo_approver.to_ascii_lowercase(),
        promo_publisher.to_ascii_lowercase(),
    ];
    if let Some(ref eval) = improvement.evaluator_subject {
        forbidden_reviewers.push(eval.trim().to_ascii_lowercase());
    }
    if let Some(ref app) = improvement.approver_subject {
        forbidden_reviewers.push(app.trim().to_ascii_lowercase());
    }
    if let Some(ref pub_subj) = improvement.publisher_subject {
        forbidden_reviewers.push(pub_subj.trim().to_ascii_lowercase());
    }

    let mut seen_run_ids = BTreeSet::new();
    let mut paired_outcomes: BTreeMap<String, [Option<bool>; 2]> = BTreeMap::new();
    let mut consumed_runs = 0i32;
    let mut fixture_overlap_runs = 0i32;
    let mut non_fixture_post_runs = 0i32;
    let mut post_execution_failures = 0i32;
    let mut pending_adjudication = false;
    let mut ambiguous_pair = false;
    let mut prev_latencies = Vec::new();
    let mut post_latencies = Vec::new();

    for (slot_idx, field_name, exp_rev, exp_gen) in [
        (
            0usize,
            "previousRuns",
            improvement.base_revision,
            improvement.expected_generation.as_str(),
        ),
        (
            1usize,
            "runs",
            promoted_revision,
            promoted_generation.as_str(),
        ),
    ] {
        let runs = match live_w.get(field_name) {
            Some(v) if !v.is_null() => json_array(v, field_name)?,
            _ => Vec::new(),
        };
        for run in runs {
            let run_id = json_non_empty_str(&run["runId"], "run.runId")?.to_string();
            if !seen_run_ids.insert(run_id) {
                return Err(invalid_evidence("duplicate runId across workflow runs"));
            }
            if run["workflowRevision"].as_i64() != Some(exp_rev)
                || run["publicationGeneration"].as_str() != Some(exp_gen)
                || run["object"]["type"].as_str() != Some(improvement.target_type.as_str())
            {
                return Err(invalid_evidence(
                    "observed run revision, generation, or targetType mismatch",
                ));
            }
            let admitted_at = parse_rfc3339(&run["admittedAt"], "run.admittedAt")?;
            let observed_at = parse_rfc3339(&run["observedAt"], "run.observedAt")?;
            if admitted_at > observed_at
                || (slot_idx == 0 && admitted_at >= adopted_at)
                || (slot_idx == 1 && admitted_at <= adopted_at)
            {
                return Err(invalid_evidence(
                    "observed run admission timestamp violates adoption boundary",
                ));
            }
            let attempts = run["attempts"].as_u64().unwrap_or(0);
            if slot_idx == 1 && attempts > 0 {
                consumed_runs += 1;
            }
            let obj_id = json_non_empty_str(&run["object"]["id"], "run.object.id")?.to_string();
            if excluded_fixture_objects.contains(&obj_id) {
                if slot_idx == 1 {
                    fixture_overlap_runs += 1;
                }
                continue;
            }
            if slot_idx == 1 {
                non_fixture_post_runs += 1;
            }
            if let Some(ms) = run["latencyMs"]
                .as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0)
            {
                if slot_idx == 0 {
                    prev_latencies.push(ms);
                } else {
                    post_latencies.push(ms);
                }
            }
            if run["state"] == "failed" {
                if slot_idx == 1 {
                    post_execution_failures += 1;
                }
                continue;
            }
            if run["state"] != "completed" || run["accepted"].is_null() {
                pending_adjudication = true;
                continue;
            }
            let actor = json_non_empty_str(&run["actor"], "run.actor")?;
            let reviewer = json_non_empty_str(&run["reviewer"], "run.reviewer")?;
            let adjudicated_at = parse_rfc3339(&run["adjudicatedAt"], "run.adjudicatedAt")?;
            let reviewer_lower = reviewer.to_ascii_lowercase();
            if adjudicated_at < observed_at
                || (slot_idx == 0 && adjudicated_at >= adopted_at)
                || reviewer_lower == actor.to_ascii_lowercase()
                || forbidden_reviewers.contains(&reviewer_lower)
                || attempts == 0
            {
                return Err(AppError::forbidden(
                    "independent outcome adjudication required: self-reviewed or improperly timed outcome rejected",
                ));
            }
            let accepted = run["accepted"]
                .as_bool()
                .ok_or_else(|| invalid_evidence("run.accepted must be boolean"))?;
            let entry = paired_outcomes.entry(obj_id).or_default();
            if entry[slot_idx].replace(accepted).is_some() {
                ambiguous_pair = true;
            }
        }
    }

    let complete_pairs: Vec<[bool; 2]> = paired_outcomes
        .values()
        .filter_map(|pair| match pair {
            [Some(before), Some(after)] => Some([*before, *after]),
            _ => None,
        })
        .collect();
    let fixes_count = complete_pairs.iter().filter(|p| !p[0] && p[1]).count() as i32;
    let regressions_count = complete_pairs.iter().filter(|p| p[0] && !p[1]).count() as i32;

    prev_latencies.sort_by(f64::total_cmp);
    post_latencies.sort_by(f64::total_cmp);
    let p95 = |vals: &[f64]| -> Option<f64> {
        if vals.is_empty() {
            None
        } else {
            vals.get((vals.len() * 95).div_ceil(100).saturating_sub(1))
                .copied()
        }
    };
    let prev_p95 = p95(&prev_latencies);
    let post_p95 = p95(&post_latencies);
    let latency_regression_detected =
        match (policy.max_p95_latency_regression_ratio, prev_p95, post_p95) {
            (Some(max_ratio), Some(base_ms), Some(cand_ms)) if base_ms > 0.0 => {
                (cand_ms / base_ms) > max_ratio
            }
            _ => false,
        };

    let mut regression_triggers = Vec::new();
    if policy.fail_on_post_adoption_execution_error && post_execution_failures > 0 {
        regression_triggers.push(format!(
            "post_adoption_execution_failures:{post_execution_failures}"
        ));
    }
    if !ambiguous_pair && regressions_count > 0 {
        regression_triggers.push(format!(
            "independent_outcome_regressions:{regressions_count}"
        ));
    }
    if latency_regression_detected {
        regression_triggers.push("p95_latency_regression_threshold_exceeded".to_string());
    }
    if !ambiguous_pair
        && !pending_adjudication
        && complete_pairs.len() >= policy.min_independent_pairs
        && policy.require_positive_outcome_gain
        && fixes_count == 0
    {
        regression_triggers.push("zero_positive_outcome_gain_on_paired_readback".to_string());
    }

    let (verdict, evidence_class, next_status, rollback_proposal_id, regression_action) =
        if !regression_triggers.is_empty() {
            let rollback_proposal = draft_guarded_rollback_fde_proposal(
                state,
                server,
                &improvement,
                &trial,
                &regression_triggers,
            )
            .await?;
            let action = json!({
                "action": "quarantine_and_propose_rollback",
                "quarantine_active": true,
                "automatic_promotion_halted": true,
                "silent_mutation_performed": false,
                "rollback_fde_proposal_id": rollback_proposal.id,
                "rollback_proposal_status": rollback_proposal.status,
                "restore_base_revision": improvement.base_revision,
                "regressed_generation": promoted_generation,
                "triggers": regression_triggers,
            });
            (
                "regressed_quarantined",
                "real_readback",
                "regression_quarantined",
                Some(rollback_proposal.id),
                Some(action),
            )
        } else if non_fixture_post_runs == 0 && fixture_overlap_runs > 0 {
            (
                "replay_only_overlap",
                "simulation",
                "outcome_pending",
                None,
                None,
            )
        } else if consumed_runs == 0 || non_fixture_post_runs == 0 {
            (
                "awaiting_execution",
                "real_readback",
                "outcome_pending",
                None,
                None,
            )
        } else if ambiguous_pair
            || pending_adjudication
            || complete_pairs.len() < policy.min_independent_pairs
            || paired_outcomes.values().any(|p| p.contains(&None))
        {
            (
                "awaiting_independent_outcomes",
                "real_readback",
                "outcome_pending",
                None,
                None,
            )
        } else {
            (
                "verified_benefit",
                "real_readback",
                "outcome_verified_benefit",
                None,
                None,
            )
        };

    improvement.status = next_status.to_string();
    if let Some(rb_id) = rollback_proposal_id {
        improvement.rollback_fde_proposal_id = Some(rb_id);
        improvement.regression_response = regression_action.clone();
        improvement.stop_reason = Some(format!(
            "regression_quarantined: {}",
            regression_triggers.join(", ")
        ));
        improvement.completed_at = Some(Utc::now());
    } else if next_status == "outcome_verified_benefit" {
        improvement.stop_reason = Some("verified_independent_post_adoption_benefit".to_string());
        improvement.completed_at = Some(Utc::now());
    }

    let outcome_id = Uuid::new_v4();
    let outcome_summary = json!({
        "observed_generation": promoted_generation,
        "baseline_generation": improvement.expected_generation,
        "consumed_runs": consumed_runs,
        "non_fixture_post_runs": non_fixture_post_runs,
        "excluded_fixture_overlap_runs": fixture_overlap_runs,
        "paired_object_count": complete_pairs.len(),
        "fixes_count": fixes_count,
        "regressions_count": regressions_count,
        "execution_failures_count": post_execution_failures,
        "ambiguous_pair": ambiguous_pair,
        "pending_adjudication": pending_adjudication,
        "baseline_p95_latency_ms": prev_p95,
        "observed_p95_latency_ms": post_p95,
        "latency_regression_detected": latency_regression_detected,
        "live_release_digest": live_evidence["release"],
    });

    let provisional_outcome = EvolveWorkflowImprovementOutcomeRecord {
        id: outcome_id,
        tenant_id: state.current_tenant_id(),
        improvement_id: improvement.id,
        trial_id: trial.id,
        observed_generation: promoted_generation.clone(),
        baseline_generation: improvement.expected_generation.clone(),
        verdict: verdict.to_string(),
        evidence_class: evidence_class.to_string(),
        paired_object_count: complete_pairs.len() as i32,
        consumed_run_count: consumed_runs,
        fixes_count,
        regressions_count,
        execution_failures_count: post_execution_failures,
        latency_regression_detected,
        outcome_summary,
        regression_action: regression_action.clone(),
        evidence_layers: Value::Null,
        verified_by: verifier.clone(),
        created_at: Utc::now(),
    };

    let observed_runs = improvement.diagnosis["observed_run_count"]
        .as_u64()
        .unwrap_or(0) as usize;
    let intake_obs = improvement
        .diagnosis
        .get("intake_triage_observations")
        .filter(|v| !v.is_null())
        .cloned();
    let evidence_layers = build_evidence_separation(
        observed_runs,
        intake_obs.as_ref(),
        Some(&trial),
        Some(&improvement),
        Some(&provisional_outcome),
    );

    let mut final_outcome = provisional_outcome;
    final_outcome.evidence_layers = evidence_layers.clone();
    let persisted_outcome = state
        .insert_evolve_workflow_improvement_outcome(final_outcome)
        .await?;

    improvement.latest_outcome_id = Some(persisted_outcome.id);
    improvement.evidence_separation = evidence_layers;
    let updated = state
        .update_evolve_workflow_improvement_cas(expected_version, improvement)
        .await?;

    let audit_action = if verdict == "regressed_quarantined" {
        "evolve.workflow_improvement.regression_quarantined"
    } else {
        "evolve.workflow_improvement.outcomes_verified"
    };
    state
        .append_audit_log(new_audit_log(
            updated.session_id,
            "user",
            None,
            audit_action,
            "evolve_workflow_improvement",
            Some(updated.id),
            json!({
                "verified_by": verifier,
                "outcome_id": persisted_outcome.id,
                "verdict": verdict,
                "evidence_class": evidence_class,
                "paired_object_count": persisted_outcome.paired_object_count,
                "fixes_count": fixes_count,
                "regressions_count": regressions_count,
                "rollback_fde_proposal_id": rollback_proposal_id,
                "result_digest": compute_artifact_digest(&persisted_outcome.outcome_summary),
            }),
        ))
        .await?;

    build_workflow_improvement_detail(state, updated).await
}

pub(crate) async fn cancel_workflow_improvement(
    state: &AppState,
    principal: &Principal,
    mut improvement: EvolveWorkflowImprovementRecord,
    input: CancelWorkflowImprovementRequest,
) -> Result<EvolveWorkflowImprovementRecord, AppError> {
    let actor = validate_human_requester_subject(&principal.subject_id)?;
    let expected_version = input.expected_version.unwrap_or(improvement.version);
    if expected_version != improvement.version {
        return Err(AppError::conflict(format!(
            "workflow improvement version mismatch (expected {}, current {})",
            expected_version, improvement.version
        )));
    }
    if matches!(
        improvement.status.as_str(),
        "promotion_dispatched"
            | "promoted"
            | "outcome_pending"
            | "outcome_verified_benefit"
            | "regression_quarantined"
            | "cancelled"
    ) {
        return Err(AppError::conflict(format!(
            "workflow improvement in status '{}' cannot be cancelled",
            improvement.status
        )));
    }
    let reason = input
        .reason
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("cancelled by {actor}"));
    let now = Utc::now();
    if let Some(proposal_id) = improvement.fde_proposal_id
        && let Ok(existing_prop) = state.get_fde_proposal(proposal_id).await
        && matches!(
            existing_prop.status.as_str(),
            "blocked_by_gate" | "awaiting_human_approval" | "approved"
        )
    {
        let _ = state
            .transition_fde_proposal(
                proposal_id,
                &["blocked_by_gate", "awaiting_human_approval", "approved"],
                FdeProposalTransitionUpdate {
                    new_status: "cancelled".to_string(),
                    cancelled_by: Some(actor.clone()),
                    cancelled_at: Some(now),
                    cancel_reason: Some(reason.clone()),
                    updated_at: now,
                    ..Default::default()
                },
            )
            .await;
    }
    improvement.status = "cancelled".to_string();
    improvement.stop_reason = Some(reason.clone());
    improvement.completed_at = Some(now);
    let updated = state
        .update_evolve_workflow_improvement_cas(expected_version, improvement)
        .await?;
    state
        .append_audit_log(new_audit_log(
            updated.session_id,
            "user",
            None,
            "evolve.workflow_improvement.cancelled",
            "evolve_workflow_improvement",
            Some(updated.id),
            json!({"cancelled_by": actor, "reason": reason}),
        ))
        .await?;
    Ok(updated)
}
