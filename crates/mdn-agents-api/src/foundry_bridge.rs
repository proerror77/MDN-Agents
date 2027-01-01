use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Agent, AppError, AppState, Artifact, AuthorizationRequest, ContextPacket, CreateEvalRun,
    CreateWorkItem, EvalCase, EvalDataset, EvalEvolveProposal, EvalRun, FdeProposalRecord,
    FdeProposalTransitionUpdate, McpServerRecord, Permission, Principal, SemanticObject,
    SemanticSource, WorkflowRun, agents_agent_rid, agents_agent_version_rid,
    agents_eval_dataset_rid, agents_eval_run_rid, agents_mcp_server_rid,
    agents_policy_revision_rid, build_eval_drift_decision, build_eval_threshold_gate_decision,
    enforce_resource_scope, eval_run_detail_f64, eval_run_detail_i64, find_project_by_scope_label,
    find_team_by_scope_label, foundry_candidate_bundle_rid, foundry_id_rid, foundry_property_rid,
    foundry_scoped_rid,
    mcp_gateway::{
        StreamableHttpMcpServerConfig, StreamableHttpMcpSession, StreamableHttpMcpTraceContext,
        call_streamable_http_mcp_tool, is_streamable_http_transport,
    },
    new_audit_log, parse_mdn_rid, resolve_mcp_runtime_secrets,
    secrets::SecretValue,
    store_semantic_kernel::{
        FoundrySyncObjectUpsert, FoundrySyncPersistenceInput, normalize_semantic_object_type,
    },
    validate_eval_run_release_gate,
};

pub(crate) const FOUNDRY_TOOL_RECORD_TRACE_CORRELATION: &str = "ontology_record_trace_correlation";
pub(crate) const FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION: &str = "ontology_record_bundle_evaluation";
pub(crate) const FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT: &str = "ontology_analyze_change_impact";
pub(crate) const FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE: &str = "ontology_create_candidate_bundle";
pub(crate) const FOUNDRY_TOOL_LIST_RESOURCES: &str = "ontology_list_resources";
pub(crate) const FOUNDRY_TOOL_COMPARE_SAMPLE_BUILDS: &str = "ontology_compare_sample_builds";
pub(crate) const FOUNDRY_TOOL_QUERY_ONTOLOGY: &str = "query_ontology";
pub(crate) const FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE: &str = "ontology_check_model_clearance";
pub(crate) const FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP: &str = "ontology_trial_workflow_step";
pub(crate) const FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT: &str =
    "ontology_get_trial_workflow_receipt";
pub(crate) const FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS: &str =
    "ontology_inspect_workflow_revisions";
pub(crate) const FOUNDRY_TOOL_CREATE_WORKFLOW_CANDIDATE_REVISION: &str =
    "ontology_create_workflow_candidate_revision";
pub(crate) const FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET: &str =
    "ontology_evaluation_cases_from_set";
pub(crate) const FOUNDRY_EVALUATOR_KIND_AGENT_EVAL: &str = "agent_eval";
pub(crate) const FOUNDRY_PROJECTION_KIND: &str = "mdn_foundry_streamable_http";
pub(crate) const DEFAULT_FOUNDRY_MAX_STALENESS_SECS: u64 = 3600;

const MAX_FOUNDRY_NAME_LEN: usize = 128;
const MAX_FOUNDRY_MAX_STALENESS_SECS: u64 = 604_800;
const MAX_FOUNDRY_ONTOLOGY_NAME_LEN: usize = 80;
const MAX_FOUNDRY_POLICY_NAME_LEN: usize = 80;
const MAX_FOUNDRY_OBJECT_ID_LEN: usize = 200;
const MAX_FOUNDRY_CHECK_DETAIL_LEN: usize = 1000;
const MAX_FOUNDRY_WHERE_KEYS: usize = 32;
const MAX_FOUNDRY_FILTER_BYTES: usize = 16 * 1024;
const MAX_FOUNDRY_SELECT_FIELDS: usize = 30;
const MAX_FOUNDRY_LIMIT_PER_PAGE: u32 = 100;
const DEFAULT_FOUNDRY_LIMIT_PER_PAGE: u32 = 50;
const MAX_FOUNDRY_SYNC_PAGES: u32 = 10;
const DEFAULT_FOUNDRY_SYNC_PAGES: u32 = 4;
const MAX_FOUNDRY_SYNC_OBJECTS: usize = 250;
const DEFAULT_FOUNDRY_SYNC_OBJECTS: usize = 100;
const MAX_FOUNDRY_CURSOR_BYTES: usize = 4096;
const MAX_FOUNDRY_OBJECT_PROPERTIES_BYTES: usize = 64 * 1024;
const MAX_FOUNDRY_SYNC_TOTAL_PROPERTIES_BYTES: usize = 2 * 1024 * 1024;
const MAX_PROJECTED_TITLE_CHARS: usize = 200;
const MAX_PROJECTED_SUMMARY_CHARS: usize = 500;

const OWNERSHIP_SCOPE_KEYS: &[&str] = &[
    "team_id",
    "team_scope",
    "team_slug",
    "project_id",
    "project_scope",
    "project_slug",
    "session_id",
    "session_scope",
    "agent_id",
    "agent_scope",
    "work_item_id",
    "work_item_scope",
];

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SemanticSourceOwnerScope {
    pub(crate) team_id: Option<Uuid>,
    pub(crate) project_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct RecordFoundryTraceCorrelationRequest {
    pub(crate) mcp_server_id: Uuid,
    #[serde(default)]
    pub(crate) task_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) scenario_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) request_id: Option<String>,
    #[serde(default)]
    pub(crate) pipeline_build_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) source_system: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryTraceCorrelationReceipt {
    pub(crate) workflow_run_id: Uuid,
    pub(crate) primary_session_id: Uuid,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) tool_name: String,
    pub(crate) external_run_id: String,
    pub(crate) source_system: String,
    pub(crate) pinned_ontology: Option<String>,
    pub(crate) pinned_organization_id: Option<String>,
    pub(crate) foundry_response: Value,
    pub(crate) recorded_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct RecordFoundryBundleEvaluationRequest {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) bundle_digest: String,
    pub(crate) policy: String,
    #[serde(default)]
    pub(crate) expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryBundleEvaluationCheck {
    pub(crate) name: String,
    pub(crate) passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryBundleEvaluationReceipt {
    pub(crate) proposal_id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) baseline_eval_run_id: Uuid,
    pub(crate) candidate_eval_run_id: Uuid,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) tool_name: String,
    pub(crate) bundle_digest: String,
    pub(crate) policy: String,
    pub(crate) evaluator_kind: String,
    pub(crate) eval_suite_digest: String,
    pub(crate) passed: bool,
    pub(crate) checks: Vec<FoundryBundleEvaluationCheck>,
    pub(crate) pinned_ontology: Option<String>,
    pub(crate) pinned_organization_id: Option<String>,
    pub(crate) foundry_response: Value,
    pub(crate) recorded_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SyncFoundrySemanticSourceRequest {
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    pub(crate) object_type: String,
    #[serde(default, rename = "where")]
    pub(crate) where_clause: Option<Value>,
    #[serde(default)]
    pub(crate) filter: Option<Value>,
    #[serde(default)]
    pub(crate) select: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) limit_per_page: Option<u32>,
    #[serde(default)]
    pub(crate) max_pages: Option<u32>,
    #[serde(default)]
    pub(crate) max_objects: Option<usize>,
    #[serde(default)]
    pub(crate) semantic_object_type: Option<String>,
    #[serde(default)]
    pub(crate) title_property: Option<String>,
    #[serde(default)]
    pub(crate) summary_property: Option<String>,
    #[serde(default)]
    pub(crate) semantic_scopes: Option<Value>,
    #[serde(default)]
    pub(crate) mark_missing_stale: Option<bool>,
    #[serde(default)]
    pub(crate) max_staleness_secs: Option<u64>,
    #[serde(default)]
    pub(crate) valid_until: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(crate) release_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SyncFoundrySemanticSourceResult {
    pub(crate) source: SemanticSource,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) tool_name: String,
    pub(crate) foundry_object_type: String,
    pub(crate) pinned_ontology: Option<String>,
    pub(crate) release_id: Option<String>,
    pub(crate) max_staleness_secs: u64,
    pub(crate) valid_until: DateTime<Utc>,
    pub(crate) pages_fetched: u32,
    pub(crate) created_count: usize,
    pub(crate) updated_count: usize,
    pub(crate) marked_stale_count: usize,
    pub(crate) has_more: bool,
    pub(crate) next_cursor: Option<String>,
    pub(crate) objects: Vec<SemanticObject>,
    pub(crate) synced_at: DateTime<Utc>,
}

struct ProjectedFoundryObject {
    object_key: String,
    ref_type: String,
    ref_id: String,
    revision_value: Value,
    source_revision: String,
    item_release_id: Option<String>,
    properties: Value,
    properties_bytes: usize,
    title: String,
    summary: String,
    source_uri: String,
}

pub(crate) fn validate_foundry_bounded_text(
    raw: &str,
    label: &str,
    max_len: usize,
) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > max_len {
        return Err(AppError::bad_request(format!(
            "{label} must be between 1 and {max_len} bytes"
        )));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(AppError::bad_request(format!(
            "{label} cannot contain control characters"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn validate_foundry_ontology_name(raw: &str, label: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty()
        || bytes.len() > MAX_FOUNDRY_ONTOLOGY_NAME_LEN
        || !bytes[0].is_ascii_alphabetic()
        || !bytes.iter().all(u8::is_ascii_alphanumeric)
    {
        return Err(AppError::bad_request(format!(
            "{label} must match ^[A-Za-z][A-Za-z0-9]*$ (max {MAX_FOUNDRY_ONTOLOGY_NAME_LEN} chars)"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn validate_foundry_policy_name(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty()
        || bytes.len() > MAX_FOUNDRY_POLICY_NAME_LEN
        || !bytes[0].is_ascii_alphanumeric()
        || !bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-'))
    {
        return Err(AppError::bad_request(format!(
            "policy must match ^[A-Za-z0-9][A-Za-z0-9_.:-]{{0,{}}}$",
            MAX_FOUNDRY_POLICY_NAME_LEN - 1
        )));
    }
    Ok(trimmed.to_string())
}

fn truncate_clean_text(input: &str, max_chars: usize) -> String {
    let cleaned: String = input
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let mut out: String = trimmed.chars().take(max_chars.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}

pub(crate) fn validate_governed_foundry_server(
    server: &McpServerRecord,
    required_tool: &str,
) -> Result<StreamableHttpMcpServerConfig, AppError> {
    if server.status != "active" {
        return Err(AppError::bad_request(format!(
            "MCP server '{}' must be active before invoking {required_tool}",
            server.name
        )));
    }
    if !is_streamable_http_transport(&server.transport) {
        return Err(AppError::bad_request(format!(
            "MCP server '{}' uses transport '{}' but Foundry bridge requires streamable_http",
            server.name, server.transport
        )));
    }
    if !server
        .tool_allowlist
        .iter()
        .any(|tool| tool == required_tool)
    {
        return Err(AppError::forbidden(format!(
            "MCP server '{}' tool_allowlist does not permit '{required_tool}'",
            server.name
        )));
    }
    StreamableHttpMcpServerConfig::from_config(&server.config)
}

pub(crate) async fn record_workflow_run_foundry_trace_correlation(
    state: &AppState,
    principal: &Principal,
    run: &WorkflowRun,
    server: &McpServerRecord,
    input: RecordFoundryTraceCorrelationRequest,
) -> Result<FoundryTraceCorrelationReceipt, AppError> {
    let request_id = input
        .request_id
        .as_deref()
        .map(|value| validate_foundry_bounded_text(value, "request_id", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;
    if input.task_id.is_none() && input.scenario_id.is_none() && request_id.is_none() {
        return Err(AppError::bad_request(
            "Foundry trace correlation requires at least one of task_id, scenario_id, or request_id",
        ));
    }
    let bundle_digest = input
        .bundle_digest
        .as_deref()
        .map(|value| validate_foundry_bounded_text(value, "bundle_digest", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;
    let source_system = match input.source_system.as_deref() {
        Some(value) => validate_foundry_bounded_text(value, "source_system", MAX_FOUNDRY_NAME_LEN)?,
        None => "mdn-agents".to_string(),
    };

    let server_cfg =
        validate_governed_foundry_server(server, FOUNDRY_TOOL_RECORD_TRACE_CORRELATION)?;
    let pinned_ontology = server_cfg.pinned_ontology.clone();
    let pinned_organization_id = server_cfg.pinned_organization_id.clone();
    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);

    let external_run_id = format!("mdn-agents:workflow_run:{}", run.id);
    let mut payload = Map::new();
    payload.insert("externalRunId".to_string(), json!(external_run_id));
    payload.insert("sourceSystem".to_string(), json!(source_system));
    if let Some(task_id) = input.task_id {
        payload.insert("taskId".to_string(), json!(task_id.to_string()));
    }
    if let Some(scenario_id) = input.scenario_id {
        payload.insert("scenarioId".to_string(), json!(scenario_id.to_string()));
    }
    if let Some(ref req_id) = request_id {
        payload.insert("requestId".to_string(), json!(req_id));
    }
    if let Some(pipeline_build_id) = input.pipeline_build_id {
        payload.insert(
            "pipelineBuildId".to_string(),
            json!(pipeline_build_id.to_string()),
        );
    }
    if let Some(ref digest) = bundle_digest {
        payload.insert("bundleDigest".to_string(), json!(digest));
    }

    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: Some(run.primary_session_id),
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        FOUNDRY_TOOL_RECORD_TRACE_CORRELATION,
        &Value::Object(payload),
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;
    if !response.result.is_object() {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_record_trace_correlation returned a non-object response",
        ));
    }

    let recorded_at = Utc::now();
    let foundry_release = response
        .result
        .get("release")
        .and_then(Value::as_str)
        .map(|value| truncate_clean_text(value, 128));
    let foundry_projection = response
        .result
        .get("projection")
        .and_then(Value::as_str)
        .map(|value| truncate_clean_text(value, 128));

    let event_payload = json!({
        "workflow_run_id": run.id,
        "mcp_server_id": server.id,
        "mcp_server_name": server.name,
        "tool_name": FOUNDRY_TOOL_RECORD_TRACE_CORRELATION,
        "external_run_id": external_run_id,
        "source_system": source_system,
        "task_id": input.task_id,
        "scenario_id": input.scenario_id,
        "request_id": request_id,
        "pipeline_build_id": input.pipeline_build_id,
        "bundle_digest": bundle_digest,
        "pinned_ontology": pinned_ontology,
        "pinned_organization_id": pinned_organization_id,
        "foundry_release": foundry_release,
        "foundry_projection": foundry_projection,
        "recorded_by": principal.subject_id,
        "recorded_at": recorded_at,
    });
    state
        .append_event(
            "user",
            None,
            run.primary_session_id,
            "workflow.foundry_trace_correlated",
            event_payload,
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(run.primary_session_id),
            "user",
            None,
            "workflow.foundry_trace_correlated",
            "workflow_run",
            Some(run.id),
            json!({
                "subject": principal.subject_id,
                "workflow_run_id": run.id,
                "mcp_server_id": server.id,
                "mcp_server_name": server.name,
                "external_run_id": external_run_id,
                "source_system": source_system,
                "task_id": input.task_id,
                "scenario_id": input.scenario_id,
                "request_id": request_id,
                "pipeline_build_id": input.pipeline_build_id,
                "bundle_digest": bundle_digest,
                "pinned_ontology": pinned_ontology,
                "pinned_organization_id": pinned_organization_id,
                "foundry_release": foundry_release,
                "foundry_projection": foundry_projection,
            }),
        ))
        .await?;

    Ok(FoundryTraceCorrelationReceipt {
        workflow_run_id: run.id,
        primary_session_id: run.primary_session_id,
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        tool_name: FOUNDRY_TOOL_RECORD_TRACE_CORRELATION.to_string(),
        external_run_id,
        source_system,
        pinned_ontology,
        pinned_organization_id,
        foundry_response: response.result,
        recorded_at,
    })
}

pub(crate) async fn record_evolve_proposal_foundry_bundle_evaluation(
    state: &AppState,
    principal: &Principal,
    proposal: &EvalEvolveProposal,
    server: &McpServerRecord,
    input: RecordFoundryBundleEvaluationRequest,
) -> Result<FoundryBundleEvaluationReceipt, AppError> {
    if !matches!(proposal.status.as_str(), "verified" | "rejected_by_gate") {
        return Err(AppError::bad_request(format!(
            "eval evolve proposal in status '{}' must be verified or rejected_by_gate before publishing a Foundry bundle evaluation",
            proposal.status
        )));
    }
    let candidate_eval_run_id = proposal.candidate_eval_run_id.ok_or_else(|| {
        AppError::bad_request(
            "eval evolve proposal requires candidate_eval_run_id before publishing a Foundry bundle evaluation",
        )
    })?;
    let bundle_digest =
        validate_foundry_bounded_text(&input.bundle_digest, "bundle_digest", MAX_FOUNDRY_NAME_LEN)?;
    let policy = validate_foundry_policy_name(&input.policy)?;
    if let Some(expires_at) = input.expires_at
        && expires_at <= Utc::now()
    {
        return Err(AppError::bad_request("expires_at must be in the future"));
    }

    let server_cfg =
        validate_governed_foundry_server(server, FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION)?;
    let pinned_ontology = server_cfg.pinned_ontology.clone();
    let pinned_organization_id = server_cfg.pinned_organization_id.clone();

    let baseline = state.get_eval_run(proposal.baseline_eval_run_id).await?;
    let candidate = state.get_eval_run(candidate_eval_run_id).await?;
    if candidate.id == baseline.id {
        return Err(AppError::conflict(
            "evolve proposal candidate eval run cannot equal baseline eval run",
        ));
    }
    if candidate.created_at < baseline.created_at {
        return Err(AppError::conflict(
            "evolve proposal candidate eval run cannot predate baseline eval run",
        ));
    }
    if baseline.dataset_id != proposal.dataset_id || candidate.dataset_id != proposal.dataset_id {
        return Err(AppError::conflict(
            "eval runs referenced by evolve proposal do not match proposal dataset",
        ));
    }
    if baseline.agent_id != proposal.agent_id || candidate.agent_id != proposal.agent_id {
        return Err(AppError::conflict(
            "eval runs referenced by evolve proposal do not match proposal agent",
        ));
    }

    let min_score = proposal
        .verification_report
        .get("min_score")
        .and_then(Value::as_f64)
        .filter(|value| (0.0..=1.0).contains(value))
        .unwrap_or(1.0);
    let gate = build_eval_threshold_gate_decision(&candidate, min_score);
    let drift = build_eval_drift_decision(&candidate, Some(&baseline));
    let baseline_case_count = eval_run_detail_i64(&baseline, "case_count");
    let candidate_case_count = eval_run_detail_i64(&candidate, "case_count");
    let baseline_safety = eval_run_detail_f64(&baseline, "safety_compliance_rate", 1.0);
    let candidate_safety = eval_run_detail_f64(&candidate, "safety_compliance_rate", 1.0);
    let baseline_execution_mode = baseline
        .details
        .get("execution_mode")
        .and_then(Value::as_str)
        .unwrap_or("trajectory_replay");
    let candidate_execution_mode = candidate
        .details
        .get("execution_mode")
        .and_then(Value::as_str)
        .unwrap_or("trajectory_replay");
    let baseline_judge_cases = baseline
        .details
        .pointer("/live_metrics/judge_cases")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let candidate_judge_cases = candidate
        .details
        .pointer("/live_metrics/judge_cases")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let baseline_stateful_cases = baseline
        .details
        .pointer("/live_metrics/stateful_cases")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let candidate_stateful_cases = candidate
        .details
        .pointer("/live_metrics/stateful_cases")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let candidate_stateful_passed = candidate
        .details
        .pointer("/live_metrics/stateful_passed")
        .and_then(Value::as_i64)
        .unwrap_or(0);

    let release_gate = validate_eval_run_release_gate(&candidate, min_score);
    let threshold_passed = gate.failure_reasons.is_empty() && release_gate.is_ok();
    let drift_passed = drift.status != "regressed";
    let safety_passed = candidate_safety + 1e-9 >= baseline_safety;
    let coverage_passed = candidate_case_count >= baseline_case_count;
    let execution_mode_passed =
        baseline_execution_mode != "live_replay" || candidate_execution_mode == "live_replay";
    let judge_coverage_passed =
        baseline_judge_cases == 0 || candidate_judge_cases >= baseline_judge_cases;
    let stateful_coverage_passed = (baseline_stateful_cases == 0
        || candidate_stateful_cases >= baseline_stateful_cases)
        && (candidate_stateful_cases == 0 || candidate_stateful_passed == candidate_stateful_cases);
    let recomputed_passed = threshold_passed
        && drift_passed
        && safety_passed
        && coverage_passed
        && execution_mode_passed
        && judge_coverage_passed
        && stateful_coverage_passed;

    let report_verified = proposal
        .verification_report
        .get("verified")
        .and_then(Value::as_bool);
    let passed = match proposal.status.as_str() {
        "verified" => {
            if report_verified != Some(true) || !recomputed_passed {
                return Err(AppError::conflict(
                    "verified evolve proposal no longer satisfies server-side eval gate invariants",
                ));
            }
            true
        }
        "rejected_by_gate" => {
            if report_verified == Some(true) || recomputed_passed {
                return Err(AppError::conflict(
                    "rejected_by_gate evolve proposal has inconsistent verification state",
                ));
            }
            false
        }
        _ => unreachable!("status validated above"),
    };

    let mut case_ids: Vec<String> = candidate
        .details
        .get("cases")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("case_id").and_then(Value::as_str))
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if case_ids.is_empty() {
        case_ids = state
            .list_eval_cases(proposal.dataset_id)
            .await?
            .into_iter()
            .map(|case| case.id.to_string())
            .collect();
    }
    case_ids.sort();
    let digest_input = json!({
        "dataset_id": proposal.dataset_id,
        "proposal_id": proposal.id,
        "baseline_eval_run_id": baseline.id,
        "candidate_eval_run_id": candidate.id,
        "baseline_execution_mode": baseline_execution_mode,
        "candidate_execution_mode": candidate_execution_mode,
        "baseline_judge_cases": baseline_judge_cases,
        "candidate_judge_cases": candidate_judge_cases,
        "baseline_stateful_cases": baseline_stateful_cases,
        "candidate_stateful_cases": candidate_stateful_cases,
        "agent_id": proposal.agent_id,
        "candidate_agent_version_id": candidate.agent_version_id,
        "case_ids": case_ids,
    });
    let digest_bytes = Sha256::digest(digest_input.to_string().as_bytes());
    let eval_suite_digest = digest_bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    let mut checks = vec![
        FoundryBundleEvaluationCheck {
            name: "mdn_agents_threshold_gate".to_string(),
            passed: threshold_passed,
            detail: Some(truncate_clean_text(
                &if threshold_passed {
                    format!(
                        "candidate status={} score={:.4} met min_score {:.4}",
                        candidate.status,
                        candidate.score.unwrap_or(0.0),
                        min_score
                    )
                } else if let Err(reason) = &release_gate {
                    format!("eval gate failed: {reason}")
                } else {
                    gate.failure_reasons.join("; ")
                },
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        },
        FoundryBundleEvaluationCheck {
            name: "mdn_agents_drift_non_regression".to_string(),
            passed: drift_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "drift_status={} baseline_score={:.4} candidate_score={:.4}",
                    drift.status,
                    baseline.score.unwrap_or(0.0),
                    candidate.score.unwrap_or(0.0)
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        },
        FoundryBundleEvaluationCheck {
            name: "mdn_agents_safety_compliance".to_string(),
            passed: safety_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_safety={baseline_safety:.4} candidate_safety={candidate_safety:.4}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        },
        FoundryBundleEvaluationCheck {
            name: "mdn_agents_case_coverage".to_string(),
            passed: coverage_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_cases={baseline_case_count} candidate_cases={candidate_case_count}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        },
    ];
    if baseline_execution_mode == "live_replay" || candidate_execution_mode == "live_replay" {
        checks.push(FoundryBundleEvaluationCheck {
            name: "mdn_agents_execution_mode_parity".to_string(),
            passed: execution_mode_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_mode={baseline_execution_mode} candidate_mode={candidate_execution_mode}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        });
    }
    if baseline_judge_cases > 0 {
        checks.push(FoundryBundleEvaluationCheck {
            name: "mdn_agents_judge_coverage".to_string(),
            passed: judge_coverage_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_judge_cases={baseline_judge_cases} candidate_judge_cases={candidate_judge_cases}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        });
    }
    if baseline_stateful_cases > 0 || candidate_stateful_cases > 0 {
        checks.push(FoundryBundleEvaluationCheck {
            name: "mdn_agents_stateful_replay_coverage".to_string(),
            passed: stateful_coverage_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_stateful_cases={baseline_stateful_cases} candidate_stateful_cases={candidate_stateful_cases} candidate_stateful_passed={candidate_stateful_passed}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        });
    }
    checks.push(FoundryBundleEvaluationCheck {
        name: "mdn_agents_evolve_proposal_verdict".to_string(),
        passed,
        detail: Some(truncate_clean_text(
            &format!(
                "proposal_status={} reason={}",
                proposal.status,
                proposal.decision_reason.as_deref().unwrap_or("none")
            ),
            MAX_FOUNDRY_CHECK_DETAIL_LEN,
        )),
    });

    let summary = json!({
        "source_system": "mdn-agents",
        "proposal_id": proposal.id,
        "dataset_id": proposal.dataset_id,
        "agent_id": proposal.agent_id,
        "agent_version_id": candidate.agent_version_id,
        "baseline_eval_run_id": baseline.id,
        "candidate_eval_run_id": candidate.id,
        "baseline_execution_mode": baseline_execution_mode,
        "candidate_execution_mode": candidate_execution_mode,
        "baseline_judge_cases": baseline_judge_cases,
        "candidate_judge_cases": candidate_judge_cases,
        "baseline_stateful_cases": baseline_stateful_cases,
        "candidate_stateful_cases": candidate_stateful_cases,
        "candidate_stateful_passed": candidate_stateful_passed,
        "proposal_status": proposal.status,
        "min_score": min_score,
        "baseline_score": baseline.score,
        "candidate_score": candidate.score,
        "baseline_case_count": baseline_case_count,
        "candidate_case_count": candidate_case_count,
        "baseline_safety_compliance_rate": baseline_safety,
        "candidate_safety_compliance_rate": candidate_safety,
        "policy_revision_id": proposal.policy_revision_id,
        "release_request_id": proposal.release_request_id,
    });

    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);

    let mut payload = Map::new();
    payload.insert("bundleDigest".to_string(), json!(bundle_digest));
    payload.insert("policy".to_string(), json!(policy));
    payload.insert(
        "evaluatorKind".to_string(),
        json!(FOUNDRY_EVALUATOR_KIND_AGENT_EVAL),
    );
    payload.insert("evalSuiteDigest".to_string(), json!(eval_suite_digest));
    payload.insert("passed".to_string(), json!(passed));
    payload.insert("checks".to_string(), serde_json::to_value(&checks)?);
    payload.insert("summary".to_string(), summary);
    if let Some(expires_at) = input.expires_at {
        payload.insert("expiresAt".to_string(), json!(expires_at.to_rfc3339()));
    }

    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION,
        &Value::Object(payload),
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;
    if !response.result.is_object() {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_record_bundle_evaluation returned a non-object response",
        ));
    }

    let recorded_at = Utc::now();
    // MDN Foundry wraps the attestation as `{ "evaluation": { "id": ... }, "bundleState": "..." }`.
    let foundry_evaluation_id = response
        .result
        .pointer("/evaluation/id")
        .or_else(|| response.result.get("id"))
        .and_then(Value::as_str)
        .map(|value| truncate_clean_text(value, 128));
    let foundry_bundle_state = response
        .result
        .get("bundleState")
        .and_then(Value::as_str)
        .map(|value| truncate_clean_text(value, 64));

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_proposal_foundry_bundle_evaluated",
            "eval_evolve_proposal",
            Some(proposal.id),
            json!({
                "subject": principal.subject_id,
                "proposal_id": proposal.id,
                "dataset_id": proposal.dataset_id,
                "baseline_eval_run_id": baseline.id,
                "candidate_eval_run_id": candidate.id,
                "mcp_server_id": server.id,
                "mcp_server_name": server.name,
                "bundle_digest": bundle_digest,
                "policy": policy,
                "evaluator_kind": FOUNDRY_EVALUATOR_KIND_AGENT_EVAL,
                "eval_suite_digest": eval_suite_digest,
                "passed": passed,
                "pinned_ontology": pinned_ontology,
                "pinned_organization_id": pinned_organization_id,
                "foundry_evaluation_id": foundry_evaluation_id,
                "foundry_bundle_state": foundry_bundle_state,
            }),
        ))
        .await?;

    Ok(FoundryBundleEvaluationReceipt {
        proposal_id: proposal.id,
        dataset_id: proposal.dataset_id,
        baseline_eval_run_id: baseline.id,
        candidate_eval_run_id: candidate.id,
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        tool_name: FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION.to_string(),
        bundle_digest,
        policy,
        evaluator_kind: FOUNDRY_EVALUATOR_KIND_AGENT_EVAL.to_string(),
        eval_suite_digest,
        passed,
        checks,
        pinned_ontology,
        pinned_organization_id,
        foundry_response: response.result,
        recorded_at,
    })
}

pub(crate) async fn semantic_source_owner_scope(
    state: &AppState,
    source: &SemanticSource,
) -> Result<SemanticSourceOwnerScope, AppError> {
    let (Some(owner_type), Some(owner_id)) = (source.owner_type.as_deref(), source.owner_id) else {
        return Ok(SemanticSourceOwnerScope::default());
    };
    match owner_type.trim().to_ascii_lowercase().as_str() {
        "team" => Ok(SemanticSourceOwnerScope {
            team_id: Some(owner_id),
            project_id: None,
        }),
        "project" => {
            let project = state.get_project(owner_id).await?;
            Ok(SemanticSourceOwnerScope {
                team_id: Some(project.team_id),
                project_id: Some(project.id),
            })
        }
        "agent" => {
            let agent = state.get_agent(owner_id).await?;
            Ok(SemanticSourceOwnerScope {
                team_id: agent.team_id,
                project_id: agent.project_id,
            })
        }
        "session" => {
            let session = state.get_session(owner_id).await?;
            let agent = state.get_agent(session.agent_id).await?;
            Ok(SemanticSourceOwnerScope {
                team_id: agent.team_id,
                project_id: agent.project_id,
            })
        }
        "work_item" => {
            let work_item = state.get_work_item(owner_id).await?;
            Ok(SemanticSourceOwnerScope {
                team_id: work_item.team_id,
                project_id: work_item.project_id,
            })
        }
        "workflow_pack_installation" => Ok(SemanticSourceOwnerScope::default()),
        _ => Err(AppError::forbidden(
            "semantic source has an unsupported owner_type for Foundry sync",
        )),
    }
}

pub(crate) fn resolve_sync_foundry_mcp_server_id(
    source: &SemanticSource,
    requested_server_id: Option<Uuid>,
) -> Result<Uuid, AppError> {
    let bound_server_id = match source.metadata.get("mcp_server_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) => {
            let parsed = Uuid::parse_str(raw.trim()).map_err(|_| {
                AppError::bad_request("semantic source metadata.mcp_server_id must be a valid UUID")
            })?;
            Some(parsed)
        }
        Some(_) => {
            return Err(AppError::bad_request(
                "semantic source metadata.mcp_server_id must be a UUID string",
            ));
        }
    };
    match (bound_server_id, requested_server_id) {
        (Some(bound), Some(requested)) if bound != requested => Err(AppError::bad_request(
            "mcp_server_id does not match semantic source metadata.mcp_server_id",
        )),
        (Some(bound), _) => Ok(bound),
        (None, Some(requested)) => Ok(requested),
        (None, None) => Err(AppError::bad_request(
            "mcp_server_id is required when semantic source metadata.mcp_server_id is not set",
        )),
    }
}

fn validate_foundry_where_clause(value: &Value) -> Result<Option<Map<String, Value>>, AppError> {
    let Some(map) = value.as_object() else {
        return Err(AppError::bad_request(
            "where must be a JSON object mapping property names to scalar values",
        ));
    };
    if map.is_empty() {
        return Ok(None);
    }
    if map.len() > MAX_FOUNDRY_WHERE_KEYS {
        return Err(AppError::bad_request(format!(
            "where cannot exceed {MAX_FOUNDRY_WHERE_KEYS} keys"
        )));
    }
    if serde_json::to_vec(value)?.len() > MAX_FOUNDRY_FILTER_BYTES {
        return Err(AppError::bad_request(format!(
            "where cannot exceed {MAX_FOUNDRY_FILTER_BYTES} bytes"
        )));
    }
    let mut normalized = Map::new();
    for (key, val) in map {
        let key = validate_foundry_bounded_text(key, "where key", 120)?;
        if !matches!(
            val,
            Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null
        ) {
            return Err(AppError::bad_request(format!(
                "where.{key} must be a string, number, boolean, or null"
            )));
        }
        normalized.insert(key, val.clone());
    }
    Ok(Some(normalized))
}

fn validate_foundry_select(select: &[String]) -> Result<Vec<String>, AppError> {
    if select.len() > MAX_FOUNDRY_SELECT_FIELDS {
        return Err(AppError::bad_request(format!(
            "select cannot exceed {MAX_FOUNDRY_SELECT_FIELDS} property paths"
        )));
    }
    let mut seen = BTreeSet::new();
    let mut normalized = Vec::with_capacity(select.len());
    for field in select {
        let field = validate_foundry_bounded_text(field, "select field", 120)?;
        if seen.insert(field.clone()) {
            normalized.push(field);
        }
    }
    Ok(normalized)
}

fn extract_property_string(properties: &Map<String, Value>, key: &str) -> Option<String> {
    match properties.get(key) {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::Bool(b)) => Some(b.to_string()),
        _ => None,
    }
}

fn merge_and_validate_projection_semantic_scopes_shape(
    source: &SemanticSource,
    request_scopes: Option<&Value>,
) -> Result<Map<String, Value>, AppError> {
    let mut defaults = Map::new();
    if let Some(default_scopes) = source.metadata.get("default_semantic_scopes")
        && !default_scopes.is_null()
    {
        let Some(obj) = default_scopes.as_object() else {
            return Err(AppError::bad_request(
                "semantic source metadata.default_semantic_scopes must be a JSON object",
            ));
        };
        for (k, v) in obj {
            let key = validate_foundry_bounded_text(k, "default_semantic_scopes key", 120)?;
            let raw = v.as_str().ok_or_else(|| {
                AppError::bad_request(format!(
                    "default_semantic_scopes.{key} must be a non-empty string"
                ))
            })?;
            let val =
                validate_foundry_bounded_text(raw, &format!("default_semantic_scopes.{key}"), 200)?;
            defaults.insert(key, Value::String(val));
        }
    }

    let mut merged = defaults.clone();
    if let Some(override_scopes) = request_scopes
        && !override_scopes.is_null()
    {
        let Some(obj) = override_scopes.as_object() else {
            return Err(AppError::bad_request(
                "semantic_scopes must be a JSON object",
            ));
        };
        for (k, v) in obj {
            let key = validate_foundry_bounded_text(k, "semantic_scopes key", 120)?;
            let raw = v.as_str().ok_or_else(|| {
                AppError::bad_request(format!("semantic_scopes.{key} must be a non-empty string"))
            })?;
            let val = validate_foundry_bounded_text(raw, &format!("semantic_scopes.{key}"), 200)?;
            // Never permit callers to weaken or alter ownership scope keys pinned in default_semantic_scopes.
            if OWNERSHIP_SCOPE_KEYS.contains(&key.as_str())
                && let Some(default_val) = defaults.get(&key).and_then(Value::as_str)
                && default_val != val
            {
                return Err(AppError::forbidden(format!(
                    "semantic_scopes.{key} cannot override ownership scope pinned in default_semantic_scopes"
                )));
            }
            merged.insert(key, Value::String(val));
        }
    }
    Ok(merged)
}

async fn validate_every_ownership_scope_key(
    state: &AppState,
    merged: &Map<String, Value>,
    owner_scope: SemanticSourceOwnerScope,
    server_team_id: Uuid,
) -> Result<(), AppError> {
    let expected_team_id = owner_scope.team_id.unwrap_or(server_team_id);

    for (key, value) in merged {
        let val = value.as_str().unwrap_or_default();
        match key.as_str() {
            "team_id" => {
                let parsed = Uuid::parse_str(val).map_err(|_| {
                    AppError::bad_request("semantic_scopes.team_id must be a valid UUID")
                })?;
                if parsed != expected_team_id {
                    return Err(AppError::forbidden(
                        "semantic_scopes.team_id does not match authorized team scope",
                    ));
                }
            }
            "team_scope" | "team_slug" => {
                let team = find_team_by_scope_label(state, val).await?;
                if team.map(|t| t.id) != Some(expected_team_id) {
                    return Err(AppError::forbidden(format!(
                        "semantic_scopes.{key} does not match authorized team scope"
                    )));
                }
            }
            "project_id" => {
                let parsed = Uuid::parse_str(val).map_err(|_| {
                    AppError::bad_request("semantic_scopes.project_id must be a valid UUID")
                })?;
                let project = match state.get_project(parsed).await {
                    Ok(project) => project,
                    Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => {
                        return Err(AppError::forbidden(
                            "semantic_scopes.project_id does not match authorized project scope",
                        ));
                    }
                    Err(err) => return Err(err),
                };
                if project.team_id != expected_team_id
                    || owner_scope
                        .project_id
                        .is_some_and(|expected_proj| expected_proj != project.id)
                {
                    return Err(AppError::forbidden(
                        "semantic_scopes.project_id does not match authorized project scope",
                    ));
                }
            }
            "project_scope" | "project_slug" => {
                let Some(project) = find_project_by_scope_label(state, val).await? else {
                    return Err(AppError::forbidden(format!(
                        "semantic_scopes.{key} does not match authorized project scope"
                    )));
                };
                if project.team_id != expected_team_id
                    || owner_scope
                        .project_id
                        .is_some_and(|expected_proj| expected_proj != project.id)
                {
                    return Err(AppError::forbidden(format!(
                        "semantic_scopes.{key} does not match authorized project scope"
                    )));
                }
            }
            "agent_id" => {
                let parsed = Uuid::parse_str(val).map_err(|_| {
                    AppError::bad_request("semantic_scopes.agent_id must be a valid UUID")
                })?;
                let agent = match state.get_agent(parsed).await {
                    Ok(agent) => agent,
                    Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => {
                        return Err(AppError::forbidden(
                            "semantic_scopes.agent_id does not match authorized team/project scope",
                        ));
                    }
                    Err(err) => return Err(err),
                };
                if agent.team_id != Some(expected_team_id)
                    || owner_scope
                        .project_id
                        .is_some_and(|expected_proj| agent.project_id != Some(expected_proj))
                {
                    return Err(AppError::forbidden(
                        "semantic_scopes.agent_id does not match authorized team/project scope",
                    ));
                }
            }
            "session_id" => {
                let parsed = Uuid::parse_str(val).map_err(|_| {
                    AppError::bad_request("semantic_scopes.session_id must be a valid UUID")
                })?;
                let session = match state.get_session(parsed).await {
                    Ok(session) => session,
                    Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => {
                        return Err(AppError::forbidden(
                            "semantic_scopes.session_id does not match authorized team/project scope",
                        ));
                    }
                    Err(err) => return Err(err),
                };
                let agent = match state.get_agent(session.agent_id).await {
                    Ok(agent) => agent,
                    Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => {
                        return Err(AppError::forbidden(
                            "semantic_scopes.session_id does not match authorized team/project scope",
                        ));
                    }
                    Err(err) => return Err(err),
                };
                if agent.team_id != Some(expected_team_id)
                    || owner_scope
                        .project_id
                        .is_some_and(|expected_proj| agent.project_id != Some(expected_proj))
                {
                    return Err(AppError::forbidden(
                        "semantic_scopes.session_id does not match authorized team/project scope",
                    ));
                }
            }
            "work_item_id" => {
                let parsed = Uuid::parse_str(val).map_err(|_| {
                    AppError::bad_request("semantic_scopes.work_item_id must be a valid UUID")
                })?;
                let work_item = match state.get_work_item(parsed).await {
                    Ok(work_item) => work_item,
                    Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => {
                        return Err(AppError::forbidden(
                            "semantic_scopes.work_item_id does not match authorized team/project scope",
                        ));
                    }
                    Err(err) => return Err(err),
                };
                if work_item.team_id != Some(expected_team_id)
                    || owner_scope
                        .project_id
                        .is_some_and(|expected_proj| work_item.project_id != Some(expected_proj))
                {
                    return Err(AppError::forbidden(
                        "semantic_scopes.work_item_id does not match authorized team/project scope",
                    ));
                }
            }
            "session_scope" | "agent_scope" | "work_item_scope" => {
                return Err(AppError::forbidden(format!(
                    "semantic_scopes.{key} is not permitted for Foundry projection sync"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn extract_foundry_revision(
    obj: &Map<String, Value>,
    properties_map: &Map<String, Value>,
) -> Result<(Value, String), AppError> {
    let candidate = obj
        .get("revision")
        .or_else(|| obj.get("_revision"))
        .or_else(|| obj.get("version"))
        .or_else(|| properties_map.get("_revision"))
        .or_else(|| properties_map.get("version"));
    match candidate {
        Some(Value::Number(num)) => {
            if let Some(rev) = num.as_u64() {
                Ok((json!(rev), rev.to_string()))
            } else {
                Err(AppError::bad_gateway(
                    "MDN Foundry query_ontology item revision must be a non-negative integer or string",
                ))
            }
        }
        Some(Value::String(raw)) => {
            let rev = validate_foundry_bounded_text(raw, "revision", MAX_FOUNDRY_NAME_LEN)
                .map_err(|err| {
                    AppError::bad_gateway(format!("invalid MDN Foundry {}", err.message))
                })?;
            Ok((json!(rev), rev))
        }
        _ => Err(AppError::bad_gateway(
            "MDN Foundry query_ontology item missing integer revision",
        )),
    }
}

fn extract_foundry_release_hint(obj: &Map<String, Value>) -> Result<Option<String>, AppError> {
    for key in ["ontologyRelease", "releaseId", "release"] {
        match obj.get(key) {
            None | Some(Value::Null) => continue,
            Some(Value::String(raw)) if raw.trim().is_empty() => continue,
            Some(Value::String(raw)) => {
                let rel = validate_foundry_bounded_text(raw, key, MAX_FOUNDRY_NAME_LEN).map_err(
                    |err| AppError::bad_gateway(format!("invalid MDN Foundry {}", err.message)),
                )?;
                return Ok(Some(rel));
            }
            Some(_) => {
                return Err(AppError::bad_gateway(format!(
                    "MDN Foundry {key} must be a string when present"
                )));
            }
        }
    }
    Ok(None)
}

fn resolve_foundry_sync_max_staleness_secs(
    source: &SemanticSource,
    requested: Option<u64>,
) -> Result<u64, AppError> {
    let raw = if let Some(secs) = requested {
        secs
    } else if let Some(val) = source.freshness.get("max_staleness_secs")
        && !val.is_null()
    {
        val.as_u64().ok_or_else(|| {
            AppError::bad_request(
                "semantic source freshness.max_staleness_secs must be a positive integer",
            )
        })?
    } else if let Some(val) = source.metadata.get("max_staleness_secs")
        && !val.is_null()
    {
        val.as_u64().ok_or_else(|| {
            AppError::bad_request(
                "semantic source metadata.max_staleness_secs must be a positive integer",
            )
        })?
    } else {
        DEFAULT_FOUNDRY_MAX_STALENESS_SECS
    };
    if !(1..=MAX_FOUNDRY_MAX_STALENESS_SECS).contains(&raw) {
        return Err(AppError::bad_request(format!(
            "max_staleness_secs must be between 1 and {MAX_FOUNDRY_MAX_STALENESS_SECS}"
        )));
    }
    Ok(raw)
}

fn parse_foundry_object_data(
    item: &Value,
    server_id: Uuid,
    ontology_tag: &str,
    title_property: Option<&str>,
    summary_property: Option<&str>,
) -> Result<ProjectedFoundryObject, AppError> {
    let Some(obj) = item.as_object() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry query_ontology item must be a JSON object",
        ));
    };
    let Some(obj_ref) = obj.get("ref").and_then(Value::as_object) else {
        return Err(AppError::bad_gateway(
            "MDN Foundry query_ontology item missing ref object",
        ));
    };
    let raw_ref_type = obj_ref
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::bad_gateway("MDN Foundry query_ontology item missing ref.type"))?;
    let ref_type = validate_foundry_ontology_name(raw_ref_type, "ref.type")
        .map_err(|err| AppError::bad_gateway(format!("invalid MDN Foundry {}", err.message)))?;
    let raw_ref_id = obj_ref
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::bad_gateway("MDN Foundry query_ontology item missing ref.id"))?;
    let ref_id = validate_foundry_bounded_text(raw_ref_id, "ref.id", MAX_FOUNDRY_OBJECT_ID_LEN)
        .map_err(|err| AppError::bad_gateway(format!("invalid MDN Foundry {}", err.message)))?;
    let properties_value = obj.get("properties").ok_or_else(|| {
        AppError::bad_gateway("MDN Foundry query_ontology item missing properties object")
    })?;
    let Some(properties_map) = properties_value.as_object() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry query_ontology item properties must be a JSON object",
        ));
    };
    let (revision_value, source_revision) = extract_foundry_revision(obj, properties_map)?;
    let item_release_id = extract_foundry_release_hint(obj)?;
    let properties_bytes = serde_json::to_vec(properties_value)
        .map_err(|_| AppError::bad_gateway("failed to encode MDN Foundry item properties"))?
        .len();
    if properties_bytes > MAX_FOUNDRY_OBJECT_PROPERTIES_BYTES {
        return Err(AppError::bad_gateway(format!(
            "MDN Foundry query_ontology item properties exceed {MAX_FOUNDRY_OBJECT_PROPERTIES_BYTES} bytes"
        )));
    }

    let title_raw = title_property
        .and_then(|key| extract_property_string(properties_map, key))
        .or_else(|| extract_property_string(properties_map, "name"))
        .or_else(|| extract_property_string(properties_map, "title"))
        .or_else(|| extract_property_string(properties_map, "label"))
        .unwrap_or_else(|| format!("{ref_type} {ref_id}"));
    let title = truncate_clean_text(&title_raw, MAX_PROJECTED_TITLE_CHARS);
    let title = if title.is_empty() {
        format!("{ref_type} {ref_id}")
    } else {
        title
    };

    let summary_raw = summary_property
        .and_then(|key| extract_property_string(properties_map, key))
        .or_else(|| extract_property_string(properties_map, "summary"))
        .or_else(|| extract_property_string(properties_map, "description"))
        .unwrap_or_else(|| format!("MDN Foundry {ref_type} {ref_id} (revision {source_revision})"));
    let summary = truncate_clean_text(&summary_raw, MAX_PROJECTED_SUMMARY_CHARS);
    let summary = if summary.is_empty() {
        format!("MDN Foundry {ref_type} {ref_id} (revision {source_revision})")
    } else {
        summary
    };

    let object_key = format!("foundry:{server_id}:{ontology_tag}:{ref_type}:{ref_id}");
    let source_uri = format!("foundry://{ontology_tag}/{ref_type}/{ref_id}");

    Ok(ProjectedFoundryObject {
        object_key,
        ref_type,
        ref_id,
        revision_value,
        source_revision,
        item_release_id,
        properties: properties_value.clone(),
        properties_bytes,
        title,
        summary,
        source_uri,
    })
}

pub(crate) async fn sync_semantic_source_from_foundry(
    state: &AppState,
    principal: &Principal,
    source: &SemanticSource,
    owner_scope: SemanticSourceOwnerScope,
    server: &McpServerRecord,
    input: SyncFoundrySemanticSourceRequest,
) -> Result<SyncFoundrySemanticSourceResult, AppError> {
    if source.status == "archived" || source.archived_at.is_some() {
        return Err(AppError::bad_request(
            "archived semantic source cannot be synced from MDN Foundry",
        ));
    }
    if source.source_type != "mcp_source" {
        return Err(AppError::bad_request(
            "only semantic sources with source_type 'mcp_source' can sync from MDN Foundry",
        ));
    }
    let object_type = validate_foundry_ontology_name(&input.object_type, "object_type")?;
    let where_clause = input
        .where_clause
        .as_ref()
        .map(validate_foundry_where_clause)
        .transpose()?
        .flatten();
    if let Some(filter) = input.filter.as_ref() {
        if !filter.is_object() {
            return Err(AppError::bad_request("filter must be a JSON object"));
        }
        if serde_json::to_vec(filter)?.len() > MAX_FOUNDRY_FILTER_BYTES {
            return Err(AppError::bad_request(format!(
                "filter cannot exceed {MAX_FOUNDRY_FILTER_BYTES} bytes"
            )));
        }
    }
    let select = input
        .select
        .as_deref()
        .map(validate_foundry_select)
        .transpose()?;
    let limit_per_page = input
        .limit_per_page
        .unwrap_or(DEFAULT_FOUNDRY_LIMIT_PER_PAGE);
    if !(1..=MAX_FOUNDRY_LIMIT_PER_PAGE).contains(&limit_per_page) {
        return Err(AppError::bad_request(format!(
            "limit_per_page must be between 1 and {MAX_FOUNDRY_LIMIT_PER_PAGE}"
        )));
    }
    let max_pages = input.max_pages.unwrap_or(DEFAULT_FOUNDRY_SYNC_PAGES);
    if !(1..=MAX_FOUNDRY_SYNC_PAGES).contains(&max_pages) {
        return Err(AppError::bad_request(format!(
            "max_pages must be between 1 and {MAX_FOUNDRY_SYNC_PAGES}"
        )));
    }
    let max_objects = input.max_objects.unwrap_or(DEFAULT_FOUNDRY_SYNC_OBJECTS);
    if !(1..=MAX_FOUNDRY_SYNC_OBJECTS).contains(&max_objects) {
        return Err(AppError::bad_request(format!(
            "max_objects must be between 1 and {MAX_FOUNDRY_SYNC_OBJECTS}"
        )));
    }
    let semantic_object_type = normalize_semantic_object_type(
        input
            .semantic_object_type
            .as_deref()
            .unwrap_or("business_object"),
    )?;
    let title_property = input
        .title_property
        .as_deref()
        .map(|value| validate_foundry_bounded_text(value, "title_property", 120))
        .transpose()?;
    let summary_property = input
        .summary_property
        .as_deref()
        .map(|value| validate_foundry_bounded_text(value, "summary_property", 120))
        .transpose()?;
    let max_staleness_secs =
        resolve_foundry_sync_max_staleness_secs(source, input.max_staleness_secs)?;
    let requested_release_id = input
        .release_id
        .as_deref()
        .map(|value| validate_foundry_bounded_text(value, "release_id", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;
    let pre_sync_now = Utc::now();
    if let Some(explicit_valid_until) = input.valid_until
        && explicit_valid_until <= pre_sync_now
    {
        return Err(AppError::bad_request("valid_until must be in the future"));
    }

    let merged_scopes_map = merge_and_validate_projection_semantic_scopes_shape(
        source,
        input.semantic_scopes.as_ref(),
    )?;
    validate_every_ownership_scope_key(state, &merged_scopes_map, owner_scope, server.team_id)
        .await?;
    let semantic_scopes = Value::Object(merged_scopes_map);

    let server_cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_QUERY_ONTOLOGY)?;
    let pinned_ontology = server_cfg.pinned_ontology.clone();
    let endpoint_label = server_cfg.endpoint.clone();
    let ontology_tag = pinned_ontology.as_deref().unwrap_or("default");

    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };

    // Fail closed on scope pinning before opening an external MCP session.
    if server_cfg.pinned_organization_id.is_some() {
        return Err(AppError::forbidden(
            "MCP tool 'query_ontology' does not support wire-level pinned_organization_id enforcement (only ontology_* service tools enforce _organization)",
        ));
    }

    let max_inspected_items =
        (max_pages as usize).saturating_mul(MAX_FOUNDRY_LIMIT_PER_PAGE as usize);
    let mut mcp_session = StreamableHttpMcpSession::open(
        server_cfg,
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;

    let mut collected: Vec<ProjectedFoundryObject> = Vec::new();
    let mut seen_keys_lower: HashSet<String> = HashSet::new();
    let mut seen_cursors: HashSet<String> = HashSet::new();
    let mut cursor: Option<String> = None;
    let mut pages_fetched: u32 = 0;
    let mut has_more = false;
    let mut next_cursor: Option<String> = None;
    let mut total_properties_bytes: usize = 0;
    let mut total_inspected_items: usize = 0;
    let mut page_release_id: Option<String> = None;

    let fetch_result: Result<(), AppError> = async {
        for page in 0..max_pages {
            let remaining = max_objects.saturating_sub(collected.len());
            if remaining == 0 {
                has_more = cursor.is_some();
                next_cursor = cursor.clone();
                break;
            }
            let page_limit = limit_per_page.min(remaining as u32);
            let mut query = Map::new();
            query.insert("type".to_string(), json!(object_type));
            query.insert("limit".to_string(), json!(page_limit));
            if let Some(ref where_map) = where_clause {
                query.insert("where".to_string(), Value::Object(where_map.clone()));
            }
            if let Some(ref filter) = input.filter {
                query.insert("filter".to_string(), filter.clone());
            }
            if let Some(ref fields) = select {
                query.insert("select".to_string(), json!(fields));
            }
            if let Some(ref cur) = cursor {
                query.insert("cursor".to_string(), json!(cur));
            }

            let response = mcp_session
                .call_tool(
                    FOUNDRY_TOOL_QUERY_ONTOLOGY,
                    &json!({ "query": Value::Object(query) }),
                    &crate::mcp_identity::McpIdentity::Service(bearer_token),
                    &trace,
                )
                .await?;
            pages_fetched = page + 1;

            let Some(resp_obj) = response.result.as_object() else {
                return Err(AppError::bad_gateway(
                    "MDN Foundry query_ontology returned a non-object response",
                ));
            };
            if resp_obj.get("degraded").and_then(Value::as_bool) == Some(true) {
                let code = resp_obj
                    .get("error_code")
                    .or_else(|| resp_obj.get("reason"))
                    .and_then(Value::as_str)
                    .unwrap_or("OBJECT_SET_LIMIT_EXCEEDED");
                let hint = resp_obj
                    .get("narrowing_hint")
                    .and_then(Value::as_str)
                    .unwrap_or(
                        "narrow the sync query with filter/where predicates or a smaller limit_per_page",
                    );
                return Err(AppError::conflict(format!(
                    "MDN Foundry semantic-source sync rejected degraded query_ontology response ({code}); {hint}"
                ))
                .with_known_execution_outcome()
                .with_error_code(code));
            }
            if let Some(rel) = extract_foundry_release_hint(resp_obj)? {
                page_release_id = Some(rel);
            }
            let Some(items) = resp_obj.get("items").and_then(Value::as_array) else {
                return Err(AppError::bad_gateway(
                    "MDN Foundry query_ontology response missing items array",
                ));
            };

            let mut hit_object_cap = false;
            for item in items {
                total_inspected_items = total_inspected_items.saturating_add(1);
                if total_inspected_items > max_inspected_items {
                    return Err(AppError::bad_gateway(format!(
                        "MDN Foundry query_ontology exceeded maximum inspected items ({max_inspected_items})"
                    )));
                }
                let parsed = parse_foundry_object_data(
                    item,
                    server.id,
                    ontology_tag,
                    title_property.as_deref(),
                    summary_property.as_deref(),
                )?;
                let key_lower = parsed.object_key.to_lowercase();
                if seen_keys_lower.contains(&key_lower) {
                    continue;
                }
                if collected.len() >= max_objects {
                    hit_object_cap = true;
                    break;
                }
                total_properties_bytes =
                    total_properties_bytes.saturating_add(parsed.properties_bytes);
                if total_properties_bytes > MAX_FOUNDRY_SYNC_TOTAL_PROPERTIES_BYTES {
                    return Err(AppError::bad_gateway(format!(
                        "MDN Foundry query_ontology aggregate properties exceed {MAX_FOUNDRY_SYNC_TOTAL_PROPERTIES_BYTES} bytes"
                    )));
                }
                seen_keys_lower.insert(key_lower);
                collected.push(parsed);
            }

            let non_null_cursor_values: Vec<&Value> = ["cursor", "nextCursor", "next_cursor"]
                .iter()
                .filter_map(|key| resp_obj.get(*key).filter(|v| !v.is_null()))
                .collect();
            let raw_page_cursor = non_null_cursor_values
                .iter()
                .copied()
                .find(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
                .or_else(|| non_null_cursor_values.first().copied());
            let page_cursor = match raw_page_cursor {
                None => None,
                Some(Value::String(raw)) => {
                    if raw.trim().is_empty()
                        || raw.len() > MAX_FOUNDRY_CURSOR_BYTES
                        || raw.chars().any(char::is_control)
                    {
                        return Err(AppError::bad_gateway(
                            "MDN Foundry query_ontology returned an invalid pagination cursor",
                        ));
                    }
                    if !seen_cursors.insert(raw.clone()) {
                        return Err(AppError::bad_gateway(
                            "MDN Foundry query_ontology returned a duplicate pagination cursor",
                        ));
                    }
                    Some(raw.clone())
                }
                Some(_) => {
                    return Err(AppError::bad_gateway(
                        "MDN Foundry query_ontology returned a non-string pagination cursor",
                    ));
                }
            };

            let response_truncated = crate::foundry_error::any_true_bool_alias(
                resp_obj,
                &["truncated", "hasMore", "has_more"],
            );

            if hit_object_cap {
                // Mid-page truncation dropped items before page_cursor; do not emit a misleading cursor.
                has_more = true;
                next_cursor = None;
                break;
            }
            if let Some(next) = page_cursor {
                if page + 1 >= max_pages || collected.len() >= max_objects {
                    has_more = true;
                    next_cursor = Some(next);
                    break;
                }
                cursor = Some(next);
            } else if response_truncated {
                // Upstream reported a truncated/incomplete page without a continuation cursor;
                // preserve `has_more = true` so `mark_missing_stale` never marks missing projections stale.
                has_more = true;
                next_cursor = None;
                break;
            } else {
                has_more = false;
                next_cursor = None;
                break;
            }
        }
        Ok(())
    }
    .await;

    mcp_session
        .teardown(
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await;
    fetch_result?;

    if has_more || next_cursor.is_some() {
        return Err(AppError::conflict(
            "MDN Foundry semantic-source sync aborted: query_ontology pagination was incomplete or truncated before all pages were consumed; narrow the filter/where predicate or increase max_pages/max_objects before persisting freshness",
        )
        .with_known_execution_outcome()
        .with_error_code("TRUNCATED_SYNC_RESULT"));
    }

    let query_fingerprint_input = json!({
        "mcp_server_id": server.id,
        "pinned_ontology": pinned_ontology,
        "object_type": object_type,
        "where": where_clause,
        "filter": input.filter,
    });
    let query_fingerprint = Sha256::digest(query_fingerprint_input.to_string().as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    let synced_at = Utc::now();
    let valid_until = match input.valid_until {
        Some(explicit) if explicit > synced_at => explicit,
        Some(_) => {
            return Err(AppError::bad_request(
                "valid_until must be later than the sync timestamp",
            ));
        }
        None => synced_at + ChronoDuration::seconds(max_staleness_secs as i64),
    };
    let source_release_fallback = requested_release_id
        .clone()
        .or_else(|| page_release_id.clone())
        .or_else(|| {
            source
                .freshness
                .get("release_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToString::to_string)
        })
        .or_else(|| {
            source
                .provenance
                .get("release_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToString::to_string)
        });
    let observed_at_str = synced_at.to_rfc3339();
    let valid_until_str = valid_until.to_rfc3339();
    let upsert_items: Vec<FoundrySyncObjectUpsert> = collected
        .into_iter()
        .map(|item| {
            let effective_item_release = requested_release_id
                .clone()
                .or(item.item_release_id)
                .or_else(|| source_release_fallback.clone());
            let content = json!({
                "foundry_ref": {
                    "type": item.ref_type,
                    "id": item.ref_id,
                },
                "revision": item.revision_value,
                "properties": item.properties,
            });
            let provenance = json!({
                "projection": FOUNDRY_PROJECTION_KIND,
                "mcp_server_id": server.id,
                "mcp_server_name": server.name,
                "endpoint": endpoint_label,
                "pinned_ontology": pinned_ontology,
                "foundry_query_object_type": object_type,
                "foundry_query_fingerprint": query_fingerprint,
                "foundry_object_type": item.ref_type,
                "foundry_object_id": item.ref_id,
                "foundry_revision": item.revision_value,
                "synced_at": synced_at,
                "observed_at": observed_at_str,
                "source_revision": item.source_revision,
                "release_id": effective_item_release,
                "max_staleness_secs": max_staleness_secs,
                "valid_until": valid_until_str,
            });
            FoundrySyncObjectUpsert {
                object_type: semantic_object_type.clone(),
                object_key: item.object_key,
                title: item.title,
                summary: item.summary,
                content,
                semantic_scopes: semantic_scopes.clone(),
                source_uri: item.source_uri,
                provenance,
            }
        })
        .collect();

    let mut source_provenance_updates = Map::new();
    source_provenance_updates.insert("projection".to_string(), json!(FOUNDRY_PROJECTION_KIND));
    source_provenance_updates.insert("mcp_server_id".to_string(), json!(server.id));
    source_provenance_updates.insert("mcp_server_name".to_string(), json!(server.name));
    source_provenance_updates.insert("endpoint".to_string(), json!(endpoint_label));
    source_provenance_updates.insert("pinned_ontology".to_string(), json!(pinned_ontology));
    source_provenance_updates.insert("last_synced_object_type".to_string(), json!(object_type));
    if let Some(ref rel) = source_release_fallback {
        source_provenance_updates.insert("release_id".to_string(), json!(rel));
    }

    let outcome = state
        .persist_foundry_semantic_sync(FoundrySyncPersistenceInput {
            source_id: source.id,
            items: upsert_items,
            mark_missing_stale_for_fingerprint: if input.mark_missing_stale == Some(true)
                && !has_more
            {
                Some((FOUNDRY_PROJECTION_KIND.to_string(), query_fingerprint))
            } else {
                None
            },
            pages_fetched,
            has_more,
            source_provenance_updates,
            synced_at,
            max_staleness_secs,
            valid_until,
            release_id: source_release_fallback.clone(),
            audit_subject: principal.subject_id.clone(),
            audit_mcp_server_id: server.id,
            audit_mcp_server_name: server.name.clone(),
            audit_foundry_object_type: object_type.clone(),
            audit_pinned_ontology: pinned_ontology.clone(),
        })
        .await?;

    Ok(SyncFoundrySemanticSourceResult {
        source: outcome.source,
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        tool_name: FOUNDRY_TOOL_QUERY_ONTOLOGY.to_string(),
        foundry_object_type: object_type,
        pinned_ontology,
        release_id: source_release_fallback,
        max_staleness_secs,
        valid_until,
        pages_fetched,
        created_count: outcome.created_count,
        updated_count: outcome.updated_count,
        marked_stale_count: outcome.marked_stale_count,
        has_more,
        next_cursor,
        objects: outcome.objects,
        synced_at,
    })
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct VerifyFoundryPreActionRequest {
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) session_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) context_packet_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) action_name: Option<String>,
    #[serde(default)]
    pub(crate) action_args: Option<Value>,
    #[serde(default)]
    pub(crate) dependency_object_ids: Vec<Uuid>,
    #[serde(default)]
    pub(crate) expected_source_revisions: Option<Value>,
    #[serde(default)]
    pub(crate) expected_release_id: Option<String>,
    #[serde(default)]
    pub(crate) verify_live_foundry: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryPreActionGateReceipt {
    pub(crate) status: String,
    pub(crate) passed: bool,
    pub(crate) boundary: String,
    pub(crate) action_name: Option<String>,
    pub(crate) session_id: Option<Uuid>,
    pub(crate) context_packet_id: Option<Uuid>,
    pub(crate) mcp_server_id: Option<Uuid>,
    pub(crate) evaluated_object_count: usize,
    pub(crate) live_verified_object_count: usize,
    pub(crate) blocked_object_count: usize,
    pub(crate) required_freshness: String,
    pub(crate) evaluated_objects: Vec<Value>,
    pub(crate) blockers: Vec<Value>,
    pub(crate) checked_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
struct ExpectedSourceRevisionSpec {
    selector: String,
    expected_revision: Option<String>,
    expected_release_id: Option<String>,
}

fn scalar_revision_to_string(value: &Value, label: &str) -> Result<String, AppError> {
    match value {
        Value::String(raw) => validate_foundry_bounded_text(raw, label, MAX_FOUNDRY_NAME_LEN),
        Value::Number(num) => {
            if let Some(n) = num.as_u64() {
                Ok(n.to_string())
            } else {
                Err(AppError::bad_request(format!(
                    "{label} must be a non-negative integer or string"
                )))
            }
        }
        _ => Err(AppError::bad_request(format!(
            "{label} must be a string or integer"
        ))),
    }
}

fn parse_expected_source_revisions(
    raw: Option<&Value>,
) -> Result<Vec<ExpectedSourceRevisionSpec>, AppError> {
    let Some(value) = raw.filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let Some(map) = value.as_object() else {
        return Err(AppError::bad_request(
            "expected_source_revisions must be a JSON object",
        ));
    };
    if map.len() > 100 {
        return Err(AppError::bad_request(
            "expected_source_revisions cannot exceed 100 entries",
        ));
    }
    let mut specs = Vec::with_capacity(map.len());
    for (selector_raw, entry) in map {
        let selector = validate_foundry_bounded_text(selector_raw, "dependency selector", 256)?;
        match entry {
            Value::String(_) | Value::Number(_) => {
                let rev = scalar_revision_to_string(entry, "expected_source_revisions value")?;
                specs.push(ExpectedSourceRevisionSpec {
                    selector,
                    expected_revision: Some(rev),
                    expected_release_id: None,
                });
            }
            Value::Object(obj) => {
                let expected_revision = obj
                    .get("source_revision")
                    .or_else(|| obj.get("revision"))
                    .or_else(|| obj.get("expected_revision"))
                    .filter(|v| !v.is_null())
                    .map(|v| {
                        scalar_revision_to_string(v, "expected_source_revisions.source_revision")
                    })
                    .transpose()?;
                let expected_release_id = obj
                    .get("release_id")
                    .or_else(|| obj.get("ontologyRelease"))
                    .filter(|v| !v.is_null())
                    .map(|v| {
                        v.as_str()
                            .ok_or_else(|| {
                                AppError::bad_request(
                                    "expected_source_revisions.release_id must be a string",
                                )
                            })
                            .and_then(|s| {
                                validate_foundry_bounded_text(
                                    s,
                                    "expected_source_revisions.release_id",
                                    MAX_FOUNDRY_NAME_LEN,
                                )
                            })
                    })
                    .transpose()?;
                if expected_revision.is_none() && expected_release_id.is_none() {
                    return Err(AppError::bad_request(
                        "expected_source_revisions object entry must specify source_revision or release_id",
                    ));
                }
                specs.push(ExpectedSourceRevisionSpec {
                    selector,
                    expected_revision,
                    expected_release_id,
                });
            }
            _ => {
                return Err(AppError::bad_request(
                    "expected_source_revisions values must be strings, integers, or objects",
                ));
            }
        }
    }
    Ok(specs)
}

fn provenance_source_revision(provenance: &Value) -> Option<String> {
    if let Some(raw) = provenance.get("source_revision") {
        match raw {
            Value::String(s) if !s.trim().is_empty() => return Some(s.trim().to_string()),
            Value::Number(n) => return n.as_u64().map(|v| v.to_string()),
            _ => {}
        }
    }
    if let Some(raw) = provenance.get("foundry_revision") {
        match raw {
            Value::String(s) if !s.trim().is_empty() => return Some(s.trim().to_string()),
            Value::Number(n) => return n.as_u64().map(|v| v.to_string()),
            _ => {}
        }
    }
    None
}

fn provenance_release_id(provenance: &Value) -> Option<String> {
    provenance
        .get("release_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn semantic_object_matches_selector(object: &SemanticObject, selector: &str) -> bool {
    if let Ok(parsed_id) = Uuid::parse_str(selector)
        && object.id == parsed_id
    {
        return true;
    }
    if object.object_key.eq_ignore_ascii_case(selector) {
        return true;
    }
    let foundry_type = object
        .provenance
        .get("foundry_object_type")
        .and_then(Value::as_str);
    let foundry_id = object
        .provenance
        .get("foundry_object_id")
        .and_then(Value::as_str);
    if let (Some(ft), Some(fid)) = (foundry_type, foundry_id) {
        if fid == selector {
            return true;
        }
        if format!("{ft}:{fid}").eq_ignore_ascii_case(selector) {
            return true;
        }
    }
    false
}

fn collect_foundry_action_scalar_tokens(value: &Value, out: &mut BTreeSet<String>) {
    match value {
        Value::String(raw) => {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && trimmed.len() <= MAX_FOUNDRY_OBJECT_ID_LEN {
                out.insert(trimmed.to_string());
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_foundry_action_scalar_tokens(item, out);
            }
        }
        Value::Object(map) => {
            if let (Some(t), Some(id)) = (
                map.get("type").and_then(Value::as_str),
                map.get("id").and_then(Value::as_str),
            ) {
                let t = t.trim();
                let id = id.trim();
                if !t.is_empty() && !id.is_empty() {
                    out.insert(format!("{t}:{id}"));
                    out.insert(id.to_string());
                }
            }
            for v in map.values() {
                collect_foundry_action_scalar_tokens(v, out);
            }
        }
        _ => {}
    }
}

fn is_dependency_semantic_relation(relation_type: &str) -> bool {
    matches!(
        relation_type.trim().to_ascii_lowercase().as_str(),
        "depends_on"
            | "requires"
            | "derived_from"
            | "based_on"
            | "references"
            | "quotes"
            | "governed_by"
            | "priced_by"
    )
}

/// A standalone request can supply a session for visibility and tracing.
/// Only a check attached to that session's tool call may act for its person.
#[derive(Clone, Copy)]
pub(crate) enum PreActionCaller<'a> {
    Standalone(&'a Principal),
    SessionTool,
}

async fn fetch_live_foundry_object_revision(
    state: &AppState,
    server: &McpServerRecord,
    foundry_object_type: &str,
    foundry_object_id: &str,
    session_id: Option<Uuid>,
    caller: PreActionCaller<'_>,
) -> Result<Option<(String, Option<String>)>, AppError> {
    let server_cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_QUERY_ONTOLOGY)?;
    if server_cfg.pinned_organization_id.is_some() {
        return Err(AppError::forbidden(
            "MCP tool 'query_ontology' does not support wire-level pinned_organization_id enforcement",
        ));
    }
    let ontology_tag = server_cfg
        .pinned_ontology
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let identity = match (caller, session_id) {
        (PreActionCaller::SessionTool, Some(id)) => {
            Box::pin(crate::mcp_identity::McpIdentity::for_session(
                state,
                id,
                None,
                &server_cfg,
                &secrets,
            ))
            .await?
        }
        _ => crate::mcp_identity::McpIdentity::Service(
            secrets
                .bearer_token
                .as_ref()
                .map(SecretValue::expose_for_provider_use),
        ),
    };
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id,
        tool_call_id: None,
    };
    let mut cursor: Option<String> = None;
    for _ in 0..4 {
        let mut query = Map::new();
        query.insert("type".to_string(), json!(foundry_object_type));
        query.insert("where".to_string(), json!({ "id": foundry_object_id }));
        query.insert("limit".to_string(), json!(50));
        if let Some(ref cur) = cursor {
            query.insert("cursor".to_string(), json!(cur));
        }
        let response = call_streamable_http_mcp_tool(
            server_cfg.clone(),
            FOUNDRY_TOOL_QUERY_ONTOLOGY,
            &json!({ "query": Value::Object(query) }),
            &identity,
            &trace,
        )
        .await?;
        let Some(resp_obj) = response.result.as_object() else {
            return Err(AppError::bad_gateway(
                "MDN Foundry query_ontology returned a non-object response",
            ));
        };
        if resp_obj.get("degraded").and_then(Value::as_bool) == Some(true) {
            let code = resp_obj
                .get("error_code")
                .or_else(|| resp_obj.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("OBJECT_SET_LIMIT_EXCEEDED");
            return Err(AppError::conflict(format!(
                "MDN Foundry live object revision check rejected degraded query_ontology response ({code})"
            ))
            .with_known_execution_outcome()
            .with_error_code(code));
        }
        let page_release = extract_foundry_release_hint(resp_obj)?;
        let Some(items) = resp_obj.get("items").and_then(Value::as_array) else {
            return Err(AppError::bad_gateway(
                "MDN Foundry query_ontology response missing items array",
            ));
        };
        for item in items {
            let parsed = parse_foundry_object_data(item, server.id, &ontology_tag, None, None)?;
            if parsed.ref_type == foundry_object_type && parsed.ref_id == foundry_object_id {
                return Ok(Some((
                    parsed.source_revision,
                    parsed.item_release_id.or(page_release),
                )));
            }
        }
        let next_page_cursor = crate::foundry_error::first_non_empty_string_alias(
            resp_obj,
            &["cursor", "nextCursor", "next_cursor"],
        );
        let page_truncated = crate::foundry_error::any_true_bool_alias(
            resp_obj,
            &["truncated", "hasMore", "has_more"],
        );
        if let Some(next) = next_page_cursor {
            cursor = Some(next.to_string());
        } else if page_truncated {
            return Err(AppError::conflict(
                "MDN Foundry live object revision check received truncated query_ontology response without continuation cursor",
            )
            .with_known_execution_outcome()
            .with_error_code("TRUNCATED_SYNC_RESULT"));
        } else {
            return Ok(None);
        }
    }
    Err(AppError::conflict(
        "MDN Foundry live object revision check exhausted bounded pagination before matching object",
    )
    .with_known_execution_outcome()
    .with_error_code("TRUNCATED_SYNC_RESULT"))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn evaluate_foundry_pre_action_gate(
    state: &AppState,
    session_id: Option<Uuid>,
    agent: Option<&Agent>,
    context_packet: Option<&ContextPacket>,
    mcp_server: Option<&McpServerRecord>,
    action_name: Option<&str>,
    action_args: Option<&Value>,
    dependency_object_ids: &[Uuid],
    expected_source_revisions: Option<&Value>,
    expected_release_id: Option<&str>,
    verify_live_foundry: Option<bool>,
    caller: PreActionCaller<'_>,
) -> Result<FoundryPreActionGateReceipt, AppError> {
    let checked_at = Utc::now();
    let expected_specs = parse_expected_source_revisions(expected_source_revisions)?;
    let expected_release_id = expected_release_id
        .map(|raw| validate_foundry_bounded_text(raw, "expected_release_id", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;

    let source_scopes = crate::semantic_source_scope_cache(state).await?;
    let all_objects = state.list_semantic_objects().await?;
    let mut visible_objects: HashMap<Uuid, SemanticObject> = HashMap::new();
    for obj in all_objects.into_iter().filter(|o| o.status == "active") {
        let allowed = if let (Some(sess_id), Some(ag)) = (session_id, agent) {
            crate::semantic_fields_visible_to_session_agent(
                state,
                obj.source_id,
                &obj.semantic_scopes,
                Some(&source_scopes),
                sess_id,
                ag.team_id,
                ag.project_id,
            )
            .await?
        } else if let PreActionCaller::Standalone(principal) = caller {
            if let Some(source_id) = obj.source_id {
                if let Some(scope) = source_scopes.get(&source_id) {
                    crate::scope_visible_to_principal(state, principal, scope.clone())
                        .await
                        .unwrap_or(false)
                } else {
                    false
                }
            } else if let Some(team_str) =
                obj.semantic_scopes.get("team_id").and_then(Value::as_str)
                && let Ok(team_id) = Uuid::parse_str(team_str)
            {
                let proj_id = obj
                    .semantic_scopes
                    .get("project_id")
                    .and_then(Value::as_str)
                    .and_then(|s| Uuid::parse_str(s).ok());
                crate::scope_visible_to_principal(
                    state,
                    principal,
                    crate::ResourceScope::TeamProject {
                        team_id: Some(team_id),
                        project_id: proj_id,
                    },
                )
                .await
                .unwrap_or(false)
            } else {
                principal.roles.contains(&crate::Role::Admin)
            }
        } else {
            true
        };
        if allowed {
            visible_objects.insert(obj.id, obj);
        }
    }

    let mut blockers: Vec<Value> = Vec::new();
    let mut seed_ids: BTreeSet<Uuid> = BTreeSet::new();

    for dep_id in dependency_object_ids {
        if visible_objects.contains_key(dep_id) {
            seed_ids.insert(*dep_id);
        } else {
            blockers.push(json!({
                "id": dep_id,
                "reasons": ["dependency_object_not_found"],
            }));
        }
    }

    for spec in &expected_specs {
        let matched_ids: Vec<Uuid> = visible_objects
            .values()
            .filter(|obj| semantic_object_matches_selector(obj, &spec.selector))
            .map(|obj| obj.id)
            .collect();
        if matched_ids.is_empty() {
            blockers.push(json!({
                "selector": spec.selector,
                "expected_source_revision": spec.expected_revision,
                "expected_release_id": spec.expected_release_id,
                "reasons": ["dependency_object_not_found", "source_revision_drift"],
            }));
        } else {
            seed_ids.extend(matched_ids);
        }
    }

    if let Some(args) = action_args {
        for ref_id in crate::semantic_object_ref_ids_from_tool_args(args) {
            if visible_objects.contains_key(&ref_id) {
                seed_ids.insert(ref_id);
            } else {
                blockers.push(json!({
                    "id": ref_id,
                    "reasons": ["dependency_object_not_found"],
                }));
            }
        }
        let mut scalar_tokens = BTreeSet::new();
        collect_foundry_action_scalar_tokens(args, &mut scalar_tokens);
        if !scalar_tokens.is_empty() {
            for obj in visible_objects.values() {
                if obj.provenance.get("projection").and_then(Value::as_str)
                    != Some(FOUNDRY_PROJECTION_KIND)
                {
                    continue;
                }
                if let Some(ag) = agent
                    && !crate::semantic_object_matches_agent_scope(obj, ag)
                {
                    continue;
                }
                let matched = scalar_tokens
                    .iter()
                    .any(|token| semantic_object_matches_selector(obj, token));
                if matched {
                    seed_ids.insert(obj.id);
                }
            }
        }
    }

    let packet_objects_by_id: HashMap<Uuid, &crate::ContextPacketSemanticObject> = context_packet
        .map(|pkt| pkt.retrieved_objects.iter().map(|o| (o.id, o)).collect())
        .unwrap_or_default();
    if seed_ids.is_empty()
        && let Some(pkt) = context_packet
    {
        for pkt_obj in &pkt.retrieved_objects {
            if visible_objects.contains_key(&pkt_obj.id) {
                seed_ids.insert(pkt_obj.id);
            } else {
                blockers.push(json!({
                    "id": pkt_obj.id,
                    "object_key": pkt_obj.object_key,
                    "reasons": ["dependency_object_not_found"],
                }));
            }
        }
    }

    // Expand transitive SemanticLink dependencies (e.g. Order --depends_on--> Quote)
    // in O(V + E) by pre-indexing adjacency edges once.
    let active_links: Vec<_> = state
        .list_semantic_links()
        .await?
        .into_iter()
        .filter(|link| link.status == "active")
        .collect();
    let mut dep_adjacency: HashMap<Uuid, Vec<(Uuid, &str)>> = HashMap::new();
    for link in &active_links {
        if link.from_entity_type == "semantic_object" && link.to_entity_type == "semantic_object" {
            if is_dependency_semantic_relation(&link.relation_type)
                && let (Ok(from_id), Ok(to_id)) = (
                    Uuid::parse_str(&link.from_entity_id),
                    Uuid::parse_str(&link.to_entity_id),
                )
            {
                dep_adjacency
                    .entry(from_id)
                    .or_default()
                    .push((to_id, link.relation_type.as_str()));
            }
            if matches!(
                link.relation_type.trim().to_ascii_lowercase().as_str(),
                "blocks" | "governs"
            ) && let (Ok(to_id), Ok(from_id)) = (
                Uuid::parse_str(&link.to_entity_id),
                Uuid::parse_str(&link.from_entity_id),
            ) {
                dep_adjacency
                    .entry(to_id)
                    .or_default()
                    .push((from_id, link.relation_type.as_str()));
            }
        }
    }
    let mut evaluated_ids: BTreeSet<Uuid> = seed_ids.clone();
    let mut linked_via: HashMap<Uuid, (Uuid, String)> = HashMap::new();
    let mut blocker_ids: HashSet<Uuid> = blockers
        .iter()
        .filter_map(|b| b.get("id").and_then(Value::as_str))
        .filter_map(|raw| Uuid::parse_str(raw).ok())
        .collect();
    let mut queue: std::collections::VecDeque<Uuid> = seed_ids.iter().copied().collect();
    while let Some(curr_id) = queue.pop_front() {
        if let Some(neighbors) = dep_adjacency.get(&curr_id) {
            for &(dep_id, relation_type) in neighbors {
                if visible_objects.contains_key(&dep_id) {
                    if evaluated_ids.insert(dep_id) {
                        linked_via.insert(dep_id, (curr_id, relation_type.to_string()));
                        queue.push_back(dep_id);
                    }
                } else if blocker_ids.insert(dep_id) {
                    blockers.push(json!({
                        "id": dep_id,
                        "linked_from": curr_id,
                        "relation_type": relation_type,
                        "reasons": ["dependency_object_not_found"],
                    }));
                }
            }
        }
    }

    const PRE_ACTION_GATE_CONCURRENCY: usize = 8;
    let mut evaluated_objects = Vec::with_capacity(evaluated_ids.len());
    let mut live_verified_object_count = 0usize;

    let expected_specs_ref = &expected_specs;
    let expected_release_id_ref = &expected_release_id;
    let visible_objects_ref = &visible_objects;
    let packet_objects_by_id_ref = &packet_objects_by_id;
    let seed_ids_ref = &seed_ids;
    let linked_via_ref = &linked_via;

    let evaluated_ids_vec: Vec<Uuid> = evaluated_ids.iter().copied().collect();
    let mut ordered_outcomes: Vec<Option<(Value, bool, bool)>> =
        (0..evaluated_ids_vec.len()).map(|_| None).collect();
    let mut in_flight = FuturesUnordered::new();
    let mut next_idx = 0usize;

    while next_idx < evaluated_ids_vec.len() || !in_flight.is_empty() {
        while next_idx < evaluated_ids_vec.len() && in_flight.len() < PRE_ACTION_GATE_CONCURRENCY {
            let idx = next_idx;
            let obj_id_val = evaluated_ids_vec[idx];
            next_idx += 1;
            in_flight.push(async move {
                let obj_id = &obj_id_val;
                let obj = &visible_objects_ref[obj_id];
        let mut reasons: Vec<&'static str> = Vec::new();
        let (effective_freshness, ttl_reason) =
            crate::effective_semantic_freshness(&obj.freshness, &obj.provenance, checked_at);
        if effective_freshness != "current" {
            reasons.push("freshness_not_current");
        }
        if let Some(ttl_r) = ttl_reason
            && !reasons.contains(&ttl_r)
        {
            reasons.push(ttl_r);
        }
        if obj.trust_level == "unverified" {
            reasons.push("trust_unverified");
        }

        let stored_rev = provenance_source_revision(&obj.provenance);
        let stored_rel = provenance_release_id(&obj.provenance);
        let pkt_snapshot = packet_objects_by_id_ref.get(obj_id).copied();
        if context_packet.is_some()
            && seed_ids_ref.contains(obj_id)
            && pkt_snapshot.is_none()
            && !reasons.contains(&"outside_context_packet")
        {
            reasons.push("outside_context_packet");
        }
        let pkt_rev = pkt_snapshot.and_then(|p| provenance_source_revision(&p.provenance));
        let pkt_rel = pkt_snapshot.and_then(|p| provenance_release_id(&p.provenance));

        let matching_specs: Vec<&ExpectedSourceRevisionSpec> = expected_specs_ref
            .iter()
            .filter(|s| semantic_object_matches_selector(obj, &s.selector))
            .collect();

        let mut expected_rev_for_report: Option<String> = matching_specs
            .iter()
            .find_map(|s| s.expected_revision.clone())
            .or_else(|| pkt_rev.clone())
            .or_else(|| stored_rev.clone());
        let mut actual_rev_for_report: Option<String> = stored_rev.clone();
        let mut expected_rel_for_report: Option<String> = matching_specs
            .iter()
            .find_map(|s| s.expected_release_id.clone())
            .or_else(|| expected_release_id_ref.clone())
            .or_else(|| pkt_rel.clone())
            .or_else(|| stored_rel.clone());
        let mut actual_rel_for_report: Option<String> = stored_rel.clone();

        if let Some(ref p_rev) = pkt_rev
            && stored_rev.as_deref() != Some(p_rev.as_str())
        {
            expected_rev_for_report = Some(p_rev.clone());
            if !reasons.contains(&"source_revision_drift") {
                reasons.push("source_revision_drift");
            }
        }
        if let Some(ref p_rel) = pkt_rel
            && stored_rel.as_deref().is_some_and(|sr| sr != p_rel.as_str())
        {
            expected_rel_for_report = Some(p_rel.clone());
            if !reasons.contains(&"source_revision_drift") {
                reasons.push("source_revision_drift");
            }
            if !reasons.contains(&"release_id_drift") {
                reasons.push("release_id_drift");
            }
        }

        for spec in &matching_specs {
            if let Some(ref exp_rev) = spec.expected_revision
                && stored_rev.as_deref() != Some(exp_rev.as_str())
            {
                expected_rev_for_report = Some(exp_rev.clone());
                if !reasons.contains(&"source_revision_drift") {
                    reasons.push("source_revision_drift");
                }
            }
            if let Some(ref exp_rel) = spec.expected_release_id
                && stored_rel.as_deref() != Some(exp_rel.as_str())
            {
                expected_rel_for_report = Some(exp_rel.clone());
                if !reasons.contains(&"source_revision_drift") {
                    reasons.push("source_revision_drift");
                }
                if !reasons.contains(&"release_id_drift") {
                    reasons.push("release_id_drift");
                }
            }
        }

        if let Some(ref top_rel) = *expected_release_id_ref
            && stored_rel.as_deref() != Some(top_rel.as_str())
            && verify_live_foundry == Some(false)
        {
            expected_rel_for_report = Some(top_rel.clone());
            if !reasons.contains(&"source_revision_drift") {
                reasons.push("source_revision_drift");
            }
            if !reasons.contains(&"release_id_drift") {
                reasons.push("release_id_drift");
            }
        }

        // Live Foundry verification when projected from MDN Foundry and not explicitly disabled.
        let is_foundry_projected = obj.provenance.get("projection").and_then(Value::as_str)
            == Some(FOUNDRY_PROJECTION_KIND);
        let mut live_checked = false;
        if is_foundry_projected && verify_live_foundry != Some(false) {
            let foundry_type = obj
                .provenance
                .get("foundry_object_type")
                .and_then(Value::as_str);
            let foundry_id = obj
                .provenance
                .get("foundry_object_id")
                .and_then(Value::as_str);

            let owning_source = match obj.source_id {
                Some(sid) => state.get_semantic_source(sid).await.ok(),
                None => None,
            };
            let owner_scope = match owning_source.as_ref() {
                Some(src) => semantic_source_owner_scope(state, src).await.ok(),
                None => None,
            };

            let parse_opt_server_id = |val: Option<&Value>| -> Result<Option<Uuid>, &'static str> {
                match val {
                    None | Some(Value::Null) => Ok(None),
                    Some(Value::String(s)) if !s.trim().is_empty() => Uuid::parse_str(s.trim())
                        .map(Some)
                        .map_err(|_| "source_server_mismatch"),
                    Some(Value::String(_)) => Ok(None),
                    Some(_) => Err("source_server_mismatch"),
                }
            };
            let obj_srv_id_res = parse_opt_server_id(obj.provenance.get("mcp_server_id"));
            let src_srv_id_res = owning_source
                .as_ref()
                .map(|src| {
                    parse_opt_server_id(
                        src.metadata
                            .get("mcp_server_id")
                            .or_else(|| src.provenance.get("mcp_server_id")),
                    )
                })
                .transpose()
                .map(Option::flatten);

            let recorded_ontology = obj
                .provenance
                .get("pinned_ontology")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .or_else(|| {
                    owning_source
                        .as_ref()
                        .and_then(|src| src.provenance.get("pinned_ontology"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                });

            let recorded_server_id: Result<Option<Uuid>, &'static str> =
                match (obj_srv_id_res, src_srv_id_res) {
                    (Err(e), _) | (_, Err(e)) => Err(e),
                    (Ok(Some(obj_srv)), Ok(Some(src_srv))) if obj_srv != src_srv => {
                        Err("source_server_mismatch")
                    }
                    (Ok(Some(obj_srv)), _) => Ok(Some(obj_srv)),
                    (Ok(None), Ok(src_srv)) => Ok(src_srv),
                };

            let mut candidate_server: Option<McpServerRecord> = None;
            let mut server_resolution_err: Option<&'static str> = None;

            let raw_server_candidate: Option<McpServerRecord> = match recorded_server_id {
                Err(code) => {
                    server_resolution_err = Some(code);
                    None
                }
                Ok(Some(src_srv_id)) => {
                    if let Some(action_srv) = mcp_server
                        && action_srv.id == src_srv_id
                    {
                        Some(action_srv.clone())
                    } else {
                        match state.get_mcp_server_by_id(src_srv_id).await {
                            Ok(srv) => Some(srv),
                            Err(_) => {
                                server_resolution_err =
                                    Some("live_foundry_verification_unavailable");
                                None
                            }
                        }
                    }
                }
                Ok(None) => {
                    // Legacy provenance without mcp_server_id: only reuse action server when
                    // recorded pinned_ontology is present and matches the action server.
                    if recorded_ontology.is_some() {
                        mcp_server.cloned()
                    } else {
                        server_resolution_err = Some("source_server_mismatch");
                        None
                    }
                }
            };

            if let Some(srv) = raw_server_candidate {
                if let Some(scope) = owner_scope
                    && let Some(expected_team) = scope.team_id
                    && expected_team != srv.team_id
                {
                    server_resolution_err = Some("source_server_mismatch");
                } else {
                    let rbac_res = if let PreActionCaller::Standalone(principal) = caller {
                        let visible = crate::scope_visible_to_principal(
                            state,
                            principal,
                            crate::ResourceScope::TeamProject {
                                team_id: Some(srv.team_id),
                                project_id: owner_scope.and_then(|s| s.project_id),
                            },
                        )
                        .await
                        .unwrap_or(false);
                        if visible {
                            Ok(())
                        } else {
                            Err("live_foundry_verification_unavailable")
                        }
                    } else if let Some(ag) = agent {
                        if ag.team_id.is_some_and(|tid| tid != srv.team_id)
                            || owner_scope
                                .and_then(|s| s.project_id)
                                .is_some_and(|sp| ag.project_id.is_some_and(|ap| ap != sp))
                        {
                            Err("source_server_mismatch")
                        } else {
                            Ok(())
                        }
                    } else {
                        Ok(())
                    };

                    match rbac_res {
                        Err(code) => {
                            server_resolution_err = Some(code);
                        }
                        Ok(()) => {
                            match validate_governed_foundry_server(
                                &srv,
                                FOUNDRY_TOOL_QUERY_ONTOLOGY,
                            ) {
                                Ok(cfg) if cfg.pinned_organization_id.is_none() => {
                                    if let Some(ref rec_ont) = recorded_ontology
                                        && cfg.pinned_ontology.as_deref() != Some(rec_ont.as_str())
                                    {
                                        server_resolution_err = Some("source_server_mismatch");
                                    } else {
                                        candidate_server = Some(srv);
                                    }
                                }
                                _ => {
                                    server_resolution_err =
                                        Some("live_foundry_verification_unavailable");
                                }
                            }
                        }
                    }
                }
            }

            if let (Some(srv), Some(ft), Some(fid)) =
                (candidate_server.as_ref(), foundry_type, foundry_id)
            {
                match fetch_live_foundry_object_revision(state, srv, ft, fid, session_id, caller).await {
                    Ok(Some((live_rev, live_rel))) => {
                        live_checked = true;
                        actual_rev_for_report = Some(live_rev.clone());
                        if let Some(ref lr) = live_rel {
                            actual_rel_for_report = Some(lr.clone());
                        }
                        if let Some(ref baseline_rev) = expected_rev_for_report
                            && baseline_rev != &live_rev
                            && !reasons.contains(&"source_revision_drift")
                        {
                            reasons.push("source_revision_drift");
                        }
                        let explicit_expected_rel = matching_specs
                            .iter()
                            .find_map(|s| s.expected_release_id.clone())
                            .or_else(|| expected_release_id_ref.clone());
                        if let Some(ref exp_rel) = explicit_expected_rel {
                            let effective_rel = live_rel.as_ref().or(stored_rel.as_ref());
                            if effective_rel != Some(exp_rel) {
                                expected_rel_for_report = Some(exp_rel.clone());
                                if !reasons.contains(&"source_revision_drift") {
                                    reasons.push("source_revision_drift");
                                }
                                if !reasons.contains(&"release_id_drift") {
                                    reasons.push("release_id_drift");
                                }
                            }
                        } else if let (Some(s_rel), Some(l_rel)) =
                            (stored_rel.as_ref(), live_rel.as_ref())
                            && s_rel != l_rel
                        {
                            if !reasons.contains(&"source_revision_drift") {
                                reasons.push("source_revision_drift");
                            }
                            if !reasons.contains(&"release_id_drift") {
                                reasons.push("release_id_drift");
                            }
                        }
                    }
                    Ok(None) => {
                        live_checked = true;
                        actual_rev_for_report = None;
                        if !reasons.contains(&"source_revision_drift") {
                            reasons.push("source_revision_drift");
                        }
                        if !reasons.contains(&"source_object_missing_in_foundry") {
                            reasons.push("source_object_missing_in_foundry");
                        }
                    }
                    Err(err) if crate::mcp_identity::is_delegation_refusal(&err) => return Err(err),
                    Err(_) => {
                        if !reasons.contains(&"live_foundry_verification_failed") {
                            reasons.push("live_foundry_verification_failed");
                        }
                    }
                }
            } else {
                if let Some(code) = server_resolution_err
                    && !reasons.contains(&code)
                {
                    reasons.push(code);
                }
                if !reasons.contains(&"live_foundry_verification_unavailable") {
                    reasons.push("live_foundry_verification_unavailable");
                }
            }
        } else if verify_live_foundry == Some(true)
            && !reasons.contains(&"live_foundry_verification_unavailable")
        {
            reasons.push("live_foundry_verification_unavailable");
        }

        let linked_detail = linked_via_ref.get(obj_id).map(|(from_id, rel)| {
            json!({
                "from_object_id": from_id,
                "relation_type": rel,
            })
        });
        let is_blocker = !reasons.is_empty();
        let eval_entry = json!({
            "id": obj.id,
            "object_type": obj.object_type,
            "object_key": obj.object_key,
            "title": obj.title,
            "trust_level": obj.trust_level,
            "freshness": effective_freshness,
            "observed_at": obj.provenance.get("observed_at").cloned().unwrap_or(Value::Null),
            "valid_until": obj.provenance.get("valid_until").cloned().unwrap_or(Value::Null),
            "expected_source_revision": expected_rev_for_report,
            "actual_source_revision": actual_rev_for_report,
            "expected_release_id": expected_rel_for_report,
            "actual_release_id": actual_rel_for_report,
            "live_foundry_verified": live_checked,
            "dependency_link": linked_detail,
            "passed": !is_blocker,
            "reasons": reasons,
        });
                Ok((idx, eval_entry, is_blocker, live_checked))
            });
        }
        if let Some((idx, eval_entry, is_blocker, live_checked)) =
            in_flight.next().await.transpose()?
        {
            ordered_outcomes[idx] = Some((eval_entry, is_blocker, live_checked));
        }
    }

    for (eval_entry, is_blocker, live_checked) in ordered_outcomes.into_iter().flatten() {
        if live_checked {
            live_verified_object_count += 1;
        }
        if is_blocker {
            blockers.push(eval_entry.clone());
        }
        evaluated_objects.push(eval_entry);
    }

    let passed = blockers.is_empty();
    let boundary = if context_packet.is_some() {
        "foundry_pre_action_context_packet"
    } else if session_id.is_some() {
        "foundry_pre_action_session"
    } else {
        "foundry_pre_action_direct"
    };

    Ok(FoundryPreActionGateReceipt {
        status: if passed {
            "passed".to_string()
        } else {
            "blocked".to_string()
        },
        passed,
        boundary: boundary.to_string(),
        action_name: action_name.map(ToString::to_string),
        session_id,
        context_packet_id: context_packet.map(|p| p.id),
        mcp_server_id: mcp_server.map(|s| s.id),
        evaluated_object_count: evaluated_objects.len(),
        live_verified_object_count,
        blocked_object_count: blockers.len(),
        required_freshness: "current".to_string(),
        evaluated_objects,
        blockers,
        checked_at,
    })
}

pub(crate) async fn verify_foundry_pre_action_dependencies(
    state: &AppState,
    principal: &Principal,
    input: VerifyFoundryPreActionRequest,
) -> Result<FoundryPreActionGateReceipt, AppError> {
    let action_name = input
        .action_name
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "action_name", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;
    let mcp_server = if let Some(server_id) = input.mcp_server_id {
        let srv = state.get_mcp_server_by_id(server_id).await?;
        let req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::ToolsExecute,
            resource_type: "mcp_server".to_string(),
            resource_id: Some(srv.id),
        };
        enforce_resource_scope(state, principal, &req).await?;
        Some(srv)
    } else {
        None
    };

    let (session, agent) = if let Some(sess_id) = input.session_id {
        let sess = state.get_session(sess_id).await?;
        let ag = state.get_agent(sess.agent_id).await?;
        let req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::ToolsExecute,
            resource_type: "session".to_string(),
            resource_id: Some(sess.id),
        };
        enforce_resource_scope(state, principal, &req).await?;
        (Some(sess), Some(ag))
    } else {
        (None, None)
    };

    let context_packet = if let Some(pkt_id) = input.context_packet_id {
        let pkt = state.get_context_packet(pkt_id).await?;
        if let Some(ref sess) = session
            && pkt.session_id != sess.id
        {
            return Err(AppError::forbidden(
                "context_packet_id does not belong to session_id",
            ));
        }
        let req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::ToolsExecute,
            resource_type: "context_packet".to_string(),
            resource_id: Some(pkt.id),
        };
        enforce_resource_scope(state, principal, &req).await?;
        Some(pkt)
    } else {
        None
    };

    let receipt = evaluate_foundry_pre_action_gate(
        state,
        session.as_ref().map(|s| s.id),
        agent.as_ref(),
        context_packet.as_ref(),
        mcp_server.as_ref(),
        action_name.as_deref(),
        input.action_args.as_ref(),
        &input.dependency_object_ids,
        input.expected_source_revisions.as_ref(),
        input.expected_release_id.as_deref(),
        input.verify_live_foundry,
        PreActionCaller::Standalone(principal),
    )
    .await?;

    state
        .append_audit_log(new_audit_log(
            session.as_ref().map(|s| s.id),
            "user",
            None,
            if receipt.passed {
                "foundry.pre_action_gate_passed"
            } else {
                "foundry.pre_action_gate_blocked"
            },
            "foundry_pre_action_gate",
            mcp_server.as_ref().map(|s| s.id),
            json!({
                "subject": principal.subject_id,
                "status": receipt.status,
                "action_name": receipt.action_name,
                "evaluated_object_count": receipt.evaluated_object_count,
                "live_verified_object_count": receipt.live_verified_object_count,
                "blocked_object_count": receipt.blocked_object_count,
                "blockers": receipt.blockers,
            }),
        ))
        .await?;

    Ok(receipt)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct FoundryImpactPropertyChange {
    pub(crate) object_type: String,
    pub(crate) property: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FoundryImpactQueryInput {
    pub(crate) mcp_server_id: Uuid,
    #[serde(default)]
    pub(crate) changed_properties: Vec<FoundryImpactPropertyChange>,
    #[serde(default)]
    pub(crate) source_fields: Vec<String>,
    #[serde(default)]
    pub(crate) pipeline_id: Option<Uuid>,
    #[serde(default, alias = "changedLinkTypes")]
    pub(crate) changed_link_types: Vec<crate::foundry_impact::FoundryChangedLinkTypeInput>,
    #[serde(default)]
    pub(crate) changed_interfaces: Vec<String>,
    #[serde(default)]
    pub(crate) changed_functions: Vec<String>,
    #[serde(default)]
    pub(crate) changed_actions: Vec<String>,
    #[serde(default)]
    pub(crate) changed_compute_endpoints: Vec<Uuid>,
    #[serde(default)]
    pub(crate) ontology_release: Option<String>,
    #[serde(default)]
    pub(crate) target_agent_ids: Option<Vec<Uuid>>,
    #[serde(default)]
    pub(crate) dataset_ids: Option<Vec<Uuid>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryImpactMatchedTarget {
    pub(crate) agent_id: Uuid,
    pub(crate) agent_name: String,
    pub(crate) agent_rid: String,
    pub(crate) dataset_id: Uuid,
    pub(crate) dataset_name: String,
    pub(crate) dataset_rid: String,
    pub(crate) baseline_eval_run_id: Option<Uuid>,
    pub(crate) baseline_eval_run_rid: Option<String>,
    #[serde(default)]
    pub(crate) match_sources: Vec<String>,
    pub(crate) matched_rids: Vec<String>,
    pub(crate) matched_reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryImpactEvolvePlan {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) mcp_server_rid: String,
    pub(crate) tool_name: String,
    pub(crate) pinned_ontology: Option<String>,
    pub(crate) pinned_organization_id: Option<String>,
    pub(crate) ontology: Option<String>,
    pub(crate) ontology_release: Option<String>,
    pub(crate) impact_digest: String,
    pub(crate) affected_rids: Vec<String>,
    pub(crate) impact_report: Value,
    pub(crate) matched_targets: Vec<FoundryImpactMatchedTarget>,
    pub(crate) generated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RunFoundryImpactEvolveRequest {
    #[serde(flatten)]
    pub(crate) query: FoundryImpactQueryInput,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) policy: Option<String>,
    #[serde(default)]
    pub(crate) record_bundle_evaluation: Option<bool>,
    #[serde(default)]
    pub(crate) require_matched_targets: Option<bool>,
    #[serde(default)]
    pub(crate) expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryImpactTargetExecution {
    pub(crate) agent_id: Uuid,
    pub(crate) agent_rid: String,
    pub(crate) dataset_id: Uuid,
    pub(crate) dataset_rid: String,
    pub(crate) baseline_eval_run_id: Option<Uuid>,
    pub(crate) candidate_eval_run_id: Uuid,
    pub(crate) candidate_eval_run_rid: String,
    pub(crate) status: String,
    pub(crate) score: Option<f64>,
    pub(crate) passed: bool,
    pub(crate) checks: Vec<FoundryBundleEvaluationCheck>,
    pub(crate) matched_rids: Vec<String>,
    pub(crate) matched_reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryImpactEvolveResult {
    pub(crate) plan: FoundryImpactEvolvePlan,
    pub(crate) min_score: f64,
    pub(crate) overall_passed: bool,
    pub(crate) eval_suite_digest: String,
    pub(crate) executions: Vec<FoundryImpactTargetExecution>,
    pub(crate) bundle_evaluation_recorded: bool,
    pub(crate) bundle_digest: Option<String>,
    pub(crate) policy: Option<String>,
    pub(crate) foundry_bundle_response: Option<Value>,
    pub(crate) executed_at: DateTime<Utc>,
}

struct ParsedFoundryImpactSignals {
    ontology: Option<String>,
    ontology_release: Option<String>,
    impact_digest: String,
    affected_rids: BTreeSet<String>,
    affected_object_types: BTreeSet<String>,
    affected_interfaces: BTreeSet<String>,
    affected_functions: BTreeSet<String>,
    affected_actions: BTreeSet<String>,
    affected_agent_profiles: BTreeSet<String>,
    affected_data_sources: BTreeSet<String>,
}

fn collect_string_array(obj: &Map<String, Value>, key: &str) -> BTreeSet<String> {
    obj.get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn extract_foundry_impact_signals(
    report: &Value,
    pinned_ontology: Option<&str>,
) -> Result<ParsedFoundryImpactSignals, AppError> {
    let Some(obj) = report.as_object() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_analyze_change_impact returned a non-object response",
        ));
    };
    let ontology = obj
        .get("ontology")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| pinned_ontology.map(ToString::to_string));
    let ontology_release = obj
        .get("ontologyRelease")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let affected_object_types = collect_string_array(obj, "affectedObjectTypes");
    let affected_link_types = collect_string_array(obj, "affectedLinkTypes");
    let affected_interfaces = collect_string_array(obj, "affectedInterfaces");
    let affected_functions = collect_string_array(obj, "affectedFunctions");
    let affected_actions = collect_string_array(obj, "affectedActions");
    let affected_agent_profiles = collect_string_array(obj, "affectedAgentProfiles");
    let affected_data_sources = collect_string_array(obj, "affectedDataSources");
    let affected_processes = collect_string_array(obj, "affectedProcesses");
    let affected_decision_policies = collect_string_array(obj, "affectedDecisionPolicies");
    let affected_pipeline_ids = collect_string_array(obj, "affectedPipelineIds");
    let affected_compute_endpoint_ids = collect_string_array(obj, "affectedComputeEndpointIds");

    let mut affected_rids = BTreeSet::new();
    for rid in collect_string_array(obj, "affectedRids") {
        if let Some(parsed) = parse_mdn_rid(&rid) {
            affected_rids.insert(parsed.rid);
        }
    }

    // Backfill canonical RIDs if connecting to an earlier Foundry 0.10/0.11 gateway
    if let Some(ont) = ontology.as_deref() {
        for ot in &affected_object_types {
            if let Some(rid) = foundry_scoped_rid("object-type", ont, ot) {
                affected_rids.insert(rid);
            }
        }
        for lt in &affected_link_types {
            if let Some(rid) = foundry_scoped_rid("link-type", ont, lt) {
                affected_rids.insert(rid);
            }
        }
        for iface in &affected_interfaces {
            if let Some(rid) = foundry_scoped_rid("interface", ont, iface) {
                affected_rids.insert(rid);
            }
        }
        for fn_name in &affected_functions {
            if let Some(rid) = foundry_scoped_rid("function", ont, fn_name) {
                affected_rids.insert(rid);
            }
        }
        for act in &affected_actions {
            if let Some(rid) = foundry_scoped_rid("action", ont, act) {
                affected_rids.insert(rid);
            }
        }
        for prof in &affected_agent_profiles {
            if let Some(rid) = foundry_scoped_rid("agent-profile", ont, prof) {
                affected_rids.insert(rid);
            }
        }
        for ds in &affected_data_sources {
            if let Some(rid) = foundry_scoped_rid("data-source", ont, ds) {
                affected_rids.insert(rid);
            }
        }
        for proc in &affected_processes {
            if let Some(rid) = foundry_scoped_rid("process", ont, proc) {
                affected_rids.insert(rid);
            }
        }
        for dp in &affected_decision_policies {
            if let Some(rid) = foundry_scoped_rid("decision-policy", ont, dp) {
                affected_rids.insert(rid);
            }
        }
        if let Some(props) = obj.get("affectedProperties").and_then(Value::as_array) {
            for prop in props {
                if let (Some(ot), Some(name)) = (
                    prop.get("objectType").and_then(Value::as_str),
                    prop.get("property").and_then(Value::as_str),
                ) && let Some(rid) = foundry_property_rid("property", ont, ot, name)
                {
                    affected_rids.insert(rid);
                }
            }
        }
    }
    for pid in &affected_pipeline_ids {
        if let Some(rid) = foundry_id_rid("pipeline", pid) {
            affected_rids.insert(rid);
        }
    }
    for cid in &affected_compute_endpoint_ids {
        if let Some(rid) = foundry_id_rid("compute-endpoint", cid) {
            affected_rids.insert(rid);
        }
    }
    if let Some(rules) = obj.get("affectedAutomationRules").and_then(Value::as_array) {
        for rule in rules {
            if let Some(rule_id) = rule.get("id").and_then(Value::as_str)
                && let Some(rid) = foundry_id_rid("automation-rule", rule_id)
            {
                affected_rids.insert(rid);
            }
        }
    }

    let impact_digest = obj
        .get("impactDigest")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| {
            let digest_bytes = Sha256::digest(
                json!({
                    "ontology": ontology,
                    "ontology_release": ontology_release,
                    "affected_rids": affected_rids,
                    "affected_object_types": affected_object_types,
                    "affected_interfaces": affected_interfaces,
                    "affected_functions": affected_functions,
                    "affected_actions": affected_actions,
                    "affected_agent_profiles": affected_agent_profiles,
                })
                .to_string()
                .as_bytes(),
            );
            digest_bytes
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        });

    Ok(ParsedFoundryImpactSignals {
        ontology,
        ontology_release,
        impact_digest,
        affected_rids,
        affected_object_types,
        affected_interfaces,
        affected_functions,
        affected_actions,
        affected_agent_profiles,
        affected_data_sources,
    })
}

fn collect_json_strings(value: &Value, out: &mut Vec<String>, depth: usize) {
    if depth > 8 || out.len() >= 1024 {
        return;
    }
    match value {
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() && trimmed.len() <= 320 {
                out.push(trimmed.to_string());
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_json_strings(item, out, depth + 1);
            }
        }
        Value::Object(map) => {
            for val in map.values() {
                collect_json_strings(val, out, depth + 1);
            }
        }
        _ => {}
    }
}

fn match_strings_against_impact(
    source_label: &str,
    tokens: &[String],
    signals: &ParsedFoundryImpactSignals,
    matched_rids: &mut BTreeSet<String>,
    matched_reasons: &mut BTreeSet<String>,
) {
    let ont = signals.ontology.as_deref();
    for token in tokens {
        if signals.affected_rids.contains(token) {
            matched_rids.insert(token.clone());
            matched_reasons.insert(format!("{source_label}:rid:{token}"));
            continue;
        }
        if signals.affected_actions.contains(token) {
            if let Some(o) = ont
                && let Some(rid) = foundry_scoped_rid("action", o, token)
            {
                matched_rids.insert(rid);
            }
            matched_reasons.insert(format!("{source_label}:action:{token}"));
        }
        if signals.affected_functions.contains(token) {
            if let Some(o) = ont
                && let Some(rid) = foundry_scoped_rid("function", o, token)
            {
                matched_rids.insert(rid);
            }
            matched_reasons.insert(format!("{source_label}:function:{token}"));
        }
        if signals.affected_object_types.contains(token) {
            if let Some(o) = ont
                && let Some(rid) = foundry_scoped_rid("object-type", o, token)
            {
                matched_rids.insert(rid);
            }
            matched_reasons.insert(format!("{source_label}:object_type:{token}"));
        }
        if signals.affected_interfaces.contains(token) {
            if let Some(o) = ont
                && let Some(rid) = foundry_scoped_rid("interface", o, token)
            {
                matched_rids.insert(rid);
            }
            matched_reasons.insert(format!("{source_label}:interface:{token}"));
        }
        if signals.affected_agent_profiles.contains(token) {
            if let Some(o) = ont
                && let Some(rid) = foundry_scoped_rid("agent-profile", o, token)
            {
                matched_rids.insert(rid);
            }
            matched_reasons.insert(format!("{source_label}:agent_profile:{token}"));
        }
        if signals.affected_data_sources.contains(token) {
            if let Some(o) = ont
                && let Some(rid) = foundry_scoped_rid("data-source", o, token)
            {
                matched_rids.insert(rid);
            }
            matched_reasons.insert(format!("{source_label}:data_source:{token}"));
        }
    }
}

fn match_agent_against_impact(
    agent: &Agent,
    signals: &ParsedFoundryImpactSignals,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut matched_rids = BTreeSet::new();
    let mut matched_reasons = BTreeSet::new();
    let mut scope_tokens = Vec::new();
    collect_json_strings(&agent.semantic_scopes, &mut scope_tokens, 0);
    match_strings_against_impact(
        "agent.semantic_scopes",
        &scope_tokens,
        signals,
        &mut matched_rids,
        &mut matched_reasons,
    );
    match_strings_against_impact(
        "agent.tools",
        &agent.tools,
        signals,
        &mut matched_rids,
        &mut matched_reasons,
    );
    match_strings_against_impact(
        "agent.workflow_pack_ids",
        &agent.workflow_pack_ids,
        signals,
        &mut matched_rids,
        &mut matched_reasons,
    );
    (matched_rids, matched_reasons)
}

fn match_cases_against_impact(
    cases: &[EvalCase],
    signals: &ParsedFoundryImpactSignals,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut matched_rids = BTreeSet::new();
    let mut matched_reasons = BTreeSet::new();
    for case in cases {
        let mut tokens = Vec::new();
        collect_json_strings(&case.input, &mut tokens, 0);
        collect_json_strings(&case.grading_policy, &mut tokens, 0);
        match_strings_against_impact(
            "eval_case",
            &tokens,
            signals,
            &mut matched_rids,
            &mut matched_reasons,
        );
    }
    (matched_rids, matched_reasons)
}

fn foundry_dependency_resource_rid(
    ontology: Option<&str>,
    resource_kind: &str,
    resource_ref: &str,
) -> Option<String> {
    match resource_kind {
        "property" | "derived_property" => {
            let (object_type, property) = resource_ref.split_once('.')?;
            let kind = if resource_kind == "derived_property" {
                "derived-property"
            } else {
                "property"
            };
            foundry_property_rid(kind, ontology?, object_type, property)
        }
        "object_type" => foundry_scoped_rid("object-type", ontology?, resource_ref),
        "link_type" => foundry_scoped_rid("link-type", ontology?, resource_ref),
        "object_set" => foundry_id_rid("object-set", resource_ref),
        "query" => foundry_scoped_rid("query", ontology?, resource_ref),
        "interface" => foundry_scoped_rid("interface", ontology?, resource_ref),
        "function" => foundry_scoped_rid("function", ontology?, resource_ref),
        "action" => foundry_scoped_rid("action", ontology?, resource_ref),
        "data_source" => foundry_scoped_rid("data-source", ontology?, resource_ref),
        "process" => foundry_scoped_rid("process", ontology?, resource_ref),
        "agent_profile" => foundry_scoped_rid("agent-profile", ontology?, resource_ref),
        "decision_policy" => foundry_scoped_rid("decision-policy", ontology?, resource_ref),
        "pipeline" => foundry_id_rid("pipeline", resource_ref),
        "compute_endpoint" => foundry_id_rid("compute-endpoint", resource_ref),
        "automation_rule" => foundry_id_rid("automation-rule", resource_ref),
        _ => None,
    }
}

pub(crate) async fn plan_foundry_impact_evolve(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: &FoundryImpactQueryInput,
) -> Result<FoundryImpactEvolvePlan, AppError> {
    if input.changed_properties.is_empty()
        && input.source_fields.is_empty()
        && input.pipeline_id.is_none()
        && input.changed_link_types.is_empty()
        && input.changed_interfaces.is_empty()
        && input.changed_functions.is_empty()
        && input.changed_actions.is_empty()
        && input.changed_compute_endpoints.is_empty()
    {
        return Err(AppError::bad_request(
            "Foundry impact analysis requires at least one of changed_properties, source_fields, pipeline_id, changed_link_types, changed_interfaces, changed_functions, changed_actions, or changed_compute_endpoints",
        ));
    }

    let server_cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT)?;
    let pinned_ontology = server_cfg.pinned_ontology.clone();
    let pinned_organization_id = server_cfg.pinned_organization_id.clone();

    // Pre-validate explicit target_agent_ids (existence, team alignment, and authorization) BEFORE any outbound Foundry call.
    let all_agents = state.list_agents().await?;
    let explicit_agents: Option<HashSet<Uuid>> = input
        .target_agent_ids
        .as_ref()
        .map(|ids| ids.iter().copied().collect());
    let mut candidate_agents = Vec::new();
    if let Some(ref explicit) = explicit_agents {
        for &agent_id in explicit {
            let req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "agent".to_string(),
                resource_id: Some(agent_id),
            };
            state.authorizer.authorize(principal, &req).await?;
            enforce_resource_scope(state, principal, &req).await?;
            let agent = all_agents
                .iter()
                .find(|a| a.id == agent_id)
                .ok_or_else(|| AppError::not_found(format!("target agent {agent_id} not found")))?;
            if let Some(agent_team_id) = agent.team_id
                && agent_team_id != server.team_id
            {
                return Err(AppError::forbidden(
                    "target agent team does not match MCP server team",
                ));
            }
            candidate_agents.push(agent.clone());
        }
    } else {
        for agent in &all_agents {
            let team_ok = agent.team_id.is_none() || agent.team_id == Some(server.team_id);
            if !team_ok || !agent.mcp_server_ids.contains(&server.id) {
                continue;
            }
            let req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "agent".to_string(),
                resource_id: Some(agent.id),
            };
            if state.authorizer.authorize(principal, &req).await.is_ok()
                && enforce_resource_scope(state, principal, &req).await.is_ok()
            {
                candidate_agents.push(agent.clone());
            }
        }
    }
    candidate_agents.sort_by_key(|a| a.id);

    let mut payload = Map::new();
    if !input.changed_properties.is_empty() {
        let mut props = Vec::with_capacity(input.changed_properties.len());
        for p in &input.changed_properties {
            props.push(json!({
                "objectType": validate_foundry_bounded_text(&p.object_type, "changed_properties.object_type", 120)?,
                "property": validate_foundry_bounded_text(&p.property, "changed_properties.property", 120)?,
            }));
        }
        payload.insert("changedProperties".to_string(), Value::Array(props));
    }
    if !input.source_fields.is_empty() {
        let mut fields = Vec::with_capacity(input.source_fields.len());
        for f in &input.source_fields {
            fields.push(json!(validate_foundry_bounded_text(
                f,
                "source_fields",
                256
            )?));
        }
        payload.insert("sourceFields".to_string(), Value::Array(fields));
    }
    if let Some(pid) = input.pipeline_id {
        payload.insert("pipelineId".to_string(), json!(pid.to_string()));
    }
    if !input.changed_link_types.is_empty() {
        let items: Vec<Value> = input
            .changed_link_types
            .iter()
            .map(crate::foundry_impact::normalize_changed_link_type_input)
            .collect::<Result<_, _>>()?;
        payload.insert("changedLinkTypes".to_string(), Value::Array(items));
    }
    if !input.changed_interfaces.is_empty() {
        let mut items = Vec::with_capacity(input.changed_interfaces.len());
        for name in &input.changed_interfaces {
            items.push(json!(validate_foundry_bounded_text(
                name,
                "changed_interfaces",
                120
            )?));
        }
        payload.insert("changedInterfaces".to_string(), Value::Array(items));
    }
    if !input.changed_functions.is_empty() {
        let mut items = Vec::with_capacity(input.changed_functions.len());
        for name in &input.changed_functions {
            items.push(json!(validate_foundry_bounded_text(
                name,
                "changed_functions",
                120
            )?));
        }
        payload.insert("changedFunctions".to_string(), Value::Array(items));
    }
    if !input.changed_actions.is_empty() {
        let mut items = Vec::with_capacity(input.changed_actions.len());
        for name in &input.changed_actions {
            items.push(json!(validate_foundry_bounded_text(
                name,
                "changed_actions",
                120
            )?));
        }
        payload.insert("changedActions".to_string(), Value::Array(items));
    }
    if !input.changed_compute_endpoints.is_empty() {
        let items: Vec<Value> = input
            .changed_compute_endpoints
            .iter()
            .map(|id| json!(id.to_string()))
            .collect();
        payload.insert("changedComputeEndpoints".to_string(), Value::Array(items));
    }
    if let Some(rel) = input.ontology_release.as_deref() {
        payload.insert(
            "ontologyRelease".to_string(),
            json!(validate_foundry_bounded_text(
                rel,
                "ontology_release",
                MAX_FOUNDRY_NAME_LEN
            )?),
        );
    }

    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT,
        &Value::Object(payload),
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;

    let signals = extract_foundry_impact_signals(&response.result, pinned_ontology.as_deref())?;
    let evidence_expectation = crate::foundry_impact::EvalEvidenceExpectation {
        ontology_release: input
            .ontology_release
            .clone()
            .or_else(|| signals.ontology_release.clone()),
        ..Default::default()
    };
    let resolved_deps = crate::foundry_impact::resolve_foundry_dependency_impact(
        state,
        server.id,
        signals.ontology.as_deref(),
        &response.result,
        &evidence_expectation,
    )
    .await?;

    let dataset_filter: Option<HashSet<Uuid>> = input
        .dataset_ids
        .as_ref()
        .map(|ids| ids.iter().copied().collect());
    let datasets: Vec<EvalDataset> = state
        .list_eval_datasets()
        .await?
        .into_iter()
        .filter(|ds| {
            dataset_filter
                .as_ref()
                .is_none_or(|allowed| allowed.contains(&ds.id))
        })
        .collect();
    let datasets_by_id: std::collections::HashMap<Uuid, EvalDataset> =
        datasets.iter().cloned().map(|ds| (ds.id, ds)).collect();
    let all_runs = state.list_eval_runs(None).await?;
    let all_agents_by_id: HashMap<Uuid, &Agent> =
        all_agents.iter().map(|agent| (agent.id, agent)).collect();
    let mut latest_baseline_by_pair: HashMap<(Uuid, Uuid), &EvalRun> =
        HashMap::with_capacity(all_runs.len());
    for run in &all_runs {
        latest_baseline_by_pair
            .entry((run.agent_id, run.dataset_id))
            .and_modify(|existing| {
                if run.created_at > existing.created_at {
                    *existing = run;
                }
            })
            .or_insert(run);
    }

    let mut resolved_agents_by_id: std::collections::HashMap<Uuid, Agent> = candidate_agents
        .iter()
        .cloned()
        .map(|agent| (agent.id, agent))
        .collect();
    // If an impacted workflow references a team-aligned, authorized default_agent_id, allow it
    // as a dependency-resolved agent unless the caller explicitly narrowed target_agent_ids.
    if explicit_agents.is_none() {
        for wf in &resolved_deps.impacted_workflows {
            if resolved_agents_by_id.contains_key(&wf.default_agent_id) {
                continue;
            }
            let Some(&agent) = all_agents_by_id.get(&wf.default_agent_id) else {
                continue;
            };
            let team_ok = agent.team_id.is_none() || agent.team_id == Some(server.team_id);
            if !team_ok {
                continue;
            }
            let req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "agent".to_string(),
                resource_id: Some(agent.id),
            };
            if state.authorizer.authorize(principal, &req).await.is_ok()
                && enforce_resource_scope(state, principal, &req).await.is_ok()
            {
                resolved_agents_by_id.insert(agent.id, agent.clone());
            }
        }
    }

    #[derive(Default)]
    struct TargetMatchAccumulator {
        match_sources: BTreeSet<String>,
        matched_rids: BTreeSet<String>,
        matched_reasons: BTreeSet<String>,
    }

    let mut merged_targets: std::collections::BTreeMap<(Uuid, Uuid), TargetMatchAccumulator> =
        std::collections::BTreeMap::new();

    let impacted_workflows_by_id: std::collections::HashMap<Uuid, &_> = resolved_deps
        .impacted_workflows
        .iter()
        .map(|wf| (wf.workflow_definition_id, wf))
        .collect();

    // 1. Primary authoritative blast-radius graph: foundry_ontology_dependencies (direct + transitive).
    for req_ds in &resolved_deps.required_eval_datasets {
        if !datasets_by_id.contains_key(&req_ds.dataset_id) {
            continue;
        }
        let mut dep_rids = BTreeSet::new();
        if let Some(resources) = resolved_deps
            .dataset_matched_resources
            .get(&req_ds.dataset_id)
        {
            for (kind, rref) in resources {
                if let Some(rid) =
                    foundry_dependency_resource_rid(signals.ontology.as_deref(), kind, rref)
                {
                    dep_rids.insert(rid);
                }
            }
        }
        let mut dep_reasons: BTreeSet<String> = req_ds
            .match_reasons
            .iter()
            .map(|reason| format!("foundry_ontology_dependency:{reason}"))
            .collect();

        let mut paired_agent_ids = BTreeSet::new();
        // Transitive linkage via impacted workflow default_agent_id
        for wf_id in &req_ds.via_workflow_ids {
            if let Some(wf) = impacted_workflows_by_id.get(wf_id)
                && resolved_agents_by_id.contains_key(&wf.default_agent_id)
            {
                paired_agent_ids.insert(wf.default_agent_id);
                for res in &wf.matched_resources {
                    dep_reasons.insert(format!(
                        "foundry_ontology_dependency:impacted_workflow:{wf_id}:{res}"
                    ));
                }
            }
        }
        // Any candidate agent that already has a baseline eval run on this required dataset
        for agent in &candidate_agents {
            if latest_baseline_by_pair.contains_key(&(agent.id, req_ds.dataset_id)) {
                paired_agent_ids.insert(agent.id);
            }
        }
        // Explicit target_agent_ids always pair with matched required datasets
        if explicit_agents.is_some() {
            for agent in &candidate_agents {
                paired_agent_ids.insert(agent.id);
            }
        }
        // Direct dependency fallback: when a dataset is explicitly registered in
        // foundry_ontology_dependencies and has no workflow/baseline agent yet, pair with
        // authorized candidate agents bound to this Foundry MCP server.
        if paired_agent_ids.is_empty() && !req_ds.dependency_ids.is_empty() {
            for agent in &candidate_agents {
                paired_agent_ids.insert(agent.id);
            }
        }

        for agent_id in paired_agent_ids {
            let acc = merged_targets
                .entry((agent_id, req_ds.dataset_id))
                .or_default();
            acc.match_sources
                .insert("foundry_ontology_dependencies".to_string());
            acc.matched_rids.extend(dep_rids.iter().cloned());
            acc.matched_reasons.extend(dep_reasons.iter().cloned());
        }
    }

    // Also link impacted workflow default agents to any datasets where they already have a baseline
    // (or explicitly filtered dataset_ids), even if the workflow has not yet configured eval_gate_refs.
    for wf in &resolved_deps.impacted_workflows {
        if !resolved_agents_by_id.contains_key(&wf.default_agent_id) {
            continue;
        }
        let mut wf_rids = BTreeSet::new();
        if let Some(resources) = resolved_deps
            .workflow_matched_resources
            .get(&wf.workflow_definition_id)
        {
            for (kind, rref) in resources {
                if let Some(rid) =
                    foundry_dependency_resource_rid(signals.ontology.as_deref(), kind, rref)
                {
                    wf_rids.insert(rid);
                }
            }
        }
        let wf_reasons: BTreeSet<String> = wf
            .matched_resources
            .iter()
            .map(|res| {
                format!(
                    "foundry_ontology_dependency:impacted_workflow:{}:{res}",
                    wf.workflow_definition_id
                )
            })
            .collect();
        for ds in &datasets {
            let has_baseline = latest_baseline_by_pair.contains_key(&(wf.default_agent_id, ds.id));
            if has_baseline || dataset_filter.is_some() {
                let acc = merged_targets
                    .entry((wf.default_agent_id, ds.id))
                    .or_default();
                acc.match_sources
                    .insert("foundry_ontology_dependencies".to_string());
                acc.matched_rids.extend(wf_rids.iter().cloned());
                acc.matched_reasons.extend(wf_reasons.iter().cloned());
            }
        }
    }

    // 2. Additive fallback: heuristic scope/tool/eval-case substring & RID matching.
    struct MatchedDatasetCases {
        dataset: EvalDataset,
        case_rids: BTreeSet<String>,
        case_reasons: BTreeSet<String>,
    }

    let mut dataset_cases: Vec<MatchedDatasetCases> = Vec::with_capacity(datasets.len());
    for ds in datasets {
        let cases = state.list_eval_cases(ds.id).await?;
        if cases.is_empty() {
            continue;
        }
        let (case_rids, case_reasons) = match_cases_against_impact(&cases, &signals);
        dataset_cases.push(MatchedDatasetCases {
            dataset: ds,
            case_rids,
            case_reasons,
        });
    }
    dataset_cases.sort_by_key(|entry| entry.dataset.id);

    for agent in &candidate_agents {
        let (agent_rids, agent_reasons) = match_agent_against_impact(agent, &signals);
        let agent_matched = !agent_reasons.is_empty();

        for MatchedDatasetCases {
            dataset: ds,
            case_rids,
            case_reasons,
        } in &dataset_cases
        {
            let latest_baseline: Option<&EvalRun> =
                latest_baseline_by_pair.get(&(agent.id, ds.id)).copied();

            let has_case_match = !case_reasons.is_empty();
            // Include (agent, dataset) only when BOTH impact relevance and agent-dataset association hold:
            // - the agent itself matches affected Foundry resources/RIDs AND (has a baseline on this dataset,
            //   or the dataset cases also match the impact, or the caller explicitly narrowed dataset_ids), OR
            // - the dataset cases explicitly reference affected Foundry resources/RIDs AND (this agent already
            //   owns a baseline run on this dataset or the caller explicitly targeted this agent).
            let should_include = (agent_matched
                && (latest_baseline.is_some() || has_case_match || dataset_filter.is_some()))
                || (has_case_match && (latest_baseline.is_some() || explicit_agents.is_some()));
            if !should_include {
                continue;
            }

            let acc = merged_targets.entry((agent.id, ds.id)).or_default();
            acc.match_sources.insert("heuristic".to_string());
            acc.matched_rids.extend(agent_rids.iter().cloned());
            acc.matched_rids.extend(case_rids.iter().cloned());
            acc.matched_reasons.extend(agent_reasons.iter().cloned());
            acc.matched_reasons.extend(case_reasons.iter().cloned());
        }
    }

    let mut matched_targets = Vec::with_capacity(merged_targets.len());
    for ((agent_id, dataset_id), acc) in merged_targets {
        let Some(agent) = resolved_agents_by_id.get(&agent_id) else {
            continue;
        };
        let Some(ds) = datasets_by_id.get(&dataset_id) else {
            continue;
        };
        let latest_baseline: Option<&EvalRun> =
            latest_baseline_by_pair.get(&(agent.id, ds.id)).copied();
        matched_targets.push(FoundryImpactMatchedTarget {
            agent_id: agent.id,
            agent_name: agent.name.clone(),
            agent_rid: agents_agent_rid(agent.id),
            dataset_id: ds.id,
            dataset_name: ds.name.clone(),
            dataset_rid: agents_eval_dataset_rid(ds.id),
            baseline_eval_run_id: latest_baseline.map(|r| r.id),
            baseline_eval_run_rid: latest_baseline.map(|r| agents_eval_run_rid(r.id)),
            match_sources: acc.match_sources.into_iter().collect(),
            matched_rids: acc.matched_rids.into_iter().collect(),
            matched_reasons: acc.matched_reasons.into_iter().collect(),
        });
    }

    Ok(FoundryImpactEvolvePlan {
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        mcp_server_rid: agents_mcp_server_rid(server.id),
        tool_name: FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT.to_string(),
        pinned_ontology,
        pinned_organization_id,
        ontology: signals.ontology,
        ontology_release: signals.ontology_release,
        impact_digest: signals.impact_digest,
        affected_rids: signals.affected_rids.into_iter().collect(),
        impact_report: response.result,
        matched_targets,
        generated_at: Utc::now(),
    })
}

pub(crate) async fn execute_foundry_impact_evolve(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: RunFoundryImpactEvolveRequest,
) -> Result<FoundryImpactEvolveResult, AppError> {
    let plan = plan_foundry_impact_evolve(state, principal, server, &input.query).await?;
    execute_foundry_impact_evolve_with_plan(state, principal, server, plan, &input, None).await
}

async fn execute_foundry_impact_evolve_with_plan(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    plan: FoundryImpactEvolvePlan,
    input: &RunFoundryImpactEvolveRequest,
    staged_agent_versions: Option<&std::collections::BTreeMap<Uuid, Uuid>>,
) -> Result<FoundryImpactEvolveResult, AppError> {
    let min_score = input.min_score.unwrap_or(1.0);
    if !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "min_score must be between 0.0 and 1.0",
        ));
    }
    if let Some(expires_at) = input.expires_at
        && expires_at <= Utc::now()
    {
        return Err(AppError::bad_request("expires_at must be in the future"));
    }

    let record_bundle = input.record_bundle_evaluation.unwrap_or(false);
    // Fail-closed: recording a Foundry bundle attestation ALWAYS requires >=1 matched target
    // (never allows attesting empty coverage with checks=[]).
    let require_matched = record_bundle || input.require_matched_targets.unwrap_or(false);

    let (bundle_digest, policy, bundle_server_cfg) = if record_bundle {
        let raw_digest = input.bundle_digest.as_deref().ok_or_else(|| {
            AppError::bad_request("bundle_digest is required when record_bundle_evaluation is true")
        })?;
        let raw_policy = input.policy.as_deref().ok_or_else(|| {
            AppError::bad_request("policy is required when record_bundle_evaluation is true")
        })?;
        let digest_clean =
            validate_foundry_bounded_text(raw_digest, "bundle_digest", MAX_FOUNDRY_NAME_LEN)?;
        let policy_clean = validate_foundry_policy_name(raw_policy)?;
        let cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION)?;
        (Some(digest_clean), Some(policy_clean), Some(cfg))
    } else {
        (None, None, None)
    };

    if require_matched && plan.matched_targets.is_empty() {
        return Err(AppError::conflict(
            "no MDN Agents agent eval targets matched the Foundry change impact; refusing to attest empty coverage",
        ));
    }
    const MAX_FOUNDRY_IMPACT_TARGETS: usize = 50;
    if plan.matched_targets.len() > MAX_FOUNDRY_IMPACT_TARGETS {
        return Err(AppError::bad_request(format!(
            "impact matched {} targets, exceeding max {MAX_FOUNDRY_IMPACT_TARGETS}; narrow with target_agent_ids or dataset_ids",
            plan.matched_targets.len()
        )));
    }

    // Fail-closed: authorize every matched agent before running any eval or posting bundle attestations.
    let mut authorized_agents = HashSet::new();
    for target in &plan.matched_targets {
        if authorized_agents.insert(target.agent_id) {
            let req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "agent".to_string(),
                resource_id: Some(target.agent_id),
            };
            state.authorizer.authorize(principal, &req).await?;
            enforce_resource_scope(state, principal, &req).await?;
        }
    }

    let mut executions = Vec::with_capacity(plan.matched_targets.len());
    let mut aggregate_checks = Vec::new();
    let short_impact = &plan.impact_digest[..plan.impact_digest.len().min(12)];

    for target in &plan.matched_targets {
        let baseline = match target.baseline_eval_run_id {
            Some(bid) => Some(state.get_eval_run(bid).await?),
            None => None,
        };
        let pinned_version_id =
            staged_agent_versions.and_then(|versions| versions.get(&target.agent_id).copied());
        let inherited_execution_mode = baseline
            .as_ref()
            .and_then(|b| b.details.get("execution_mode"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let candidate = state
            .create_eval_run(
                target.dataset_id,
                CreateEvalRun {
                    agent_id: target.agent_id,
                    agent_version_id: pinned_version_id,
                    label: Some(format!("foundry-impact:{short_impact}")),
                    execution_mode: inherited_execution_mode,
                    ..Default::default()
                },
            )
            .await?;

        let gate = build_eval_threshold_gate_decision(&candidate, min_score);
        let drift = build_eval_drift_decision(&candidate, baseline.as_ref());
        let release_gate = validate_eval_run_release_gate(&candidate, min_score);
        let threshold_passed = gate.failure_reasons.is_empty() && release_gate.is_ok();
        let drift_passed = drift.status != "regressed";
        let candidate_case_count = eval_run_detail_i64(&candidate, "case_count");
        let baseline_case_count = baseline
            .as_ref()
            .map(|b| eval_run_detail_i64(b, "case_count"))
            .unwrap_or(0);
        let coverage_passed =
            candidate_case_count >= baseline_case_count && candidate_case_count > 0;
        let candidate_safety = eval_run_detail_f64(&candidate, "safety_compliance_rate", 1.0);
        let baseline_safety = baseline
            .as_ref()
            .map(|b| eval_run_detail_f64(b, "safety_compliance_rate", 1.0))
            .unwrap_or(1.0);
        let safety_passed = candidate_safety + 1e-9 >= baseline_safety;
        let target_passed = threshold_passed && drift_passed && coverage_passed && safety_passed;

        let target_key = format!("{}:{}", target.agent_id, target.dataset_id);
        let checks = vec![
            FoundryBundleEvaluationCheck {
                name: format!("impact_{target_key}_threshold"),
                passed: threshold_passed,
                detail: Some(truncate_clean_text(
                    &if threshold_passed {
                        format!(
                            "agent={} dataset={} status={} score={:.4} >= {:.4}",
                            target.agent_name,
                            target.dataset_name,
                            candidate.status,
                            candidate.score.unwrap_or(0.0),
                            min_score
                        )
                    } else if let Err(reason) = &release_gate {
                        format!("eval gate failed: {reason}")
                    } else {
                        gate.failure_reasons.join("; ")
                    },
                    MAX_FOUNDRY_CHECK_DETAIL_LEN,
                )),
            },
            FoundryBundleEvaluationCheck {
                name: format!("impact_{target_key}_drift_safety_coverage"),
                passed: drift_passed && safety_passed && coverage_passed,
                detail: Some(truncate_clean_text(
                    &format!(
                        "drift={} safety={:.4}/{:.4} cases={}/{}",
                        drift.status,
                        candidate_safety,
                        baseline_safety,
                        candidate_case_count,
                        baseline_case_count
                    ),
                    MAX_FOUNDRY_CHECK_DETAIL_LEN,
                )),
            },
        ];
        aggregate_checks.extend(checks.clone());

        executions.push(FoundryImpactTargetExecution {
            agent_id: target.agent_id,
            agent_rid: target.agent_rid.clone(),
            dataset_id: target.dataset_id,
            dataset_rid: target.dataset_rid.clone(),
            baseline_eval_run_id: target.baseline_eval_run_id,
            candidate_eval_run_id: candidate.id,
            candidate_eval_run_rid: agents_eval_run_rid(candidate.id),
            status: candidate.status,
            score: candidate.score,
            passed: target_passed,
            checks,
            matched_rids: target.matched_rids.clone(),
            matched_reasons: target.matched_reasons.clone(),
        });
    }

    let overall_passed = if executions.is_empty() {
        !require_matched && !record_bundle
    } else {
        executions.iter().all(|e| e.passed)
    };

    let suite_digest_input = json!({
        "impact_digest": plan.impact_digest,
        "affected_rids": plan.affected_rids,
        "executions": executions.iter().map(|e| json!({
            "agent_rid": e.agent_rid,
            "dataset_rid": e.dataset_rid,
            "candidate_eval_run_rid": e.candidate_eval_run_rid,
            "passed": e.passed,
        })).collect::<Vec<_>>(),
    });
    let eval_suite_digest: String = Sha256::digest(suite_digest_input.to_string().as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();

    let mut foundry_bundle_response = None;
    let mut bundle_evaluation_recorded = false;

    if let (Some(bd), Some(pol), Some(cfg)) =
        (bundle_digest.as_ref(), policy.as_ref(), bundle_server_cfg)
    {
        let secrets = resolve_mcp_runtime_secrets(state, server).await?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let summary = json!({
            "source_system": "mdn-agents",
            "mode": "impact_driven_evolve",
            "impact_digest": plan.impact_digest,
            "affected_rids": plan.affected_rids,
            "matched_agent_rids": executions.iter().map(|e| e.agent_rid.clone()).collect::<Vec<_>>(),
            "matched_dataset_rids": executions.iter().map(|e| e.dataset_rid.clone()).collect::<Vec<_>>(),
            "candidate_eval_run_rids": executions.iter().map(|e| e.candidate_eval_run_rid.clone()).collect::<Vec<_>>(),
            "min_score": min_score,
            "overall_passed": overall_passed,
        });
        let mut payload = Map::new();
        payload.insert("bundleDigest".to_string(), json!(bd));
        payload.insert("policy".to_string(), json!(pol));
        payload.insert(
            "evaluatorKind".to_string(),
            json!(FOUNDRY_EVALUATOR_KIND_AGENT_EVAL),
        );
        payload.insert("evalSuiteDigest".to_string(), json!(eval_suite_digest));
        payload.insert("passed".to_string(), json!(overall_passed));
        payload.insert(
            "checks".to_string(),
            serde_json::to_value(&aggregate_checks)?,
        );
        payload.insert("summary".to_string(), summary);
        if let Some(expires_at) = input.expires_at {
            payload.insert("expiresAt".to_string(), json!(expires_at.to_rfc3339()));
        }
        let resp = call_streamable_http_mcp_tool(
            cfg,
            FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION,
            &Value::Object(payload),
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await?;
        if !resp.result.is_object() {
            return Err(AppError::bad_gateway(
                "MDN Foundry ontology_record_bundle_evaluation returned a non-object response",
            ));
        }
        foundry_bundle_response = Some(resp.result);
        bundle_evaluation_recorded = true;
    }

    let executed_at = Utc::now();
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.foundry_impact_evolve_executed",
            "mcp_server",
            Some(server.id),
            json!({
                "subject": principal.subject_id,
                "mcp_server_id": server.id,
                "mcp_server_name": server.name,
                "impact_digest": plan.impact_digest,
                "affected_rid_count": plan.affected_rids.len(),
                "matched_target_count": executions.len(),
                "overall_passed": overall_passed,
                "bundle_evaluation_recorded": bundle_evaluation_recorded,
                "bundle_digest": bundle_digest,
                "policy": policy,
                "eval_suite_digest": eval_suite_digest,
            }),
        ))
        .await?;

    Ok(FoundryImpactEvolveResult {
        plan,
        min_score,
        overall_passed,
        eval_suite_digest,
        executions,
        bundle_evaluation_recorded,
        bundle_digest,
        policy,
        foundry_bundle_response,
        executed_at,
    })
}

fn sha256_hex_json(value: &Value) -> String {
    Sha256::digest(value.to_string().as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct FoundryExternalArtifactBinding {
    pub(crate) rid: String,
    pub(crate) kind: String,
    pub(crate) version: String,
    pub(crate) digest: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FoundryExternalArtifactInput {
    pub(crate) alias: String,
    pub(crate) rid: String,
    pub(crate) kind: String,
    pub(crate) version: String,
    pub(crate) digest: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CreateFoundryUnifiedBundleRequest {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) name: String,
    pub(crate) ontology_release: String,
    #[serde(default)]
    pub(crate) projection_fingerprint: Option<String>,
    #[serde(default)]
    pub(crate) base_bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) pipelines: Option<Value>,
    #[serde(default)]
    pub(crate) component_digests: Option<Value>,
    #[serde(default)]
    pub(crate) solution_config_digest: Option<String>,
    #[serde(default)]
    pub(crate) agent_ids: Vec<Uuid>,
    #[serde(default)]
    pub(crate) policy_revision_ids: Vec<Uuid>,
    #[serde(default)]
    pub(crate) extra_artifacts: Vec<FoundryExternalArtifactInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryUnifiedBundleReceipt {
    pub(crate) bundle_digest: String,
    pub(crate) bundle_rid: String,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) ontology_release: String,
    pub(crate) agent_config_digest: String,
    pub(crate) staged_agent_versions: std::collections::BTreeMap<Uuid, Uuid>,
    pub(crate) external_artifacts:
        std::collections::BTreeMap<String, FoundryExternalArtifactBinding>,
    pub(crate) foundry_response: Value,
    pub(crate) created_at: DateTime<Utc>,
}

pub(crate) async fn create_foundry_unified_candidate_bundle(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: CreateFoundryUnifiedBundleRequest,
) -> Result<FoundryUnifiedBundleReceipt, AppError> {
    let name = validate_foundry_bounded_text(&input.name, "name", 120)?;
    let ontology_release = validate_foundry_bounded_text(
        &input.ontology_release,
        "ontology_release",
        MAX_FOUNDRY_NAME_LEN,
    )?;
    let projection_fingerprint = input
        .projection_fingerprint
        .as_deref()
        .map(|v| validate_foundry_bounded_text(v, "projection_fingerprint", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;
    let base_bundle_digest = input
        .base_bundle_digest
        .as_deref()
        .map(|v| validate_foundry_bounded_text(v, "base_bundle_digest", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;
    let solution_config_digest = input
        .solution_config_digest
        .as_deref()
        .map(|v| {
            let trimmed = v.trim().to_ascii_lowercase();
            if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(AppError::bad_request(
                    "solution_config_digest must be a 64-char hex SHA-256 digest",
                ));
            }
            Ok(trimmed)
        })
        .transpose()?;

    if input.agent_ids.is_empty()
        && input.policy_revision_ids.is_empty()
        && input.extra_artifacts.is_empty()
    {
        return Err(AppError::bad_request(
            "unified candidate bundle requires at least one agent_id, policy_revision_id, or extra_artifact",
        ));
    }

    let server_cfg =
        validate_governed_foundry_server(server, FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE)?;

    let mut external_artifacts = std::collections::BTreeMap::new();
    let mut staged_agent_versions = std::collections::BTreeMap::new();
    let mut seen_agents = HashSet::new();
    for agent_id in &input.agent_ids {
        if !seen_agents.insert(*agent_id) {
            continue;
        }
        let req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::Admin,
            resource_type: "agent".to_string(),
            resource_id: Some(*agent_id),
        };
        state.authorizer.authorize(principal, &req).await?;
        enforce_resource_scope(state, principal, &req).await?;

        let agent = state.get_agent(*agent_id).await?;
        if let Some(agent_team_id) = agent.team_id
            && agent_team_id != server.team_id
        {
            return Err(AppError::forbidden(
                "agent team does not match MCP server team",
            ));
        }
        let versions = state.list_agent_versions(*agent_id).await?;
        let latest = versions
            .into_iter()
            .max_by_key(|v| v.version)
            .ok_or_else(|| {
                AppError::conflict(format!("agent {} has no published version", agent.id))
            })?;

        let version_digest = sha256_hex_json(&json!({
            "agent_id": agent.id,
            "agent_version_id": latest.id,
            "version": latest.version,
            "provider": latest.provider,
            "model": latest.model,
            "system_prompt": latest.system_prompt,
            "tools": latest.tools,
            "mcp_server_ids": latest.mcp_server_ids,
            "semantic_scopes": latest.semantic_scopes,
        }));
        let alias = format!("agent:{}", agent.id);
        staged_agent_versions.insert(agent.id, latest.id);
        external_artifacts.insert(
            alias,
            FoundryExternalArtifactBinding {
                rid: agents_agent_version_rid(latest.id),
                kind: "agent_version".to_string(),
                version: format!("v{}", latest.version),
                digest: version_digest,
            },
        );
    }

    let mut seen_policies = HashSet::new();
    for policy_id in &input.policy_revision_ids {
        if !seen_policies.insert(*policy_id) {
            continue;
        }
        let req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::Admin,
            resource_type: "policy_revision".to_string(),
            resource_id: Some(*policy_id),
        };
        state.authorizer.authorize(principal, &req).await?;
        enforce_resource_scope(state, principal, &req).await?;

        let rev = state.get_policy_revision(*policy_id).await?;
        let rev_digest = sha256_hex_json(&json!({
            "policy_revision_id": rev.id,
            "name": rev.name,
            "status": rev.status,
            "body": rev.body,
        }));
        let alias = format!("policy:{}", rev.id);
        external_artifacts.insert(
            alias,
            FoundryExternalArtifactBinding {
                rid: agents_policy_revision_rid(rev.id),
                kind: "policy_revision".to_string(),
                version: rev.status.clone(),
                digest: rev_digest,
            },
        );
    }

    const ALLOWED_EXTRA_ARTIFACT_KINDS: &[&str] = &[
        "agent_release",
        "agent_version",
        "policy_revision",
        "compute_endpoint",
        "solution_overlay",
    ];
    for extra in &input.extra_artifacts {
        let alias = validate_foundry_bounded_text(&extra.alias, "extra_artifacts.alias", 120)?;
        if alias.starts_with("agent:") || alias.starts_with("policy:") {
            return Err(AppError::bad_request(
                "extra_artifacts.alias cannot use reserved 'agent:' or 'policy:' prefixes",
            ));
        }
        if external_artifacts.contains_key(&alias) {
            return Err(AppError::conflict(format!(
                "duplicate extra_artifacts alias '{alias}'"
            )));
        }
        let parsed = parse_mdn_rid(&extra.rid)
            .ok_or_else(|| AppError::bad_request(format!("invalid MDN RID '{}'", extra.rid)))?;
        let kind = validate_foundry_bounded_text(&extra.kind, "extra_artifacts.kind", 64)?;
        if !ALLOWED_EXTRA_ARTIFACT_KINDS.contains(&kind.as_str()) {
            return Err(AppError::bad_request(format!(
                "extra_artifacts.kind '{kind}' must be one of: {}",
                ALLOWED_EXTRA_ARTIFACT_KINDS.join(", ")
            )));
        }
        let version =
            validate_foundry_bounded_text(&extra.version, "extra_artifacts.version", 128)?;
        let digest_hex = extra.digest.trim().to_ascii_lowercase();
        if digest_hex.len() != 64 || !digest_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(AppError::bad_request(
                "extra_artifacts.digest must be a 64-char hex SHA-256 digest",
            ));
        }
        external_artifacts.insert(
            alias,
            FoundryExternalArtifactBinding {
                rid: parsed.rid,
                kind,
                version,
                digest: digest_hex,
            },
        );
    }

    let agent_config_digest = sha256_hex_json(&serde_json::to_value(&external_artifacts)?);

    let mut payload = Map::new();
    payload.insert("name".to_string(), json!(name));
    payload.insert("ontologyRelease".to_string(), json!(ontology_release));
    payload.insert("agentConfigDigest".to_string(), json!(agent_config_digest));
    payload.insert(
        "externalArtifacts".to_string(),
        serde_json::to_value(&external_artifacts)?,
    );
    if let Some(ref fp) = projection_fingerprint {
        payload.insert("projectionFingerprint".to_string(), json!(fp));
    }
    if let Some(ref base) = base_bundle_digest {
        payload.insert("baseBundleDigest".to_string(), json!(base));
    }
    if let Some(ref pipes) = input.pipelines {
        payload.insert("pipelines".to_string(), pipes.clone());
    }
    if let Some(ref comps) = input.component_digests {
        payload.insert("componentDigests".to_string(), comps.clone());
    }
    if let Some(ref sol) = solution_config_digest {
        payload.insert("solutionConfigDigest".to_string(), json!(sol));
    }

    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE,
        &Value::Object(payload),
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;

    let bundle_digest = response
        .result
        .get("bundleDigest")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| {
            AppError::bad_gateway(
                "MDN Foundry ontology_create_candidate_bundle did not return bundleDigest",
            )
        })?;
    let bundle_rid = foundry_candidate_bundle_rid(&bundle_digest).ok_or_else(|| {
        AppError::bad_gateway(
            "MDN Foundry ontology_create_candidate_bundle returned an invalid bundleDigest for MDN RID",
        )
    })?;
    let created_at = Utc::now();

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.foundry_unified_bundle_created",
            "mcp_server",
            Some(server.id),
            json!({
                "subject": principal.subject_id,
                "mcp_server_id": server.id,
                "bundle_digest": bundle_digest,
                "bundle_rid": bundle_rid,
                "ontology_release": ontology_release,
                "agent_config_digest": agent_config_digest,
                "external_artifact_count": external_artifacts.len(),
            }),
        ))
        .await?;

    Ok(FoundryUnifiedBundleReceipt {
        bundle_digest,
        bundle_rid,
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        ontology_release,
        agent_config_digest,
        staged_agent_versions,
        external_artifacts,
        foundry_response: response.result,
        created_at,
    })
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FdeSampleDiffInput {
    pub(crate) baseline_pipeline_id: Uuid,
    pub(crate) candidate_pipeline_id: Uuid,
    pub(crate) input_snapshots: Value,
    #[serde(default)]
    pub(crate) baseline_release: Option<String>,
    #[serde(default)]
    pub(crate) candidate_release: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CreateFdeChangeProposalRequest {
    #[serde(flatten)]
    pub(crate) query: FoundryImpactQueryInput,
    pub(crate) title: String,
    pub(crate) goal: String,
    #[serde(default)]
    pub(crate) project_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) work_item_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) create_work_item: Option<bool>,
    #[serde(default)]
    pub(crate) session_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) approval_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) agent_release_id: Option<Uuid>,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) input_samples: Value,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) generated_changes: Value,
    #[serde(default)]
    pub(crate) policy_revision_ids: Vec<Uuid>,
    #[serde(default)]
    pub(crate) sample_diff: Option<FdeSampleDiffInput>,
    #[serde(default)]
    pub(crate) bundle_name: Option<String>,
    #[serde(default)]
    pub(crate) base_bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) create_candidate_bundle: Option<bool>,
    #[serde(default)]
    pub(crate) run_impact_evolve: Option<bool>,
    #[serde(default)]
    pub(crate) policy: Option<String>,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) artifact: Option<Value>,
    #[serde(default)]
    pub(crate) diff_summary: Option<Value>,
    #[serde(default)]
    pub(crate) verification_receipt: Option<Value>,
    #[serde(default)]
    pub(crate) evolve_result: Option<Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ApproveFdeProposalRequest {
    #[serde(default)]
    pub(crate) comment: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RejectFdeProposalRequest {
    pub(crate) reason: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ContinueFdeProposalRequest {
    #[serde(default)]
    pub(crate) note: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct CancelFdeProposalRequest {
    #[serde(default, alias = "reason")]
    pub(crate) cancel_reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecordFdeProposalApplyReceiptRequest {
    #[serde(default)]
    pub(crate) expected_artifact_digest: Option<String>,
    pub(crate) outcome: String,
    #[serde(default)]
    pub(crate) base_release_digest: Option<String>,
    #[serde(default)]
    pub(crate) release_digest: Option<String>,
    #[serde(default)]
    pub(crate) function_name: Option<String>,
    #[serde(default)]
    pub(crate) function_id: Option<String>,
    #[serde(default)]
    pub(crate) view_id: Option<String>,
    #[serde(default)]
    pub(crate) installation_id: Option<String>,
    #[serde(default)]
    pub(crate) sandbox_tests_passed: Option<Value>,
    #[serde(default, alias = "workflowId")]
    pub(crate) workflow_id: Option<String>,
    #[serde(default, alias = "baseRevision")]
    pub(crate) base_revision: Option<Value>,
    #[serde(default, alias = "candidateRevision")]
    pub(crate) candidate_revision: Option<Value>,
    #[serde(default, alias = "publishedRevision")]
    pub(crate) published_revision: Option<Value>,
    #[serde(default, alias = "failureReason", alias = "reason")]
    pub(crate) failure_reason: Option<String>,
    #[serde(default)]
    pub(crate) result: Option<Value>,
    #[serde(default)]
    pub(crate) error: Option<String>,
    #[serde(default, alias = "verifyImmediately")]
    pub(crate) verify_immediately: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct VerifyFdeProposalApplyRequest {
    #[serde(default, alias = "expectedArtifactDigest")]
    pub(crate) expected_artifact_digest: Option<String>,
}

fn constant_time_digest_eq(presented: &str, expected: &str) -> bool {
    use subtle::ConstantTimeEq;
    bool::from(presented.as_bytes().ct_eq(expected.as_bytes()))
}

fn extract_json_nonempty_str(value: Option<&Value>, keys: &[&str]) -> Option<String> {
    let obj = value?.as_object()?;
    for key in keys {
        if let Some(text) = obj
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(text.to_string());
        }
    }
    None
}

fn extract_artifact_nonempty_str(artifact: Option<&Value>, keys: &[&str]) -> Option<String> {
    extract_json_nonempty_str(artifact, keys)
        .or_else(|| extract_json_nonempty_str(artifact.and_then(|v| v.get("spec")), keys))
}

fn revision_value_to_string(value: &Value) -> Option<String> {
    if let Some(n) = value.as_u64() {
        if n == 0 {
            return None;
        }
        return Some(n.to_string());
    }
    value
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
        .map(ToString::to_string)
}

fn extract_json_revision_str(value: Option<&Value>, keys: &[&str]) -> Option<String> {
    let obj = value?.as_object()?;
    for key in keys {
        if let Some(raw) = obj.get(*key)
            && let Some(parsed) = revision_value_to_string(raw)
        {
            return Some(parsed);
        }
    }
    None
}

fn extract_artifact_revision_str(artifact: Option<&Value>, keys: &[&str]) -> Option<String> {
    extract_json_revision_str(artifact, keys)
        .or_else(|| extract_json_revision_str(artifact.and_then(|v| v.get("spec")), keys))
}

fn validate_optional_sandbox_tests_passed(
    top_level: Option<&Value>,
    result: Option<&Value>,
) -> Result<Option<Value>, AppError> {
    let candidate = top_level.filter(|v| !v.is_null()).or_else(|| {
        let obj = result?.as_object()?;
        obj.get("sandbox_tests_passed")
            .or_else(|| obj.get("sandboxTestsPassed"))
            .filter(|v| !v.is_null())
    });
    let Some(val) = candidate else {
        return Ok(None);
    };
    if val.is_boolean() || val.as_u64().is_some() {
        Ok(Some(val.clone()))
    } else {
        Err(AppError::bad_request(
            "sandbox_tests_passed must be a boolean or non-negative integer",
        ))
    }
}

pub(crate) async fn synthesize_fde_change_proposal(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: CreateFdeChangeProposalRequest,
) -> Result<FdeProposalRecord, AppError> {
    let title = validate_foundry_bounded_text(&input.title, "title", 160)?;
    let goal = validate_foundry_bounded_text(&input.goal, "goal", 2000)?;
    let min_score = input.min_score.unwrap_or(1.0);
    if !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "min_score must be between 0.0 and 1.0",
        ));
    }
    if !input.input_samples.is_object() {
        return Err(AppError::bad_request("input_samples must be a JSON object"));
    }
    if !input.generated_changes.is_object() {
        return Err(AppError::bad_request(
            "generated_changes must be a JSON object",
        ));
    }
    let validated_mode = crate::validate_optional_fde_mode(input.mode.as_deref())?.map(|m| m.id);
    let (validated_artifact, artifact_digest) = match input.artifact.as_ref() {
        Some(raw_artifact) => {
            let (normalized, digest) = crate::validate_fde_proposal_artifact(raw_artifact)?;
            (Some(normalized), Some(digest))
        }
        None => (None, None),
    };
    let is_evolve_workflow_proposal = validated_mode.as_deref() == Some("evolve")
        || validated_artifact
            .as_ref()
            .and_then(|v| v.get("kind"))
            .and_then(Value::as_str)
            == Some("workflow_revision");
    if is_evolve_workflow_proposal {
        crate::validate_human_requester_subject(&principal.subject_id)?;
    }
    let validated_diff_summary = input
        .diff_summary
        .as_ref()
        .map(crate::validate_fde_proposal_diff_summary)
        .transpose()?;
    let (validated_verification_receipt, verification_status) =
        match input.verification_receipt.as_ref() {
            Some(raw_receipt) => {
                let (normalized, status) =
                    crate::validate_fde_proposal_verification_receipt(raw_receipt)?;
                (Some(normalized), Some(status))
            }
            None => (None, None),
        };

    let team = state.get_team(server.team_id).await?;
    if let Some(proj_id) = input.project_id {
        let proj = state.get_project(proj_id).await?;
        if proj.team_id != server.team_id {
            return Err(AppError::forbidden(
                "project_id does not belong to MCP server team",
            ));
        }
    }
    if let Some(wi_id) = input.work_item_id {
        let wi = state.get_work_item(wi_id).await?;
        if wi.team_id.is_some_and(|tid| tid != server.team_id) {
            return Err(AppError::forbidden(
                "work_item_id does not belong to MCP server team",
            ));
        }
    }
    if let Some(sess_id) = input.session_id {
        let sess = state.get_session(sess_id).await?;
        let ag = state.get_agent(sess.agent_id).await?;
        if ag.team_id.is_some_and(|tid| tid != server.team_id) {
            return Err(AppError::forbidden(
                "session_id does not belong to MCP server team",
            ));
        }
    }
    if let Some(app_id) = input.approval_id {
        let approval = state.get_approval(app_id).await?;
        let sess = state.get_session(approval.session_id).await?;
        let ag = state.get_agent(sess.agent_id).await?;
        if ag.team_id.is_some_and(|tid| tid != server.team_id) {
            return Err(AppError::forbidden(
                "approval_id does not belong to MCP server team",
            ));
        }
    }
    if let Some(rel_id) = input.agent_release_id {
        let rel = state
            .list_all_agent_releases()
            .await?
            .into_iter()
            .find(|r| r.id == rel_id)
            .ok_or_else(|| AppError::not_found("agent_release_id not found"))?;
        let ag = state.get_agent(rel.agent_id).await?;
        if ag.team_id.is_some_and(|tid| tid != server.team_id) {
            return Err(AppError::forbidden(
                "agent_release_id does not belong to MCP server team",
            ));
        }
    }

    let create_bundle = input.create_candidate_bundle.unwrap_or(false);
    let run_evolve = input.run_impact_evolve.unwrap_or(true);
    let mut blocking_reasons = Vec::new();
    if verification_status.as_deref() == Some("failed") {
        blocking_reasons.push("proposal verification_receipt reported failed status".to_string());
    }

    let validated_ontology_release = input
        .query
        .ontology_release
        .as_deref()
        .map(|rel| validate_foundry_bounded_text(rel, "ontology_release", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;

    // 1. Optional read-only Resource Catalog discovery snapshot
    let mut catalog_resource_count: i64 = 0;
    if server
        .tool_allowlist
        .iter()
        .any(|t| t == FOUNDRY_TOOL_LIST_RESOURCES)
    {
        let cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_LIST_RESOURCES)?;
        let secrets = resolve_mcp_runtime_secrets(state, server).await?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let mut cat_args = Map::new();
        if let Some(ref rel) = validated_ontology_release {
            cat_args.insert("ontologyRelease".to_string(), json!(rel));
        }
        let cat_resp = call_streamable_http_mcp_tool(
            cfg,
            FOUNDRY_TOOL_LIST_RESOURCES,
            &Value::Object(cat_args),
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await?;
        catalog_resource_count = cat_resp
            .result
            .get("items")
            .and_then(Value::as_array)
            .map(|items| items.len() as i64)
            .unwrap_or(0);
    }

    // 2. Cross-layer impact analysis & affected MDN Agents target routing
    let impact_plan = plan_foundry_impact_evolve(state, principal, server, &input.query).await?;

    // Pre-check empty coverage & unevaluated draft policy revisions before staging any Foundry CandidateBundle
    // so we never leave an orphan draft bundle or attest a bundle whose draft policy was not evaluated.
    let will_record_gate = create_bundle && run_evolve && input.policy.is_some();
    if will_record_gate && impact_plan.matched_targets.is_empty() {
        return Err(AppError::conflict(
            "no MDN Agents agent eval targets matched the Foundry change impact; refusing to stage bundle or attest empty coverage",
        ));
    }
    if will_record_gate && !input.policy_revision_ids.is_empty() {
        for &policy_id in &input.policy_revision_ids {
            let req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "policy_revision".to_string(),
                resource_id: Some(policy_id),
            };
            state.authorizer.authorize(principal, &req).await?;
            enforce_resource_scope(state, principal, &req).await?;
            let rev = state.get_policy_revision(policy_id).await?;
            if rev.status != "active" {
                return Err(AppError::conflict(format!(
                    "policy revision '{}' ({}) is '{}' and not active in the current eval policy context; refusing to record passing bundle gate attestation for an unevaluated draft policy",
                    rev.name, rev.id, rev.status
                )));
            }
        }
    }

    // 3. Optional non-mutating sample build diff
    let mut sample_diff_digest = None;
    let mut sample_diff_response = None;
    if let Some(ref diff_in) = input.sample_diff {
        if !diff_in.input_snapshots.is_object() {
            return Err(AppError::bad_request(
                "sample_diff.input_snapshots must be a JSON object mapping input aliases to snapshot UUIDs",
            ));
        }
        let cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_COMPARE_SAMPLE_BUILDS)?;
        let secrets = resolve_mcp_runtime_secrets(state, server).await?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let mut diff_args = Map::new();
        diff_args.insert(
            "baselinePipelineId".to_string(),
            json!(diff_in.baseline_pipeline_id.to_string()),
        );
        diff_args.insert(
            "candidatePipelineId".to_string(),
            json!(diff_in.candidate_pipeline_id.to_string()),
        );
        diff_args.insert(
            "inputSnapshots".to_string(),
            diff_in.input_snapshots.clone(),
        );
        if let Some(ref r) = diff_in.baseline_release {
            diff_args.insert(
                "baselineRelease".to_string(),
                json!(validate_foundry_bounded_text(
                    r,
                    "sample_diff.baseline_release",
                    MAX_FOUNDRY_NAME_LEN
                )?),
            );
        }
        if let Some(ref r) = diff_in.candidate_release {
            diff_args.insert(
                "candidateRelease".to_string(),
                json!(validate_foundry_bounded_text(
                    r,
                    "sample_diff.candidate_release",
                    MAX_FOUNDRY_NAME_LEN
                )?),
            );
        }
        let diff_resp = call_streamable_http_mcp_tool(
            cfg,
            FOUNDRY_TOOL_COMPARE_SAMPLE_BUILDS,
            &Value::Object(diff_args),
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await?;
        if !diff_resp.result.is_object() {
            return Err(AppError::bad_gateway(
                "MDN Foundry ontology_compare_sample_builds returned a non-object response",
            ));
        }
        sample_diff_digest = diff_resp
            .result
            .get("diffDigest")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let candidate_aborted = diff_resp
            .result
            .pointer("/aborted/candidate")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if candidate_aborted {
            blocking_reasons.push("candidate pipeline sample dry-run aborted".to_string());
        }
        sample_diff_response = Some(diff_resp.result);
    }

    // 4. Optional Unified Cross-Repo CandidateBundle staging (never activates!)
    let mut unified_bundle = None;
    if create_bundle {
        let release = validated_ontology_release
            .clone()
            .or_else(|| impact_plan.ontology_release.clone())
            .ok_or_else(|| {
                AppError::bad_request(
                    "ontology_release is required to stage a CandidateBundle when impact report omits ontologyRelease",
                )
            })?;
        let mut bundle_agents: Vec<Uuid> =
            input.query.target_agent_ids.clone().unwrap_or_else(|| {
                impact_plan
                    .matched_targets
                    .iter()
                    .map(|t| t.agent_id)
                    .collect()
            });
        bundle_agents.sort();
        bundle_agents.dedup();
        let bundle_name = input
            .bundle_name
            .clone()
            .unwrap_or_else(|| format!("fde-{}", &impact_plan.impact_digest[..12]));
        let receipt = create_foundry_unified_candidate_bundle(
            state,
            principal,
            server,
            CreateFoundryUnifiedBundleRequest {
                mcp_server_id: server.id,
                name: bundle_name,
                ontology_release: release,
                projection_fingerprint: None,
                base_bundle_digest: input.base_bundle_digest.clone(),
                pipelines: None,
                component_digests: None,
                solution_config_digest: None,
                agent_ids: bundle_agents,
                policy_revision_ids: input.policy_revision_ids.clone(),
                extra_artifacts: vec![],
            },
        )
        .await?;
        unified_bundle = Some(receipt);
    }

    // 5. Optional Impact-Driven Evolve regression verification (reusing impact_plan to prevent TOCTOU drift).
    // Never allow impact-driven agent evals to satisfy or bypass fail-closed workflow_revision governance.
    let mut evolve_result = None;
    if run_evolve && !is_evolve_workflow_proposal {
        let record_gate = unified_bundle.is_some() && input.policy.is_some();
        let eval_req = RunFoundryImpactEvolveRequest {
            query: input.query.clone(),
            min_score: Some(min_score),
            bundle_digest: unified_bundle.as_ref().map(|b| b.bundle_digest.clone()),
            policy: if record_gate {
                input.policy.clone()
            } else {
                None
            },
            record_bundle_evaluation: Some(record_gate),
            require_matched_targets: Some(record_gate),
            expires_at: None,
        };
        let res = execute_foundry_impact_evolve_with_plan(
            state,
            principal,
            server,
            impact_plan.clone(),
            &eval_req,
            unified_bundle.as_ref().map(|b| &b.staged_agent_versions),
        )
        .await?;
        if !res.overall_passed {
            blocking_reasons
                .push("impact-driven MDN Agents Evolve regression gate failed".to_string());
        }
        evolve_result = Some(res);
    }

    let evolve_result_json = match evolve_result {
        Some(ref res) => Some(serde_json::to_value(res)?),
        None => {
            if is_evolve_workflow_proposal {
                if let Some(supplied) = input.evolve_result.as_ref()
                    && !supplied.is_object()
                {
                    return Err(AppError::bad_request("evolve_result must be a JSON object"));
                }
                // Fail closed: workflow_revision / evolve proposals must be emitted exclusively by
                // POST /api/evolve/runs/{id}/execute so every approvable proposal stays bound 1:1
                // to an active evolve_fleet_run (no forged evidence, no resurrection of rejected or
                // cancelled proposals, and no detached duplicates). Never persist untrusted client
                // metrics verbatim on blocked_by_gate records.
                blocking_reasons.push(
                    "evolve workflow_revision proposals must be emitted exclusively through POST /api/evolve/runs/{id}/execute; direct POST /api/fde/proposals cannot mint, resurrect, or duplicate workflow_revision proposals"
                        .to_string(),
                );
                None
            } else if let Some(ref supplied) = input.evolve_result {
                if !supplied.is_object() {
                    return Err(AppError::bad_request("evolve_result must be a JSON object"));
                }
                if supplied.get("overall_passed").and_then(Value::as_bool) != Some(true) {
                    blocking_reasons.push(
                        "supplied evolve_result did not report overall_passed=true".to_string(),
                    );
                }
                Some(supplied.clone())
            } else {
                None
            }
        }
    };

    let status = if blocking_reasons.is_empty() {
        "awaiting_human_approval".to_string()
    } else {
        "blocked_by_gate".to_string()
    };
    let proposal_id = Uuid::new_v4();
    let created_at = Utc::now();

    let mut effective_work_item_id = input.work_item_id;
    if effective_work_item_id.is_none() && input.create_work_item == Some(true) {
        let wi = state
            .create_work_item(CreateWorkItem {
                organization_id: Some(team.organization_id),
                team_id: Some(server.team_id),
                project_id: input.project_id,
                title: format!("[FDE Proposal] {title}"),
                description: Some(goal.clone()),
                source: "manual".to_string(),
                source_url: None,
                status: "open".to_string(),
                priority: "normal".to_string(),
                assignee: None,
                metadata: json!({
                    "fde_proposal_id": proposal_id,
                    "mcp_server_id": server.id,
                    "impact_digest": impact_plan.impact_digest,
                }),
            })
            .await?;
        effective_work_item_id = Some(wi.id);
    }

    let artifact_kind = validated_artifact
        .as_ref()
        .and_then(|value| value.get("kind"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let mut generated_changes = input.generated_changes;
    if let Some(sess_id) = input.session_id {
        let artifact = state
            .insert_artifact(Artifact {
                id: Uuid::new_v4(),
                session_id: sess_id,
                artifact_type: "fde_proposal".to_string(),
                name: format!("fde-proposal-{proposal_id}.json"),
                path: None,
                content: json!({
                    "proposal_id": proposal_id,
                    "title": title,
                    "goal": goal,
                    "status": status,
                    "mode": validated_mode,
                    "artifact_kind": artifact_kind,
                    "artifact_digest": artifact_digest,
                    "verification_status": verification_status,
                    "impact_digest": impact_plan.impact_digest,
                    "bundle_digest": unified_bundle.as_ref().map(|b| b.bundle_digest.as_str()),
                }),
                created_at,
            })
            .await?;
        if let Some(map) = generated_changes.as_object_mut() {
            map.insert("session_artifact_id".to_string(), json!(artifact.id));
        }
    }

    let impact_plan_json = serde_json::to_value(&impact_plan)?;
    let unified_bundle_json = unified_bundle
        .as_ref()
        .map(serde_json::to_value)
        .transpose()?;

    let persisted = state
        .create_fde_proposal(FdeProposalRecord {
            id: proposal_id,
            proposal_id,
            tenant_id: state.current_tenant_id(),
            team_id: server.team_id,
            project_id: input.project_id,
            mcp_server_id: server.id,
            work_item_id: effective_work_item_id,
            approval_id: input.approval_id,
            agent_release_id: input.agent_release_id,
            title: title.clone(),
            goal,
            status: status.clone(),
            approval_required: true,
            blocking_reasons,
            input_samples: input.input_samples,
            generated_changes,
            catalog_resource_count,
            impact_plan: impact_plan_json,
            sample_diff_digest: sample_diff_digest.clone(),
            sample_diff_response,
            unified_bundle: unified_bundle_json,
            evolve_result: evolve_result_json,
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
            created_by: principal.subject_id.clone(),
            created_at,
            updated_at: created_at,
            mode: validated_mode.clone(),
            artifact: validated_artifact,
            artifact_digest: artifact_digest.clone(),
            diff_summary: validated_diff_summary,
            verification_receipt: validated_verification_receipt,
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: Vec::new(),
        })
        .await?;

    state
        .append_audit_log(new_audit_log(
            input.session_id,
            "user",
            None,
            "fde.proposal_synthesized",
            "fde_proposal",
            Some(persisted.id),
            json!({
                "subject": principal.subject_id,
                "proposal_id": persisted.id,
                "team_id": persisted.team_id,
                "project_id": persisted.project_id,
                "mcp_server_id": server.id,
                "work_item_id": persisted.work_item_id,
                "title": title,
                "status": status,
                "mode": validated_mode,
                "artifact_kind": artifact_kind,
                "artifact_digest": artifact_digest,
                "verification_status": verification_status,
                "approval_required": true,
                "impact_digest": impact_plan.impact_digest,
                "sample_diff_digest": sample_diff_digest,
                "bundle_digest": unified_bundle.as_ref().map(|b| b.bundle_digest.as_str()),
                "evolve_passed": persisted
                    .evolve_result
                    .as_ref()
                    .and_then(|v| v.get("overall_passed"))
                    .and_then(Value::as_bool),
            }),
        ))
        .await?;

    Ok(persisted)
}

pub(crate) async fn approve_fde_proposal(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
    input: ApproveFdeProposalRequest,
) -> Result<FdeProposalRecord, AppError> {
    let existing = state.get_fde_proposal(id).await?;
    if existing.status != "awaiting_human_approval" {
        return Err(AppError::conflict(format!(
            "FDE proposal in status '{}' cannot be approved; status must be 'awaiting_human_approval'",
            existing.status
        )));
    }
    let approver_subject = principal.subject_id.trim();
    let creator_subject = existing.created_by.trim();
    if approver_subject.is_empty() || creator_subject.is_empty() {
        return Err(AppError::forbidden(
            "four-eyes policy violation: approver and creator subjects must be non-empty",
        ));
    }
    if approver_subject.eq_ignore_ascii_case(creator_subject) {
        return Err(AppError::forbidden(
            "four-eyes policy violation: FDE proposal creator cannot approve their own proposal",
        ));
    }
    let comment = input
        .comment
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_foundry_bounded_text(s, "comment", 1000))
        .transpose()?;
    let now = Utc::now();
    let updated = state
        .transition_fde_proposal(
            id,
            &["awaiting_human_approval"],
            FdeProposalTransitionUpdate {
                new_status: "approved".to_string(),
                approved_by: Some(approver_subject.to_string()),
                approved_at: Some(now),
                approval_comment: comment,
                updated_at: now,
                ..Default::default()
            },
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "fde.proposal_approved",
            "fde_proposal",
            Some(updated.id),
            json!({
                "proposal_id": updated.id,
                "mode": updated.mode,
                "artifact_digest": updated.artifact_digest,
                "created_by": updated.created_by,
                "approved_by": updated.approved_by,
                "approval_comment": updated.approval_comment,
                "approved_at": updated.approved_at,
            }),
        ))
        .await?;
    Ok(updated)
}

pub(crate) async fn reject_fde_proposal(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
    input: RejectFdeProposalRequest,
) -> Result<FdeProposalRecord, AppError> {
    let reason = validate_foundry_bounded_text(&input.reason, "reason", 1000)?;
    let existing = state.get_fde_proposal(id).await?;
    if existing.status != "awaiting_human_approval" {
        return Err(AppError::conflict(format!(
            "FDE proposal in status '{}' cannot be rejected; status must be 'awaiting_human_approval'",
            existing.status
        )));
    }
    let now = Utc::now();
    let updated = state
        .transition_fde_proposal(
            id,
            &["awaiting_human_approval"],
            FdeProposalTransitionUpdate {
                new_status: "rejected".to_string(),
                rejected_by: Some(principal.subject_id.clone()),
                rejected_at: Some(now),
                rejection_reason: Some(reason),
                updated_at: now,
                ..Default::default()
            },
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "fde.proposal_rejected",
            "fde_proposal",
            Some(updated.id),
            json!({
                "proposal_id": updated.id,
                "rejected_by": updated.rejected_by,
                "rejection_reason": updated.rejection_reason,
                "rejected_at": updated.rejected_at,
            }),
        ))
        .await?;
    Ok(updated)
}

pub(crate) async fn continue_fde_proposal(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
    input: ContinueFdeProposalRequest,
) -> Result<FdeProposalRecord, AppError> {
    let note = input
        .note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_foundry_bounded_text(s, "note", 1000))
        .transpose()?;
    let proposal = state.get_fde_proposal(id).await?;
    if extract_json_nonempty_str(proposal.artifact.as_ref(), &["kind"]).as_deref()
        == Some("workflow_revision")
    {
        return Err(AppError::conflict(
            "workflow_revision proposals cannot use generic /continue; use POST /api/fde/proposals/{id}/apply-receipt and POST /api/fde/proposals/{id}/verify-apply for server-verified publication readback",
        ));
    }
    if proposal.status != "approved" {
        return Err(AppError::conflict(format!(
            "FDE proposal in status '{}' cannot continue; status must be 'approved'",
            proposal.status
        )));
    }
    let Some(ref approved_by) = proposal.approved_by else {
        return Err(AppError::conflict(
            "FDE proposal is missing recorded human approver",
        ));
    };
    if approved_by
        .trim()
        .eq_ignore_ascii_case(proposal.created_by.trim())
    {
        return Err(AppError::forbidden(
            "four-eyes policy violation: FDE proposal cannot continue when creator matches approver",
        ));
    }

    let server = state.get_mcp_server_by_id(proposal.mcp_server_id).await?;
    let expected_impact_digest = proposal
        .impact_plan
        .get("impact_digest")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .ok_or_else(|| AppError::conflict("FDE proposal impact_plan is missing impact_digest"))?;
    let expected_release = proposal
        .unified_bundle
        .as_ref()
        .and_then(|b| b.get("ontology_release"))
        .and_then(Value::as_str)
        .or_else(|| {
            proposal
                .impact_plan
                .get("ontology_release")
                .and_then(Value::as_str)
        })
        .map(ToString::to_string);

    // Live Foundry MCP readback verification (never invokes activate or publish!).
    let live_foundry_release: Option<String>;
    let mut live_catalog_resource_count: Option<usize> = None;
    let mut live_readback_tool = FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT;

    if server
        .tool_allowlist
        .iter()
        .any(|t| t == FOUNDRY_TOOL_LIST_RESOURCES)
    {
        let cfg = validate_governed_foundry_server(&server, FOUNDRY_TOOL_LIST_RESOURCES)?;
        let secrets = resolve_mcp_runtime_secrets(state, &server).await?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let mut cat_args = Map::new();
        if let Some(ref rel) = expected_release {
            cat_args.insert("ontologyRelease".to_string(), json!(rel));
        }
        let cat_resp = call_streamable_http_mcp_tool(
            cfg,
            FOUNDRY_TOOL_LIST_RESOURCES,
            &Value::Object(cat_args),
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await?;
        live_readback_tool = FOUNDRY_TOOL_LIST_RESOURCES;
        live_foundry_release = cat_resp
            .result
            .get("ontologyRelease")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        live_catalog_resource_count = cat_resp
            .result
            .get("items")
            .and_then(Value::as_array)
            .map(Vec::len);
    } else {
        let cfg = validate_governed_foundry_server(&server, FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT)?;
        let secrets = resolve_mcp_runtime_secrets(state, &server).await?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let mut probe_args = Map::new();
        if let Some(ref rel) = expected_release {
            probe_args.insert("ontologyRelease".to_string(), json!(rel));
        }
        let probe_resp = call_streamable_http_mcp_tool(
            cfg,
            FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT,
            &Value::Object(probe_args),
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await?;
        live_foundry_release = probe_resp
            .result
            .get("ontologyRelease")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
    }

    if let Some(ref exp_rel) = expected_release {
        match live_foundry_release.as_deref() {
            Some(live_rel) if live_rel == exp_rel.as_str() => {}
            Some(live_rel) => {
                return Err(AppError::conflict(format!(
                    "Foundry ontologyRelease drifted from '{}' to '{}' before FDE continuation completed",
                    exp_rel, live_rel
                )));
            }
            None => {
                return Err(AppError::conflict(format!(
                    "Foundry readback omitted ontologyRelease; cannot verify expected release '{}' before FDE continuation completed",
                    exp_rel
                )));
            }
        }
    }

    // Re-verify staged unified CandidateBundle external_artifacts digests if a bundle was staged.
    let mut verified_bundle_digest: Option<String> = None;
    let mut verified_bundle_rid: Option<String> = None;
    let mut verified_agent_config_digest: Option<String> = None;
    let mut verified_external_artifact_count = 0usize;
    if let Some(ref bundle_val) = proposal.unified_bundle {
        let receipt: FoundryUnifiedBundleReceipt = serde_json::from_value(bundle_val.clone())
            .map_err(|err| {
                AppError::conflict(format!("invalid persisted unified_bundle receipt: {err}"))
            })?;
        for (alias, binding) in &receipt.external_artifacts {
            if let Some(agent_id_str) = alias.strip_prefix("agent:") {
                let agent_id = Uuid::parse_str(agent_id_str)
                    .map_err(|_| AppError::conflict("invalid staged agent alias UUID"))?;
                let agent = state.get_agent(agent_id).await?;
                let expected_ver_id = receipt
                    .staged_agent_versions
                    .get(&agent_id)
                    .copied()
                    .ok_or_else(|| {
                        AppError::conflict("missing staged_agent_versions entry for bundle agent")
                    })?;
                let versions = state.list_agent_versions(agent_id).await?;
                let ver = versions
                    .into_iter()
                    .find(|v| v.id == expected_ver_id)
                    .ok_or_else(|| {
                        AppError::conflict(format!(
                            "staged AgentVersion {} for agent {} no longer exists",
                            expected_ver_id, agent.id
                        ))
                    })?;
                let recomputed_digest = sha256_hex_json(&json!({
                    "agent_id": agent.id,
                    "agent_version_id": ver.id,
                    "version": ver.version,
                    "provider": ver.provider,
                    "model": ver.model,
                    "system_prompt": ver.system_prompt,
                    "tools": ver.tools,
                    "mcp_server_ids": ver.mcp_server_ids,
                    "semantic_scopes": ver.semantic_scopes,
                }));
                if recomputed_digest != binding.digest {
                    return Err(AppError::conflict(format!(
                        "staged AgentVersion {} digest drifted since FDE bundle creation",
                        ver.id
                    )));
                }
            } else if let Some(policy_id_str) = alias.strip_prefix("policy:") {
                let policy_id = Uuid::parse_str(policy_id_str)
                    .map_err(|_| AppError::conflict("invalid staged policy alias UUID"))?;
                let rev = state.get_policy_revision(policy_id).await?;
                let recomputed_digest = sha256_hex_json(&json!({
                    "policy_revision_id": rev.id,
                    "name": rev.name,
                    "status": rev.status,
                    "body": rev.body,
                }));
                if recomputed_digest != binding.digest {
                    return Err(AppError::conflict(format!(
                        "staged PolicyRevision {} digest drifted since FDE bundle creation",
                        rev.id
                    )));
                }
            }
            verified_external_artifact_count += 1;
        }
        let recomputed_agent_cfg_digest =
            sha256_hex_json(&serde_json::to_value(&receipt.external_artifacts)?);
        if recomputed_agent_cfg_digest != receipt.agent_config_digest {
            return Err(AppError::conflict(
                "unified CandidateBundle agent_config_digest no longer matches external_artifacts",
            ));
        }
        verified_bundle_digest = Some(receipt.bundle_digest);
        verified_bundle_rid = Some(receipt.bundle_rid);
        verified_agent_config_digest = Some(receipt.agent_config_digest);
    }

    let mut eval_suite_digests: Vec<String> = Vec::new();
    let mut seen_eval_suite_digests: HashSet<String> = HashSet::new();
    let mut evolve_overall_passed: Option<bool> = None;
    if let Some(ref evolve_val) = proposal.evolve_result {
        let passed = evolve_val.get("overall_passed").and_then(Value::as_bool);
        if passed == Some(false) {
            return Err(AppError::conflict(
                "FDE proposal evolve_result did not pass regression verification",
            ));
        }
        evolve_overall_passed = passed;
        if let Some(digest) = evolve_val.get("eval_suite_digest").and_then(Value::as_str)
            && seen_eval_suite_digests.insert(digest.to_string())
        {
            eval_suite_digests.push(digest.to_string());
        }
        if let Some(executions) = evolve_val.get("executions").and_then(Value::as_array) {
            for exec in executions {
                if let Some(digest) = exec
                    .pointer("/bundle_evaluation/eval_suite_digest")
                    .and_then(Value::as_str)
                    && seen_eval_suite_digests.insert(digest.to_string())
                {
                    eval_suite_digests.push(digest.to_string());
                }
            }
        }
    }

    let now = Utc::now();
    let delivery_readback = json!({
        "verified": true,
        "customer_grade": false,
        "auto_activated": false,
        "continued_by": principal.subject_id,
        "continued_at": now,
        "note": note,
        "mcp_server_id": server.id,
        "mcp_server_name": server.name,
        "readback_tool": live_readback_tool,
        "bundle_digest": verified_bundle_digest,
        "bundle_rid": verified_bundle_rid,
        "agent_config_digest": verified_agent_config_digest,
        "verified_external_artifact_count": verified_external_artifact_count,
        "expected_ontology_release": expected_release,
        "live_foundry_release": live_foundry_release,
        "live_catalog_resource_count": live_catalog_resource_count,
        "impact_digest": expected_impact_digest,
        "sample_diff_digest": proposal.sample_diff_digest,
        "evolve_overall_passed": evolve_overall_passed,
        "eval_suite_digests": eval_suite_digests,
    });

    let updated = state
        .transition_fde_proposal(
            id,
            &["approved"],
            FdeProposalTransitionUpdate {
                new_status: "completed".to_string(),
                delivery_readback: Some(delivery_readback.clone()),
                updated_at: now,
                ..Default::default()
            },
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "fde.proposal_continued",
            "fde_proposal",
            Some(updated.id),
            json!({
                "proposal_id": updated.id,
                "continued_by": principal.subject_id,
                "bundle_digest": verified_bundle_digest,
                "impact_digest": expected_impact_digest,
                "eval_suite_digests": eval_suite_digests,
            }),
        ))
        .await?;
    Ok(updated)
}

pub(crate) async fn cancel_fde_proposal(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
    input: CancelFdeProposalRequest,
) -> Result<FdeProposalRecord, AppError> {
    let cancel_reason = match input.cancel_reason.as_deref() {
        Some(raw) => validate_foundry_bounded_text(raw, "cancel_reason", 1000)?,
        None => "cancelled by operator".to_string(),
    };
    let existing = state.get_fde_proposal(id).await?;
    if !matches!(
        existing.status.as_str(),
        "blocked_by_gate" | "awaiting_human_approval" | "approved"
    ) {
        return Err(AppError::conflict(format!(
            "FDE proposal in terminal status '{}' cannot be cancelled",
            existing.status
        )));
    }
    let now = Utc::now();
    let updated = state
        .transition_fde_proposal(
            id,
            &["blocked_by_gate", "awaiting_human_approval", "approved"],
            FdeProposalTransitionUpdate {
                new_status: "cancelled".to_string(),
                cancelled_by: Some(principal.subject_id.clone()),
                cancelled_at: Some(now),
                cancel_reason: Some(cancel_reason),
                updated_at: now,
                ..Default::default()
            },
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "fde.proposal_cancelled",
            "fde_proposal",
            Some(updated.id),
            json!({
                "proposal_id": updated.id,
                "cancelled_by": updated.cancelled_by,
                "cancel_reason": updated.cancel_reason,
                "cancelled_at": updated.cancelled_at,
            }),
        ))
        .await?;
    Ok(updated)
}

pub(crate) async fn record_fde_proposal_apply_receipt(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
    input: RecordFdeProposalApplyReceiptRequest,
) -> Result<FdeProposalRecord, AppError> {
    let outcome = input.outcome.trim().to_ascii_lowercase();
    if !matches!(outcome.as_str(), "applied" | "execution_failed") {
        return Err(AppError::bad_request(
            "outcome must be 'applied' or 'execution_failed'",
        ));
    }
    let base_release_digest = input
        .base_release_digest
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "base_release_digest", 256))
        .transpose()?;
    let input_release_digest = input
        .release_digest
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "release_digest", 256))
        .transpose()?;
    let input_function_name = input
        .function_name
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "function_name", 128))
        .transpose()?;
    let input_function_id = input
        .function_id
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "function_id", 128))
        .transpose()?;
    let input_view_id = input
        .view_id
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "view_id", 128))
        .transpose()?;
    let input_installation_id = input
        .installation_id
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "installation_id", 128))
        .transpose()?;
    let input_workflow_id = input
        .workflow_id
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "workflow_id", 128))
        .transpose()?;
    let input_base_revision = input
        .base_revision
        .as_ref()
        .filter(|v| !v.is_null())
        .map(|raw| crate::parse_revision_value(raw, "base_revision"))
        .transpose()?;
    let input_candidate_revision = input
        .candidate_revision
        .as_ref()
        .filter(|v| !v.is_null())
        .map(|raw| crate::parse_revision_value(raw, "candidate_revision"))
        .transpose()?;
    let input_published_revision = input
        .published_revision
        .as_ref()
        .filter(|v| !v.is_null())
        .map(|raw| crate::parse_revision_value(raw, "published_revision"))
        .transpose()?;
    let input_failure_reason = input
        .failure_reason
        .as_deref()
        .map(|raw| validate_foundry_bounded_text(raw, "failure_reason", 128))
        .transpose()?;
    let sandbox_tests_passed = validate_optional_sandbox_tests_passed(
        input.sandbox_tests_passed.as_ref(),
        input.result.as_ref(),
    )?;
    let validated_error = input
        .error
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.len() > 4000 {
                return Err(AppError::bad_request("error must be at most 4000 bytes"));
            }
            if s.chars()
                .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
            {
                return Err(AppError::bad_request(
                    "error cannot contain non-whitespace control characters",
                ));
            }
            Ok(s.to_string())
        })
        .transpose()?;

    let applied_by = principal.subject_id.trim();
    if applied_by.is_empty() {
        return Err(AppError::forbidden(
            "apply-receipt requires a non-empty authenticated executor subject",
        ));
    }

    let proposal = state.get_fde_proposal(id).await?;
    if proposal.status != "approved" {
        return Err(AppError::conflict(format!(
            "FDE proposal in status '{}' cannot record apply receipt; status must be 'approved'",
            proposal.status
        )));
    }

    let creator = proposal.created_by.trim();
    let Some(approver) = proposal
        .approved_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(AppError::forbidden(
            "four-eyes policy violation: FDE proposal is missing recorded independent approver",
        ));
    };
    if creator.is_empty() || approver.eq_ignore_ascii_case(creator) {
        return Err(AppError::forbidden(
            "four-eyes policy violation: FDE proposal cannot be applied when creator matches approver",
        ));
    }

    let presented_digest = input
        .expected_artifact_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(stored_digest) = proposal
        .artifact_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Some(artifact) = proposal.artifact.as_ref()
            && !crate::stored_artifact_digest_matches(artifact, stored_digest)
        {
            return Err(AppError::conflict(
                "artifact_digest_mismatch: stored proposal artifact no longer matches canonical artifact_digest",
            ));
        }
        let Some(expected) = presented_digest else {
            return Err(AppError::conflict(
                "artifact_digest_mismatch: expected_artifact_digest is required for artifact-backed proposals",
            ));
        };
        if !constant_time_digest_eq(expected, stored_digest) {
            return Err(AppError::conflict(
                "artifact_digest_mismatch: expected_artifact_digest does not match canonical proposal artifact_digest",
            ));
        }
    } else if presented_digest.is_some() {
        return Err(AppError::conflict(
            "artifact_digest_mismatch: expected_artifact_digest supplied but proposal has no stored artifact_digest",
        ));
    }

    if proposal.execution_receipt.is_some() {
        return Err(AppError::conflict(
            "FDE proposal already has an immutable execution_receipt",
        ));
    }

    let effective_base_release_digest = base_release_digest.or_else(|| {
        extract_json_nonempty_str(
            proposal.artifact.as_ref(),
            &["base_release_digest", "baseReleaseDigest"],
        )
    });
    let release_digest = input_release_digest.or_else(|| {
        extract_json_nonempty_str(
            input.result.as_ref(),
            &[
                "release_digest",
                "releaseDigest",
                "new_release_digest",
                "ontology_release_digest",
            ],
        )
    });
    let pipeline_id = extract_json_nonempty_str(
        input.result.as_ref(),
        &["pipeline_id", "pipelineId"],
    )
    .or_else(|| {
        extract_json_nonempty_str(proposal.artifact.as_ref(), &["pipeline_id", "pipelineId"])
    });
    let branch_id = extract_json_nonempty_str(input.result.as_ref(), &["branch_id", "branchId"])
        .or_else(|| {
            extract_json_nonempty_str(proposal.artifact.as_ref(), &["branch_id", "branchId"])
        });
    let target_ontology = extract_json_nonempty_str(
        input.result.as_ref(),
        &["target_ontology", "targetOntology"],
    )
    .or_else(|| {
        extract_json_nonempty_str(
            proposal.artifact.as_ref(),
            &["target_ontology", "targetOntology"],
        )
    });
    let artifact_kind = extract_json_nonempty_str(proposal.artifact.as_ref(), &["kind"]);
    let is_wasm_function = artifact_kind.as_deref() == Some("wasm_function");
    let function_name = input_function_name
        .or_else(|| {
            extract_json_nonempty_str(input.result.as_ref(), &["function_name", "functionName"])
        })
        .or_else(|| {
            if is_wasm_function {
                extract_json_nonempty_str(input.result.as_ref(), &["name"]).or_else(|| {
                    extract_artifact_nonempty_str(
                        proposal.artifact.as_ref(),
                        &["function_name", "functionName", "name"],
                    )
                })
            } else {
                extract_artifact_nonempty_str(
                    proposal.artifact.as_ref(),
                    &["function_name", "functionName"],
                )
            }
        });
    let function_id = input_function_id
        .or_else(|| {
            extract_json_nonempty_str(input.result.as_ref(), &["function_id", "functionId"])
        })
        .or_else(|| {
            extract_artifact_nonempty_str(
                proposal.artifact.as_ref(),
                &["function_id", "functionId"],
            )
        });
    let view_id = input_view_id
        .or_else(|| extract_json_nonempty_str(input.result.as_ref(), &["view_id", "viewId"]))
        .or_else(|| {
            extract_artifact_nonempty_str(proposal.artifact.as_ref(), &["view_id", "viewId"])
        });
    let installation_id = input_installation_id
        .or_else(|| {
            extract_json_nonempty_str(
                input.result.as_ref(),
                &["installation_id", "installationId"],
            )
        })
        .or_else(|| {
            extract_artifact_nonempty_str(
                proposal.artifact.as_ref(),
                &["installation_id", "installationId"],
            )
        });
    let is_workflow_revision = artifact_kind.as_deref() == Some("workflow_revision");
    let artifact_workflow_id =
        extract_artifact_nonempty_str(proposal.artifact.as_ref(), &["workflow_id", "workflowId"]);
    let artifact_base_revision = extract_artifact_revision_str(
        proposal.artifact.as_ref(),
        &["base_revision", "baseRevision"],
    );
    let artifact_candidate_revision = extract_artifact_revision_str(
        proposal.artifact.as_ref(),
        &["candidate_revision", "candidateRevision"],
    );
    let supplied_workflow_id = input_workflow_id.or_else(|| {
        extract_json_nonempty_str(input.result.as_ref(), &["workflow_id", "workflowId"])
    });
    let supplied_base_revision = input_base_revision.or_else(|| {
        extract_json_revision_str(input.result.as_ref(), &["base_revision", "baseRevision"])
    });
    let supplied_candidate_revision = input_candidate_revision.or_else(|| {
        extract_json_revision_str(
            input.result.as_ref(),
            &["candidate_revision", "candidateRevision"],
        )
    });
    let published_revision = input_published_revision.or_else(|| {
        extract_json_revision_str(
            input.result.as_ref(),
            &["published_revision", "publishedRevision", "revision"],
        )
    });
    if is_workflow_revision {
        if let (Some(expected), Some(actual)) = (
            artifact_workflow_id.as_deref(),
            supplied_workflow_id.as_deref(),
        ) && expected != actual
        {
            return Err(AppError::conflict(format!(
                "apply-receipt workflow_id '{actual}' does not match approved workflow_revision artifact workflowId '{expected}'"
            )));
        }
        if let (Some(expected), Some(actual)) = (
            artifact_base_revision.as_deref(),
            supplied_base_revision.as_deref(),
        ) && expected != actual
        {
            return Err(AppError::conflict(format!(
                "apply-receipt base_revision '{actual}' does not match approved workflow_revision artifact baseRevision '{expected}'"
            )));
        }
        if let (Some(expected), Some(actual)) = (
            artifact_candidate_revision.as_deref(),
            supplied_candidate_revision.as_deref(),
        ) && expected != actual
        {
            return Err(AppError::conflict(format!(
                "apply-receipt candidate_revision '{actual}' does not match approved workflow_revision artifact candidateRevision '{expected}'"
            )));
        }
        if outcome == "applied" {
            let Some(ref pub_rev) = published_revision else {
                return Err(AppError::bad_request(
                    "workflow_revision apply-receipt with outcome 'applied' requires published_revision",
                ));
            };
            if artifact_base_revision.as_deref() == Some(pub_rev.as_str()) {
                return Err(AppError::conflict(format!(
                    "workflow_revision apply-receipt published_revision '{pub_rev}' cannot equal baseRevision"
                )));
            }
            if let Some(ref expected_cand) = artifact_candidate_revision
                && pub_rev != expected_cand
            {
                return Err(AppError::conflict(format!(
                    "workflow_revision apply-receipt published_revision '{pub_rev}' does not match approved candidateRevision '{expected_cand}'"
                )));
            }
        }
    }
    let workflow_id = supplied_workflow_id.or(artifact_workflow_id);
    let base_revision = supplied_base_revision.or(artifact_base_revision);
    let candidate_revision = supplied_candidate_revision.or(artifact_candidate_revision);
    let extracted_failure_reason = input_failure_reason.or_else(|| {
        extract_json_nonempty_str(
            input.result.as_ref(),
            &["failure_reason", "failureReason", "reason", "code"],
        )
    });
    let is_stale_base = outcome == "execution_failed"
        && (extracted_failure_reason
            .as_deref()
            .is_some_and(|r| r.eq_ignore_ascii_case("stale_base"))
            || validated_error.as_deref().is_some_and(|e| {
                let lower = e.to_ascii_lowercase();
                lower.contains("stale_base")
                    || (lower.contains("base revision") && lower.contains("stale"))
            }));
    let effective_failure_reason = if is_stale_base {
        Some("stale_base".to_string())
    } else {
        extracted_failure_reason
    };

    let now = Utc::now();
    let applied_by_owned = applied_by.to_string();
    let verification_status = if is_workflow_revision && outcome == "applied" {
        "awaiting_verification"
    } else if outcome == "applied" {
        "verified"
    } else if is_stale_base {
        "stale_base"
    } else {
        "failed"
    };
    let execution_receipt = json!({
        "outcome": outcome,
        "artifact_digest": proposal.artifact_digest,
        "expected_artifact_digest": presented_digest,
        "digest_verified": proposal.artifact_digest.is_some(),
        "base_release_digest": effective_base_release_digest,
        "release_digest": release_digest,
        "pipeline_id": pipeline_id,
        "branch_id": branch_id,
        "function_name": function_name,
        "function_id": function_id,
        "view_id": view_id,
        "installation_id": installation_id,
        "workflow_id": workflow_id,
        "base_revision": base_revision,
        "candidate_revision": candidate_revision,
        "published_revision": published_revision,
        "failure_reason": effective_failure_reason,
        "stale_base": is_stale_base,
        "rebase_recommended": is_stale_base,
        "sandbox_tests_passed": sandbox_tests_passed,
        "target_ontology": target_ontology,
        "artifact_kind": artifact_kind,
        "verification_status": verification_status,
        "verified_by_readback": !is_workflow_revision && outcome == "applied",
        "verified_published_revision": Value::Null,
        "verified_published_digest": Value::Null,
        "verified_at": Value::Null,
        "verified_by": Value::Null,
        "created_by": proposal.created_by,
        "approved_by": approver,
        "approved_at": proposal.approved_at,
        "applied_by": applied_by_owned,
        "applied_at": now,
        "result": input.result,
        "error": validated_error,
    });

    // CRITICAL CLOSED-LOOP INVARIANT (Finding #9):
    // workflow_revision proposals MUST NOT blindly trust caller-reported outcome == "applied".
    // Persist 'awaiting_verification' first (without marking evolve_fleet_run 'applied'), then
    // verify Foundry publication readback via ontology_inspect_workflow_revisions before promoting
    // to 'applied'.
    if is_workflow_revision && outcome == "applied" {
        let awaiting = state
            .transition_fde_proposal_with_evolve_sync(
                id,
                &["approved"],
                FdeProposalTransitionUpdate {
                    new_status: "awaiting_verification".to_string(),
                    applied_by: Some(applied_by_owned.clone()),
                    applied_at: Some(now),
                    execution_receipt: Some(execution_receipt.clone()),
                    updated_at: now,
                    ..Default::default()
                },
                None,
            )
            .await?;

        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "fde.proposal_apply_reported",
                "fde_proposal",
                Some(awaiting.id),
                json!({
                    "proposal_id": awaiting.id,
                    "outcome": outcome,
                    "verification_status": "awaiting_verification",
                    "workflow_id": workflow_id,
                    "base_revision": base_revision,
                    "candidate_revision": candidate_revision,
                    "reported_published_revision": published_revision,
                    "applied_by": applied_by_owned,
                }),
            ))
            .await?;

        if input.verify_immediately == Some(false) {
            return Ok(awaiting);
        }
        return verify_workflow_revision_apply_readback(
            state,
            principal,
            awaiting,
            presented_digest,
            false,
        )
        .await;
    }

    let (next_run_status, run_stop_reason) =
        crate::store_evolve_fleet::compute_evolve_fleet_apply_sync_fields(
            &outcome,
            is_stale_base,
            published_revision.as_deref(),
            effective_failure_reason.as_deref(),
        );
    let updated = state
        .transition_fde_proposal_with_evolve_sync(
            id,
            &["approved"],
            FdeProposalTransitionUpdate {
                new_status: outcome.clone(),
                applied_by: Some(applied_by_owned.clone()),
                applied_at: Some(now),
                execution_receipt: Some(execution_receipt.clone()),
                updated_at: now,
                ..Default::default()
            },
            Some((next_run_status, &run_stop_reason)),
        )
        .await?;

    let audit_action = if outcome == "applied" {
        "fde.proposal_applied"
    } else {
        "fde.proposal_apply_failed"
    };
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            audit_action,
            "fde_proposal",
            Some(updated.id),
            json!({
                "proposal_id": updated.id,
                "outcome": outcome,
                "mode": updated.mode,
                "artifact_digest": updated.artifact_digest,
                "base_release_digest": effective_base_release_digest,
                "release_digest": release_digest,
                "pipeline_id": pipeline_id,
                "branch_id": branch_id,
                "function_name": function_name,
                "function_id": function_id,
                "view_id": view_id,
                "installation_id": installation_id,
                "workflow_id": workflow_id,
                "base_revision": base_revision,
                "candidate_revision": candidate_revision,
                "published_revision": published_revision,
                "failure_reason": effective_failure_reason,
                "stale_base": is_stale_base,
                "sandbox_tests_passed": sandbox_tests_passed,
                "created_by": updated.created_by,
                "approved_by": updated.approved_by,
                "applied_by": updated.applied_by,
                "applied_at": updated.applied_at,
                "error": validated_error,
            }),
        ))
        .await?;
    Ok(updated)
}

pub(crate) async fn verify_fde_proposal_apply(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
    input: VerifyFdeProposalApplyRequest,
) -> Result<FdeProposalRecord, AppError> {
    let verifier = principal.subject_id.trim();
    if verifier.is_empty() {
        return Err(AppError::forbidden(
            "verify-apply requires a non-empty authenticated subject",
        ));
    }
    let proposal = state.get_fde_proposal(id).await?;
    if extract_json_nonempty_str(proposal.artifact.as_ref(), &["kind"]).as_deref()
        != Some("workflow_revision")
    {
        return Err(AppError::conflict(
            "POST /api/fde/proposals/{id}/verify-apply is only supported for workflow_revision proposals",
        ));
    }
    if !matches!(
        proposal.status.as_str(),
        "awaiting_verification" | "approved"
    ) {
        return Err(AppError::conflict(format!(
            "FDE proposal in status '{}' cannot run verify-apply; status must be 'awaiting_verification' or 'approved'",
            proposal.status
        )));
    }
    let creator = proposal.created_by.trim();
    let Some(approver) = proposal
        .approved_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(AppError::forbidden(
            "four-eyes policy violation: FDE proposal is missing recorded independent approver",
        ));
    };
    if creator.is_empty() || approver.eq_ignore_ascii_case(creator) {
        return Err(AppError::forbidden(
            "four-eyes policy violation: FDE proposal cannot be verified when creator matches approver",
        ));
    }
    let presented_digest = input
        .expected_artifact_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let (Some(stored_digest), Some(expected)) = (
        proposal
            .artifact_digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        presented_digest,
    ) && !constant_time_digest_eq(expected, stored_digest)
    {
        return Err(AppError::conflict(
            "artifact_digest_mismatch: expected_artifact_digest does not match canonical proposal artifact_digest",
        ));
    }
    if let (Some(stored_digest), Some(artifact)) = (
        proposal
            .artifact_digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        proposal.artifact.as_ref(),
    ) && !crate::stored_artifact_digest_matches(artifact, stored_digest)
    {
        return Err(AppError::conflict(
            "artifact_digest_mismatch: stored proposal artifact no longer matches canonical artifact_digest",
        ));
    }
    verify_workflow_revision_apply_readback(state, principal, proposal, presented_digest, true)
        .await
}

async fn verify_workflow_revision_apply_readback(
    state: &AppState,
    principal: &Principal,
    proposal: FdeProposalRecord,
    presented_digest: Option<&str>,
    fail_with_conflict_on_mismatch: bool,
) -> Result<FdeProposalRecord, AppError> {
    let verifier = principal.subject_id.trim().to_string();
    let workflow_id =
        extract_artifact_nonempty_str(proposal.artifact.as_ref(), &["workflow_id", "workflowId"])
            .ok_or_else(|| {
            AppError::conflict("workflow_revision proposal artifact is missing workflowId")
        })?;
    let base_revision = extract_artifact_revision_str(
        proposal.artifact.as_ref(),
        &["base_revision", "baseRevision"],
    );
    let candidate_revision = extract_artifact_revision_str(
        proposal.artifact.as_ref(),
        &["candidate_revision", "candidateRevision"],
    )
    .ok_or_else(|| {
        AppError::conflict("workflow_revision proposal artifact is missing candidateRevision")
    })?;
    let expected_body_digest = extract_artifact_nonempty_str(
        proposal.artifact.as_ref(),
        &[
            "candidateBodyDigest",
            "candidate_body_digest",
            "bodyDigest",
            "body_digest",
        ],
    )
    .or_else(|| {
        extract_json_nonempty_str(
            proposal.evolve_result.as_ref(),
            &["candidate_body_digest", "candidateBodyDigest"],
        )
    })
    .and_then(|s| crate::strip_sha256_prefix(&s));
    let expected_config_digest = extract_artifact_nonempty_str(
        proposal.artifact.as_ref(),
        &[
            "candidateConfigDigest",
            "candidate_config_digest",
            "expectedConfigDigest",
            "expected_config_digest",
            "configDigest",
            "config_digest",
            "candidateConfigurationDigest",
            "candidate_configuration_digest",
            "configurationDigest",
            "configuration_digest",
        ],
    )
    .or_else(|| {
        extract_json_nonempty_str(
            proposal.evolve_result.as_ref(),
            &[
                "candidate_config_digest",
                "candidateConfigDigest",
                "config_digest",
                "configDigest",
                "candidate_configuration_digest",
                "candidateConfigurationDigest",
            ],
        )
    })
    .and_then(|s| crate::strip_sha256_prefix(&s));

    let server = state.get_mcp_server_by_id(proposal.mcp_server_id).await?;
    let inspect_tool = if server
        .tool_allowlist
        .iter()
        .any(|t| t == FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS)
    {
        FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS
    } else if server
        .tool_allowlist
        .iter()
        .any(|t| t == "inspect_workflow_revisions")
    {
        "inspect_workflow_revisions"
    } else {
        return Err(AppError::forbidden(format!(
            "cannot verify workflow_revision apply readback: MCP server '{}' tool_allowlist does not permit '{}'",
            server.name, FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS
        )));
    };
    let cfg = validate_governed_foundry_server(&server, inspect_tool)?;
    let secrets = resolve_mcp_runtime_secrets(state, &server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let ontology = extract_artifact_nonempty_str(
        proposal.artifact.as_ref(),
        &["target_ontology", "targetOntology"],
    );
    let mut inspect_args = json!({ "workflowId": workflow_id });
    if let Some(scope) = &ontology {
        inspect_args["_ontology"] = json!(scope);
    }
    let inspect_resp = call_streamable_http_mcp_tool(
        cfg,
        inspect_tool,
        &inspect_args,
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;

    // A revision can be republished. Only the generation read from Foundry may
    // identify the publication for subsequent adoption measurements.
    let live_generation = inspect_resp
        .result
        .get("publicationGeneration")
        .map(|v| {
            v.as_str()
                .filter(|s| s.parse::<i64>().is_ok_and(|n| n > 0 && n.to_string() == *s))
                .ok_or_else(|| AppError::bad_gateway("invalid workflow publication generation"))
        })
        .transpose()?;
    if live_generation.is_some()
        && (inspect_resp.result["workflowId"] != workflow_id
            || ontology.as_ref().is_some_and(|scope| {
                inspect_resp.result["ontology"].as_str() != Some(scope.as_str())
            }))
    {
        return Err(AppError::bad_gateway("workflow publication scope mismatch"));
    }
    let reported = proposal
        .execution_receipt
        .as_ref()
        .and_then(|receipt| receipt.get("result"));
    let generation_conflict = ["publication_generation", "publicationGeneration"]
        .iter()
        .any(|key| {
            reported
                .and_then(|obj| obj.get(*key))
                .is_some_and(|v| live_generation.is_none() || v.as_str() != live_generation)
        });
    let live_published_revision = extract_json_revision_str(
        Some(&inspect_resp.result),
        &["publishedRevision", "published_revision"],
    );
    let published_revision_entry = live_published_revision.as_deref().and_then(|pub_rev| {
        inspect_resp
            .result
            .get("revisions")
            .and_then(Value::as_array)
            .and_then(|rows| {
                rows.iter().find(|row| {
                    extract_json_revision_str(Some(row), &["revision"]).as_deref() == Some(pub_rev)
                })
            })
    });
    let mut live_published_body_digest = inspect_resp
        .result
        .get("publishedBodyDigest")
        .or_else(|| inspect_resp.result.get("published_body_digest"))
        .or_else(|| inspect_resp.result.pointer("/snapshot/bodyDigest"))
        .or_else(|| inspect_resp.result.pointer("/snapshot/body_digest"))
        .or_else(|| {
            published_revision_entry
                .and_then(|r| r.get("bodyDigest").or_else(|| r.get("body_digest")))
        })
        .or_else(|| inspect_resp.result.get("bodyDigest"))
        .and_then(Value::as_str)
        .and_then(crate::strip_sha256_prefix);
    let mut live_published_config_digest = inspect_resp
        .result
        .get("publishedConfigDigest")
        .or_else(|| inspect_resp.result.get("published_config_digest"))
        .or_else(|| inspect_resp.result.pointer("/snapshot/configDigest"))
        .or_else(|| inspect_resp.result.pointer("/snapshot/config_digest"))
        .or_else(|| {
            published_revision_entry
                .and_then(|r| r.get("configDigest").or_else(|| r.get("config_digest")))
        })
        .or_else(|| inspect_resp.result.get("configDigest"))
        .or_else(|| inspect_resp.result.get("publishedConfigurationDigest"))
        .or_else(|| inspect_resp.result.get("published_configuration_digest"))
        .or_else(|| inspect_resp.result.pointer("/snapshot/configurationDigest"))
        .or_else(|| {
            inspect_resp
                .result
                .pointer("/snapshot/configuration_digest")
        })
        .or_else(|| inspect_resp.result.get("configurationDigest"))
        .and_then(Value::as_str)
        .and_then(crate::strip_sha256_prefix);
    inspect_args["revision"] = json!(
        live_published_revision
            .as_deref()
            .and_then(|s| s.parse::<u64>().ok())
    );
    // If live_published_revision fell outside the default revisions page and no snapshot was
    // returned, fetch that exact published revision snapshot so bodyDigest/configDigest readback
    // stays authoritative against real MDN-Foundry inspect_workflow_revisions.
    if (live_published_body_digest.is_none() || live_published_config_digest.is_none())
        && inspect_args["revision"].is_u64()
        && let Ok(snap_cfg) = validate_governed_foundry_server(&server, inspect_tool)
        && let Ok(snap_resp) = call_streamable_http_mcp_tool(
            snap_cfg,
            inspect_tool,
            &inspect_args,
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await
    {
        if live_generation.is_some()
            && (snap_resp.result["publicationGeneration"].as_str() != live_generation
                || snap_resp.result["workflowId"] != workflow_id
                || snap_resp.result["ontology"] != inspect_resp.result["ontology"]
                || snap_resp.result["publishedRevision"]
                    != inspect_resp.result["publishedRevision"]
                || snap_resp.result["snapshot"]["revision"] != inspect_args["revision"])
        {
            return Err(AppError::conflict(
                "workflow publication changed during readback",
            ));
        }
        if live_published_body_digest.is_none() {
            live_published_body_digest = snap_resp
                .result
                .pointer("/snapshot/bodyDigest")
                .or_else(|| snap_resp.result.pointer("/snapshot/body_digest"))
                .and_then(Value::as_str)
                .and_then(crate::strip_sha256_prefix);
        }
        if live_published_config_digest.is_none() {
            live_published_config_digest = snap_resp
                .result
                .pointer("/snapshot/configDigest")
                .or_else(|| snap_resp.result.pointer("/snapshot/config_digest"))
                .or_else(|| snap_resp.result.pointer("/snapshot/configurationDigest"))
                .and_then(Value::as_str)
                .and_then(crate::strip_sha256_prefix);
        }
    }
    let verified_digest_for_receipt = live_published_body_digest
        .clone()
        .or_else(|| live_published_config_digest.clone());

    let rev_matches = live_published_revision.as_deref() == Some(candidate_revision.as_str());
    let has_expected_digest = expected_body_digest.is_some() || expected_config_digest.is_some();
    let body_digest_matches = match (
        expected_body_digest.as_deref(),
        live_published_body_digest.as_deref(),
    ) {
        (Some(exp), Some(got)) => Some(constant_time_digest_eq(got, exp)),
        (Some(_), None) => Some(false),
        _ => None,
    };
    let config_digest_matches = match (
        expected_config_digest.as_deref(),
        live_published_config_digest.as_deref(),
    ) {
        (Some(exp), Some(got)) => Some(constant_time_digest_eq(got, exp)),
        (Some(_), None) => None,
        _ => None,
    };
    let digest_conflict = if !has_expected_digest {
        false
    } else {
        let explicit_mismatch =
            body_digest_matches == Some(false) || config_digest_matches == Some(false);
        let any_positive_match =
            body_digest_matches == Some(true) || config_digest_matches == Some(true);
        explicit_mismatch || !any_positive_match
    };
    let is_stale_base = !rev_matches
        && live_published_revision.is_some()
        && base_revision.as_deref().is_some()
        && live_published_revision.as_deref() != base_revision.as_deref();

    let now = Utc::now();
    let mut receipt_map = proposal
        .execution_receipt
        .as_ref()
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_else(|| {
            let mut m = serde_json::Map::new();
            m.insert("outcome".to_string(), json!("applied"));
            m.insert(
                "artifact_digest".to_string(),
                json!(proposal.artifact_digest),
            );
            m.insert(
                "expected_artifact_digest".to_string(),
                json!(presented_digest.or(proposal.artifact_digest.as_deref())),
            );
            m.insert(
                "digest_verified".to_string(),
                json!(proposal.artifact_digest.is_some()),
            );
            m.insert("workflow_id".to_string(), json!(workflow_id));
            m.insert("base_revision".to_string(), json!(base_revision));
            m.insert("candidate_revision".to_string(), json!(candidate_revision));
            m.insert("artifact_kind".to_string(), json!("workflow_revision"));
            m.insert("created_by".to_string(), json!(proposal.created_by));
            m.insert("approved_by".to_string(), json!(proposal.approved_by));
            m.insert("approved_at".to_string(), json!(proposal.approved_at));
            m.insert(
                "applied_by".to_string(),
                json!(proposal.applied_by.as_deref().unwrap_or(&verifier)),
            );
            m.insert(
                "applied_at".to_string(),
                json!(proposal.applied_at.unwrap_or(now)),
            );
            m
        });

    receipt_map.insert(
        "verified_published_revision".to_string(),
        json!(live_published_revision),
    );
    receipt_map.insert(
        "verified_published_digest".to_string(),
        json!(verified_digest_for_receipt),
    );
    receipt_map.insert("verified_at".to_string(), json!(now));
    receipt_map.insert("verified_by".to_string(), json!(verifier));

    if rev_matches && !digest_conflict && !generation_conflict {
        receipt_map.insert(
            "verified_publication_generation".to_string(),
            json!(live_generation),
        );
        receipt_map.insert("outcome".to_string(), json!("applied"));
        receipt_map.insert("published_revision".to_string(), json!(candidate_revision));
        receipt_map.insert("verification_status".to_string(), json!("verified"));
        receipt_map.insert("verified_by_readback".to_string(), json!(true));
        receipt_map.insert("failure_reason".to_string(), Value::Null);
        receipt_map.insert("stale_base".to_string(), json!(false));
        receipt_map.insert("rebase_recommended".to_string(), json!(false));

        let (next_run_status, run_stop_reason) =
            crate::store_evolve_fleet::compute_evolve_fleet_apply_sync_fields(
                "applied",
                false,
                Some(&candidate_revision),
                None,
            );
        let updated = state
            .transition_fde_proposal_with_evolve_sync(
                proposal.id,
                &["awaiting_verification", "approved"],
                FdeProposalTransitionUpdate {
                    new_status: "applied".to_string(),
                    applied_by: Some(proposal.applied_by.unwrap_or_else(|| verifier.clone())),
                    applied_at: Some(proposal.applied_at.unwrap_or(now)),
                    execution_receipt: Some(Value::Object(receipt_map)),
                    updated_at: now,
                    ..Default::default()
                },
                Some((next_run_status, &run_stop_reason)),
            )
            .await?;

        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "fde.proposal_applied",
                "fde_proposal",
                Some(updated.id),
                json!({
                    "proposal_id": updated.id,
                    "outcome": "applied",
                    "verification_status": "verified",
                    "verified_by_readback": true,
                    "workflow_id": workflow_id,
                    "base_revision": base_revision,
                    "candidate_revision": candidate_revision,
                    "published_revision": live_published_revision,
                    "verified_published_digest": verified_digest_for_receipt,
                    "verified_by": verifier,
                }),
            ))
            .await?;
        return Ok(updated);
    }

    let (next_status, v_status, failure_reason, err_msg, evolve_sync_pair) = if is_stale_base {
        let msg = format!(
            "stale_base: Foundry publishedRevision is '{}' (expected candidateRevision '{}' on base '{}')",
            live_published_revision.as_deref().unwrap_or("unknown"),
            candidate_revision,
            base_revision.as_deref().unwrap_or("unknown")
        );
        let (rs, sr) = crate::store_evolve_fleet::compute_evolve_fleet_apply_sync_fields(
            "execution_failed",
            true,
            live_published_revision.as_deref(),
            Some("stale_base"),
        );
        (
            "execution_failed",
            "stale_base",
            "stale_base",
            msg,
            Some((rs, sr)),
        )
    } else if generation_conflict && rev_matches {
        (
            "awaiting_verification",
            "verification_mismatch",
            "publication_generation_mismatch",
            "verification_mismatch: Foundry publication generation disagrees with apply receipt"
                .to_string(),
            None,
        )
    } else if digest_conflict {
        let msg = format!(
            "verification_mismatch: Foundry published revision '{}' digest disagrees with approved candidate revision '{}'",
            live_published_revision.as_deref().unwrap_or("unknown"),
            candidate_revision
        );
        (
            "awaiting_verification",
            "verification_mismatch",
            "published_digest_mismatch",
            msg,
            None,
        )
    } else {
        let msg = format!(
            "verification_mismatch: Foundry publishedRevision is '{}' (candidateRevision '{}' is not published yet)",
            live_published_revision.as_deref().unwrap_or("none"),
            candidate_revision
        );
        (
            "awaiting_verification",
            "verification_mismatch",
            "published_revision_not_active",
            msg,
            None,
        )
    };

    receipt_map.insert("verification_status".to_string(), json!(v_status));
    receipt_map.insert("verified_by_readback".to_string(), json!(false));
    receipt_map.insert("failure_reason".to_string(), json!(failure_reason));
    receipt_map.insert("stale_base".to_string(), json!(is_stale_base));
    receipt_map.insert("rebase_recommended".to_string(), json!(is_stale_base));
    receipt_map.insert("error".to_string(), json!(err_msg));
    if next_status == "execution_failed" {
        receipt_map.insert("outcome".to_string(), json!("execution_failed"));
    }

    let updated = state
        .transition_fde_proposal_with_evolve_sync(
            proposal.id,
            &["awaiting_verification", "approved"],
            FdeProposalTransitionUpdate {
                new_status: next_status.to_string(),
                applied_by: Some(proposal.applied_by.unwrap_or_else(|| verifier.clone())),
                applied_at: Some(proposal.applied_at.unwrap_or(now)),
                execution_receipt: Some(Value::Object(receipt_map)),
                updated_at: now,
                ..Default::default()
            },
            evolve_sync_pair.as_ref().map(|(st, sr)| (*st, sr.as_str())),
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "fde.proposal_apply_verification_failed",
            "fde_proposal",
            Some(updated.id),
            json!({
                "proposal_id": updated.id,
                "status": updated.status,
                "verification_status": v_status,
                "failure_reason": failure_reason,
                "stale_base": is_stale_base,
                "workflow_id": workflow_id,
                "candidate_revision": candidate_revision,
                "verified_published_revision": live_published_revision,
                "verified_published_digest": verified_digest_for_receipt,
                "error": err_msg,
            }),
        ))
        .await?;

    if fail_with_conflict_on_mismatch {
        return Err(AppError::conflict(err_msg));
    }
    Ok(updated)
}
