use std::collections::{BTreeSet, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Agent, AppError, AppState, AuthorizationRequest, CreateEvalRun, EvalCase, EvalDataset,
    EvalEvolveProposal, EvalRun, McpServerRecord, Permission, Principal, SemanticObject,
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
};

pub(crate) const FOUNDRY_TOOL_RECORD_TRACE_CORRELATION: &str = "ontology_record_trace_correlation";
pub(crate) const FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION: &str = "ontology_record_bundle_evaluation";
pub(crate) const FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT: &str = "ontology_analyze_change_impact";
pub(crate) const FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE: &str = "ontology_create_candidate_bundle";
pub(crate) const FOUNDRY_TOOL_LIST_RESOURCES: &str = "ontology_list_resources";
pub(crate) const FOUNDRY_TOOL_COMPARE_SAMPLE_BUILDS: &str = "ontology_compare_sample_builds";
pub(crate) const FOUNDRY_TOOL_QUERY_ONTOLOGY: &str = "query_ontology";
pub(crate) const FOUNDRY_EVALUATOR_KIND_AGENT_EVAL: &str = "agent_eval";
pub(crate) const FOUNDRY_PROJECTION_KIND: &str = "mdn_foundry_streamable_http";

const MAX_FOUNDRY_NAME_LEN: usize = 128;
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SyncFoundrySemanticSourceResult {
    pub(crate) source: SemanticSource,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) tool_name: String,
    pub(crate) foundry_object_type: String,
    pub(crate) pinned_ontology: Option<String>,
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
    revision: u64,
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
        None => "mandoforge".to_string(),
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

    let external_run_id = format!("mandoforge:workflow_run:{}", run.id);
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
        bearer_token,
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

    let candidate_completed = candidate.status == "completed";
    let threshold_passed = gate.failure_reasons.is_empty() && candidate_completed;
    let drift_passed = drift.status != "regressed";
    let safety_passed = candidate_safety + 1e-9 >= baseline_safety;
    let coverage_passed = candidate_case_count >= baseline_case_count;
    let execution_mode_passed =
        baseline_execution_mode != "live_replay" || candidate_execution_mode == "live_replay";
    let judge_coverage_passed =
        baseline_judge_cases == 0 || candidate_judge_cases >= baseline_judge_cases;
    let recomputed_passed = threshold_passed
        && drift_passed
        && safety_passed
        && coverage_passed
        && execution_mode_passed
        && judge_coverage_passed;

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
            name: "mandoforge_threshold_gate".to_string(),
            passed: threshold_passed,
            detail: Some(truncate_clean_text(
                &if threshold_passed {
                    format!(
                        "candidate status=completed score={:.4} met min_score {:.4}",
                        candidate.score.unwrap_or(0.0),
                        min_score
                    )
                } else if !candidate_completed {
                    format!("candidate eval run status is '{}'", candidate.status)
                } else {
                    gate.failure_reasons.join("; ")
                },
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        },
        FoundryBundleEvaluationCheck {
            name: "mandoforge_drift_non_regression".to_string(),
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
            name: "mandoforge_safety_compliance".to_string(),
            passed: safety_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_safety={baseline_safety:.4} candidate_safety={candidate_safety:.4}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        },
        FoundryBundleEvaluationCheck {
            name: "mandoforge_case_coverage".to_string(),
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
            name: "mandoforge_execution_mode_parity".to_string(),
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
            name: "mandoforge_judge_coverage".to_string(),
            passed: judge_coverage_passed,
            detail: Some(truncate_clean_text(
                &format!(
                    "baseline_judge_cases={baseline_judge_cases} candidate_judge_cases={candidate_judge_cases}"
                ),
                MAX_FOUNDRY_CHECK_DETAIL_LEN,
            )),
        });
    }
    checks.push(FoundryBundleEvaluationCheck {
        name: "mandoforge_evolve_proposal_verdict".to_string(),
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
        "source_system": "mandoforge",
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
        bearer_token,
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
    let revision = obj.get("revision").and_then(Value::as_u64).ok_or_else(|| {
        AppError::bad_gateway("MDN Foundry query_ontology item missing integer revision")
    })?;
    let properties_value = obj.get("properties").ok_or_else(|| {
        AppError::bad_gateway("MDN Foundry query_ontology item missing properties object")
    })?;
    let Some(properties_map) = properties_value.as_object() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry query_ontology item properties must be a JSON object",
        ));
    };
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
        .unwrap_or_else(|| format!("MDN Foundry {ref_type} {ref_id} (revision {revision})"));
    let summary = truncate_clean_text(&summary_raw, MAX_PROJECTED_SUMMARY_CHARS);
    let summary = if summary.is_empty() {
        format!("MDN Foundry {ref_type} {ref_id} (revision {revision})")
    } else {
        summary
    };

    let object_key = format!("foundry:{server_id}:{ontology_tag}:{ref_type}:{ref_id}");
    let source_uri = format!("foundry://{ontology_tag}/{ref_type}/{ref_id}");

    Ok(ProjectedFoundryObject {
        object_key,
        ref_type,
        ref_id,
        revision,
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
    let mut mcp_session = StreamableHttpMcpSession::open(server_cfg, bearer_token, &trace).await?;

    let mut collected: Vec<ProjectedFoundryObject> = Vec::new();
    let mut seen_keys_lower: HashSet<String> = HashSet::new();
    let mut seen_cursors: HashSet<String> = HashSet::new();
    let mut cursor: Option<String> = None;
    let mut pages_fetched: u32 = 0;
    let mut has_more = false;
    let mut next_cursor: Option<String> = None;
    let mut total_properties_bytes: usize = 0;
    let mut total_inspected_items: usize = 0;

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
                    bearer_token,
                    &trace,
                )
                .await?;
            pages_fetched = page + 1;

            let Some(resp_obj) = response.result.as_object() else {
                return Err(AppError::bad_gateway(
                    "MDN Foundry query_ontology returned a non-object response",
                ));
            };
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

            let page_cursor = match resp_obj.get("cursor") {
                None | Some(Value::Null) => None,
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
            } else {
                has_more = false;
                next_cursor = None;
                break;
            }
        }
        Ok(())
    }
    .await;

    mcp_session.teardown(bearer_token, &trace).await;
    fetch_result?;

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
    let upsert_items: Vec<FoundrySyncObjectUpsert> = collected
        .into_iter()
        .map(|item| {
            let content = json!({
                "foundry_ref": {
                    "type": item.ref_type,
                    "id": item.ref_id,
                },
                "revision": item.revision,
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
                "foundry_revision": item.revision,
                "synced_at": synced_at,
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

pub(crate) async fn plan_foundry_impact_evolve(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: &FoundryImpactQueryInput,
) -> Result<FoundryImpactEvolvePlan, AppError> {
    if input.changed_properties.is_empty()
        && input.source_fields.is_empty()
        && input.pipeline_id.is_none()
        && input.changed_interfaces.is_empty()
        && input.changed_functions.is_empty()
        && input.changed_actions.is_empty()
        && input.changed_compute_endpoints.is_empty()
    {
        return Err(AppError::bad_request(
            "Foundry impact analysis requires at least one of changed_properties, source_fields, pipeline_id, changed_interfaces, changed_functions, changed_actions, or changed_compute_endpoints",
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
        for agent in all_agents {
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
                candidate_agents.push(agent);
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
        bearer_token,
        &trace,
    )
    .await?;

    let signals = extract_foundry_impact_signals(&response.result, pinned_ontology.as_deref())?;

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
    let all_runs = state.list_eval_runs(None).await?;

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

    let mut matched_targets = Vec::new();
    for agent in &candidate_agents {
        let (agent_rids, agent_reasons) = match_agent_against_impact(agent, &signals);
        let agent_matched = !agent_reasons.is_empty();

        for MatchedDatasetCases {
            dataset: ds,
            case_rids,
            case_reasons,
        } in &dataset_cases
        {
            let latest_baseline: Option<&EvalRun> = all_runs
                .iter()
                .filter(|run| run.dataset_id == ds.id && run.agent_id == agent.id)
                .max_by_key(|run| run.created_at);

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

            let mut combined_rids = agent_rids.clone();
            combined_rids.extend(case_rids.iter().cloned());
            let mut combined_reasons = agent_reasons.clone();
            combined_reasons.extend(case_reasons.iter().cloned());

            matched_targets.push(FoundryImpactMatchedTarget {
                agent_id: agent.id,
                agent_name: agent.name.clone(),
                agent_rid: agents_agent_rid(agent.id),
                dataset_id: ds.id,
                dataset_name: ds.name.clone(),
                dataset_rid: agents_eval_dataset_rid(ds.id),
                baseline_eval_run_id: latest_baseline.map(|r| r.id),
                baseline_eval_run_rid: latest_baseline.map(|r| agents_eval_run_rid(r.id)),
                matched_rids: combined_rids.into_iter().collect(),
                matched_reasons: combined_reasons.into_iter().collect(),
            });
        }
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
            "no MandoForge agent eval targets matched the Foundry change impact; refusing to attest empty coverage",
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
        let candidate = state
            .create_eval_run(
                target.dataset_id,
                CreateEvalRun {
                    agent_id: target.agent_id,
                    agent_version_id: pinned_version_id,
                    label: Some(format!("foundry-impact:{short_impact}")),
                    ..Default::default()
                },
            )
            .await?;

        let gate = build_eval_threshold_gate_decision(&candidate, min_score);
        let drift = build_eval_drift_decision(&candidate, baseline.as_ref());
        let candidate_completed = candidate.status == "completed";
        let threshold_passed = gate.failure_reasons.is_empty() && candidate_completed;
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
                            "agent={} dataset={} status=completed score={:.4} >= {:.4}",
                            target.agent_name,
                            target.dataset_name,
                            candidate.score.unwrap_or(0.0),
                            min_score
                        )
                    } else if !candidate_completed {
                        format!("candidate eval status is '{}'", candidate.status)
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
            "source_system": "mandoforge",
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
            bearer_token,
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
        bearer_token,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FdeChangeProposalReceipt {
    pub(crate) proposal_id: Uuid,
    pub(crate) title: String,
    pub(crate) goal: String,
    /// Strictly proposal-only: always true — AI FDE never auto-activates or deploys.
    pub(crate) approval_required: bool,
    pub(crate) status: String,
    pub(crate) blocking_reasons: Vec<String>,
    pub(crate) catalog_resource_count: Option<usize>,
    pub(crate) impact_plan: FoundryImpactEvolvePlan,
    pub(crate) sample_diff_digest: Option<String>,
    pub(crate) sample_diff_response: Option<Value>,
    pub(crate) unified_bundle: Option<FoundryUnifiedBundleReceipt>,
    pub(crate) evolve_result: Option<FoundryImpactEvolveResult>,
    pub(crate) created_by: String,
    pub(crate) created_at: DateTime<Utc>,
}

pub(crate) async fn synthesize_fde_change_proposal(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: CreateFdeChangeProposalRequest,
) -> Result<FdeChangeProposalReceipt, AppError> {
    let title = validate_foundry_bounded_text(&input.title, "title", 160)?;
    let goal = validate_foundry_bounded_text(&input.goal, "goal", 2000)?;
    let min_score = input.min_score.unwrap_or(1.0);
    if !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "min_score must be between 0.0 and 1.0",
        ));
    }

    let create_bundle = input.create_candidate_bundle.unwrap_or(false);
    let run_evolve = input.run_impact_evolve.unwrap_or(true);
    let mut blocking_reasons = Vec::new();

    let validated_ontology_release = input
        .query
        .ontology_release
        .as_deref()
        .map(|rel| validate_foundry_bounded_text(rel, "ontology_release", MAX_FOUNDRY_NAME_LEN))
        .transpose()?;

    // 1. Optional read-only Resource Catalog discovery snapshot
    let mut catalog_resource_count = None;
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
            bearer_token,
            &trace,
        )
        .await?;
        catalog_resource_count = cat_resp
            .result
            .get("items")
            .and_then(Value::as_array)
            .map(Vec::len);
    }

    // 2. Cross-layer impact analysis & affected MandoForge target routing
    let impact_plan = plan_foundry_impact_evolve(state, principal, server, &input.query).await?;

    // Pre-check empty coverage & unevaluated draft policy revisions before staging any Foundry CandidateBundle
    // so we never leave an orphan draft bundle or attest a bundle whose draft policy was not evaluated.
    let will_record_gate = create_bundle && run_evolve && input.policy.is_some();
    if will_record_gate && impact_plan.matched_targets.is_empty() {
        return Err(AppError::conflict(
            "no MandoForge agent eval targets matched the Foundry change impact; refusing to stage bundle or attest empty coverage",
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
            bearer_token,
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

    // 5. Optional Impact-Driven Evolve regression verification (reusing impact_plan to prevent TOCTOU drift)
    let mut evolve_result = None;
    if run_evolve {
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
                .push("impact-driven MandoForge Evolve regression gate failed".to_string());
        }
        evolve_result = Some(res);
    }

    let status = if blocking_reasons.is_empty() {
        "awaiting_human_approval".to_string()
    } else {
        "blocked_by_gate".to_string()
    };
    let proposal_id = Uuid::new_v4();
    let created_at = Utc::now();

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "fde.proposal_synthesized",
            "mcp_server",
            Some(server.id),
            json!({
                "subject": principal.subject_id,
                "proposal_id": proposal_id,
                "title": title,
                "status": status,
                "approval_required": true,
                "impact_digest": impact_plan.impact_digest,
                "sample_diff_digest": sample_diff_digest,
                "bundle_digest": unified_bundle.as_ref().map(|b| b.bundle_digest.as_str()),
                "evolve_passed": evolve_result.as_ref().map(|e| e.overall_passed),
            }),
        ))
        .await?;

    Ok(FdeChangeProposalReceipt {
        proposal_id,
        title,
        goal,
        approval_required: true,
        status,
        blocking_reasons,
        catalog_resource_count,
        impact_plan,
        sample_diff_digest,
        sample_diff_response,
        unified_bundle,
        evolve_result,
        created_by: principal.subject_id.clone(),
        created_at,
    })
}
