use std::collections::{BTreeSet, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppError, AppState, CreateSemanticObject, EvalEvolveProposal, McpServerRecord, Principal,
    ResourceScope, SemanticObject, SemanticSource, UpdateSemanticObject, UpdateSemanticSource,
    WorkflowRun, build_eval_drift_decision, build_eval_threshold_gate_decision,
    eval_run_detail_f64, eval_run_detail_i64,
    mcp_gateway::{
        StreamableHttpMcpServerConfig, StreamableHttpMcpTraceContext,
        call_streamable_http_mcp_tool, is_streamable_http_transport,
    },
    new_audit_log, resolve_mcp_runtime_secrets,
    secrets::SecretValue,
    semantic_scopes_scope,
    store_semantic_kernel::normalize_semantic_object_type,
};

pub(crate) const FOUNDRY_TOOL_RECORD_TRACE_CORRELATION: &str = "ontology_record_trace_correlation";
pub(crate) const FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION: &str = "ontology_record_bundle_evaluation";
pub(crate) const FOUNDRY_TOOL_QUERY_ONTOLOGY: &str = "query_ontology";
pub(crate) const FOUNDRY_EVALUATOR_KIND_AGENT_EVAL: &str = "agent_eval";
pub(crate) const FOUNDRY_PROJECTION_KIND: &str = "mdn_foundry_streamable_http";

const MAX_FOUNDRY_NAME_LEN: usize = 128;
const MAX_FOUNDRY_ONTOLOGY_NAME_LEN: usize = 80;
const MAX_FOUNDRY_POLICY_NAME_LEN: usize = 80;
const MAX_FOUNDRY_OBJECT_ID_LEN: usize = 200;
const MAX_FOUNDRY_CHECK_DETAIL_LEN: usize = 1000;
const MAX_FOUNDRY_WHERE_KEYS: usize = 32;
const MAX_FOUNDRY_SELECT_FIELDS: usize = 30;
const MAX_FOUNDRY_LIMIT_PER_PAGE: u32 = 100;
const DEFAULT_FOUNDRY_LIMIT_PER_PAGE: u32 = 50;
const MAX_FOUNDRY_SYNC_PAGES: u32 = 10;
const DEFAULT_FOUNDRY_SYNC_PAGES: u32 = 4;
const MAX_FOUNDRY_SYNC_OBJECTS: usize = 250;
const DEFAULT_FOUNDRY_SYNC_OBJECTS: usize = 100;
const MAX_FOUNDRY_CURSOR_BYTES: usize = 4096;
const MAX_PROJECTED_TITLE_CHARS: usize = 200;
const MAX_PROJECTED_SUMMARY_CHARS: usize = 500;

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
    title: String,
    summary: String,
    source_uri: String,
}

fn validate_foundry_bounded_text(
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

fn validate_foundry_ontology_name(raw: &str, label: &str) -> Result<String, AppError> {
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

fn validate_foundry_policy_name(raw: &str) -> Result<String, AppError> {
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

fn validate_governed_foundry_server(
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
            event_payload.clone(),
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

    let threshold_passed = gate.failure_reasons.is_empty();
    let drift_passed = drift.status != "regressed";
    let safety_passed = candidate_safety + 1e-9 >= baseline_safety;
    let coverage_passed = candidate_case_count >= baseline_case_count;
    let recomputed_passed = threshold_passed && drift_passed && safety_passed && coverage_passed;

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
            if report_verified == Some(true) {
                return Err(AppError::conflict(
                    "rejected_by_gate evolve proposal has inconsistent verification report",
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
        "agent_id": proposal.agent_id,
        "candidate_agent_version_id": candidate.agent_version_id,
        "case_ids": case_ids,
    });
    let digest_bytes = Sha256::digest(digest_input.to_string().as_bytes());
    let eval_suite_digest = digest_bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    let checks = vec![
        FoundryBundleEvaluationCheck {
            name: "mandoforge_threshold_gate".to_string(),
            passed: threshold_passed,
            detail: Some(truncate_clean_text(
                &if threshold_passed {
                    format!(
                        "candidate score {:.4} met min_score {:.4}",
                        candidate.score.unwrap_or(0.0),
                        min_score
                    )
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
        FoundryBundleEvaluationCheck {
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
        },
    ];

    let summary = json!({
        "source_system": "mandoforge",
        "proposal_id": proposal.id,
        "dataset_id": proposal.dataset_id,
        "agent_id": proposal.agent_id,
        "agent_version_id": candidate.agent_version_id,
        "baseline_eval_run_id": baseline.id,
        "candidate_eval_run_id": candidate.id,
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
    let foundry_evaluation_id = response
        .result
        .get("id")
        .and_then(Value::as_str)
        .map(|value| truncate_clean_text(value, 128));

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

pub(crate) async fn semantic_source_team_id(
    state: &AppState,
    source: &SemanticSource,
) -> Result<Option<Uuid>, AppError> {
    let (Some(owner_type), Some(owner_id)) = (source.owner_type.as_deref(), source.owner_id) else {
        return Ok(None);
    };
    match owner_type.trim().to_ascii_lowercase().as_str() {
        "team" => Ok(Some(owner_id)),
        "project" => Ok(Some(state.get_project(owner_id).await?.team_id)),
        "agent" => Ok(state.get_agent(owner_id).await?.team_id),
        "session" => {
            let session = state.get_session(owner_id).await?;
            Ok(state.get_agent(session.agent_id).await?.team_id)
        }
        "work_item" => Ok(state.get_work_item(owner_id).await?.team_id),
        "workflow_pack_installation" => Ok(None),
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

fn validate_foundry_where_clause(value: &Value) -> Result<Map<String, Value>, AppError> {
    let Some(map) = value.as_object() else {
        return Err(AppError::bad_request(
            "where must be a JSON object mapping property names to scalar values",
        ));
    };
    if map.len() > MAX_FOUNDRY_WHERE_KEYS {
        return Err(AppError::bad_request(format!(
            "where cannot exceed {MAX_FOUNDRY_WHERE_KEYS} keys"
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
    Ok(normalized)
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

fn merge_projection_semantic_scopes(
    source: &SemanticSource,
    request_scopes: Option<&Value>,
) -> Result<Value, AppError> {
    let mut merged = Map::new();
    if let Some(default_scopes) = source.metadata.get("default_semantic_scopes")
        && !default_scopes.is_null()
    {
        let Some(obj) = default_scopes.as_object() else {
            return Err(AppError::bad_request(
                "semantic source metadata.default_semantic_scopes must be a JSON object",
            ));
        };
        for (k, v) in obj {
            merged.insert(k.clone(), v.clone());
        }
    }
    if let Some(override_scopes) = request_scopes
        && !override_scopes.is_null()
    {
        let Some(obj) = override_scopes.as_object() else {
            return Err(AppError::bad_request(
                "semantic_scopes must be a JSON object",
            ));
        };
        for (k, v) in obj {
            merged.insert(k.clone(), v.clone());
        }
    }
    Ok(Value::Object(merged))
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
    let properties_map = obj
        .get("properties")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            AppError::bad_gateway("MDN Foundry query_ontology item missing properties object")
        })?;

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
        properties: Value::Object(properties_map.clone()),
        title,
        summary,
        source_uri,
    })
}

pub(crate) async fn sync_semantic_source_from_foundry(
    state: &AppState,
    principal: &Principal,
    source: &SemanticSource,
    source_team_id: Option<Uuid>,
    server: &McpServerRecord,
    input: SyncFoundrySemanticSourceRequest,
) -> Result<SyncFoundrySemanticSourceResult, AppError> {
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
        .transpose()?;
    if let Some(filter) = input.filter.as_ref()
        && !filter.is_object()
    {
        return Err(AppError::bad_request("filter must be a JSON object"));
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

    let semantic_scopes = merge_projection_semantic_scopes(source, input.semantic_scopes.as_ref())?;
    let resolved_scope = semantic_scopes_scope(state, &semantic_scopes).await?;
    if let Some(src_team) = source_team_id {
        match resolved_scope {
            ResourceScope::Tenant => {}
            ResourceScope::TeamProject {
                team_id: Some(scope_team),
                ..
            } if scope_team == src_team => {}
            _ => {
                return Err(AppError::forbidden(
                    "semantic_scopes cannot target a different team or unknown scope",
                ));
            }
        }
    } else if matches!(resolved_scope, ResourceScope::ScopedUnknown) {
        return Err(AppError::bad_request(
            "semantic_scopes references an unknown team, project, or entity scope",
        ));
    }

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

    let mut collected: Vec<ProjectedFoundryObject> = Vec::new();
    let mut seen_keys_lower: HashSet<String> = HashSet::new();
    let mut seen_cursors: HashSet<String> = HashSet::new();
    let mut cursor: Option<String> = None;
    let mut pages_fetched: u32 = 0;
    let mut has_more = false;
    let mut next_cursor: Option<String> = None;

    for page in 0..max_pages {
        let remaining = max_objects.saturating_sub(collected.len());
        if remaining == 0 {
            has_more = cursor.is_some();
            next_cursor = cursor;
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

        let response = call_streamable_http_mcp_tool(
            server_cfg.clone(),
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
            let parsed = parse_foundry_object_data(
                item,
                server.id,
                ontology_tag,
                title_property.as_deref(),
                summary_property.as_deref(),
            )?;
            let key_lower = parsed.object_key.to_ascii_lowercase();
            if seen_keys_lower.contains(&key_lower) {
                continue;
            }
            if collected.len() >= max_objects {
                hit_object_cap = true;
                break;
            }
            seen_keys_lower.insert(key_lower);
            collected.push(parsed);
        }

        let page_cursor = match resp_obj.get("cursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => {
                if raw.is_empty() || raw.len() > MAX_FOUNDRY_CURSOR_BYTES {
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
            has_more = true;
            next_cursor = page_cursor;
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

    // Pre-check cross-source ownership conflicts before persisting any mutations.
    let mut existing_by_key: Vec<Option<SemanticObject>> = Vec::with_capacity(collected.len());
    for item in &collected {
        let existing = state
            .get_active_semantic_object_by_key(&item.object_key)
            .await?;
        if let Some(ref found) = existing
            && found.source_id != Some(source.id)
        {
            return Err(AppError::conflict(format!(
                "projected semantic object key '{}' is already owned by a different semantic source",
                item.object_key
            )));
        }
        existing_by_key.push(existing);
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
    let mut created_count = 0usize;
    let mut updated_count = 0usize;
    let mut synced_objects = Vec::with_capacity(collected.len());

    for (item, existing) in collected.into_iter().zip(existing_by_key) {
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
        let persisted = if let Some(existing_obj) = existing {
            updated_count += 1;
            state
                .update_semantic_object(
                    existing_obj.id,
                    UpdateSemanticObject {
                        title: Some(item.title),
                        summary: Some(item.summary),
                        content: Some(content),
                        semantic_scopes: Some(semantic_scopes.clone()),
                        source_uri: Some(Some(item.source_uri)),
                        provenance: Some(provenance),
                        trust_level: Some("source_attested".to_string()),
                        freshness: Some("current".to_string()),
                        status: Some("active".to_string()),
                    },
                )
                .await?
        } else {
            created_count += 1;
            state
                .create_semantic_object(CreateSemanticObject {
                    source_id: Some(source.id),
                    object_type: semantic_object_type.clone(),
                    object_key: item.object_key,
                    title: item.title,
                    summary: item.summary,
                    content,
                    semantic_scopes: semantic_scopes.clone(),
                    source_uri: Some(item.source_uri),
                    provenance,
                    trust_level: "source_attested".to_string(),
                    freshness: "current".to_string(),
                    status: "active".to_string(),
                })
                .await?
        };
        synced_objects.push(persisted);
    }

    let mut marked_stale_count = 0usize;
    if input.mark_missing_stale == Some(true) && !has_more {
        let source_objects = state.list_semantic_objects_for_source(source.id).await?;
        for obj in source_objects {
            if obj.status != "active" || obj.freshness == "stale" {
                continue;
            }
            let matches_projection = obj.provenance.get("projection").and_then(Value::as_str)
                == Some(FOUNDRY_PROJECTION_KIND)
                && obj
                    .provenance
                    .get("foundry_query_fingerprint")
                    .and_then(Value::as_str)
                    == Some(query_fingerprint.as_str());
            if matches_projection && !seen_keys_lower.contains(&obj.object_key.to_ascii_lowercase())
            {
                state
                    .update_semantic_object(
                        obj.id,
                        UpdateSemanticObject {
                            title: None,
                            summary: None,
                            content: None,
                            semantic_scopes: None,
                            source_uri: None,
                            provenance: None,
                            trust_level: None,
                            freshness: Some("stale".to_string()),
                            status: None,
                        },
                    )
                    .await?;
                marked_stale_count += 1;
            }
        }
    }

    let mut updated_freshness = source.freshness.as_object().cloned().unwrap_or_default();
    updated_freshness.insert("last_synced_at".to_string(), json!(synced_at));
    updated_freshness.insert("pages_fetched".to_string(), json!(pages_fetched));
    updated_freshness.insert("created_count".to_string(), json!(created_count));
    updated_freshness.insert("updated_count".to_string(), json!(updated_count));
    updated_freshness.insert("marked_stale_count".to_string(), json!(marked_stale_count));
    updated_freshness.insert("has_more".to_string(), json!(has_more));

    let mut updated_provenance = source.provenance.as_object().cloned().unwrap_or_default();
    updated_provenance.insert("projection".to_string(), json!(FOUNDRY_PROJECTION_KIND));
    updated_provenance.insert("mcp_server_id".to_string(), json!(server.id));
    updated_provenance.insert("mcp_server_name".to_string(), json!(server.name));
    updated_provenance.insert("endpoint".to_string(), json!(endpoint_label));
    updated_provenance.insert("pinned_ontology".to_string(), json!(pinned_ontology));
    updated_provenance.insert("last_synced_object_type".to_string(), json!(object_type));

    let updated_source = state
        .update_semantic_source(
            source.id,
            UpdateSemanticSource {
                display_name: None,
                owner_type: None,
                owner_id: None,
                metadata: None,
                provenance: Some(Value::Object(updated_provenance)),
                freshness: Some(Value::Object(updated_freshness)),
                status: Some("ingested".to_string()),
                last_ingested_at: Some(Some(synced_at)),
            },
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "semantic_source.foundry_synced",
            "semantic_source",
            Some(updated_source.id),
            json!({
                "subject": principal.subject_id,
                "source_id": updated_source.id,
                "mcp_server_id": server.id,
                "mcp_server_name": server.name,
                "foundry_object_type": object_type,
                "pinned_ontology": pinned_ontology,
                "pages_fetched": pages_fetched,
                "created_count": created_count,
                "updated_count": updated_count,
                "marked_stale_count": marked_stale_count,
                "has_more": has_more,
            }),
        ))
        .await?;

    Ok(SyncFoundrySemanticSourceResult {
        source: updated_source,
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        tool_name: FOUNDRY_TOOL_QUERY_ONTOLOGY.to_string(),
        foundry_object_type: object_type,
        pinned_ontology,
        pages_fetched,
        created_count,
        updated_count,
        marked_stale_count,
        has_more,
        next_cursor,
        objects: synced_objects,
        synced_at,
    })
}
