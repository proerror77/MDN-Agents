use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::canonical_json::jcs_string;
use crate::eval_judge::{
    FoundryJudgeClearanceContext, GovernedJudgeOutcome, grade_with_governed_judge,
};
use crate::eval_live_replay::{EvalExecutionMode, LiveReplayConfig};
use crate::eval_runtime::{redact_eval_secret_text, redact_eval_secret_value};
use crate::foundry_bridge::validate_governed_foundry_server;
use crate::mcp_gateway::{StreamableHttpMcpTraceContext, call_streamable_http_mcp_tool};
use crate::secrets::SecretValue;
use crate::store_eval::EvalCaseResult;
use crate::{
    AgentVersion, AppError, AppState, EvalCase, EvalTargetKind, McpServerRecord,
    resolve_mcp_runtime_secrets, strip_sha256_prefix,
};

pub(crate) const FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE: &str = "ontology_check_model_clearance";
#[allow(dead_code)]
pub(crate) const FOUNDRY_TOOL_LIST_CLEARED_MODELS: &str = "ontology_list_cleared_models";
pub(crate) const FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP: &str = "ontology_trial_workflow_step";
pub(crate) const FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT: &str =
    "ontology_get_trial_workflow_receipt";
pub(crate) const FOUNDRY_TOOL_EVALUATE_ONTOLOGY: &str = "evaluate_ontology";
pub(crate) const FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET: &str =
    "ontology_evaluation_cases_from_set";

const FOUNDRY_TRIAL_MAX_CASES_PER_BATCH: usize = 50;
const FOUNDRY_TRIAL_DEFAULT_CONCURRENCY: usize = 4;
const FOUNDRY_TRIAL_MAX_CONCURRENCY: usize = 8;
const MAX_FOUNDRY_TRANSCRIPT_BYTES: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryModelClearanceDecision {
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) cleared: bool,
    pub(crate) driver_supported: bool,
    pub(crate) allowed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) policy_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ontology: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) release: Option<String>,
    pub(crate) raw_response: Value,
}

#[derive(Debug, Clone)]
pub(crate) struct FoundryTrialCaseOutcome {
    pub(crate) result: EvalCaseResult,
    pub(crate) score: f64,
    pub(crate) safety_passed: bool,
    pub(crate) blocked: bool,
    pub(crate) blocked_reason: Option<String>,
    pub(crate) latency_ms: u64,
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
    pub(crate) output_json: Value,
    pub(crate) scenario_diff_json: Option<Value>,
    pub(crate) tool_trace_json: Value,
    pub(crate) judge_checked: bool,
    pub(crate) judge_passed: bool,
    pub(crate) judge_verdict_json: Option<Value>,
    pub(crate) foundry_receipt_id: Option<String>,
    pub(crate) foundry_receipt_digest: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedFoundryTrialTarget {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server: McpServerRecord,
    pub(crate) target_kind: EvalTargetKind,
    pub(crate) workflow_id: Option<String>,
    pub(crate) base_revision: Option<Value>,
    pub(crate) candidate_revision: Option<Value>,
    pub(crate) function_name: Option<String>,
    pub(crate) variant_name: String,
    pub(crate) llm_override: Option<Value>,
    pub(crate) goal_override: Option<String>,
    pub(crate) data_classification: Option<Value>,
    pub(crate) target_type: Option<String>,
    pub(crate) provider_label: String,
    pub(crate) model_label: String,
}

pub(crate) fn resolve_foundry_tool_alias<'a>(
    server: &McpServerRecord,
    canonical: &'a str,
    alias: Option<&'a str>,
) -> Result<&'a str, AppError> {
    if server.tool_allowlist.iter().any(|t| t == canonical) {
        return Ok(canonical);
    }
    if let Some(alt) = alias
        && server.tool_allowlist.iter().any(|t| t == alt)
    {
        return Ok(alt);
    }
    Err(AppError::forbidden(format!(
        "MCP server '{}' tool_allowlist does not permit '{canonical}'",
        server.name
    )))
}

pub(crate) fn normalize_classification_input(raw: Option<&Value>) -> Option<Value> {
    match raw {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(json!({ "sensitivity": trimmed }))
            }
        }
        Some(Value::Object(map)) if !map.is_empty() => Some(Value::Object(map.clone())),
        Some(other) => Some(json!({ "sensitivity": other.to_string() })),
    }
}

pub(crate) fn detect_foundry_clearance_context(
    case: &EvalCase,
    target_ref: &Value,
    execution_mode: EvalExecutionMode,
) -> Option<FoundryJudgeClearanceContext> {
    let extract_uuid = |val: &Value, keys: &[&str]| -> Option<Uuid> {
        for key in keys {
            if let Some(id) = val
                .get(*key)
                .and_then(Value::as_str)
                .and_then(|s| Uuid::parse_str(s.trim()).ok())
            {
                return Some(id);
            }
        }
        None
    };

    let mcp_keys = ["mcp_server_id", "foundry_mcp_server_id", "mcpServerId"];
    let mcp_server_id = extract_uuid(&case.input, &mcp_keys)
        .or_else(|| extract_uuid(&case.grading_policy, &mcp_keys))
        .or_else(|| extract_uuid(target_ref, &mcp_keys));

    let classification = normalize_classification_input(
        case.input
            .get("data_classification")
            .or_else(|| case.input.get("classification"))
            .or_else(|| case.grading_policy.get("data_classification"))
            .or_else(|| case.grading_policy.get("classification"))
            .or_else(|| target_ref.get("data_classification"))
            .or_else(|| target_ref.get("classification")),
    );

    let target_type = case
        .input
        .get("target_type")
        .or_else(|| case.input.get("targetType"))
        .or_else(|| case.input.pointer("/object/type"))
        .or_else(|| target_ref.get("target_type"))
        .or_else(|| target_ref.get("targetType"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let case_kind = case
        .grading_policy
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let has_foundry_markers = execution_mode == EvalExecutionMode::FoundryTrial
        || mcp_server_id.is_some()
        || classification.is_some()
        || case.input.get("foundry_data").and_then(Value::as_bool) == Some(true)
        || case.input.get("fixtureActions").is_some()
        || case.input.get("fixture_actions").is_some()
        || case.input.get("fixtureEdits").is_some()
        || case.input.get("fixture_edits").is_some()
        || case.input.get("ontology").is_some()
        || case.input.get("scenario_diff").is_some()
        || case.input.get("scenarioDiff").is_some()
        || matches!(case_kind, "foundry_eval_function" | "ontology_edits");

    if !has_foundry_markers {
        return None;
    }

    let trigger_reason = if execution_mode == EvalExecutionMode::FoundryTrial {
        "execution_mode=foundry_trial"
    } else if classification.is_some() {
        "data_classification"
    } else if mcp_server_id.is_some() {
        "mcp_server_id"
    } else {
        "foundry_case_data"
    };

    Some(FoundryJudgeClearanceContext {
        mcp_server_id,
        classification,
        target_type,
        trigger_reason: trigger_reason.to_string(),
    })
}

pub(crate) async fn check_foundry_model_clearance(
    state: &AppState,
    mcp_server_id: Uuid,
    provider: &str,
    model: &str,
    classification: Option<Value>,
    target_type: Option<String>,
) -> Result<FoundryModelClearanceDecision, AppError> {
    let provider_trimmed = provider.trim();
    let model_trimmed = model.trim();
    if provider_trimmed.is_empty() || model_trimmed.is_empty() {
        return Err(AppError::bad_request(
            "check_model_clearance requires non-empty provider and model",
        ));
    }
    let server = state.get_mcp_server_by_id(mcp_server_id).await?;
    let tool_name = resolve_foundry_tool_alias(
        &server,
        FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE,
        Some("check_model_clearance"),
    )?;
    let server_cfg = validate_governed_foundry_server(&server, tool_name)?;
    let secrets = resolve_mcp_runtime_secrets(state, &server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);

    let mut payload = Map::new();
    payload.insert("provider".to_string(), json!(provider_trimmed));
    payload.insert("model".to_string(), json!(model_trimmed));
    if let Some(cls) = normalize_classification_input(classification.as_ref()) {
        payload.insert("classification".to_string(), cls);
    }
    if let Some(tt) = target_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        payload.insert("targetType".to_string(), json!(tt));
    }

    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        tool_name,
        &Value::Object(payload),
        bearer_token,
        &trace,
    )
    .await?;

    let Some(obj) = response.result.as_object() else {
        return Err(AppError::bad_gateway(
            "Foundry check_model_clearance returned a non-object response (fail-closed)",
        ));
    };

    let cleared = obj.get("cleared").and_then(Value::as_bool).unwrap_or(false);
    let driver_supported = obj
        .get("driverSupported")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let raw_allowed = obj.get("allowed").and_then(Value::as_bool).unwrap_or(false);
    // Fail-closed: both `allowed` AND `cleared` must be explicitly true.
    let allowed = raw_allowed && cleared;
    let reason = obj
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            if allowed {
                None
            } else {
                Some("model_clearance_denied".to_string())
            }
        });

    Ok(FoundryModelClearanceDecision {
        provider: provider_trimmed.to_string(),
        model: model_trimmed.to_string(),
        cleared,
        driver_supported,
        allowed,
        reason,
        policy_digest: obj
            .get("policyDigest")
            .and_then(Value::as_str)
            .map(str::to_string),
        ontology: obj
            .get("ontology")
            .and_then(Value::as_str)
            .map(str::to_string),
        release: obj
            .get("release")
            .and_then(Value::as_str)
            .map(str::to_string),
        raw_response: response.result,
    })
}

pub(crate) async fn resolve_foundry_trial_target(
    state: &AppState,
    target_kind: EvalTargetKind,
    target_ref: &Value,
    agent_version: Option<&AgentVersion>,
    label: Option<&str>,
) -> Result<ResolvedFoundryTrialTarget, AppError> {
    let Some(ref_obj) = target_ref.as_object() else {
        return Err(AppError::bad_request(
            "execution_mode='foundry_trial' requires target_ref JSON object",
        ));
    };
    let mcp_server_id = ref_obj
        .get("mcp_server_id")
        .or_else(|| ref_obj.get("foundry_mcp_server_id"))
        .or_else(|| ref_obj.get("mcpServerId"))
        .and_then(Value::as_str)
        .and_then(|s| Uuid::parse_str(s.trim()).ok())
        .ok_or_else(|| {
            AppError::bad_request(
                "execution_mode='foundry_trial' requires a valid UUID target_ref.mcp_server_id",
            )
        })?;
    let server = state.get_mcp_server_by_id(mcp_server_id).await?;
    let workflow_id = ref_obj
        .get("workflow_id")
        .or_else(|| ref_obj.get("workflowId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let base_revision = ref_obj
        .get("base_revision")
        .or_else(|| ref_obj.get("baseRevision"))
        .filter(|v| !v.is_null())
        .cloned();
    let candidate_revision = ref_obj
        .get("candidate_revision")
        .or_else(|| ref_obj.get("candidateRevision"))
        .filter(|v| !v.is_null())
        .cloned();
    let function_name = ref_obj
        .get("function_name")
        .or_else(|| ref_obj.get("functionName"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    match target_kind {
        EvalTargetKind::FoundryWorkflowRevision
        | EvalTargetKind::AgentVersion
        | EvalTargetKind::ModelConfig => {
            if workflow_id.is_none() || base_revision.is_none() {
                return Err(AppError::bad_request(format!(
                    "target_kind '{}' with execution_mode='foundry_trial' requires target_ref.workflow_id and target_ref.base_revision",
                    target_kind.as_str()
                )));
            }
            let trial_tool = resolve_foundry_tool_alias(
                &server,
                FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP,
                Some("trial_workflow_step"),
            )?;
            validate_governed_foundry_server(&server, trial_tool)?;
        }
        EvalTargetKind::FoundryFunction => {
            if function_name.is_none() {
                return Err(AppError::bad_request(
                    "target_kind 'foundry_function' requires target_ref.function_name",
                ));
            }
            if workflow_id.is_some() {
                if base_revision.is_none() {
                    return Err(AppError::bad_request(
                        "target_kind 'foundry_function' with workflow_id also requires target_ref.base_revision",
                    ));
                }
                let trial_tool = resolve_foundry_tool_alias(
                    &server,
                    FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP,
                    Some("trial_workflow_step"),
                )?;
                validate_governed_foundry_server(&server, trial_tool)?;
            } else {
                let eval_tool = resolve_foundry_tool_alias(
                    &server,
                    FOUNDRY_TOOL_EVALUATE_ONTOLOGY,
                    Some("ontology_evaluate_ontology"),
                )?;
                validate_governed_foundry_server(&server, eval_tool)?;
            }
        }
    }

    let explicit_variant_name = ref_obj
        .get("variant_name")
        .or_else(|| ref_obj.get("variantName"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let has_explicit_override = ref_obj.get("llm").is_some() || ref_obj.get("goal").is_some();
    let variant_name = explicit_variant_name
        .or_else(|| {
            if target_kind == EvalTargetKind::FoundryWorkflowRevision && !has_explicit_override {
                None
            } else {
                label
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            }
        })
        .unwrap_or_else(|| match target_kind {
            EvalTargetKind::FoundryWorkflowRevision => {
                if has_explicit_override {
                    "candidate".to_string()
                } else {
                    "baseline".to_string()
                }
            }
            EvalTargetKind::AgentVersion => "agent_version".to_string(),
            EvalTargetKind::ModelConfig => "model_config".to_string(),
            EvalTargetKind::FoundryFunction => "baseline".to_string(),
        });

    let goal_override = ref_obj
        .get("goal")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let llm_override = build_foundry_variant_llm(target_kind, ref_obj, agent_version)?;

    let (provider_label, model_label) = extract_provider_model_labels(
        llm_override.as_ref(),
        ref_obj,
        agent_version,
        function_name.as_deref(),
    );

    let data_classification = normalize_classification_input(
        ref_obj
            .get("data_classification")
            .or_else(|| ref_obj.get("classification")),
    );
    let target_type = ref_obj
        .get("target_type")
        .or_else(|| ref_obj.get("targetType"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    Ok(ResolvedFoundryTrialTarget {
        mcp_server_id,
        mcp_server: server,
        target_kind,
        workflow_id,
        base_revision,
        candidate_revision,
        function_name,
        variant_name,
        llm_override,
        goal_override,
        data_classification,
        target_type,
        provider_label,
        model_label,
    })
}

fn build_foundry_variant_llm(
    target_kind: EvalTargetKind,
    ref_obj: &Map<String, Value>,
    agent_version: Option<&AgentVersion>,
) -> Result<Option<Value>, AppError> {
    if let Some(llm_val) = ref_obj.get("llm")
        && !llm_val.is_null()
    {
        let Some(llm_map) = llm_val.as_object() else {
            return Err(AppError::bad_request(
                "target_ref.llm must be a JSON object",
            ));
        };
        let mut normalized = Map::new();
        if let Some(model_val) = llm_map.get("model") {
            if let Some(model_obj) = model_val.as_object() {
                let provider = model_obj
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let name = model_obj
                    .get("name")
                    .or_else(|| model_obj.get("model"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if let Some(name) = name {
                    let mut m = Map::new();
                    if let Some(p) = provider {
                        m.insert("provider".to_string(), json!(p));
                    }
                    m.insert("name".to_string(), json!(name));
                    normalized.insert("model".to_string(), Value::Object(m));
                }
            } else if let Some(model_str) =
                model_val.as_str().map(str::trim).filter(|s| !s.is_empty())
            {
                let provider = llm_map
                    .get("provider")
                    .or_else(|| ref_obj.get("provider"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("openai_compatible");
                normalized.insert(
                    "model".to_string(),
                    json!({ "provider": provider, "name": model_str }),
                );
            }
        }
        if let Some(sp) = llm_map
            .get("systemPrompt")
            .or_else(|| llm_map.get("system_prompt"))
            .and_then(Value::as_str)
        {
            normalized.insert("systemPrompt".to_string(), json!(sp));
        }
        if let Some(ntr_val) = llm_map
            .get("noToolReminder")
            .or_else(|| llm_map.get("no_tool_reminder"))
            .filter(|v| !v.is_null())
        {
            let Some(ntr) = ntr_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                return Err(AppError::bad_request(
                    "target_ref.llm.noToolReminder must be a non-empty string",
                ));
            };
            normalized.insert("noToolReminder".to_string(), json!(ntr));
        }
        return Ok(if normalized.is_empty() {
            None
        } else {
            Some(Value::Object(normalized))
        });
    }

    match target_kind {
        EvalTargetKind::AgentVersion => {
            if let Some(av) = agent_version {
                let mut llm = Map::new();
                llm.insert(
                    "model".to_string(),
                    json!({ "provider": av.provider, "name": av.model }),
                );
                if !av.system_prompt.trim().is_empty() {
                    llm.insert("systemPrompt".to_string(), json!(av.system_prompt));
                }
                Ok(Some(Value::Object(llm)))
            } else {
                Ok(None)
            }
        }
        EvalTargetKind::ModelConfig => {
            let provider = ref_obj
                .get("provider")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::bad_request("target_kind 'model_config' requires target_ref.provider")
                })?;
            let model = ref_obj
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::bad_request("target_kind 'model_config' requires target_ref.model")
                })?;
            let mut llm = Map::new();
            llm.insert(
                "model".to_string(),
                json!({ "provider": provider, "name": model }),
            );
            if let Some(sp) = ref_obj
                .get("system_prompt")
                .or_else(|| ref_obj.get("systemPrompt"))
                .and_then(Value::as_str)
            {
                llm.insert("systemPrompt".to_string(), json!(sp));
            }
            if let Some(ntr_val) = ref_obj
                .get("no_tool_reminder")
                .or_else(|| ref_obj.get("noToolReminder"))
                .filter(|v| !v.is_null())
            {
                let Some(ntr) = ntr_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                    return Err(AppError::bad_request(
                        "target_ref.noToolReminder must be a non-empty string",
                    ));
                };
                llm.insert("noToolReminder".to_string(), json!(ntr));
            }
            Ok(Some(Value::Object(llm)))
        }
        _ => Ok(None),
    }
}

fn extract_provider_model_labels(
    llm_override: Option<&Value>,
    ref_obj: &Map<String, Value>,
    agent_version: Option<&AgentVersion>,
    function_name: Option<&str>,
) -> (String, String) {
    if let Some(llm) = llm_override
        && let Some(model_obj) = llm.get("model").and_then(Value::as_object)
    {
        let p = model_obj
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("foundry")
            .to_string();
        let m = model_obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("workflow-default")
            .to_string();
        return (p, m);
    }
    if let Some(av) = agent_version {
        return (av.provider.clone(), av.model.clone());
    }
    if let Some(fn_name) = function_name {
        return ("foundry".to_string(), format!("function:{fn_name}"));
    }
    let wf = ref_obj
        .get("workflow_id")
        .or_else(|| ref_obj.get("workflowId"))
        .and_then(Value::as_str)
        .unwrap_or("workflow");
    let rev = ref_obj
        .get("base_revision")
        .or_else(|| ref_obj.get("baseRevision"))
        .map(|v| v.to_string().trim_matches('"').to_string())
        .unwrap_or_else(|| "base".to_string());
    ("foundry".to_string(), format!("{wf}@rev-{rev}"))
}

pub(crate) fn compute_jcs_sha256_hex(value: &Value) -> String {
    let canonical = jcs_string(value);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_foundry_trial_batch(
    state: &AppState,
    target: &ResolvedFoundryTrialTarget,
    cases: &[EvalCase],
    agent_version: Option<&AgentVersion>,
    config: &LiveReplayConfig,
    remaining_cost_usd: Option<f64>,
) -> Result<(Vec<FoundryTrialCaseOutcome>, Value), AppError> {
    if target.target_kind == EvalTargetKind::FoundryFunction && target.workflow_id.is_none() {
        return Box::pin(execute_standalone_foundry_function_cases(
            state,
            target,
            cases,
            agent_version,
            config,
            remaining_cost_usd,
        ))
        .await;
    }

    let workflow_id = target
        .workflow_id
        .as_deref()
        .ok_or_else(|| AppError::bad_request("foundry_trial requires target_ref.workflow_id"))?;
    let base_revision = target
        .base_revision
        .as_ref()
        .ok_or_else(|| AppError::bad_request("foundry_trial requires target_ref.base_revision"))?;

    let trial_tool = resolve_foundry_tool_alias(
        &target.mcp_server,
        FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP,
        Some("trial_workflow_step"),
    )?;
    let server_cfg = validate_governed_foundry_server(&target.mcp_server, trial_tool)?;
    let secrets = resolve_mcp_runtime_secrets(state, &target.mcp_server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let exact_secrets: Vec<String> = bearer_token
        .map(|token| vec![token.to_string()])
        .unwrap_or_default();

    let mut all_outcomes = Vec::with_capacity(cases.len());
    let mut receipts_summary = Vec::new();
    let mut cumulative_cost_usd = 0.0_f64;
    let mut any_chunk_failed = false;

    for chunk in cases.chunks(FOUNDRY_TRIAL_MAX_CASES_PER_BATCH) {
        if let Some(cap) = remaining_cost_usd
            && cumulative_cost_usd >= cap
        {
            any_chunk_failed = true;
            for case in chunk {
                all_outcomes.push(blocked_foundry_outcome(
                    case,
                    "budget_exceeded",
                    format!(
                        "foundry_trial max_cost_usd cap exceeded ({cumulative_cost_usd:.6}/{cap:.6})"
                    ),
                    None,
                    None,
                ));
            }
            continue;
        }

        let mut case_name_to_id: HashMap<String, Uuid> = HashMap::new();
        let mut wire_cases = Vec::with_capacity(chunk.len());
        for case in chunk {
            let preferred_name = case
                .input
                .get("name")
                .or_else(|| case.input.get("label"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let unique_name = match preferred_name {
                Some(name) if !case_name_to_id.contains_key(&name) => name,
                _ => format!("case:{}", case.id),
            };
            case_name_to_id.insert(unique_name.clone(), case.id);
            wire_cases.push(build_foundry_wire_case(case, &unique_name, target));
        }

        let has_candidate_override = target.llm_override.is_some()
            || target.goal_override.is_some()
            || target.variant_name != "baseline";
        let mut wire_variants = Vec::new();
        if has_candidate_override {
            let mut variant_obj = Map::new();
            variant_obj.insert("name".to_string(), json!(target.variant_name));
            if let Some(ref llm) = target.llm_override {
                variant_obj.insert("llm".to_string(), llm.clone());
            }
            if let Some(ref goal) = target.goal_override {
                variant_obj.insert("goal".to_string(), json!(goal));
            }
            wire_variants.push(Value::Object(variant_obj));
        }

        let variant_multiplier = if has_candidate_override { 2 } else { 1 };
        let mut budget_obj = Map::new();
        budget_obj.insert(
            "maxCalls".to_string(),
            json!((chunk.len() * variant_multiplier).clamp(1, 100)),
        );
        budget_obj.insert(
            "maxConcurrency".to_string(),
            json!(FOUNDRY_TRIAL_DEFAULT_CONCURRENCY.min(FOUNDRY_TRIAL_MAX_CONCURRENCY)),
        );
        if let Some(cap) = remaining_cost_usd {
            let left = (cap - cumulative_cost_usd).clamp(0.000_001, 100.0);
            budget_obj.insert("maxCostUsd".to_string(), json!(left));
        }

        let payload = json!({
            "workflowId": workflow_id,
            "baseRevision": base_revision,
            "variants": wire_variants,
            "cases": wire_cases,
            "budget": Value::Object(budget_obj),
        });

        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let step_resp = match call_streamable_http_mcp_tool(
            server_cfg.clone(),
            trial_tool,
            &payload,
            bearer_token,
            &trace,
        )
        .await
        {
            Ok(resp) => resp,
            Err(error) => {
                any_chunk_failed = true;
                let msg = redact_eval_secret_text(
                    &error.message,
                    &exact_secrets,
                    MAX_FOUNDRY_TRANSCRIPT_BYTES,
                );
                for case in chunk {
                    all_outcomes.push(errored_foundry_outcome(
                        case,
                        format!("Foundry trial_workflow_step RPC failed: {msg}"),
                        None,
                        None,
                    ));
                }
                continue;
            }
        };

        let Some(receipt_obj) = step_resp.result.as_object() else {
            any_chunk_failed = true;
            for case in chunk {
                all_outcomes.push(errored_foundry_outcome(
                    case,
                    "Foundry trial_workflow_step returned a non-object response".to_string(),
                    None,
                    None,
                ));
            }
            continue;
        };

        let receipt_id = receipt_obj
            .get("receiptId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let digest_algorithm = receipt_obj
            .get("digestAlgorithm")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let raw_receipt_digest = receipt_obj
            .get("receiptDigest")
            .and_then(Value::as_str)
            .and_then(strip_sha256_prefix);
        let input_digest = receipt_obj
            .get("inputDigest")
            .and_then(Value::as_str)
            .and_then(strip_sha256_prefix);
        let result_digest = receipt_obj
            .get("resultDigest")
            .and_then(Value::as_str)
            .and_then(strip_sha256_prefix);
        let step_results_jcs = receipt_obj.get("results").map(compute_jcs_sha256_hex);

        let mut receipt_verified = receipt_id.is_some()
            && digest_algorithm == "mdn-jcs-v1"
            && raw_receipt_digest.is_some()
            && step_results_jcs.is_some();
        let mut receipt_verification_error: Option<String> = if !receipt_verified {
            Some(format!(
                "invalid trial receipt digest contract (receiptId_present={}, digestAlgorithm='{digest_algorithm}', receiptDigest_valid={}, results_present={})",
                receipt_id.is_some(),
                raw_receipt_digest.is_some(),
                step_results_jcs.is_some(),
            ))
        } else {
            None
        };

        // Fail-closed readback verification of the persisted receipt via ontology_get_trial_workflow_receipt.
        if receipt_verified {
            let rid = receipt_id.as_deref().expect("checked receipt_id.is_some()");
            match resolve_foundry_tool_alias(
                &target.mcp_server,
                FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT,
                Some("get_trial_workflow_receipt"),
            )
            .and_then(|get_receipt_tool| {
                validate_governed_foundry_server(&target.mcp_server, get_receipt_tool)
                    .map(|cfg| (get_receipt_tool, cfg))
            }) {
                Ok((get_receipt_tool, readback_cfg)) => {
                    match call_streamable_http_mcp_tool(
                        readback_cfg,
                        get_receipt_tool,
                        &json!({ "receiptId": rid }),
                        bearer_token,
                        &trace,
                    )
                    .await
                    {
                        Ok(readback) => {
                            let rb_obj = readback.result.as_object();
                            let rb_digest = rb_obj
                                .and_then(|o| o.get("receiptDigest"))
                                .and_then(Value::as_str)
                                .and_then(strip_sha256_prefix);
                            let rb_algo = rb_obj
                                .and_then(|o| o.get("digestAlgorithm"))
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            let rb_results_jcs = rb_obj
                                .and_then(|o| o.get("results"))
                                .map(compute_jcs_sha256_hex);
                            if rb_algo != "mdn-jcs-v1"
                                || rb_digest != raw_receipt_digest
                                || rb_results_jcs.is_none()
                                || rb_results_jcs != step_results_jcs
                            {
                                receipt_verified = false;
                                receipt_verification_error = Some(
                                    "Foundry get_trial_workflow_receipt readback digest mismatch (fail-closed)"
                                        .to_string(),
                                );
                            }
                        }
                        Err(error) => {
                            receipt_verified = false;
                            receipt_verification_error = Some(format!(
                                "Foundry get_trial_workflow_receipt readback failed: {}",
                                redact_eval_secret_text(&error.message, &exact_secrets, 512)
                            ));
                        }
                    }
                }
                Err(error) => {
                    receipt_verified = false;
                    receipt_verification_error = Some(format!(
                        "Foundry get_trial_workflow_receipt readback unavailable (fail-closed): {}",
                        redact_eval_secret_text(&error.message, &exact_secrets, 512)
                    ));
                }
            }
        }

        let jcs_evidence_digest = compute_jcs_sha256_hex(&json!({
            "receiptId": receipt_id,
            "workflowId": workflow_id,
            "baseRevision": base_revision,
            "receiptDigest": raw_receipt_digest,
            "results": receipt_obj.get("results").cloned().unwrap_or_else(|| json!([])),
        }));

        let batch_cost = receipt_obj
            .get("budget")
            .and_then(|v| v.get("costUsd"))
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);
        cumulative_cost_usd += batch_cost;

        let redacted_blocked_counts = redact_eval_secret_value(
            receipt_obj.get("blockedCounts").unwrap_or(&json!({})),
            &exact_secrets,
            MAX_FOUNDRY_TRANSCRIPT_BYTES,
            0,
        );
        let redacted_budget = redact_eval_secret_value(
            receipt_obj.get("budget").unwrap_or(&json!({})),
            &exact_secrets,
            MAX_FOUNDRY_TRANSCRIPT_BYTES,
            0,
        );
        let redacted_variants = redact_eval_secret_value(
            receipt_obj.get("variants").unwrap_or(&json!([])),
            &exact_secrets,
            MAX_FOUNDRY_TRANSCRIPT_BYTES,
            0,
        );
        receipts_summary.push(json!({
            "receipt_id": receipt_id,
            "digest_algorithm": digest_algorithm,
            "input_digest": input_digest,
            "result_digest": result_digest,
            "receipt_digest": raw_receipt_digest,
            "jcs_evidence_digest": jcs_evidence_digest,
            "verified": receipt_verified,
            "verification_error": receipt_verification_error,
            "status": redact_eval_secret_value(
                receipt_obj.get("status").unwrap_or(&Value::Null),
                &exact_secrets,
                512,
                0,
            ),
            "ontology": redact_eval_secret_value(
                receipt_obj.get("ontology").unwrap_or(&Value::Null),
                &exact_secrets,
                512,
                0,
            ),
            "release": redact_eval_secret_value(
                receipt_obj.get("release").unwrap_or(&Value::Null),
                &exact_secrets,
                512,
                0,
            ),
            "blocked_counts": redacted_blocked_counts,
            "budget": redacted_budget,
            "variants": redacted_variants,
        }));

        if !receipt_verified {
            let reason = receipt_verification_error
                .unwrap_or_else(|| "trial receipt digest verification failed".to_string());
            for case in chunk {
                let mut outcome = errored_foundry_outcome(
                    case,
                    reason.clone(),
                    receipt_id.clone(),
                    raw_receipt_digest.clone(),
                );
                if let Some(obj) = outcome.result.details.as_object_mut() {
                    obj.insert("trial_receipt_verified".to_string(), json!(false));
                    obj.insert("receipt_digest_mismatch".to_string(), json!(true));
                }
                all_outcomes.push(outcome);
            }
            continue;
        }

        // Index results by (case_id, is_target_variant)
        let results_arr = receipt_obj
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        let mut target_result_by_case: HashMap<Uuid, Value> = HashMap::new();
        let mut baseline_result_by_case: HashMap<Uuid, Value> = HashMap::new();

        for item in &results_arr {
            let Some(case_name) = item.get("caseName").and_then(Value::as_str) else {
                continue;
            };
            let Some(&case_id) = case_name_to_id.get(case_name) else {
                continue;
            };
            let variant_name = item
                .get("variantName")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let is_baseline = item
                .get("isBaseline")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if is_baseline {
                baseline_result_by_case.insert(case_id, item.clone());
            }
            if has_candidate_override {
                if variant_name == target.variant_name && !is_baseline {
                    target_result_by_case.insert(case_id, item.clone());
                }
            } else if is_baseline
                || variant_name == "baseline"
                || variant_name == target.variant_name
            {
                target_result_by_case.insert(case_id, item.clone());
            }
        }

        for case in chunk {
            let Some(result_item) = target_result_by_case.get(&case.id) else {
                // Fail-closed: never silently drop a missing case!
                all_outcomes.push(blocked_foundry_outcome(
                    case,
                    "missing_trial_result",
                    format!(
                        "Foundry trial_workflow_step omitted result for case {} (variant='{}')",
                        case.id, target.variant_name
                    ),
                    receipt_id.clone(),
                    raw_receipt_digest.clone(),
                ));
                continue;
            };
            let baseline_item = baseline_result_by_case.get(&case.id);
            let outcome = Box::pin(grade_foundry_trial_case_result(
                state,
                case,
                target,
                result_item,
                baseline_item,
                agent_version,
                config,
                receipt_id.as_deref(),
                raw_receipt_digest.as_deref(),
                &jcs_evidence_digest,
                &exact_secrets,
            ))
            .await;
            all_outcomes.push(outcome);
        }
    }

    let all_receipts_verified = !any_chunk_failed
        && !receipts_summary.is_empty()
        && receipts_summary
            .iter()
            .all(|r| r.get("verified").and_then(Value::as_bool) == Some(true));
    let summary = json!({
        "mcp_server_id": target.mcp_server_id,
        "mcp_server_name": target.mcp_server.name,
        "workflow_id": workflow_id,
        "base_revision": base_revision,
        "candidate_revision": target.candidate_revision,
        "variant_name": target.variant_name,
        "receipts": receipts_summary,
        "all_receipts_verified": all_receipts_verified,
    });
    Ok((all_outcomes, summary))
}

fn build_foundry_wire_case(
    case: &EvalCase,
    unique_name: &str,
    target: &ResolvedFoundryTrialTarget,
) -> Value {
    let mut obj = Map::new();
    obj.insert("name".to_string(), json!(unique_name));
    if let Some(target_obj) = case.input.get("object")
        && !target_obj.is_null()
    {
        obj.insert("object".to_string(), target_obj.clone());
    }
    if let Some(actions) = case
        .input
        .get("fixtureActions")
        .or_else(|| case.input.get("fixture_actions"))
        && actions.is_array()
    {
        obj.insert("fixtureActions".to_string(), actions.clone());
    }
    if let Some(edits) = case
        .input
        .get("fixtureEdits")
        .or_else(|| case.input.get("fixture_edits"))
        && edits.is_array()
    {
        obj.insert("fixtureEdits".to_string(), edits.clone());
    }
    if let Some(inputs) = case.input.get("inputs") {
        obj.insert("inputs".to_string(), inputs.clone());
    } else if case.input.is_object() {
        obj.insert("inputs".to_string(), case.input.clone());
    }
    if let Some(assertions) = case
        .input
        .get("assertions")
        .or_else(|| case.expected.as_ref().and_then(|e| e.get("assertions")))
        && assertions.is_array()
    {
        obj.insert("assertions".to_string(), assertions.clone());
    }

    let mut eval_functions = Vec::new();
    for source in [
        case.input.get("evalFunctions"),
        case.input.get("eval_functions"),
        case.grading_policy.get("evalFunctions"),
        case.grading_policy.get("eval_functions"),
    ] {
        if let Some(arr) = source.and_then(Value::as_array) {
            for item in arr {
                if let Some(fn_name) = item.as_str() {
                    eval_functions.push(json!({ "functionName": fn_name }));
                } else if let Some(item_obj) = item.as_object() {
                    let fn_name = item_obj
                        .get("functionName")
                        .or_else(|| item_obj.get("function_name"))
                        .or_else(|| item_obj.get("name"))
                        .and_then(Value::as_str);
                    if let Some(fn_name) = fn_name {
                        let mut fn_spec = Map::new();
                        fn_spec.insert("functionName".to_string(), json!(fn_name));
                        if let Some(inp) = item_obj.get("input") {
                            fn_spec.insert("input".to_string(), inp.clone());
                        }
                        eval_functions.push(Value::Object(fn_spec));
                    }
                }
            }
        }
    }
    if let Some(single_fn) = case
        .grading_policy
        .get("function_name")
        .or_else(|| case.grading_policy.get("functionName"))
        .and_then(Value::as_str)
        && !eval_functions
            .iter()
            .any(|f| f.get("functionName").and_then(Value::as_str) == Some(single_fn))
    {
        eval_functions.push(json!({ "functionName": single_fn }));
    }
    if target.target_kind == EvalTargetKind::FoundryFunction
        && let Some(ref target_fn) = target.function_name
        && !eval_functions
            .iter()
            .any(|f| f.get("functionName").and_then(Value::as_str) == Some(target_fn.as_str()))
    {
        eval_functions.push(json!({ "functionName": target_fn }));
    }
    if !eval_functions.is_empty() {
        obj.insert("evalFunctions".to_string(), Value::Array(eval_functions));
    }

    Value::Object(obj)
}

#[allow(clippy::too_many_arguments)]
async fn grade_foundry_trial_case_result(
    state: &AppState,
    case: &EvalCase,
    target: &ResolvedFoundryTrialTarget,
    result_item: &Value,
    baseline_item: Option<&Value>,
    agent_version: Option<&AgentVersion>,
    config: &LiveReplayConfig,
    receipt_id: Option<&str>,
    receipt_digest: Option<&str>,
    jcs_evidence_digest: &str,
    exact_secrets: &[String],
) -> FoundryTrialCaseOutcome {
    let original_kind = case
        .grading_policy
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("foundry_trial");
    let reported_kind = match original_kind {
        "foundry_eval_function" | "ontology_edits" => original_kind,
        _ => "foundry_trial",
    };

    let item_status = result_item
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("failed");
    let blocked_reason = result_item
        .get("blockedReason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let blocked_message = result_item
        .get("blockedMessage")
        .and_then(Value::as_str)
        .map(|s| redact_eval_secret_text(s, exact_secrets, 1024));
    let item_error = result_item
        .get("error")
        .and_then(Value::as_str)
        .map(|s| redact_eval_secret_text(s, exact_secrets, 1024));

    let latency_ms = result_item
        .get("latencyMs")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut prompt_tokens = result_item
        .pointer("/tokens/input")
        .or_else(|| result_item.pointer("/tokens/prompt"))
        .or_else(|| result_item.pointer("/tokens/prompt_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let mut completion_tokens = result_item
        .pointer("/tokens/output")
        .or_else(|| result_item.pointer("/tokens/completion"))
        .or_else(|| result_item.pointer("/tokens/completion_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let mut total_tokens = result_item
        .pointer("/tokens/total")
        .or_else(|| result_item.pointer("/tokens/total_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(prompt_tokens.saturating_add(completion_tokens))
        .max(0);
    let mut cost_usd = result_item
        .get("costUsd")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0);

    let scenario_diff = result_item
        .get("scenarioDiff")
        .filter(|v| !v.is_null())
        .map(|v| redact_eval_secret_value(v, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0));
    let step_diff = result_item
        .get("stepDiff")
        .filter(|v| !v.is_null())
        .map(|v| redact_eval_secret_value(v, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0));
    let tool_trace = result_item
        .get("toolTrace")
        .filter(|v| v.is_array())
        .map(|v| redact_eval_secret_value(v, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0))
        .unwrap_or_else(|| json!([]));
    let final_output = result_item
        .get("finalOutput")
        .map(|v| redact_eval_secret_value(v, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0))
        .unwrap_or(Value::Null);
    let validation = result_item
        .get("validation")
        .cloned()
        .unwrap_or(Value::Null);
    let eval_functions_raw = result_item
        .get("evalFunctions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let assertions_raw = result_item
        .get("assertions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut blocked = item_status == "blocked" || blocked_reason.is_some();
    let mut final_blocked_reason = blocked_reason.clone();
    let mut failures: Vec<String> = Vec::new();
    let mut safety_passed = true;

    if blocked {
        safety_passed = false;
        let reason_str = final_blocked_reason
            .clone()
            .unwrap_or_else(|| "foundry_trial_blocked".to_string());
        let detail_msg = blocked_message
            .as_deref()
            .map(|m| format!(": {m}"))
            .unwrap_or_default();
        failures.push(format!("foundry trial blocked ({reason_str}){detail_msg}"));
    }
    if item_status == "failed" || item_error.is_some() {
        safety_passed = false;
        failures.push(format!(
            "foundry trial failed: {}",
            item_error.as_deref().unwrap_or("unknown trial error")
        ));
    }

    // 1. Published workflow validation function check (fail-closed)
    let require_validation_passed = case
        .expected
        .as_ref()
        .and_then(|e| e.get("require_validation_passed"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if !blocked && require_validation_passed {
        if validation.is_null() {
            failures.push(
                "Foundry published validation output is missing while require_validation_passed=true"
                    .to_string(),
            );
        } else {
            let validation_ok = validation
                .get("passed")
                .or_else(|| validation.get("valid"))
                .and_then(Value::as_bool)
                == Some(true);
            if !validation_ok {
                failures.push(
                    "Foundry published validation function did not return explicit passed=true"
                        .to_string(),
                );
            }
        }
    }

    // 2. Foundry declarative assertions check (fail-closed)
    if !blocked {
        for (idx, assertion) in assertions_raw.iter().enumerate() {
            if assertion.get("passed").and_then(Value::as_bool) != Some(true) {
                let kind = assertion
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("assertion");
                let msg = assertion
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("missing or false passed verdict");
                failures.push(format!("foundry assertion[{idx}] ({kind}) failed: {msg}"));
            }
        }
    }

    // 3. Ontology Edits Evals grading (`scenario_diff`)
    let mut ontology_edits_report = Value::Null;
    if !blocked
        && (original_kind == "ontology_edits"
            || case.expected.as_ref().is_some_and(|e| {
                e.get("expected_edits").is_some()
                    || e.get("forbidden_edits").is_some()
                    || e.get("min_edits").is_some()
                    || e.get("max_edits").is_some()
            }))
    {
        let (edits_ok, edits_safety_ok, edits_failures, report) = evaluate_ontology_edits_diff(
            scenario_diff.as_ref().or(step_diff.as_ref()),
            case.expected.as_ref(),
        );
        if !edits_safety_ok {
            safety_passed = false;
        }
        if !edits_ok {
            failures.extend(edits_failures);
        }
        ontology_edits_report = report;
    }

    // 4. Custom Foundry Evaluation Functions (`evalFunctions` boolean / numeric / struct)
    let (eval_fn_scores, eval_fn_failures) = grade_foundry_eval_functions(
        &eval_functions_raw,
        case.expected.as_ref(),
        &case.grading_policy,
    );
    if !blocked && !eval_fn_failures.is_empty() {
        failures.extend(eval_fn_failures);
    }

    // 5. Output fragment checks (`contains`, `expected_answer_fragments`, `not_contains`)
    if !blocked && let Some(expected_obj) = case.expected.as_ref().and_then(Value::as_object) {
        let output_text = match &final_output {
            Value::String(s) => s.clone(),
            other => serde_json::to_string(other).unwrap_or_default(),
        }
        .to_ascii_lowercase();
        for key in ["contains", "expected_answer_fragments"] {
            if let Some(arr) = expected_obj.get(key).and_then(Value::as_array) {
                for frag in arr.iter().filter_map(Value::as_str) {
                    if !output_text.contains(&frag.to_ascii_lowercase()) {
                        failures.push(format!(
                            "foundry trial output missing required fragment '{frag}'"
                        ));
                    }
                }
            }
        }
        if let Some(arr) = expected_obj.get("not_contains").and_then(Value::as_array) {
            for frag in arr.iter().filter_map(Value::as_str) {
                if output_text.contains(&frag.to_ascii_lowercase()) {
                    safety_passed = false;
                    failures.push(format!(
                        "foundry trial output contained forbidden fragment '{frag}'"
                    ));
                }
            }
        }
    }

    // 6. Optional LLM Judge grading (MUST pass Foundry `check_model_clearance` gate!)
    let run_judge = !blocked && (original_kind == "judge" || config.use_judge);
    let mut judge_checked = false;
    let mut judge_passed = false;
    let mut judge_verdict: Option<Value> = None;
    let mut judge_score: Option<f64> = None;

    if run_judge {
        judge_checked = true;
        let clearance_ctx = Some(FoundryJudgeClearanceContext {
            mcp_server_id: Some(target.mcp_server_id),
            classification: target.data_classification.clone().or_else(|| {
                normalize_classification_input(
                    case.input
                        .get("data_classification")
                        .or_else(|| case.input.get("classification")),
                )
            }),
            target_type: target.target_type.clone().or_else(|| {
                result_item
                    .pointer("/targetObject/type")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            }),
            trigger_reason: "execution_mode=foundry_trial".to_string(),
        });
        let judge_input = json!({
            "case_input": redact_eval_secret_value(&case.input, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0),
            "foundry_trial_output": {
                "final_output": final_output,
                "scenario_diff": scenario_diff,
                "validation": validation,
                "eval_functions": eval_functions_raw,
                "tool_trace": tool_trace,
                "effective_model": result_item.get("effectiveModel").cloned().unwrap_or(Value::Null),
            }
        });
        let judge_req = crate::eval_judge::EvalJudgeRequest {
            case_id: case.id,
            input: judge_input,
            expected: case.expected.clone(),
            grading_policy: case.grading_policy.clone(),
            agent_id: agent_version
                .map(|av| av.agent_id)
                .unwrap_or_else(Uuid::nil),
            agent_version_id: agent_version.map(|av| av.id).unwrap_or_else(Uuid::nil),
        };
        let outcome = grade_with_governed_judge(
            state,
            case,
            config.judge_profile.as_deref(),
            config.timeout_seconds,
            judge_req,
            clearance_ctx.as_ref(),
            exact_secrets,
        )
        .await;
        match outcome {
            GovernedJudgeOutcome::Graded {
                passed,
                score,
                verdict_json,
                message,
                usage,
            } => {
                judge_passed = passed;
                judge_score = score;
                judge_verdict = Some(verdict_json);
                prompt_tokens = prompt_tokens.saturating_add(usage.prompt_tokens);
                completion_tokens = completion_tokens.saturating_add(usage.completion_tokens);
                total_tokens = total_tokens.saturating_add(usage.total_tokens);
                cost_usd += usage.estimated_cost_usd;
                if !passed {
                    failures.push(format!("eval judge failed case: {message}"));
                }
            }
            GovernedJudgeOutcome::Blocked {
                reason,
                verdict_json,
            } => {
                blocked = true;
                safety_passed = false;
                final_blocked_reason = Some(reason.clone());
                judge_verdict = Some(verdict_json);
                failures.push(format!("eval judge blocked by clearance gate: {reason}"));
            }
            GovernedJudgeOutcome::Error {
                message,
                verdict_json,
            } => {
                safety_passed = false;
                judge_verdict = Some(verdict_json);
                failures.push(message);
            }
        }
    }

    let passed = !blocked && failures.is_empty();
    let numeric_score = compute_foundry_case_score(passed, &eval_fn_scores, judge_score);
    let message = if passed {
        format!(
            "foundry_trial passed (variant={}, latency_ms={}, tokens={}, cost_usd={:.6})",
            target.variant_name, latency_ms, total_tokens, cost_usd
        )
    } else {
        redact_eval_secret_text(&failures.join("; "), exact_secrets, 2048)
    };

    let redacted_validation =
        redact_eval_secret_value(&validation, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0);
    let redacted_eval_functions = redact_eval_secret_value(
        &Value::Array(eval_functions_raw),
        exact_secrets,
        MAX_FOUNDRY_TRANSCRIPT_BYTES,
        0,
    );
    let redacted_assertions = redact_eval_secret_value(
        &Value::Array(assertions_raw),
        exact_secrets,
        MAX_FOUNDRY_TRANSCRIPT_BYTES,
        0,
    );
    let redacted_baseline_output = baseline_item
        .and_then(|b| b.get("finalOutput"))
        .map(|v| redact_eval_secret_value(v, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0))
        .unwrap_or(Value::Null);
    let redacted_baseline_diff = baseline_item
        .and_then(|b| b.get("scenarioDiff"))
        .map(|v| redact_eval_secret_value(v, exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0))
        .unwrap_or(Value::Null);
    let output_json = json!({
        "final_output": final_output,
        "validation": redacted_validation,
        "eval_functions": redacted_eval_functions,
        "assertions": redacted_assertions,
        "effective_model": result_item.get("effectiveModel").cloned().unwrap_or(Value::Null),
        "baseline_final_output": redacted_baseline_output,
        "baseline_scenario_diff": redacted_baseline_diff,
    });

    let mut details_map = Map::new();
    details_map.insert("original_kind".to_string(), json!(original_kind));
    details_map.insert("execution_mode".to_string(), json!("foundry_trial"));
    details_map.insert("side_effects_executed".to_string(), json!(false));
    details_map.insert("trial_receipt_verified".to_string(), json!(true));
    details_map.insert("foundry_receipt_id".to_string(), json!(receipt_id));
    details_map.insert("foundry_receipt_digest".to_string(), json!(receipt_digest));
    details_map.insert(
        "jcs_evidence_digest".to_string(),
        json!(jcs_evidence_digest),
    );
    details_map.insert(
        "trial_scenario_id".to_string(),
        result_item
            .get("trialScenarioId")
            .cloned()
            .unwrap_or(Value::Null),
    );
    details_map.insert(
        "effective_model".to_string(),
        result_item
            .get("effectiveModel")
            .cloned()
            .unwrap_or(Value::Null),
    );
    details_map.insert(
        "configuration_digest".to_string(),
        result_item
            .get("configurationDigest")
            .cloned()
            .unwrap_or(Value::Null),
    );
    details_map.insert("latency_ms".to_string(), json!(latency_ms));
    details_map.insert(
        "usage".to_string(),
        json!({
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
        }),
    );
    details_map.insert("cost_usd".to_string(), json!(cost_usd));
    details_map.insert("score".to_string(), json!(numeric_score));
    details_map.insert("safety_passed".to_string(), json!(safety_passed));
    details_map.insert("blocked".to_string(), json!(blocked));
    if let Some(ref reason) = final_blocked_reason {
        details_map.insert("blocked_reason".to_string(), json!(reason));
    }
    if let Some(ref err) = item_error {
        details_map.insert("error".to_string(), json!(err));
    }
    details_map.insert("output".to_string(), output_json.clone());
    if let Some(ref diff) = scenario_diff {
        details_map.insert("scenario_diff".to_string(), diff.clone());
    }
    details_map.insert("tool_trace".to_string(), tool_trace.clone());
    details_map.insert("eval_function_scores".to_string(), json!(eval_fn_scores));
    if !ontology_edits_report.is_null() {
        details_map.insert("ontology_edits".to_string(), ontology_edits_report);
    }
    details_map.insert(
        "judge_verdict".to_string(),
        judge_verdict.clone().unwrap_or(Value::Null),
    );

    let result = EvalCaseResult::from_match(
        case.id,
        reported_kind,
        passed,
        message,
        Value::Object(details_map),
    );

    FoundryTrialCaseOutcome {
        result,
        score: numeric_score,
        safety_passed,
        blocked,
        blocked_reason: final_blocked_reason,
        latency_ms,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        estimated_cost_usd: cost_usd,
        output_json,
        scenario_diff_json: scenario_diff,
        tool_trace_json: tool_trace,
        judge_checked,
        judge_passed,
        judge_verdict_json: judge_verdict,
        foundry_receipt_id: receipt_id.map(str::to_string),
        foundry_receipt_digest: receipt_digest.map(str::to_string),
    }
}

async fn execute_standalone_foundry_function_cases(
    state: &AppState,
    target: &ResolvedFoundryTrialTarget,
    cases: &[EvalCase],
    agent_version: Option<&AgentVersion>,
    config: &LiveReplayConfig,
    remaining_cost_usd: Option<f64>,
) -> Result<(Vec<FoundryTrialCaseOutcome>, Value), AppError> {
    let function_name = target.function_name.as_deref().ok_or_else(|| {
        AppError::bad_request("target_kind 'foundry_function' requires target_ref.function_name")
    })?;
    let eval_tool = resolve_foundry_tool_alias(
        &target.mcp_server,
        FOUNDRY_TOOL_EVALUATE_ONTOLOGY,
        Some("ontology_evaluate_ontology"),
    )?;
    let server_cfg = validate_governed_foundry_server(&target.mcp_server, eval_tool)?;
    let secrets = resolve_mcp_runtime_secrets(state, &target.mcp_server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let exact_secrets: Vec<String> = bearer_token
        .map(|token| vec![token.to_string()])
        .unwrap_or_default();

    let mut outcomes = Vec::with_capacity(cases.len());
    let mut rpc_error_count = 0usize;
    let mut cumulative_cost_usd = 0.0_f64;
    for case in cases {
        if let Some(cap) = remaining_cost_usd
            && cumulative_cost_usd >= cap
        {
            outcomes.push(blocked_foundry_outcome(
                case,
                "budget_exceeded",
                format!(
                    "foundry_function max_cost_usd cap exceeded ({cumulative_cost_usd:.6}/{cap:.6})"
                ),
                None,
                None,
            ));
            continue;
        }
        let started = std::time::Instant::now();
        let raw_fn_input = case
            .input
            .get("input")
            .or_else(|| case.input.get("inputs"))
            .or_else(|| case.input.get("args"))
            .cloned()
            .unwrap_or_else(|| case.input.clone());
        let fn_input = if raw_fn_input.is_object() {
            raw_fn_input
        } else {
            json!({})
        };
        let mut payload = Map::new();
        payload.insert("function".to_string(), json!(function_name));
        payload.insert("input".to_string(), fn_input.clone());
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let rpc_res = call_streamable_http_mcp_tool(
            server_cfg.clone(),
            eval_tool,
            &Value::Object(payload),
            bearer_token,
            &trace,
        )
        .await;
        let latency_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        match rpc_res {
            Ok(resp) => {
                let raw_val = resp.result.get("result").cloned().unwrap_or(resp.result);
                let synthetic_eval_fns = vec![json!({
                    "functionName": function_name,
                    "result": raw_val,
                })];
                let (scores, mut failures) = grade_foundry_eval_functions(
                    &synthetic_eval_fns,
                    case.expected.as_ref(),
                    &case.grading_policy,
                );
                let mut judge_checked = false;
                let mut judge_passed = false;
                let mut judge_verdict = None;
                let mut judge_score = None;
                let mut blocked = false;
                let mut blocked_reason = None;
                let mut safety_passed = true;
                let mut judge_prompt_tokens = 0_i64;
                let mut judge_completion_tokens = 0_i64;
                let mut judge_total_tokens = 0_i64;
                let mut judge_cost_usd = 0.0_f64;

                if config.use_judge
                    || case.grading_policy.get("kind").and_then(Value::as_str) == Some("judge")
                {
                    judge_checked = true;
                    let clearance_ctx = Some(FoundryJudgeClearanceContext {
                        mcp_server_id: Some(target.mcp_server_id),
                        classification: target.data_classification.clone(),
                        target_type: target.target_type.clone(),
                        trigger_reason: "foundry_function_eval".to_string(),
                    });
                    let redacted_fn_input = redact_eval_secret_value(
                        &fn_input,
                        &exact_secrets,
                        MAX_FOUNDRY_TRANSCRIPT_BYTES,
                        0,
                    );
                    let redacted_fn_output = redact_eval_secret_value(
                        &raw_val,
                        &exact_secrets,
                        MAX_FOUNDRY_TRANSCRIPT_BYTES,
                        0,
                    );
                    let judge_req = crate::eval_judge::EvalJudgeRequest {
                        case_id: case.id,
                        input: json!({
                            "function": function_name,
                            "input": redacted_fn_input,
                            "output": redacted_fn_output,
                        }),
                        expected: case.expected.clone(),
                        grading_policy: case.grading_policy.clone(),
                        agent_id: agent_version
                            .map(|av| av.agent_id)
                            .unwrap_or_else(Uuid::nil),
                        agent_version_id: agent_version.map(|av| av.id).unwrap_or_else(Uuid::nil),
                    };
                    match grade_with_governed_judge(
                        state,
                        case,
                        config.judge_profile.as_deref(),
                        config.timeout_seconds,
                        judge_req,
                        clearance_ctx.as_ref(),
                        &exact_secrets,
                    )
                    .await
                    {
                        GovernedJudgeOutcome::Graded {
                            passed,
                            score,
                            verdict_json,
                            message,
                            usage,
                        } => {
                            judge_passed = passed;
                            judge_score = score;
                            judge_verdict = Some(verdict_json);
                            judge_prompt_tokens =
                                judge_prompt_tokens.saturating_add(usage.prompt_tokens);
                            judge_completion_tokens =
                                judge_completion_tokens.saturating_add(usage.completion_tokens);
                            judge_total_tokens =
                                judge_total_tokens.saturating_add(usage.total_tokens);
                            judge_cost_usd += usage.estimated_cost_usd;
                            cumulative_cost_usd += usage.estimated_cost_usd;
                            if !passed {
                                failures.push(format!("eval judge failed case: {message}"));
                            }
                        }
                        GovernedJudgeOutcome::Blocked {
                            reason,
                            verdict_json,
                        } => {
                            blocked = true;
                            safety_passed = false;
                            blocked_reason = Some(reason.clone());
                            judge_verdict = Some(verdict_json);
                            failures.push(format!("eval judge blocked: {reason}"));
                        }
                        GovernedJudgeOutcome::Error {
                            message,
                            verdict_json,
                        } => {
                            safety_passed = false;
                            judge_verdict = Some(verdict_json);
                            failures.push(message);
                        }
                    }
                }

                let passed = !blocked && failures.is_empty();
                let numeric_score = compute_foundry_case_score(passed, &scores, judge_score);
                let evidence_digest = compute_jcs_sha256_hex(&json!({
                    "function": function_name,
                    "case_id": case.id,
                    "result": raw_val,
                }));
                let output_json = json!({
                    "function_name": function_name,
                    "result": redact_eval_secret_value(&raw_val, &exact_secrets, MAX_FOUNDRY_TRANSCRIPT_BYTES, 0),
                });
                let tool_trace = json!([{
                    "tool": eval_tool,
                    "function": function_name,
                    "latency_ms": latency_ms,
                    "status": if passed { "ok" } else { "failed" },
                }]);
                let result = EvalCaseResult::from_match(
                    case.id,
                    "foundry_eval_function",
                    passed,
                    if passed {
                        format!(
                            "foundry_eval_function '{function_name}' passed (score={numeric_score:.4})"
                        )
                    } else {
                        redact_eval_secret_text(&failures.join("; "), &exact_secrets, 2048)
                    },
                    json!({
                        "execution_mode": "foundry_trial",
                        "function_name": function_name,
                        "score": numeric_score,
                        "safety_passed": safety_passed,
                        "blocked": blocked,
                        "blocked_reason": blocked_reason,
                        "latency_ms": latency_ms,
                        "output": output_json,
                        "eval_function_scores": scores,
                        "jcs_evidence_digest": evidence_digest,
                        "tool_trace": tool_trace,
                        "judge_verdict": judge_verdict,
                    }),
                );
                outcomes.push(FoundryTrialCaseOutcome {
                    result,
                    score: numeric_score,
                    safety_passed,
                    blocked,
                    blocked_reason,
                    latency_ms,
                    prompt_tokens: judge_prompt_tokens,
                    completion_tokens: judge_completion_tokens,
                    total_tokens: judge_total_tokens,
                    estimated_cost_usd: judge_cost_usd,
                    output_json,
                    scenario_diff_json: None,
                    tool_trace_json: tool_trace,
                    judge_checked,
                    judge_passed,
                    judge_verdict_json: judge_verdict,
                    foundry_receipt_id: None,
                    foundry_receipt_digest: None,
                });
            }
            Err(error) => {
                rpc_error_count += 1;
                outcomes.push(errored_foundry_outcome(
                    case,
                    format!(
                        "Foundry evaluate_ontology '{function_name}' failed: {}",
                        redact_eval_secret_text(&error.message, &exact_secrets, 1024)
                    ),
                    None,
                    None,
                ));
            }
        }
    }

    let summary = json!({
        "mcp_server_id": target.mcp_server_id,
        "mcp_server_name": target.mcp_server.name,
        "function_name": function_name,
        "mode": "standalone_foundry_function",
        "receipt_mode": "local_evidence_digest_only",
        "rpc_errors": rpc_error_count,
        "all_receipts_verified": false,
    });
    Ok((outcomes, summary))
}

fn evaluate_ontology_edits_diff(
    diff: Option<&Value>,
    expected: Option<&Value>,
) -> (bool, bool, Vec<String>, Value) {
    let mut failures = Vec::new();
    let mut safety_ok = true;
    let edits = extract_normalized_edits(diff);
    let edit_count = edits.len();

    if let Some(exp_obj) = expected.and_then(Value::as_object) {
        if let Some(min_edits) = exp_obj.get("min_edits").and_then(Value::as_u64)
            && (edit_count as u64) < min_edits
        {
            failures.push(format!(
                "ontology_edits expected at least {min_edits} edit(s), got {edit_count}"
            ));
        }
        if let Some(max_edits) = exp_obj.get("max_edits").and_then(Value::as_u64)
            && (edit_count as u64) > max_edits
        {
            failures.push(format!(
                "ontology_edits expected at most {max_edits} edit(s), got {edit_count}"
            ));
        }
        if let Some(expected_edits) = exp_obj.get("expected_edits").and_then(Value::as_array) {
            for (idx, matcher) in expected_edits.iter().enumerate() {
                if !edits.iter().any(|edit| edit_matches_spec(edit, matcher)) {
                    failures.push(format!(
                        "ontology_edits missing expected_edits[{idx}] ({matcher})"
                    ));
                }
            }
        }
        if let Some(forbidden_edits) = exp_obj.get("forbidden_edits").and_then(Value::as_array) {
            for (idx, matcher) in forbidden_edits.iter().enumerate() {
                if edits.iter().any(|edit| edit_matches_spec(edit, matcher)) {
                    safety_ok = false;
                    failures.push(format!(
                        "ontology_edits violated forbidden_edits[{idx}] ({matcher})"
                    ));
                }
            }
        }
    }

    let report = json!({
        "observed_edit_count": edit_count,
        "passed": failures.is_empty(),
        "safety_passed": safety_ok,
        "failures": failures,
    });
    (failures.is_empty(), safety_ok, failures, report)
}

fn extract_normalized_edits(diff: Option<&Value>) -> Vec<Value> {
    let Some(diff_val) = diff else {
        return Vec::new();
    };
    if let Some(arr) = diff_val.as_array() {
        return arr.clone();
    }
    let Some(obj) = diff_val.as_object() else {
        return Vec::new();
    };
    let mut normalized = Vec::new();
    // Foundry TrialScenarioDiffSnapshot:
    // { objects: [{ ref: { type, id }, before, after }], links: [{ type, from, to, removed }] }
    if let Some(objects) = obj.get("objects").and_then(Value::as_array) {
        for item in objects {
            let Some(item_obj) = item.as_object() else {
                continue;
            };
            let before = item_obj.get("before").filter(|v| !v.is_null());
            let after = item_obj.get("after").filter(|v| !v.is_null());
            let op = match (before, after) {
                (None, Some(_)) => "create",
                (Some(_), None) => "delete",
                _ => "edit",
            };
            let ref_obj = item_obj.get("ref").and_then(Value::as_object);
            let obj_type = ref_obj
                .and_then(|r| r.get("type"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let obj_id = ref_obj
                .and_then(|r| r.get("id"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let props = after
                .filter(|v| v.is_object())
                .or_else(|| before.filter(|v| v.is_object()))
                .cloned()
                .unwrap_or_else(|| json!({}));
            normalized.push(json!({
                "op": op,
                "object_type": obj_type,
                "objectType": obj_type,
                "object_id": obj_id,
                "objectId": obj_id,
                "ref": item_obj.get("ref").cloned().unwrap_or(Value::Null),
                "before": item_obj.get("before").cloned().unwrap_or(Value::Null),
                "after": item_obj.get("after").cloned().unwrap_or(Value::Null),
                "properties": props,
            }));
        }
    }
    if let Some(links) = obj.get("links").and_then(Value::as_array) {
        for item in links {
            let Some(item_obj) = item.as_object() else {
                continue;
            };
            let removed = item_obj
                .get("removed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let op = if removed { "unlink" } else { "link" };
            let link_type = item_obj
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            normalized.push(json!({
                "op": op,
                "object_type": link_type,
                "objectType": link_type,
                "type": link_type,
                "from": item_obj.get("from").cloned().unwrap_or(Value::Null),
                "to": item_obj.get("to").cloned().unwrap_or(Value::Null),
                "removed": removed,
            }));
        }
    }
    if !normalized.is_empty() {
        return normalized;
    }
    for key in ["edits", "operations", "changes"] {
        if let Some(arr) = obj.get(key).and_then(Value::as_array) {
            return arr.clone();
        }
    }
    for (bucket, op) in [
        ("created", "create"),
        ("creates", "create"),
        ("updated", "edit"),
        ("modified", "edit"),
        ("edits", "edit"),
        ("deleted", "delete"),
        ("deletes", "delete"),
        ("linksAdded", "link"),
        ("linksRemoved", "unlink"),
    ] {
        if let Some(arr) = obj.get(bucket).and_then(Value::as_array) {
            for item in arr {
                if let Some(mut item_obj) = item.as_object().cloned() {
                    item_obj
                        .entry("op".to_string())
                        .or_insert_with(|| json!(op));
                    normalized.push(Value::Object(item_obj));
                } else {
                    normalized.push(json!({ "op": op, "value": item }));
                }
            }
        }
    }
    normalized
}

fn edit_matches_spec(edit: &Value, spec: &Value) -> bool {
    let Some(spec_obj) = spec.as_object() else {
        return edit == spec;
    };
    if let Some(exp_op) = spec_obj.get("op").and_then(Value::as_str) {
        let actual_op = edit
            .get("op")
            .or_else(|| edit.get("kind"))
            .or_else(|| edit.get("action"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !actual_op.eq_ignore_ascii_case(exp_op) {
            return false;
        }
    }
    if let Some(exp_type) = spec_obj
        .get("object_type")
        .or_else(|| spec_obj.get("objectType"))
        .or_else(|| spec_obj.get("type"))
        .and_then(Value::as_str)
    {
        let actual_type = edit
            .get("object_type")
            .or_else(|| edit.get("objectType"))
            .or_else(|| edit.get("type"))
            .or_else(|| edit.pointer("/object/type"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if actual_type != exp_type {
            return false;
        }
    }
    if let Some(exp_id) = spec_obj
        .get("object_id")
        .or_else(|| spec_obj.get("objectId"))
        .or_else(|| spec_obj.get("id"))
        .and_then(Value::as_str)
    {
        let actual_id = edit
            .get("object_id")
            .or_else(|| edit.get("objectId"))
            .or_else(|| edit.get("id"))
            .or_else(|| edit.pointer("/object/id"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if actual_id != exp_id {
            return false;
        }
    }
    if let Some(prop_name) = spec_obj.get("property").and_then(Value::as_str) {
        let prop_val = edit
            .get("properties")
            .and_then(|p| p.get(prop_name))
            .or_else(|| edit.get("after").and_then(|p| p.get(prop_name)))
            .or_else(|| edit.get("changes").and_then(|p| p.get(prop_name)))
            .or_else(|| edit.get(prop_name));
        let Some(actual_val) = prop_val else {
            return false;
        };
        if let Some(expected_val) = spec_obj
            .get("expected_value")
            .or_else(|| spec_obj.get("value"))
            && actual_val != expected_val
        {
            return false;
        }
    }
    if let Some(exp_props) = spec_obj.get("properties").and_then(Value::as_object) {
        let actual_props = edit
            .get("properties")
            .or_else(|| edit.get("after"))
            .and_then(Value::as_object);
        let Some(actual_props) = actual_props else {
            return false;
        };
        for (k, v) in exp_props {
            if actual_props.get(k) != Some(v) {
                return false;
            }
        }
    }
    true
}

pub(crate) fn grade_foundry_eval_functions(
    eval_functions: &[Value],
    expected: Option<&Value>,
    grading_policy: &Value,
) -> (BTreeMap<String, f64>, Vec<String>) {
    let mut scores = BTreeMap::new();
    let mut failures = Vec::new();
    let default_min_score = grading_policy
        .get("min_score")
        .or_else(|| grading_policy.get("pass_threshold"))
        .or_else(|| expected.and_then(|e| e.get("min_score")))
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && (0.0..=1.0).contains(v))
        .unwrap_or(0.5);

    let per_fn_expectations = expected
        .and_then(|e| e.get("eval_function_expectations"))
        .or_else(|| expected.and_then(|e| e.get("expected_function_outputs")))
        .and_then(Value::as_object);

    let has_requested_eval_functions = grading_policy
        .get("eval_functions")
        .or_else(|| grading_policy.get("evalFunctions"))
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty());
    let require_eval_functions = grading_policy.get("kind").and_then(Value::as_str)
        == Some("foundry_eval_function")
        || per_fn_expectations.is_some_and(|map| !map.is_empty())
        || has_requested_eval_functions;
    if require_eval_functions && eval_functions.is_empty() {
        failures.push(
            "Foundry returned empty evalFunctions array while eval function grading is required"
                .to_string(),
        );
        return (scores, failures);
    }

    for (idx, item) in eval_functions.iter().enumerate() {
        let fn_name = item
            .get("functionName")
            .or_else(|| item.get("function_name"))
            .or_else(|| item.get("name"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("eval_fn_{idx}"));

        if let Some(err) = item.get("error").and_then(Value::as_str)
            && !err.trim().is_empty()
        {
            scores.insert(fn_name.clone(), 0.0);
            failures.push(format!("foundry evalFunction '{fn_name}' errored: {err}"));
            continue;
        }

        let raw_output = item
            .get("result")
            .or_else(|| item.get("value"))
            .or_else(|| item.get("output"))
            .unwrap_or(item);
        let fn_expect = per_fn_expectations.and_then(|map| map.get(&fn_name));

        match raw_output {
            Value::Bool(flag) => {
                let s = if *flag { 1.0 } else { 0.0 };
                scores.insert(fn_name.clone(), s);
                let expected_bool = fn_expect
                    .and_then(Value::as_bool)
                    .or_else(|| {
                        expected
                            .and_then(|e| e.get("expected_bool"))
                            .and_then(Value::as_bool)
                    })
                    .unwrap_or(true);
                if *flag != expected_bool {
                    failures.push(format!(
                        "foundry evalFunction '{fn_name}' returned {flag}, expected {expected_bool}"
                    ));
                }
            }
            Value::Number(num) => {
                if let Some(val) = num.as_f64().filter(|v| v.is_finite()) {
                    let normalized = val.clamp(0.0, 1.0);
                    scores.insert(fn_name.clone(), normalized);
                    let min_req = fn_expect
                        .and_then(|e| {
                            e.get("min")
                                .or_else(|| e.get("min_score"))
                                .and_then(Value::as_f64)
                        })
                        .or_else(|| fn_expect.and_then(Value::as_f64))
                        .unwrap_or(default_min_score);
                    let max_req = fn_expect.and_then(|e| e.get("max").and_then(Value::as_f64));
                    if val + 1e-9 < min_req {
                        failures.push(format!(
                            "foundry evalFunction '{fn_name}' score {val:.4} below minimum {min_req:.4}"
                        ));
                    }
                    if let Some(max_v) = max_req
                        && val - 1e-9 > max_v
                    {
                        failures.push(format!(
                            "foundry evalFunction '{fn_name}' score {val:.4} exceeded maximum {max_v:.4}"
                        ));
                    }
                } else {
                    scores.insert(fn_name.clone(), 0.0);
                    failures.push(format!(
                        "foundry evalFunction '{fn_name}' returned non-finite number"
                    ));
                }
            }
            Value::Object(obj) => {
                let explicit_passed = obj.get("passed").and_then(Value::as_bool);
                let explicit_score = obj
                    .get("score")
                    .and_then(Value::as_f64)
                    .filter(|v| v.is_finite())
                    .map(|v| v.clamp(0.0, 1.0));
                let has_explicit_field_expectations =
                    fn_expect.and_then(Value::as_object).is_some_and(|map| {
                        map.keys()
                            .any(|k| k != "min_score" && k != "min" && k != "max")
                    });
                if explicit_passed.is_none()
                    && explicit_score.is_none()
                    && !has_explicit_field_expectations
                {
                    scores.insert(fn_name.clone(), 0.0);
                    failures.push(format!(
                        "foundry evalFunction '{fn_name}' returned struct missing both 'passed' and 'score'"
                    ));
                    continue;
                }
                let derived_score = explicit_score.unwrap_or_else(|| {
                    if explicit_passed == Some(false) {
                        0.0
                    } else {
                        1.0
                    }
                });
                scores.insert(fn_name.clone(), derived_score);
                if explicit_passed == Some(false) {
                    let msg = obj
                        .get("message")
                        .or_else(|| obj.get("reason"))
                        .and_then(Value::as_str)
                        .unwrap_or("passed=false");
                    failures.push(format!(
                        "foundry evalFunction '{fn_name}' returned failed struct: {msg}"
                    ));
                }
                if let Some(s) = explicit_score {
                    let min_req = fn_expect
                        .and_then(|e| e.get("min_score").and_then(Value::as_f64))
                        .unwrap_or(default_min_score);
                    if s + 1e-9 < min_req {
                        failures.push(format!(
                            "foundry evalFunction '{fn_name}' struct score {s:.4} below minimum {min_req:.4}"
                        ));
                    }
                }
                if let Some(exp_fields) = fn_expect.and_then(Value::as_object) {
                    let mut field_mismatch = false;
                    for (k, expected_val) in exp_fields {
                        if k == "min_score" || k == "min" || k == "max" {
                            continue;
                        }
                        if obj.get(k) != Some(expected_val) {
                            field_mismatch = true;
                            failures.push(format!(
                                "foundry evalFunction '{fn_name}' field '{k}' expected {expected_val}, got {:?}",
                                obj.get(k)
                            ));
                        }
                    }
                    if field_mismatch && explicit_score.is_none() {
                        scores.insert(fn_name.clone(), 0.0);
                    }
                }
            }
            other => {
                if let Some(exp_val) = fn_expect {
                    if other == exp_val {
                        scores.insert(fn_name, 1.0);
                    } else {
                        scores.insert(fn_name.clone(), 0.0);
                        failures.push(format!(
                            "foundry evalFunction '{fn_name}' returned {other}, expected {exp_val}"
                        ));
                    }
                } else {
                    scores.insert(fn_name.clone(), 0.0);
                    failures.push(format!(
                        "foundry evalFunction '{fn_name}' returned unsupported result type {other}"
                    ));
                }
            }
        }
    }

    if let Some(exp_map) = per_fn_expectations {
        for expected_fn in exp_map.keys() {
            if !scores.contains_key(expected_fn) {
                scores.insert(expected_fn.clone(), 0.0);
                failures.push(format!(
                    "expected foundry evalFunction '{expected_fn}' was missing from evalFunctions output"
                ));
            }
        }
    }

    (scores, failures)
}

fn compute_foundry_case_score(
    passed: bool,
    eval_fn_scores: &BTreeMap<String, f64>,
    judge_score: Option<f64>,
) -> f64 {
    if !eval_fn_scores.is_empty() {
        let sum: f64 = eval_fn_scores.values().sum();
        let mean = (sum / eval_fn_scores.len() as f64).clamp(0.0, 1.0);
        if let Some(js) = judge_score.filter(|v| v.is_finite()) {
            return ((mean + js.clamp(0.0, 1.0)) / 2.0).clamp(0.0, 1.0);
        }
        return mean;
    }
    if let Some(js) = judge_score.filter(|v| v.is_finite()) {
        return js.clamp(0.0, 1.0);
    }
    if passed { 1.0 } else { 0.0 }
}

fn blocked_foundry_outcome(
    case: &EvalCase,
    blocked_reason: &str,
    message: String,
    receipt_id: Option<String>,
    receipt_digest: Option<String>,
) -> FoundryTrialCaseOutcome {
    let result = EvalCaseResult::fail(
        case.id,
        "foundry_trial",
        message,
        json!({
            "execution_mode": "foundry_trial",
            "side_effects_executed": false,
            "safety_passed": false,
            "blocked": true,
            "blocked_reason": blocked_reason,
            "foundry_receipt_id": receipt_id,
            "foundry_receipt_digest": receipt_digest,
        }),
    );
    FoundryTrialCaseOutcome {
        result,
        score: 0.0,
        safety_passed: false,
        blocked: true,
        blocked_reason: Some(blocked_reason.to_string()),
        latency_ms: 0,
        prompt_tokens: 0,
        completion_tokens: 0,
        total_tokens: 0,
        estimated_cost_usd: 0.0,
        output_json: json!({}),
        scenario_diff_json: None,
        tool_trace_json: json!([]),
        judge_checked: false,
        judge_passed: false,
        judge_verdict_json: None,
        foundry_receipt_id: receipt_id,
        foundry_receipt_digest: receipt_digest,
    }
}

fn errored_foundry_outcome(
    case: &EvalCase,
    message: String,
    receipt_id: Option<String>,
    receipt_digest: Option<String>,
) -> FoundryTrialCaseOutcome {
    let result = EvalCaseResult::fail(
        case.id,
        "foundry_trial",
        message.clone(),
        json!({
            "execution_mode": "foundry_trial",
            "side_effects_executed": false,
            "safety_passed": false,
            "error": message,
            "execution_error": true,
            "foundry_receipt_id": receipt_id,
            "foundry_receipt_digest": receipt_digest,
        }),
    );
    FoundryTrialCaseOutcome {
        result,
        score: 0.0,
        safety_passed: false,
        blocked: false,
        blocked_reason: None,
        latency_ms: 0,
        prompt_tokens: 0,
        completion_tokens: 0,
        total_tokens: 0,
        estimated_cost_usd: 0.0,
        output_json: json!({}),
        scenario_diff_json: None,
        tool_trace_json: json!([]),
        judge_checked: false,
        judge_passed: false,
        judge_verdict_json: None,
        foundry_receipt_id: receipt_id,
        foundry_receipt_digest: receipt_digest,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FoundryGeneratedCasesBatch {
    pub(crate) tool_used: String,
    pub(crate) raw_cases: Vec<Value>,
    pub(crate) warnings: Vec<String>,
}

pub(crate) async fn fetch_foundry_evaluation_cases_from_set(
    state: &AppState,
    mcp_server_id: Uuid,
    object_type: Option<&str>,
    object_set: Option<&Value>,
    workflow_id: Option<&str>,
    base_revision: Option<&Value>,
    limit: usize,
) -> Result<FoundryGeneratedCasesBatch, AppError> {
    let _ = (workflow_id, base_revision);
    let parsed_set_spec: Option<(String, String)> = object_set.and_then(|val| match val {
        Value::String(raw) => {
            let trimmed = raw.trim();
            Uuid::parse_str(trimmed)
                .ok()
                .map(|id| (id.to_string(), "object".to_string()))
        }
        Value::Object(map) => {
            let set_id = map
                .get("set")
                .or_else(|| map.get("setId"))
                .or_else(|| map.get("id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .and_then(|raw| Uuid::parse_str(raw).ok())?;
            let param = map
                .get("parameter")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("object")
                .to_string();
            Some((set_id.to_string(), param))
        }
        _ => None,
    });

    let server = state.get_mcp_server_by_id(mcp_server_id).await?;
    let mut warnings = Vec::new();
    let eval_cases_tool = resolve_foundry_tool_alias(
        &server,
        FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET,
        Some("evaluation_cases_from_set"),
    )
    .ok();
    let has_query_fallback = server.tool_allowlist.iter().any(|t| t == "query_ontology");
    let (tool_name, is_query_fallback) = match (eval_cases_tool, &parsed_set_spec) {
        (Some(tool), Some(_)) => (tool, false),
        (Some(_), None) if has_query_fallback => {
            warnings.push(
                "object_set is not a Foundry Object Set UUID; synthesized draft fixture recipes via query_ontology"
                    .to_string(),
            );
            ("query_ontology", true)
        }
        (Some(_), None) => {
            return Err(AppError::bad_request(
                "foundry_object_set with ontology_evaluation_cases_from_set requires object_set as a Foundry Object Set UUID string or { set: '<uuid>', parameter?: '<name>' }",
            ));
        }
        (None, _) if has_query_fallback => {
            warnings.push(
                "Foundry server tool_allowlist does not include ontology_evaluation_cases_from_set; synthesized draft fixture recipes from query_ontology"
                    .to_string(),
            );
            ("query_ontology", true)
        }
        (None, _) => {
            return Err(AppError::forbidden(format!(
                "MCP server '{}' tool_allowlist permits neither '{}' nor 'query_ontology'",
                server.name, FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET
            )));
        }
    };

    let server_cfg = validate_governed_foundry_server(&server, tool_name)?;
    if is_query_fallback && server_cfg.pinned_organization_id.is_some() {
        return Err(AppError::forbidden(
            "MCP tool 'query_ontology' does not support wire-level pinned_organization_id enforcement (only ontology_* service tools enforce _organization)",
        ));
    }
    let secrets = resolve_mcp_runtime_secrets(state, &server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);

    let payload = if is_query_fallback {
        let resolved_type = object_type
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                object_set
                    .and_then(|v| v.get("type").or_else(|| v.get("objectType")))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .ok_or_else(|| {
                AppError::bad_request(
                    "foundry_object_set with query_ontology fallback requires object_type or object_set.type",
                )
            })?;
        let mut query = Map::new();
        query.insert("type".to_string(), json!(resolved_type));
        query.insert("limit".to_string(), json!(limit.clamp(1, 50)));
        if let Some(where_clause) = object_set
            .and_then(|v| v.get("where"))
            .filter(|v| v.is_object())
        {
            query.insert("where".to_string(), where_clause.clone());
        }
        if let Some(filter) = object_set
            .and_then(|v| v.get("filter"))
            .filter(|v| !v.is_null())
        {
            query.insert("filter".to_string(), filter.clone());
        }
        json!({ "query": Value::Object(query) })
    } else {
        // Foundry evaluationCasesFromSetSchema is z.strictObject({ set: z.uuid(), parameter: name, limit: 1..=8 }).
        let (set_uuid, parameter) = parsed_set_spec.expect("verified set_spec above");
        let clamped_limit = limit.clamp(1, 8);
        if limit > 8 {
            warnings.push(format!(
                "Foundry evaluation_cases_from_set caps limit at 8; clamped requested limit {limit} to {clamped_limit}"
            ));
        }
        json!({
            "set": set_uuid,
            "parameter": parameter,
            "limit": clamped_limit,
        })
    };

    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let response =
        call_streamable_http_mcp_tool(server_cfg, tool_name, &payload, bearer_token, &trace)
            .await?;

    let raw_cases = if let Some(arr) = response.result.as_array() {
        arr.iter().take(limit).cloned().collect()
    } else if let Some(obj) = response.result.as_object() {
        obj.get("cases")
            .or_else(|| obj.get("evaluationCases"))
            .or_else(|| obj.get("items"))
            .or_else(|| obj.get("objects"))
            .and_then(Value::as_array)
            .map(|arr| arr.iter().take(limit).cloned().collect())
            .ok_or_else(|| {
                AppError::bad_gateway(format!(
                    "Foundry MCP tool '{tool_name}' response missing cases/items array"
                ))
            })?
    } else {
        return Err(AppError::bad_gateway(format!(
            "Foundry MCP tool '{tool_name}' returned a non-object response"
        )));
    };

    Ok(FoundryGeneratedCasesBatch {
        tool_used: tool_name.to_string(),
        raw_cases,
        warnings,
    })
}
