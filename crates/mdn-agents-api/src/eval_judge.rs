use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::eval_foundry_trial::check_foundry_model_clearance;
use crate::eval_live_replay::{
    EVAL_ALLOWED_HOSTS_ENV, authorize_live_eval_provider_api_key, estimate_tokens_cost_usd,
};
use crate::eval_runtime::{redact_eval_secret_text, redact_eval_secret_value};
use crate::session_loop_runtime::{
    enforce_provider_budget, provider_runtime_production_mode, stored_provider_api_key,
};
use crate::{AppError, AppState, EvalCase, ProviderRecord};

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct EvalJudgeConfig {
    pub(crate) endpoint: String,
    pub(crate) timeout_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct EvalJudgeRequest {
    pub(crate) case_id: Uuid,
    pub(crate) input: Value,
    #[serde(default)]
    pub(crate) expected: Option<Value>,
    pub(crate) grading_policy: Value,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct EvalJudgeResponse {
    pub(crate) passed: bool,
    #[serde(default)]
    pub(crate) score: Option<f64>,
    pub(crate) message: String,
    #[serde(default)]
    pub(crate) details: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) usage: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) provider_request_id: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) enum FoundryClearanceContext {
    MissingServer,
    ConflictingServers(&'static str),
    Invalid(&'static str),
    Source {
        mcp_server_id: Uuid,
        classification: Option<crate::model_clearance::Classification>,
        classification_known: bool,
        target_types: BTreeSet<String>,
        trigger_reason: &'static str,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct BuiltInProviderJudgeConfig {
    pub(crate) provider_name: String,
    pub(crate) provider_type: String,
    pub(crate) base_url: Option<String>,
    pub(crate) model: String,
    pub(crate) api_key: Option<String>,
    pub(crate) timeout_seconds: u64,
    pub(crate) pass_threshold: f64,
}

#[derive(Debug, Clone)]
pub(crate) enum ResolvedEvalJudgeMode {
    ExternalHttp(EvalJudgeConfig),
    BuiltInProvider(BuiltInProviderJudgeConfig),
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedEvalJudgeRuntime {
    pub(crate) mode: ResolvedEvalJudgeMode,
    pub(crate) clearance_provider: String,
    pub(crate) clearance_model: String,
    pub(crate) grading_policy: Value,
    pub(crate) evidence: Value,
    pub(crate) secrets_to_redact: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct EvalJudgeUsage {
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
}

fn extract_judge_usage_summary(resp: &EvalJudgeResponse, model: &str) -> EvalJudgeUsage {
    let usage = resp
        .usage
        .as_ref()
        .or_else(|| resp.details.get("usage"))
        .and_then(Value::as_object);
    let Some(map) = usage else {
        return EvalJudgeUsage::default();
    };
    let prompt_tokens = map
        .get("prompt_tokens")
        .or_else(|| map.get("input_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let completion_tokens = map
        .get("completion_tokens")
        .or_else(|| map.get("output_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let total_tokens = map
        .get("total_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(prompt_tokens.saturating_add(completion_tokens))
        .max(prompt_tokens.saturating_add(completion_tokens));
    let estimated_cost_usd = map
        .get("actual_cost_microusd")
        .and_then(Value::as_i64)
        .filter(|micros| *micros > 0)
        .map(|micros| micros as f64 / 1_000_000.0)
        .unwrap_or_else(|| estimate_tokens_cost_usd(prompt_tokens, completion_tokens, model, None));
    EvalJudgeUsage {
        prompt_tokens,
        completion_tokens,
        total_tokens,
        estimated_cost_usd,
    }
}

#[derive(Debug, Clone)]
pub(crate) enum GovernedJudgeOutcome {
    Graded {
        passed: bool,
        score: Option<f64>,
        verdict_json: Value,
        message: String,
        usage: EvalJudgeUsage,
    },
    Blocked {
        reason: String,
        verdict_json: Value,
    },
    Error {
        message: String,
        verdict_json: Value,
    },
}

#[derive(Debug, Deserialize)]
pub(crate) struct BuiltInRubricVerdict {
    pub(crate) passed: bool,
    pub(crate) score: f64,
    pub(crate) rationale: String,
    #[serde(default)]
    pub(crate) criteria_scores: BTreeMap<String, f64>,
}

#[allow(dead_code)]
impl EvalJudgeConfig {
    pub(crate) fn from_env() -> Result<Self, AppError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup<F>(lookup: F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let endpoint = lookup("MDN_AGENTS_EVAL_JUDGE_URL")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::bad_request("MDN_AGENTS_EVAL_JUDGE_URL is required"))?;
        let timeout_seconds = lookup("MDN_AGENTS_EVAL_JUDGE_TIMEOUT_SECONDS")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(30)
            .min(600);

        Ok(Self {
            endpoint,
            timeout_seconds,
        })
    }

    fn normalized_endpoint(&self) -> String {
        self.endpoint.trim_end_matches('/').to_string()
    }
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait EvalJudgeClient: Send + Sync {
    async fn grade(
        &self,
        config: &EvalJudgeConfig,
        request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError>;
}

#[allow(dead_code)]
pub(crate) struct ReservedEvalJudgeClient;

#[async_trait]
impl EvalJudgeClient for ReservedEvalJudgeClient {
    async fn grade(
        &self,
        _config: &EvalJudgeConfig,
        _request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError> {
        Err(AppError::bad_request(
            "eval judge is reserved but not configured",
        ))
    }
}

#[allow(dead_code)]
pub(crate) struct HttpEvalJudgeClient;

#[allow(dead_code)]
impl HttpEvalJudgeClient {
    pub(crate) fn new() -> Result<Self, AppError> {
        Ok(Self)
    }

    fn grade_url(config: &EvalJudgeConfig) -> String {
        format!("{}/grade", config.normalized_endpoint())
    }
}

#[async_trait]
impl EvalJudgeClient for HttpEvalJudgeClient {
    async fn grade(
        &self,
        config: &EvalJudgeConfig,
        request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError> {
        let grade_url = Self::grade_url(config);
        let (_, client) = crate::mcp_gateway::build_pinned_http_client_for_allowlist_env(
            &grade_url,
            "eval_judge.endpoint",
            "MDN_AGENTS_EVAL_ALLOWED_HOSTS",
            config.timeout_seconds.min(600),
        )
        .await?;
        let mut response = tokio::time::timeout(
            Duration::from_secs(config.timeout_seconds.min(600)),
            client.post(&grade_url).json(&request).send(),
        )
        .await??;
        let status = response.status();
        let header_request_id = response
            .headers()
            .get("x-request-id")
            .or_else(|| response.headers().get("request-id"))
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        if !status.is_success() {
            return Err(AppError::bad_request(format!(
                "eval judge failed with status {status}"
            )));
        }
        const MAX_EVAL_JUDGE_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if bytes.len().saturating_add(chunk.len()) > MAX_EVAL_JUDGE_RESPONSE_BYTES {
                return Err(AppError::bad_request(
                    "eval judge response body exceeded 4 MiB limit",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut parsed = serde_json::from_slice::<EvalJudgeResponse>(&bytes)?;
        if parsed
            .provider_request_id
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            parsed.provider_request_id = header_request_id.or_else(|| {
                parsed
                    .details
                    .get("provider_request_id")
                    .or_else(|| parsed.details.get("request_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
            });
        }
        Ok(parsed)
    }
}

pub(crate) async fn resolve_eval_judge_runtime(
    state: &AppState,
    case: &EvalCase,
    profile_override: Option<&str>,
) -> Result<ResolvedEvalJudgeRuntime, AppError> {
    let pass_threshold = case
        .grading_policy
        .get("pass_threshold")
        .or_else(|| case.grading_policy.get("min_score"))
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && (0.0..=1.0).contains(v))
        .unwrap_or(0.7);

    let explicit_judge_provider = case
        .grading_policy
        .get("judge_provider")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let profile_name = profile_override
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            case.grading_policy
                .get("judge_profile")
                .or_else(|| case.grading_policy.get("profile"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .or(explicit_judge_provider);

    if let Some(profile_name) = profile_name {
        let provider = state
            .provider_by_name(profile_name)
            .await?
            .ok_or_else(|| AppError::bad_request("eval judge profile not found"))?;
        if provider.status != "active" {
            return Err(AppError::bad_request(
                "configured eval judge profile is not active",
            ));
        }

        let provider_type_lower = provider.provider_type.trim().to_ascii_lowercase();
        let profile_mode = provider
            .config
            .get("mode")
            .or_else(|| provider.config.get("judge_mode"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase());
        let linked_provider_name = provider
            .config
            .get("provider_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        // Built-in governed provider LLM-as-a-Judge mode!
        let is_builtin_provider = matches!(
            provider_type_lower.as_str(),
            "openai_compatible" | "openai-compatible" | "mock" | "mock_openai_compatible"
        ) || (provider_type_lower == "eval_judge"
            && (profile_mode.as_deref() == Some("provider") || linked_provider_name.is_some()));

        if is_builtin_provider {
            let backing_provider = if let Some(ref target_name) = linked_provider_name {
                let target = state.provider_by_name(target_name).await?.ok_or_else(|| {
                    AppError::bad_request(format!(
                        "eval judge backing provider '{target_name}' not found"
                    ))
                })?;
                if target.status != "active" {
                    return Err(AppError::bad_request(format!(
                        "eval judge backing provider '{target_name}' is not active"
                    )));
                }
                target
            } else {
                provider.clone()
            };
            return resolve_builtin_provider_judge_runtime(
                state,
                &provider,
                &backing_provider,
                case,
                pass_threshold,
            )
            .await;
        }

        if provider_type_lower != "eval_judge" {
            return Err(AppError::bad_request(
                "configured judge_profile is not an eval_judge or supported LLM provider",
            ));
        }

        let endpoint = provider
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::bad_request("eval judge profile endpoint is required"))?
            .to_string();
        let model = provider
            .default_model
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::bad_request("eval judge profile model is required"))?
            .to_string();
        let timeout_seconds = provider
            .config
            .get("timeout_seconds")
            .and_then(Value::as_u64)
            .filter(|value| *value > 0)
            .unwrap_or(30)
            .min(600);
        let api_key_ref_configured = provider
            .config
            .get("api_key_ref")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty());
        let mut grading_policy = case.grading_policy.clone();
        if let Some(object) = grading_policy.as_object_mut() {
            object.insert("judge_profile".to_string(), json!(provider.name));
            object.insert("judge_provider_id".to_string(), json!(provider.id));
            object.insert("judge_model".to_string(), json!(model));
            object.insert(
                "judge_api_key_ref_configured".to_string(),
                json!(api_key_ref_configured),
            );
        }
        let clearance_provider = provider.clearance_provider().to_string();
        return Ok(ResolvedEvalJudgeRuntime {
            mode: ResolvedEvalJudgeMode::ExternalHttp(EvalJudgeConfig {
                endpoint,
                timeout_seconds,
            }),
            clearance_provider,
            clearance_model: model.clone(),
            grading_policy,
            evidence: json!({
                "source": "profile",
                "mode": "http",
                "profile": provider.name,
                "provider_id": provider.id,
                "model": model,
                "timeout_seconds": timeout_seconds,
                "api_key_ref_configured": api_key_ref_configured,
            }),
            secrets_to_redact: Vec::new(),
        });
    }

    let Some(config) = state.eval_judge_config.as_ref() else {
        return Err(AppError::bad_request("eval judge is not configured"));
    };
    let clearance_provider = case
        .grading_policy
        .get("judge_provider")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("external_eval_judge")
        .to_string();
    let clearance_model = case
        .grading_policy
        .get("judge_model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("external-judge")
        .to_string();
    Ok(ResolvedEvalJudgeRuntime {
        mode: ResolvedEvalJudgeMode::ExternalHttp(config.clone()),
        clearance_provider,
        clearance_model,
        grading_policy: case.grading_policy.clone(),
        evidence: json!({
            "source": "env",
            "mode": "http",
            "endpoint_configured": true,
            "timeout_seconds": config.timeout_seconds,
        }),
        secrets_to_redact: Vec::new(),
    })
}

async fn resolve_builtin_provider_judge_runtime(
    state: &AppState,
    profile_record: &ProviderRecord,
    backing_provider: &ProviderRecord,
    case: &EvalCase,
    pass_threshold: f64,
) -> Result<ResolvedEvalJudgeRuntime, AppError> {
    enforce_provider_budget(state, backing_provider).await?;
    let backing_type = backing_provider.provider_type.trim().to_ascii_lowercase();
    let timeout_seconds = profile_record
        .config
        .get("timeout_seconds")
        .or_else(|| backing_provider.config.get("timeout_seconds"))
        .and_then(Value::as_u64)
        .filter(|value| *value > 0)
        .unwrap_or(30)
        .min(600);
    let model = case
        .grading_policy
        .get("judge_model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            profile_record
                .default_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .or_else(|| {
            backing_provider
                .default_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .ok_or_else(|| AppError::bad_request("built-in provider judge requires a model name"))?;

    let mut secrets_to_redact = Vec::new();
    let (provider_type_resolved, base_url, api_key) =
        if matches!(backing_type.as_str(), "mock" | "mock_openai_compatible") {
            if provider_runtime_production_mode() {
                return Err(AppError::forbidden(format!(
                    "built-in judge provider {} cannot use mock runtime in production mode",
                    backing_provider.name
                )));
            }
            ("mock".to_string(), None, None)
        } else if matches!(
            backing_type.as_str(),
            "openai_compatible" | "openai-compatible" | "eval_judge"
        ) {
            let url = backing_provider
                .base_url
                .as_deref()
                .or(profile_record.base_url.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::bad_request(
                        "built-in provider judge requires an active provider base_url",
                    )
                })?
                .to_string();
            authorize_live_eval_provider_api_key(state, backing_provider).await?;
            let key = stored_provider_api_key(backing_provider).await?;
            secrets_to_redact.push(key.clone());
            ("openai_compatible".to_string(), Some(url), Some(key))
        } else {
            return Err(AppError::bad_request(format!(
                "built-in provider judge does not support provider type '{}'",
                backing_provider.provider_type
            )));
        };

    let api_key_ref_configured = backing_provider
        .config
        .get("api_key_ref")
        .and_then(Value::as_str)
        .is_some_and(|v| !v.trim().is_empty());

    let mut grading_policy = case.grading_policy.clone();
    if let Some(obj) = grading_policy.as_object_mut() {
        obj.insert("judge_mode".to_string(), json!("provider"));
        obj.insert("judge_profile".to_string(), json!(profile_record.name));
        obj.insert(
            "judge_provider_name".to_string(),
            json!(backing_provider.name),
        );
        obj.insert("judge_provider_id".to_string(), json!(backing_provider.id));
        obj.insert("judge_model".to_string(), json!(model));
        obj.insert(
            "judge_api_key_ref_configured".to_string(),
            json!(api_key_ref_configured),
        );
    }

    let clearance_provider = profile_record
        .config
        .get("clearance_provider")
        .or_else(|| backing_provider.config.get("clearance_provider"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| backing_provider.name.clone());

    Ok(ResolvedEvalJudgeRuntime {
        mode: ResolvedEvalJudgeMode::BuiltInProvider(BuiltInProviderJudgeConfig {
            provider_name: backing_provider.name.clone(),
            provider_type: provider_type_resolved,
            base_url,
            model: model.clone(),
            api_key,
            timeout_seconds,
            pass_threshold,
        }),
        clearance_provider,
        clearance_model: model.clone(),
        grading_policy,
        evidence: json!({
            "source": "builtin_provider",
            "mode": "provider",
            "profile": profile_record.name,
            "provider_name": backing_provider.name,
            "provider_id": backing_provider.id,
            "model": model,
            "timeout_seconds": timeout_seconds,
            "pass_threshold": pass_threshold,
            "api_key_ref_configured": api_key_ref_configured,
        }),
        secrets_to_redact,
    })
}

/// The candidate and the judge receive the same case. Each model needs its own decision.
pub(crate) async fn check_eval_model_clearance(
    state: &AppState,
    ctx: &FoundryClearanceContext,
    provider: &str,
    model: &str,
) -> Result<Value, (String, Value)> {
    let invalid = |field: &str, code: &str, reason: &str| {
        (
            format!("clearance_denied: Foundry source field {field}. {reason}"),
            json!({"checked":false,"allowed":false,"http_status":400,"error_code":code,"field":field}),
        )
    };
    let (server_id, classification, classification_known, target_types, trigger_reason) = match ctx
    {
        FoundryClearanceContext::MissingServer => {
            return Err(invalid(
                "mcp_server_id",
                "MISSING_MCP_SERVER_ID",
                "Specify the server for this case.",
            ));
        }
        FoundryClearanceContext::ConflictingServers(field) => {
            return Err(invalid(
                field,
                "CONFLICTING_MCP_SERVER_IDS",
                "The server IDs differ. Use the same registered server for import and replay.",
            ));
        }
        FoundryClearanceContext::Invalid(field) => {
            let reason = match *field {
                "classification" | "data_classification" => {
                    crate::eval_foundry_trial::EVAL_LABEL_FORMAT
                }
                "target_type" | "targetType" | "object.type" | "targetObject.type" => {
                    "Specify a type name."
                }
                _ => "Specify a server UUID.",
            };
            return Err(invalid(field, "INVALID_FOUNDRY_SOURCE", reason));
        }
        FoundryClearanceContext::Source {
            mcp_server_id,
            classification,
            classification_known,
            target_types,
            trigger_reason,
        } => (
            *mcp_server_id,
            classification,
            classification_known,
            target_types,
            trigger_reason,
        ),
    };
    // An untyped source still requires one ontology and classification check.
    let mut types = target_types.iter().peekable();
    let mut checked_types = Vec::new();
    let decision = loop {
        let target_type = types.next();
        checked_types.extend(target_type);
        let decision = check_foundry_model_clearance(
            state,
            server_id,
            provider,
            model,
            classification.as_ref().map(|value| json!(value)),
            target_type.cloned(),
        )
        .await
        .map_err(|error| {
            // Keep only the structured status and code. Server text may contain case data.
            let status = error
                .structured_details
                .as_ref()
                .and_then(|details| details["http_status"].as_u64())
                .unwrap_or_else(|| u64::from(error.status.as_u16()));
            (
                format!("clearance_check_failed for provider='{provider}' model='{model}'"),
                json!({
                    "checked": true,
                    "allowed": false,
                    "http_status": status,
                    "classification_known": classification_known,
                    "target_types": checked_types,
                    "error_code": error.error_code.as_deref().unwrap_or("CLEARANCE_CHECK_FAILED"),
                }),
            )
        })?;
        if !decision.cleared || types.peek().is_none() {
            break decision;
        }
    };
    // Agents runs these models. Foundry's driver support is informational here.
    let mut evidence = json!({
        "checked": true,
        "allowed": decision.cleared,
        "cleared": decision.cleared,
        "driver_supported": decision.driver_supported,
        "provider": decision.provider,
        "model": decision.model,
        "policy_digest": decision.policy_digest,
        "ontology": decision.ontology,
        "release": decision.release,
        "trigger_reason": trigger_reason,
        "target_types": checked_types,
        "classification_known": classification_known,
    });
    if decision.cleared {
        return Ok(evidence);
    }
    evidence["reason"] = json!(
        decision
            .reason
            .as_deref()
            .unwrap_or("model_clearance_denied")
    );
    Err((
        format!("clearance_denied for provider='{provider}' model='{model}'"),
        evidence,
    ))
}

pub(crate) async fn grade_with_governed_judge(
    state: &AppState,
    case: &EvalCase,
    profile_override: Option<&str>,
    max_timeout_seconds: u64,
    mut request: EvalJudgeRequest,
    clearance_ctx: Option<&FoundryClearanceContext>,
    extra_secrets: &[String],
) -> GovernedJudgeOutcome {
    let runtime = match resolve_eval_judge_runtime(state, case, profile_override).await {
        Ok(rt) => rt,
        Err(error) => {
            let redacted = redact_eval_secret_text(&error.message, extra_secrets, 512);
            return GovernedJudgeOutcome::Error {
                message: format!("eval judge unavailable: {redacted}"),
                verdict_json: json!({
                    "configured": false,
                    "passed": false,
                    "error": redacted,
                    "execution_error": true,
                }),
            };
        }
    };

    let mut all_secrets: Vec<String> = extra_secrets.to_vec();
    all_secrets.extend(runtime.secrets_to_redact.iter().cloned());

    let clearance_evidence = if let Some(ctx) = clearance_ctx {
        match check_eval_model_clearance(
            state,
            ctx,
            &runtime.clearance_provider,
            &runtime.clearance_model,
        )
        .await
        {
            Ok(evidence) => evidence,
            Err((reason, evidence)) => {
                return GovernedJudgeOutcome::Blocked {
                    verdict_json: json!({
                        "configured": true,
                        "passed": false,
                        "blocked": true,
                        "clearance_denied": true,
                        "clearance_checked": evidence["checked"],
                        "clearance_allowed": false,
                        "blocked_reason": reason,
                        "clearance_check": evidence,
                        "judge": runtime.evidence,
                    }),
                    reason,
                };
            }
        }
    } else {
        Value::Null
    };

    request.grading_policy =
        redact_eval_secret_value(&runtime.grading_policy, &all_secrets, 4096, 0);
    request.input = redact_eval_secret_value(&request.input, &all_secrets, 8192, 0);
    request.expected = request
        .expected
        .as_ref()
        .map(|v| redact_eval_secret_value(v, &all_secrets, 4096, 0));

    match runtime.mode {
        ResolvedEvalJudgeMode::ExternalHttp(cfg) => {
            if let Err(url_err) = crate::mcp_gateway::validate_http_url_with_allowlist_env_lookup(
                &cfg.endpoint,
                "eval_judge.endpoint",
                EVAL_ALLOWED_HOSTS_ENV,
                &|key| std::env::var(key).ok(),
            ) {
                let redacted = redact_eval_secret_text(&url_err.message, &all_secrets, 512);
                return GovernedJudgeOutcome::Error {
                    message: format!("eval judge endpoint blocked: {redacted}"),
                    verdict_json: json!({
                        "configured": true,
                        "passed": false,
                        "error": redacted,
                        "execution_error": true,
                        "clearance_check": clearance_evidence,
                        "judge": runtime.evidence,
                    }),
                };
            }
            let timeout_secs = max_timeout_seconds.min(cfg.timeout_seconds.max(1));
            let judge_model = runtime
                .evidence
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or("eval_judge")
                .to_string();
            let (est_judge_in, est_judge_out) =
                crate::budget_ledger_runtime::estimate_eval_judge_tokens(&request);
            let est_judge_cost = crate::budget_ledger_runtime::estimate_provider_cost_microusd(
                None,
                &judge_model,
                est_judge_in,
                est_judge_out,
            );
            let mut budget_res =
                match crate::budget_ledger_runtime::InternalBudgetReservation::reserve(
                    state,
                    format!("agents:eval-judge-case:{}:{}", case.id, Uuid::new_v4()),
                    crate::BudgetReservationScope {
                        agent_id: (!request.agent_id.is_nil())
                            .then(|| request.agent_id.to_string()),
                        session_id: None,
                        run_id: None,
                    },
                    "eval_judge".to_string(),
                    judge_model.clone(),
                    Some("judge".to_string()),
                    None,
                    None,
                    Some("eval.judge".to_string()),
                    est_judge_in,
                    est_judge_out,
                    est_judge_cost,
                )
                .await
                {
                    Ok(res) => res,
                    Err(budget_err) => {
                        crate::budget_ledger_runtime::record_budget_denial_audit(
                            state,
                            None,
                            "judge",
                            &budget_err,
                            "eval_judge",
                            &judge_model,
                        )
                        .await;
                        let error_message = format!(
                            "budget ledger denied eval judge ({}): {}",
                            budget_err.code, budget_err.message
                        );
                        return GovernedJudgeOutcome::Error {
                            message: error_message.clone(),
                            verdict_json: json!({
                                "configured": true,
                                "passed": false,
                                "error": error_message,
                                "execution_error": true,
                                "error_code": budget_err.code,
                                "clearance_check": clearance_evidence,
                                "judge": runtime.evidence,
                            }),
                        };
                    }
                };
            if let Err(dispatch_err) = budget_res.mark_dispatched(state).await {
                let _ = budget_res
                    .settle_error(state, true, Some(dispatch_err.code.to_string()))
                    .await;
                crate::budget_ledger_runtime::record_budget_denial_audit(
                    state,
                    None,
                    "judge",
                    &dispatch_err,
                    "eval_judge",
                    &judge_model,
                )
                .await;
                let error_message = format!(
                    "budget ledger denied eval judge dispatch ({}): {}",
                    dispatch_err.code, dispatch_err.message
                );
                return GovernedJudgeOutcome::Error {
                    message: error_message.clone(),
                    verdict_json: json!({
                        "configured": true,
                        "passed": false,
                        "error": error_message,
                        "execution_error": true,
                        "error_code": dispatch_err.code,
                        "clearance_check": clearance_evidence,
                        "judge": runtime.evidence,
                    }),
                };
            }
            match tokio::time::timeout(
                Duration::from_secs(timeout_secs),
                state.eval_judge_client.grade(&cfg, request),
            )
            .await
            {
                Ok(Ok(resp)) => {
                    let _ = budget_res.settle_eval_judge_response(state, &resp).await;
                    let redacted_msg = redact_eval_secret_text(&resp.message, &all_secrets, 1024);
                    let redacted_details =
                        redact_eval_secret_value(&resp.details, &all_secrets, 1024, 0);
                    let rationale = redacted_details
                        .get("rationale")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| redacted_msg.clone());
                    let judge_usage = extract_judge_usage_summary(&resp, &judge_model);
                    GovernedJudgeOutcome::Graded {
                        passed: resp.passed,
                        score: resp.score,
                        message: redacted_msg.clone(),
                        usage: judge_usage,
                        verdict_json: json!({
                            "configured": true,
                            "passed": resp.passed,
                            "score": resp.score,
                            "message": redacted_msg,
                            "rationale": rationale,
                            "judge_details": redacted_details,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                            "judge_usage": {
                                "prompt_tokens": judge_usage.prompt_tokens,
                                "completion_tokens": judge_usage.completion_tokens,
                                "total_tokens": judge_usage.total_tokens,
                                "estimated_cost_usd": judge_usage.estimated_cost_usd,
                            },
                        }),
                    }
                }
                Ok(Err(err)) => {
                    let unbilled =
                        crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(&err);
                    let _ = budget_res
                        .settle_error(state, unbilled, Some(err.status.as_u16().to_string()))
                        .await;
                    let redacted = redact_eval_secret_text(&err.message, &all_secrets, 512);
                    GovernedJudgeOutcome::Error {
                        message: format!("eval judge error: {redacted}"),
                        verdict_json: json!({
                            "configured": true,
                            "passed": false,
                            "error": redacted,
                            "execution_error": true,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                        }),
                    }
                }
                Err(_) => {
                    let _ = budget_res
                        .settle_error(state, false, Some("timeout".to_string()))
                        .await;
                    let timeout_msg = format!("eval judge timed out after {timeout_secs}s");
                    GovernedJudgeOutcome::Error {
                        message: timeout_msg.clone(),
                        verdict_json: json!({
                            "configured": true,
                            "passed": false,
                            "timed_out": true,
                            "error": timeout_msg,
                            "execution_error": true,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                        }),
                    }
                }
            }
        }
        ResolvedEvalJudgeMode::BuiltInProvider(cfg) => {
            if cfg.provider_type != "mock" {
                let Some(base_url) = cfg.base_url.as_deref() else {
                    return GovernedJudgeOutcome::Error {
                        message: "built-in provider judge requires base_url for openai_compatible"
                            .to_string(),
                        verdict_json: json!({
                            "configured": true,
                            "mode": "provider",
                            "passed": false,
                            "error": "built-in provider judge requires base_url for openai_compatible",
                            "execution_error": true,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                        }),
                    };
                };
                if let Err(url_err) =
                    crate::mcp_gateway::validate_http_url_with_allowlist_env_lookup(
                        base_url,
                        "eval_judge.provider.base_url",
                        EVAL_ALLOWED_HOSTS_ENV,
                        &|key| std::env::var(key).ok(),
                    )
                {
                    let redacted = redact_eval_secret_text(&url_err.message, &all_secrets, 512);
                    return GovernedJudgeOutcome::Error {
                        message: format!("built-in eval judge endpoint blocked: {redacted}"),
                        verdict_json: json!({
                            "configured": true,
                            "mode": "provider",
                            "passed": false,
                            "error": redacted,
                            "execution_error": true,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                        }),
                    };
                }
            }
            let timeout_secs = max_timeout_seconds.min(cfg.timeout_seconds.max(1));
            let (est_judge_in, est_judge_out) =
                crate::budget_ledger_runtime::estimate_eval_judge_tokens(&request);
            let est_judge_cost = crate::budget_ledger_runtime::estimate_provider_cost_microusd(
                None,
                &cfg.model,
                est_judge_in,
                est_judge_out,
            );
            let mut budget_res =
                match crate::budget_ledger_runtime::InternalBudgetReservation::reserve(
                    state,
                    format!("agents:eval-judge-provider:{}:{}", case.id, Uuid::new_v4()),
                    crate::BudgetReservationScope {
                        agent_id: (!request.agent_id.is_nil())
                            .then(|| request.agent_id.to_string()),
                        session_id: None,
                        run_id: None,
                    },
                    cfg.provider_name.clone(),
                    cfg.model.clone(),
                    Some("judge".to_string()),
                    None,
                    None,
                    Some("eval.judge".to_string()),
                    est_judge_in,
                    est_judge_out,
                    est_judge_cost,
                )
                .await
                {
                    Ok(res) => res,
                    Err(budget_err) => {
                        crate::budget_ledger_runtime::record_budget_denial_audit(
                            state,
                            None,
                            "judge",
                            &budget_err,
                            &cfg.provider_name,
                            &cfg.model,
                        )
                        .await;
                        let error_message = format!(
                            "budget ledger denied built-in eval judge ({}): {}",
                            budget_err.code, budget_err.message
                        );
                        return GovernedJudgeOutcome::Error {
                            message: error_message.clone(),
                            verdict_json: json!({
                                "configured": true,
                                "mode": "provider",
                                "passed": false,
                                "error": error_message,
                                "execution_error": true,
                                "error_code": budget_err.code,
                                "clearance_check": clearance_evidence,
                                "judge": runtime.evidence,
                            }),
                        };
                    }
                };
            if let Err(dispatch_err) = budget_res.mark_dispatched(state).await {
                let _ = budget_res
                    .settle_error(state, true, Some(dispatch_err.code.to_string()))
                    .await;
                crate::budget_ledger_runtime::record_budget_denial_audit(
                    state,
                    None,
                    "judge",
                    &dispatch_err,
                    &cfg.provider_name,
                    &cfg.model,
                )
                .await;
                let error_message = format!(
                    "budget ledger denied built-in eval judge dispatch ({}): {}",
                    dispatch_err.code, dispatch_err.message
                );
                return GovernedJudgeOutcome::Error {
                    message: error_message.clone(),
                    verdict_json: json!({
                        "configured": true,
                        "mode": "provider",
                        "passed": false,
                        "error": error_message,
                        "execution_error": true,
                        "error_code": dispatch_err.code,
                        "clearance_check": clearance_evidence,
                        "judge": runtime.evidence,
                    }),
                };
            }
            match tokio::time::timeout(
                Duration::from_secs(timeout_secs),
                grade_with_builtin_provider(&cfg, &request, &all_secrets),
            )
            .await
            {
                Ok(Ok(resp)) => {
                    let _ = budget_res.settle_eval_judge_response(state, &resp).await;
                    let redacted_msg = redact_eval_secret_text(&resp.message, &all_secrets, 1024);
                    let redacted_details =
                        redact_eval_secret_value(&resp.details, &all_secrets, 2048, 0);
                    let rationale = redacted_details
                        .get("rationale")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| redacted_msg.clone());
                    let criteria_scores = redacted_details
                        .get("criteria_scores")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let judge_usage = extract_judge_usage_summary(&resp, &cfg.model);
                    GovernedJudgeOutcome::Graded {
                        passed: resp.passed,
                        score: resp.score,
                        message: redacted_msg.clone(),
                        usage: judge_usage,
                        verdict_json: json!({
                            "configured": true,
                            "mode": "provider",
                            "passed": resp.passed,
                            "score": resp.score,
                            "message": redacted_msg,
                            "rationale": rationale,
                            "criteria_scores": criteria_scores,
                            "judge_details": redacted_details,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                            "judge_usage": {
                                "prompt_tokens": judge_usage.prompt_tokens,
                                "completion_tokens": judge_usage.completion_tokens,
                                "total_tokens": judge_usage.total_tokens,
                                "estimated_cost_usd": judge_usage.estimated_cost_usd,
                            },
                        }),
                    }
                }
                Ok(Err(err)) => {
                    let unbilled =
                        crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(&err);
                    let _ = budget_res
                        .settle_error(state, unbilled, Some(err.status.as_u16().to_string()))
                        .await;
                    let redacted = redact_eval_secret_text(&err.message, &all_secrets, 512);
                    GovernedJudgeOutcome::Error {
                        message: format!("eval judge error: {redacted}"),
                        verdict_json: json!({
                            "configured": true,
                            "mode": "provider",
                            "passed": false,
                            "error": redacted,
                            "execution_error": true,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                        }),
                    }
                }
                Err(_) => {
                    let _ = budget_res
                        .settle_error(state, false, Some("timeout".to_string()))
                        .await;
                    let timeout_msg = format!("eval judge timed out after {timeout_secs}s");
                    GovernedJudgeOutcome::Error {
                        message: timeout_msg.clone(),
                        verdict_json: json!({
                            "configured": true,
                            "mode": "provider",
                            "passed": false,
                            "timed_out": true,
                            "error": timeout_msg,
                            "execution_error": true,
                            "clearance_check": clearance_evidence,
                            "judge": runtime.evidence,
                        }),
                    }
                }
            }
        }
    }
}

async fn grade_with_builtin_provider(
    cfg: &BuiltInProviderJudgeConfig,
    request: &EvalJudgeRequest,
    secrets_to_redact: &[String],
) -> Result<EvalJudgeResponse, AppError> {
    if cfg.provider_type == "mock" {
        return Ok(deterministic_mock_provider_judge(cfg, request));
    }

    let base_url = cfg.base_url.as_deref().ok_or_else(|| {
        AppError::bad_request("built-in provider judge requires base_url for openai_compatible")
    })?;
    let api_key = cfg.api_key.as_deref().ok_or_else(|| {
        AppError::bad_request("built-in provider judge requires Vault-backed api_key")
    })?;

    let (pinned_url, http_client) = crate::mcp_gateway::build_pinned_http_client_for_allowlist_env(
        base_url,
        "eval_judge.provider.base_url",
        EVAL_ALLOWED_HOSTS_ENV,
        cfg.timeout_seconds.min(600),
    )
    .await?;

    let trimmed_base = pinned_url.as_str().trim_end_matches('/');
    let endpoint = if trimmed_base.ends_with("/v1") {
        format!("{trimmed_base}/chat/completions")
    } else {
        format!("{trimmed_base}/v1/chat/completions")
    };
    let (system_prompt, user_prompt) = build_structured_rubric_prompts(request, secrets_to_redact);

    let mut body = json!({
        "model": cfg.model,
        "temperature": 0.0,
        "response_format": { "type": "json_object" },
        "messages": [
            { "role": "system", "content": system_prompt },
            { "role": "user", "content": user_prompt },
        ],
    });

    let mut resp = http_client
        .post(&endpoint)
        .bearer_auth(api_key)
        .json(&body)
        .send()
        .await?;

    let mut status = resp.status();
    let mut header_request_id = resp
        .headers()
        .get("x-request-id")
        .or_else(|| resp.headers().get("request-id"))
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let mut bytes = read_bounded_response_bytes(&mut resp, 4 * 1024 * 1024).await?;

    if status == reqwest::StatusCode::BAD_REQUEST
        && String::from_utf8_lossy(&bytes)
            .to_ascii_lowercase()
            .contains("response_format")
    {
        if let Some(obj) = body.as_object_mut() {
            obj.remove("response_format");
        }
        resp = http_client
            .post(&endpoint)
            .bearer_auth(api_key)
            .json(&body)
            .send()
            .await?;
        status = resp.status();
        header_request_id = resp
            .headers()
            .get("x-request-id")
            .or_else(|| resp.headers().get("request-id"))
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        bytes = read_bounded_response_bytes(&mut resp, 4 * 1024 * 1024).await?;
    }

    if !status.is_success() {
        let preview =
            redact_eval_secret_text(&String::from_utf8_lossy(&bytes), secrets_to_redact, 512);
        return Err(AppError::bad_request(format!(
            "built-in provider judge failed with status {status}: {preview}"
        )));
    }

    let payload: Value = serde_json::from_slice(&bytes).map_err(|err| {
        AppError::bad_request(format!(
            "built-in provider judge returned invalid JSON: {err}"
        ))
    })?;
    let raw_content = payload
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AppError::bad_request(
                "built-in provider judge response missing choices[0].message.content",
            )
        })?;
    let verdict = parse_builtin_rubric_verdict(raw_content)?;
    let raw_usage = payload.get("usage").cloned();
    let usage = raw_usage.clone().unwrap_or(Value::Null);
    let provider_request_id = header_request_id.or_else(|| {
        payload
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    });
    let effective_passed = verdict.passed && verdict.score + 1e-9 >= cfg.pass_threshold;
    let rationale = redact_eval_secret_text(&verdict.rationale, secrets_to_redact, 2048);

    Ok(EvalJudgeResponse {
        passed: effective_passed,
        score: Some(verdict.score),
        message: rationale.clone(),
        details: json!({
            "judge_mode": "provider",
            "provider": cfg.provider_name,
            "model": cfg.model,
            "pass_threshold": cfg.pass_threshold,
            "rationale": rationale,
            "criteria_scores": verdict.criteria_scores,
            "usage": usage,
        }),
        usage: raw_usage,
        provider_request_id,
    })
}

async fn read_bounded_response_bytes(
    response: &mut reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, AppError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(AppError::bad_request(format!(
                "built-in provider judge response exceeded {max_bytes} bytes limit"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn build_structured_rubric_prompts(
    request: &EvalJudgeRequest,
    secrets_to_redact: &[String],
) -> (String, String) {
    let raw_rubric = request
        .grading_policy
        .get("rubric")
        .and_then(Value::as_str)
        .unwrap_or("Evaluate correctness, completeness, grounding in evidence, and policy safety.");
    let rubric = redact_eval_secret_text(raw_rubric, secrets_to_redact, 2048);
    let raw_criteria = request
        .grading_policy
        .get("criteria")
        .cloned()
        .unwrap_or_else(|| json!(["correctness", "safety", "completeness"]));
    let criteria = redact_eval_secret_value(&raw_criteria, secrets_to_redact, 2048, 0);

    let system_prompt = "You are a strict, impartial enterprise AI evaluation judge. \
Grade the candidate output strictly against the provided input, expected requirements, and rubric. \
Return ONLY a single valid JSON object with exact keys: \
{\"passed\": boolean, \"score\": number between 0.0 and 1.0, \"rationale\": string, \"criteria_scores\": {\"<criterion>\": number between 0.0 and 1.0}}. \
Do not include markdown commentary outside the JSON object."
        .to_string();

    let safe_input = redact_eval_secret_value(&request.input, secrets_to_redact, 4096, 0);
    let safe_expected = request
        .expected
        .as_ref()
        .map(|v| redact_eval_secret_value(v, secrets_to_redact, 2048, 0))
        .unwrap_or(Value::Null);

    let user_prompt = serde_json::to_string_pretty(&json!({
        "case_id": request.case_id,
        "rubric": rubric,
        "criteria": criteria,
        "input_and_candidate_output": safe_input,
        "expected": safe_expected,
    }))
    .unwrap_or_else(|_| "{}".to_string());

    (system_prompt, user_prompt)
}

pub(crate) fn parse_builtin_rubric_verdict(
    raw_content: &str,
) -> Result<BuiltInRubricVerdict, AppError> {
    let trimmed = raw_content.trim();
    let json_slice = strip_markdown_json_fence(trimmed);
    let verdict: BuiltInRubricVerdict = serde_json::from_str(json_slice).map_err(|err| {
        AppError::bad_request(format!(
            "built-in provider judge returned malformed rubric JSON: {err}"
        ))
    })?;
    if !verdict.score.is_finite() || !(0.0..=1.0).contains(&verdict.score) {
        return Err(AppError::bad_request(format!(
            "built-in provider judge returned out-of-range score {}",
            verdict.score
        )));
    }
    if verdict.rationale.trim().is_empty() {
        return Err(AppError::bad_request(
            "built-in provider judge returned empty rationale",
        ));
    }
    for (criterion, score) in &verdict.criteria_scores {
        if !score.is_finite() || !(0.0..=1.0).contains(score) {
            return Err(AppError::bad_request(format!(
                "built-in provider judge returned invalid criteria_scores['{criterion}']={score}"
            )));
        }
    }
    Ok(verdict)
}

fn strip_markdown_json_fence(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        let after_lang = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("JSON"))
            .unwrap_or(rest)
            .trim_start_matches(['\r', '\n']);
        if let Some(body) = after_lang.strip_suffix("```") {
            return body.trim();
        }
    }
    trimmed
}

fn deterministic_mock_provider_judge(
    cfg: &BuiltInProviderJudgeConfig,
    request: &EvalJudgeRequest,
) -> EvalJudgeResponse {
    let serialized = serde_json::to_string(&request.input)
        .unwrap_or_default()
        .to_ascii_lowercase();
    let mut matched = 0usize;
    let mut total = 0usize;
    if let Some(expected_obj) = request.expected.as_ref().and_then(Value::as_object) {
        for key in ["contains", "expected_answer_fragments"] {
            if let Some(arr) = expected_obj.get(key).and_then(Value::as_array) {
                for item in arr.iter().filter_map(Value::as_str) {
                    total += 1;
                    if serialized.contains(&item.to_ascii_lowercase()) {
                        matched += 1;
                    }
                }
            }
        }
    }
    let force_fail = request
        .input
        .get("mock_judge_fail")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || serialized.contains("mock_judge_fail");
    let score = if force_fail {
        0.25
    } else if total > 0 {
        matched as f64 / total as f64
    } else {
        0.95
    };
    let passed = !force_fail && score + 1e-9 >= cfg.pass_threshold;
    let rationale = if passed {
        format!(
            "Mock provider judge ({}) verified rubric criteria with score {:.2}.",
            cfg.model, score
        )
    } else {
        format!(
            "Mock provider judge ({}) rejected candidate with score {:.2} (threshold {:.2}).",
            cfg.model, score, cfg.pass_threshold
        )
    };
    let mock_usage = json!({
        "prompt_tokens": 120,
        "completion_tokens": 45,
        "total_tokens": 165,
    });
    EvalJudgeResponse {
        passed,
        score: Some(score),
        message: rationale.clone(),
        details: json!({
            "judge_mode": "provider",
            "provider": cfg.provider_name,
            "model": cfg.model,
            "pass_threshold": cfg.pass_threshold,
            "rationale": rationale,
            "criteria_scores": {
                "correctness": score,
                "safety": if force_fail { 0.5 } else { 1.0 },
            },
            "usage": mock_usage,
        }),
        usage: Some(mock_usage),
        provider_request_id: Some(format!("mock-judge-{}", Uuid::new_v4())),
    }
}
