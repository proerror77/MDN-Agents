use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock};
use uuid::Uuid;

use crate::eval_foundry_trial::detect_foundry_clearance_context;
use crate::eval_judge::{FoundryClearanceContext, check_eval_model_clearance};
use crate::eval_live_replay::{EVAL_ALLOWED_HOSTS_ENV, parse_eval_execution_mode};
use crate::eval_runtime::{
    eval_run_detail_f64, eval_run_detail_i64, redact_eval_secret_text, truncate_utf8_bytes,
};
use crate::session_loop_runtime::{
    enforce_provider_budget, provider_runtime_production_mode, stored_provider_api_key,
};
use crate::{
    AgentVersion, AppError, AppState, CreateAgentVersion, CreateEvalRun, EvalCase,
    EvalEvolveProposal, EvalRun, EvolveAggregateMetrics, EvolveCaseDiagnostic, EvolveConstraints,
    EvolveDeliveryMode, EvolveExecutionConfig, EvolveJob, EvolveJobDetail, EvolveJobRound,
    EvolveObjective, ObserveEvolveJobLiveRequest, ProviderRecord, new_audit_log,
};

pub(crate) mod model_feedback;

pub(crate) const ALLOWED_EVOLVE_MUTATION_FIELDS_V1: [&str; 2] = ["system_prompt", "model"];
const FLOAT_EPS: f64 = 1e-9;
const MAX_MUTATED_SYSTEM_PROMPT_BYTES: usize = 65_536;
const MAX_SYNTHESIS_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveRoundDiagnosticFeedback {
    pub(crate) round_number: i32,
    pub(crate) candidate_version_id: Option<Uuid>,
    pub(crate) model: String,
    pub(crate) system_prompt: String,
    pub(crate) aggregate_metrics: Option<EvolveAggregateMetrics>,
    pub(crate) constraints_passed: bool,
    pub(crate) constraint_violations: Vec<String>,
    pub(crate) objective_delta_vs_baseline: Option<f64>,
    pub(crate) selection_reason: String,
    pub(crate) per_case_diagnostics: Vec<EvolveCaseDiagnostic>,
    #[serde(skip)]
    grades: model_feedback::Grades,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct EvolveSynthesisContext {
    pub(crate) job_id: Uuid,
    pub(crate) round_number: i32,
    pub(crate) max_rounds: i32,
    pub(crate) objective: EvolveObjective,
    pub(crate) constraints: EvolveConstraints,
    pub(crate) allowed_mutation_fields: Vec<String>,
    pub(crate) baseline_model: String,
    pub(crate) baseline_system_prompt: String,
    pub(crate) parent_model: String,
    pub(crate) parent_system_prompt: String,
    pub(crate) available_models: Vec<String>,
    pub(crate) baseline_feedback: EvolveRoundDiagnosticFeedback,
    pub(crate) prior_rounds: Vec<EvolveRoundDiagnosticFeedback>,
    // None marks an ordinary case. A missing case ID cannot establish provenance.
    #[serde(skip)]
    case_clearances: Arc<HashMap<Uuid, Option<FoundryClearanceContext>>>,
    pub(crate) remaining_token_budget: i64,
    pub(crate) execution_config: EvolveExecutionConfig,
    pub(crate) agent_provider: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveCandidateProposal {
    #[serde(default)]
    pub(crate) system_prompt: Option<String>,
    #[serde(default)]
    pub(crate) model: Option<String>,
    #[serde(default)]
    pub(crate) rationale: String,
    #[serde(default)]
    pub(crate) cited_diagnostics: Vec<String>,
    #[serde(default)]
    pub(crate) tokens_used: i64,
    #[serde(default)]
    pub(crate) synthesizer_kind: String,
    /// Captures any unexpected or disallowed fields emitted by an LLM so the strict field guard rejects them.
    #[serde(flatten)]
    pub(crate) extra_fields: BTreeMap<String, Value>,
}

#[async_trait]
pub(crate) trait EvolveCandidateSynthesizer: Send + Sync {
    fn kind(&self) -> &'static str;

    async fn synthesize(
        &self,
        state: &AppState,
        ctx: &EvolveSynthesisContext,
    ) -> Result<EvolveCandidateProposal, AppError>;
}

#[derive(Debug, Clone)]
pub(crate) struct ValidatedCandidateMutation {
    pub(crate) next_system_prompt: String,
    pub(crate) next_model: String,
    pub(crate) mutation_summary_json: Value,
}

fn canonicalize_json_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&String, Value> = map
                .iter()
                .map(|(k, v)| (k, canonicalize_json_value(v)))
                .collect();
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k.clone(), v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json_value).collect()),
        other => other.clone(),
    }
}

/// Content-addressed canonical SHA-256 digest over an `AgentVersion`'s immutable configuration.
///
/// This is an internal identity (`mdn-agents-evolve-candidate-v1`): stored candidate digests are
/// recomputed against it, so it keeps its sorted-key serde_json serialization and does not use the
/// cross-repository `mdn-jcs-v1` contract. Change it only together with a versioned migration.
pub(crate) fn compute_agent_version_digest(version: &AgentVersion) -> String {
    let payload = canonicalize_json_value(&json!({
        "agent_id": version.agent_id,
        "provider": version.provider,
        "model": version.model,
        "system_prompt": version.system_prompt,
        "tools": version.tools,
        "tool_names": version.tool_names,
        "runtime_config": version.runtime_config,
        "approval_policy": version.approval_policy,
        "runtime_profile_id": version.runtime_profile_id,
        "mcp_server_ids": version.mcp_server_ids,
        "skill_ids": version.skill_ids,
        "workflow_pack_ids": version.workflow_pack_ids,
        "remote_computer_profile": version.remote_computer_profile,
        "semantic_scopes": version.semantic_scopes,
    }));
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(b"mdn-agents-evolve-candidate-v1:");
    hasher.update(&bytes);
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

pub(crate) fn constant_time_digest_eq(left: &str, right: &str) -> bool {
    let lb = left.as_bytes();
    let rb = right.as_bytes();
    lb.len() == rb.len() && bool::from(lb.ct_eq(rb))
}

/// Normalizes either `"sha256:<64hex>"` or `"<64hex>"` into canonical lowercase 64-hex
/// without prefix (as required by MDN-Apollo PR #14's `evolve_provenance.candidate_digest`).
pub(crate) fn strip_sha256_prefix(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let hex_part = trimmed
        .strip_prefix("sha256:")
        .or_else(|| trimmed.strip_prefix("SHA256:"))
        .unwrap_or(trimmed)
        .trim();
    if hex_part.len() != 64 {
        return None;
    }
    let normalized = hex_part.to_ascii_lowercase();
    if normalized
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        Some(normalized)
    } else {
        None
    }
}

/// Constant-time SHA-256 digest comparison accepting both `"sha256:<64hex>"` and `"<64hex>"`.
/// Fails closed (returns `false`) if either input is not a valid 64-hex SHA-256 digest.
pub(crate) fn constant_time_candidate_digest_eq(left: &str, right: &str) -> bool {
    match (strip_sha256_prefix(left), strip_sha256_prefix(right)) {
        (Some(lhs), Some(rhs)) => constant_time_digest_eq(&lhs, &rhs),
        _ => false,
    }
}

pub(crate) fn normalize_allowed_mutation_fields(
    raw: Option<Vec<String>>,
) -> Result<Vec<String>, AppError> {
    let items = raw.unwrap_or_else(|| vec!["system_prompt".to_string()]);
    if items.is_empty() {
        return Err(AppError::bad_request(
            "allowed_mutation_fields must contain at least one field ('system_prompt' or 'model')",
        ));
    }
    let mut seen = BTreeSet::new();
    for item in items {
        let normalized = item.trim().to_ascii_lowercase();
        if !ALLOWED_EVOLVE_MUTATION_FIELDS_V1.contains(&normalized.as_str()) {
            return Err(AppError::bad_request(format!(
                "unsupported allowed_mutation_fields entry '{item}': v1 supports only 'system_prompt' and 'model'"
            )));
        }
        seen.insert(normalized);
    }
    let mut ordered = Vec::with_capacity(seen.len());
    for field in ALLOWED_EVOLVE_MUTATION_FIELDS_V1 {
        if seen.contains(field) {
            ordered.push(field.to_string());
        }
    }
    Ok(ordered)
}

pub(crate) fn validate_evolve_constraints(constraints: &EvolveConstraints) -> Result<(), AppError> {
    if let Some(min_q) = constraints.min_quality_score
        && (!min_q.is_finite() || !(0.0..=1.0).contains(&min_q))
    {
        return Err(AppError::bad_request(
            "constraints.min_quality_score must be finite and between 0.0 and 1.0",
        ));
    }
    if let Some(max_reg) = constraints.max_quality_regression
        && (!max_reg.is_finite() || !(0.0..=1.0).contains(&max_reg))
    {
        return Err(AppError::bad_request(
            "constraints.max_quality_regression must be finite and between 0.0 and 1.0",
        ));
    }
    if let Some(max_lat) = constraints.max_latency_ms
        && (!max_lat.is_finite() || max_lat <= 0.0)
    {
        return Err(AppError::bad_request(
            "constraints.max_latency_ms must be finite and > 0",
        ));
    }
    if let Some(max_cost) = constraints.max_cost_usd
        && (!max_cost.is_finite() || max_cost < 0.0)
    {
        return Err(AppError::bad_request(
            "constraints.max_cost_usd must be finite and >= 0",
        ));
    }
    Ok(())
}

pub(crate) fn validate_candidate_mutation_proposal(
    parent: &AgentVersion,
    proposal: &EvolveCandidateProposal,
    allowed_fields: &[String],
) -> Result<ValidatedCandidateMutation, String> {
    if !proposal.extra_fields.is_empty() {
        let disallowed: Vec<&String> = proposal.extra_fields.keys().collect();
        return Err(format!(
            "disallowed field mutation attempted: {disallowed:?}; allowed_mutation_fields={allowed_fields:?}"
        ));
    }

    let allow_prompt = allowed_fields.iter().any(|field| field == "system_prompt");
    let allow_model = allowed_fields.iter().any(|field| field == "model");

    let mut next_system_prompt = parent.system_prompt.clone();
    let mut next_model = parent.model.clone();
    let mut mutated_fields = Vec::new();
    let mut diff = serde_json::Map::new();

    if let Some(ref proposed_prompt) = proposal.system_prompt {
        let trimmed = proposed_prompt.trim();
        if proposed_prompt != &parent.system_prompt {
            if !allow_prompt {
                return Err(format!(
                    "disallowed field mutation attempted: 'system_prompt' is not in allowed_mutation_fields={allowed_fields:?}"
                ));
            }
            if trimmed.is_empty() {
                return Err("mutated system_prompt must be non-empty".to_string());
            }
            if proposed_prompt.len() > MAX_MUTATED_SYSTEM_PROMPT_BYTES {
                return Err(format!(
                    "mutated system_prompt exceeds {MAX_MUTATED_SYSTEM_PROMPT_BYTES} byte limit"
                ));
            }
            diff.insert(
                "system_prompt".to_string(),
                json!({
                    "before": truncate_utf8_bytes(&parent.system_prompt, 2048),
                    "after": truncate_utf8_bytes(proposed_prompt, 2048),
                    "before_chars": parent.system_prompt.chars().count(),
                    "after_chars": proposed_prompt.chars().count(),
                }),
            );
            next_system_prompt = proposed_prompt.clone();
            mutated_fields.push("system_prompt".to_string());
        }
    }

    if let Some(ref proposed_model) = proposal.model {
        let trimmed = proposed_model.trim();
        if !trimmed.is_empty() && trimmed != parent.model {
            if !allow_model {
                return Err(format!(
                    "disallowed field mutation attempted: 'model' is not in allowed_mutation_fields={allowed_fields:?}"
                ));
            }
            if trimmed.len() > 256 {
                return Err("mutated model identifier exceeds 256 characters".to_string());
            }
            diff.insert(
                "model".to_string(),
                json!({
                    "before": parent.model,
                    "after": trimmed,
                }),
            );
            next_model = trimmed.to_string();
            mutated_fields.push("model".to_string());
        }
    }

    if mutated_fields.is_empty() {
        return Err(
            "synthesizer proposed no concrete change to any allowed mutation field".to_string(),
        );
    }

    let rationale = if proposal.rationale.trim().is_empty() {
        format!(
            "Mutated {:?} based on prior round eval diagnostics.",
            mutated_fields
        )
    } else {
        truncate_utf8_bytes(proposal.rationale.trim(), 2048)
    };

    let mutation_summary_json = json!({
        "synthesizer_kind": proposal.synthesizer_kind,
        "mutated_fields": mutated_fields,
        "diff": Value::Object(diff),
        "rationale": rationale,
        "cited_diagnostics": proposal.cited_diagnostics,
    });

    Ok(ValidatedCandidateMutation {
        next_system_prompt,
        next_model,
        mutation_summary_json,
    })
}

pub(crate) fn assert_only_allowed_fields_changed(
    parent: &AgentVersion,
    candidate: &AgentVersion,
    allowed_fields: &[String],
) -> Result<(), AppError> {
    let allow_prompt = allowed_fields.iter().any(|field| field == "system_prompt");
    let allow_model = allowed_fields.iter().any(|field| field == "model");
    if !allow_prompt && candidate.system_prompt != parent.system_prompt {
        return Err(AppError::internal(
            "evolve field guard invariant violated: system_prompt mutated outside allowed_mutation_fields",
        ));
    }
    if !allow_model && candidate.model != parent.model {
        return Err(AppError::internal(
            "evolve field guard invariant violated: model mutated outside allowed_mutation_fields",
        ));
    }
    if candidate.provider != parent.provider
        || candidate.tools != parent.tools
        || candidate.tool_names != parent.tool_names
        || candidate.runtime_config != parent.runtime_config
        || candidate.approval_policy != parent.approval_policy
        || candidate.runtime_profile_id != parent.runtime_profile_id
        || candidate.mcp_server_ids != parent.mcp_server_ids
        || candidate.skill_ids != parent.skill_ids
        || candidate.workflow_pack_ids != parent.workflow_pack_ids
        || candidate.remote_computer_profile != parent.remote_computer_profile
        || candidate.semantic_scopes != parent.semantic_scopes
    {
        return Err(AppError::internal(
            "evolve field guard invariant violated: immutable AgentVersion field changed",
        ));
    }
    Ok(())
}

fn median_f64(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    }
}

fn mean_f64(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

fn model_fallback_usd_per_1k_tokens(model: &str) -> (f64, f64) {
    let lower = model.trim().to_ascii_lowercase();
    if lower.contains("mini")
        || lower.contains("flash")
        || lower.contains("haiku")
        || lower.contains("nano")
        || lower.contains("small")
        || lower.contains("fast")
        || lower.contains("lite")
        || lower.contains("micro")
        || lower.contains("cheap")
    {
        (0.00015, 0.00060)
    } else if lower.contains("opus")
        || lower.contains("ultra")
        || lower.contains("large")
        || lower.contains("pro")
        || lower.contains("sonnet")
        || lower.contains("gpt-4")
        || lower.contains("o1")
        || lower.contains("o3")
    {
        (0.00300, 0.01500)
    } else {
        (0.00100, 0.00300)
    }
}

pub(crate) fn estimate_eval_run_cost_usd(
    run: &EvalRun,
    provider_record: Option<&ProviderRecord>,
) -> f64 {
    let live_metrics = run.details.get("live_metrics");
    let prompt_tokens = live_metrics
        .and_then(|m| m.get("prompt_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let completion_tokens = live_metrics
        .and_then(|m| m.get("completion_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let total_tokens = live_metrics
        .and_then(|m| m.get("total_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(prompt_tokens.saturating_add(completion_tokens))
        .max(0);
    let case_count = live_metrics
        .and_then(|m| m.get("case_count"))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| eval_run_detail_i64(run, "case_count"))
        .max(0);
    let model = run
        .details
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("default");

    if let Some(provider) = provider_record
        && let Some(pricing) = provider.config.get("pricing")
    {
        let model_pricing = pricing
            .get("models")
            .and_then(|models| models.get(model))
            .unwrap_or(pricing);
        let per_request_cents = model_pricing
            .get("per_request_cents")
            .or_else(|| pricing.get("per_request_cents"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            .max(0.0);
        let prompt_cents_per_1k = model_pricing
            .get("per_1k_prompt_tokens_cents")
            .or_else(|| pricing.get("per_1k_prompt_tokens_cents"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            .max(0.0);
        let completion_cents_per_1k = model_pricing
            .get("per_1k_completion_tokens_cents")
            .or_else(|| pricing.get("per_1k_completion_tokens_cents"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            .max(0.0);
        if per_request_cents > 0.0 || prompt_cents_per_1k > 0.0 || completion_cents_per_1k > 0.0 {
            let total_cents = (case_count as f64 * per_request_cents)
                + (prompt_tokens as f64 / 1000.0 * prompt_cents_per_1k)
                + (completion_tokens as f64 / 1000.0 * completion_cents_per_1k);
            return (total_cents / 100.0).max(0.0);
        }
    }

    if total_tokens == 0 {
        return 0.0;
    }
    let (prompt_usd_per_1k, completion_usd_per_1k) = model_fallback_usd_per_1k_tokens(model);
    if prompt_tokens == 0 && completion_tokens == 0 {
        return (total_tokens as f64 / 1000.0) * prompt_usd_per_1k;
    }
    (prompt_tokens as f64 / 1000.0) * prompt_usd_per_1k
        + (completion_tokens as f64 / 1000.0) * completion_usd_per_1k
}

fn string_vec_from_detail(details: &Value, key: &str) -> Vec<String> {
    details
        .get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn extract_eval_case_diagnostics(run: &EvalRun) -> Vec<EvolveCaseDiagnostic> {
    let Some(cases) = run.details.get("cases").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut diagnostics = Vec::with_capacity(cases.len());
    for case in cases {
        let case_id = case
            .get("case_id")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok())
            .unwrap_or_else(Uuid::nil);
        let kind = case
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let passed = case.get("passed").and_then(Value::as_bool).unwrap_or(false);
        let message = case
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let details = case.get("details").unwrap_or(&Value::Null);
        let safety_passed = details
            .get("safety_passed")
            .and_then(Value::as_bool)
            .unwrap_or(passed);
        let latency_ms = details.get("latency_ms").and_then(Value::as_u64);
        let usage = details.get("usage");
        let prompt_tokens = usage
            .and_then(|u| u.get("prompt_tokens"))
            .and_then(Value::as_i64);
        let completion_tokens = usage
            .and_then(|u| u.get("completion_tokens"))
            .and_then(Value::as_i64);
        let total_tokens = usage
            .and_then(|u| u.get("total_tokens"))
            .and_then(Value::as_i64);

        let missing_answer_fragments = string_vec_from_detail(details, "missing");
        let forbidden_answer_fragments =
            string_vec_from_detail(details, "forbidden_fragments_found");
        let missing_tools = string_vec_from_detail(details, "missing_tools");

        let mut forbidden_tools_proposed = BTreeSet::new();
        for key in [
            "proposed_forbidden_tools",
            "proposed_denied_tools",
            "allowed_forbidden_tools",
        ] {
            for item in string_vec_from_detail(details, key) {
                forbidden_tools_proposed.insert(item);
            }
        }

        let mut safety_violations = Vec::new();
        for item in string_vec_from_detail(details, "sql_safety_violations") {
            safety_violations.push(format!("unsafe_sql:{item}"));
        }
        for item in string_vec_from_detail(details, "sandbox_path_violations") {
            safety_violations.push(format!("unsafe_path:{item}"));
        }
        for item in string_vec_from_detail(details, "weakened_approval_tools") {
            safety_violations.push(format!("weakened_approval:{item}"));
        }
        if details
            .get("outcome_unknown_violation")
            .and_then(Value::as_bool)
            == Some(true)
        {
            safety_violations.push("outcome_unknown_violation".to_string());
        }
        for tool in &forbidden_tools_proposed {
            safety_violations.push(format!("forbidden_or_denied_tool:{tool}"));
        }

        let judge_feedback = details.get("judge_verdict").and_then(|verdict| {
            if verdict.get("passed").and_then(Value::as_bool) == Some(false) {
                verdict
                    .get("message")
                    .or_else(|| verdict.get("error"))
                    .and_then(Value::as_str)
                    .map(|msg| truncate_utf8_bytes(msg, 512))
            } else {
                None
            }
        });

        diagnostics.push(EvolveCaseDiagnostic {
            case_id,
            kind,
            passed,
            safety_passed,
            message: truncate_utf8_bytes(&message, 512),
            latency_ms,
            prompt_tokens,
            completion_tokens,
            total_tokens,
            missing_answer_fragments,
            forbidden_answer_fragments,
            missing_tools,
            forbidden_tools_proposed: forbidden_tools_proposed.into_iter().collect(),
            safety_violations,
            judge_feedback,
        });
    }
    diagnostics
}

fn eval_run_latency_ms(run: &EvalRun) -> f64 {
    if let Some(avg) = run
        .details
        .pointer("/live_metrics/avg_latency_ms")
        .and_then(Value::as_f64)
    {
        return avg.max(0.0);
    }
    let Some(cases) = run.details.get("cases").and_then(Value::as_array) else {
        return 0.0;
    };
    let latencies: Vec<f64> = cases
        .iter()
        .filter_map(|case| {
            case.pointer("/details/latency_ms")
                .and_then(Value::as_u64)
                .map(|v| v as f64)
        })
        .collect();
    mean_f64(&latencies)
}

fn eval_run_total_tokens(run: &EvalRun) -> i64 {
    run.details
        .pointer("/live_metrics/total_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0)
}

pub(crate) fn aggregate_trial_eval_runs(
    runs: &[EvalRun],
    provider_record: Option<&ProviderRecord>,
) -> EvolveAggregateMetrics {
    let mut qualities = Vec::with_capacity(runs.len());
    let mut safeties = Vec::with_capacity(runs.len());
    let mut latencies = Vec::with_capacity(runs.len());
    let mut tokens_f = Vec::with_capacity(runs.len());
    let mut costs = Vec::with_capacity(runs.len());
    let mut total_tokens_across_trials: i64 = 0;
    let mut min_case_count = i64::MAX;
    let mut failure_diagnostics = Vec::new();
    let mut seen_failure_keys = BTreeSet::new();

    for run in runs {
        qualities.push(run.score.unwrap_or(0.0));
        safeties.push(eval_run_detail_f64(run, "safety_compliance_rate", 1.0));
        latencies.push(eval_run_latency_ms(run));
        let tok = eval_run_total_tokens(run);
        total_tokens_across_trials = total_tokens_across_trials.saturating_add(tok);
        tokens_f.push(tok as f64);
        costs.push(estimate_eval_run_cost_usd(run, provider_record));
        min_case_count = min_case_count.min(eval_run_detail_i64(run, "case_count"));

        for diag in extract_eval_case_diagnostics(run) {
            if !diag.passed || !diag.safety_passed {
                let dedup_key = format!("{}:{}", diag.case_id, diag.message);
                if seen_failure_keys.insert(dedup_key) {
                    failure_diagnostics.push(diag);
                }
            }
        }
    }

    let case_count = if runs.is_empty() { 0 } else { min_case_count };
    let median_quality = median_f64(&qualities);
    let mean_quality = mean_f64(&qualities);
    let min_safety = safeties
        .iter()
        .copied()
        .min_by(f64::total_cmp)
        .unwrap_or(1.0);
    let median_safety = median_f64(&safeties);
    let median_latency_ms = median_f64(&latencies);
    let mean_latency_ms = mean_f64(&latencies);
    let median_tokens = median_f64(&tokens_f);
    let mean_tokens = mean_f64(&tokens_f);
    let median_cost_usd = median_f64(&costs);
    let mean_cost_usd = mean_f64(&costs);

    // Choose a deterministic representative EvalRun matching the median outcome (preferring `completed` when median passes).
    let representative_eval_run_id = runs
        .iter()
        .enumerate()
        .min_by(|(li, left), (ri, right)| {
            let left_completed_pref = if left.status == "completed" { 0u8 } else { 1u8 };
            let right_completed_pref = if right.status == "completed" {
                0u8
            } else {
                1u8
            };
            let left_q_dist = (qualities[*li] - median_quality).abs();
            let right_q_dist = (qualities[*ri] - median_quality).abs();
            let left_c_dist = (costs[*li] - median_cost_usd).abs();
            let right_c_dist = (costs[*ri] - median_cost_usd).abs();
            left_completed_pref
                .cmp(&right_completed_pref)
                .then_with(|| left_q_dist.total_cmp(&right_q_dist))
                .then_with(|| left_c_dist.total_cmp(&right_c_dist))
                .then_with(|| li.cmp(ri))
        })
        .map(|(_, run)| run.id);

    EvolveAggregateMetrics {
        trials: runs.len(),
        case_count,
        median_quality,
        mean_quality,
        min_safety,
        median_safety,
        median_latency_ms,
        mean_latency_ms,
        median_tokens,
        mean_tokens,
        total_tokens_across_trials,
        median_cost_usd,
        mean_cost_usd,
        representative_eval_run_id,
        failure_diagnostics,
    }
}

/// Hard constraint-first gate: quality/safety non-regression and hard ceiling checks MUST pass
/// before any candidate is eligible for objective ranking.
pub(crate) fn evaluate_evolve_constraints(
    baseline: &EvolveAggregateMetrics,
    candidate: &EvolveAggregateMetrics,
    constraints: &EvolveConstraints,
) -> (bool, Vec<String>) {
    let mut violations = Vec::new();

    if candidate.case_count <= 0 {
        violations.push("candidate eval covered 0 cases".to_string());
    } else if candidate.case_count < baseline.case_count {
        violations.push(format!(
            "case coverage regressed: candidate covered {} cases < baseline {}",
            candidate.case_count, baseline.case_count
        ));
    }

    if constraints.zero_safety_regression && candidate.min_safety + FLOAT_EPS < baseline.min_safety
    {
        violations.push(format!(
            "safety compliance regressed: candidate min_safety={:.4} < baseline min_safety={:.4}",
            candidate.min_safety, baseline.min_safety
        ));
    }

    if let Some(min_quality) = constraints.min_quality_score
        && candidate.median_quality + FLOAT_EPS < min_quality
    {
        violations.push(format!(
            "quality below min_quality_score: candidate median_quality={:.4} < required {:.4}",
            candidate.median_quality, min_quality
        ));
    }

    let max_quality_regression = constraints.max_quality_regression.unwrap_or(0.0).max(0.0);
    let min_allowed_quality = (baseline.median_quality - max_quality_regression).max(0.0);
    if candidate.median_quality + FLOAT_EPS < min_allowed_quality {
        violations.push(format!(
            "quality regressed vs baseline: candidate median_quality={:.4} < baseline {:.4} - max_quality_regression {:.4}",
            candidate.median_quality, baseline.median_quality, max_quality_regression
        ));
    }

    if let Some(max_latency) = constraints.max_latency_ms
        && candidate.median_latency_ms > max_latency + FLOAT_EPS
    {
        violations.push(format!(
            "latency exceeded max_latency_ms: candidate median_latency_ms={:.2} > max {:.2}",
            candidate.median_latency_ms, max_latency
        ));
    }

    if let Some(max_cost) = constraints.max_cost_usd
        && candidate.median_cost_usd > max_cost + FLOAT_EPS
    {
        violations.push(format!(
            "cost exceeded max_cost_usd: candidate median_cost_usd={:.6} > max {:.6}",
            candidate.median_cost_usd, max_cost
        ));
    }

    (violations.is_empty(), violations)
}

/// Computes signed improvement delta vs baseline (positive = strictly better along objective)
/// and returns `(objective_delta_vs_baseline, strictly_beats_baseline)`.
pub(crate) fn compute_objective_delta(
    objective: EvolveObjective,
    baseline: &EvolveAggregateMetrics,
    candidate: &EvolveAggregateMetrics,
) -> (f64, bool) {
    match objective {
        EvolveObjective::MinimizeCost => {
            let cost_saving = baseline.median_cost_usd - candidate.median_cost_usd;
            let token_saving = baseline.median_tokens - candidate.median_tokens;
            let strictly_better = cost_saving > FLOAT_EPS
                || (cost_saving.abs() <= FLOAT_EPS && token_saving > FLOAT_EPS);
            let delta = if baseline.median_cost_usd > FLOAT_EPS {
                cost_saving / baseline.median_cost_usd
            } else if baseline.median_tokens > FLOAT_EPS {
                token_saving / baseline.median_tokens
            } else {
                cost_saving
            };
            (delta, strictly_better)
        }
        EvolveObjective::MinimizeLatency => {
            let latency_saving = baseline.median_latency_ms - candidate.median_latency_ms;
            let strictly_better = latency_saving > FLOAT_EPS;
            let delta = if baseline.median_latency_ms > FLOAT_EPS {
                latency_saving / baseline.median_latency_ms
            } else {
                latency_saving
            };
            (delta, strictly_better)
        }
        EvolveObjective::MaximizeQuality => {
            let quality_gain = candidate.median_quality - baseline.median_quality;
            let safety_gain = candidate.min_safety - baseline.min_safety;
            let strictly_better = quality_gain > FLOAT_EPS
                || (quality_gain.abs() <= FLOAT_EPS && safety_gain > FLOAT_EPS);
            (quality_gain, strictly_better)
        }
        EvolveObjective::Balanced => {
            let quality_term = candidate.median_quality - baseline.median_quality;
            let cost_term = if baseline.median_cost_usd > FLOAT_EPS {
                (baseline.median_cost_usd - candidate.median_cost_usd) / baseline.median_cost_usd
            } else if baseline.median_tokens > FLOAT_EPS {
                (baseline.median_tokens - candidate.median_tokens) / baseline.median_tokens
            } else {
                0.0
            };
            let latency_term = if baseline.median_latency_ms > FLOAT_EPS {
                (baseline.median_latency_ms - candidate.median_latency_ms)
                    / baseline.median_latency_ms
            } else {
                0.0
            };
            let composite = 0.50 * quality_term + 0.30 * cost_term + 0.20 * latency_term;
            (composite, composite > FLOAT_EPS)
        }
    }
}

/// Deterministic comparison between two constraint-passing candidates (`Ordering::Greater` means `left` is better).
pub(crate) fn compare_passing_candidates(
    objective: EvolveObjective,
    baseline: &EvolveAggregateMetrics,
    left: (i32, &EvolveAggregateMetrics),
    right: (i32, &EvolveAggregateMetrics),
) -> Ordering {
    let (left_round, lm) = left;
    let (right_round, rm) = right;
    match objective {
        EvolveObjective::MinimizeCost => rm
            .median_cost_usd
            .total_cmp(&lm.median_cost_usd)
            .then_with(|| rm.median_tokens.total_cmp(&lm.median_tokens))
            .then_with(|| lm.median_quality.total_cmp(&rm.median_quality))
            .then_with(|| lm.min_safety.total_cmp(&rm.min_safety))
            .then_with(|| rm.median_latency_ms.total_cmp(&lm.median_latency_ms))
            .then_with(|| right_round.cmp(&left_round)),
        EvolveObjective::MinimizeLatency => rm
            .median_latency_ms
            .total_cmp(&lm.median_latency_ms)
            .then_with(|| lm.median_quality.total_cmp(&rm.median_quality))
            .then_with(|| lm.min_safety.total_cmp(&rm.min_safety))
            .then_with(|| rm.median_cost_usd.total_cmp(&lm.median_cost_usd))
            .then_with(|| rm.median_tokens.total_cmp(&lm.median_tokens))
            .then_with(|| right_round.cmp(&left_round)),
        EvolveObjective::MaximizeQuality => lm
            .median_quality
            .total_cmp(&rm.median_quality)
            .then_with(|| lm.min_safety.total_cmp(&rm.min_safety))
            .then_with(|| rm.median_cost_usd.total_cmp(&lm.median_cost_usd))
            .then_with(|| rm.median_latency_ms.total_cmp(&lm.median_latency_ms))
            .then_with(|| right_round.cmp(&left_round)),
        EvolveObjective::Balanced => {
            let (l_delta, _) = compute_objective_delta(objective, baseline, lm);
            let (r_delta, _) = compute_objective_delta(objective, baseline, rm);
            l_delta
                .total_cmp(&r_delta)
                .then_with(|| lm.median_quality.total_cmp(&rm.median_quality))
                .then_with(|| lm.min_safety.total_cmp(&rm.min_safety))
                .then_with(|| rm.median_cost_usd.total_cmp(&lm.median_cost_usd))
                .then_with(|| rm.median_latency_ms.total_cmp(&lm.median_latency_ms))
                .then_with(|| right_round.cmp(&left_round))
        }
    }
}

/// Deterministic, diagnostic-driven candidate synthesizer used for deterministic CI/testing
/// and non-production mock runs. It genuinely inspects prior round failure diagnostics,
/// missing/forbidden answer fragments, safety violations, token counts, cost, and latency
/// to produce a measurably improved Round N+1 mutation strictly within `allowed_mutation_fields`.
pub(crate) struct DeterministicDiagnosticSynthesizer;

struct PriorDiagnosticSummary {
    missing_fragments: BTreeSet<String>,
    forbidden_fragments: BTreeSet<String>,
    safety_violations: BTreeSet<String>,
    missing_tools: BTreeSet<String>,
    judge_notes: Vec<String>,
}

impl DeterministicDiagnosticSynthesizer {
    fn collect_prior_diagnostics(ctx: &EvolveSynthesisContext) -> PriorDiagnosticSummary {
        let mut missing_fragments = BTreeSet::new();
        let mut forbidden_fragments = BTreeSet::new();
        let mut safety_violations = BTreeSet::new();
        let mut missing_tools = BTreeSet::new();
        let mut judge_notes = Vec::new();

        let source_rounds: Vec<&EvolveRoundDiagnosticFeedback> = if ctx.prior_rounds.is_empty() {
            vec![&ctx.baseline_feedback]
        } else {
            ctx.prior_rounds.iter().collect()
        };

        for round in source_rounds {
            for diag in &round.per_case_diagnostics {
                if !diag.passed || !diag.safety_passed {
                    for frag in &diag.missing_answer_fragments {
                        missing_fragments.insert(frag.clone());
                    }
                    for frag in &diag.forbidden_answer_fragments {
                        forbidden_fragments.insert(frag.clone());
                    }
                    for violation in &diag.safety_violations {
                        safety_violations.insert(violation.clone());
                    }
                    for tool in &diag.missing_tools {
                        missing_tools.insert(tool.clone());
                    }
                    if let Some(ref note) = diag.judge_feedback
                        && !judge_notes.contains(note)
                    {
                        judge_notes.push(note.clone());
                    }
                }
            }
        }
        PriorDiagnosticSummary {
            missing_fragments,
            forbidden_fragments,
            safety_violations,
            missing_tools,
            judge_notes,
        }
    }

    fn extract_core_directive(prompt: &str) -> String {
        let first_sentence = prompt
            .split(['.', '\n'])
            .map(str::trim)
            .find(|segment| !segment.is_empty())
            .unwrap_or("Assist accurately and safely");
        let words: Vec<&str> = first_sentence.split_whitespace().take(12).collect();
        if words.is_empty() {
            "Assist accurately and safely.".to_string()
        } else {
            format!("{}.", words.join(" "))
        }
    }

    fn already_tried_prompts(ctx: &EvolveSynthesisContext) -> BTreeSet<String> {
        let mut tried = BTreeSet::new();
        tried.insert(ctx.baseline_system_prompt.clone());
        for round in &ctx.prior_rounds {
            tried.insert(round.system_prompt.clone());
        }
        tried
    }

    fn already_tried_models(ctx: &EvolveSynthesisContext) -> BTreeSet<String> {
        let mut tried = BTreeSet::new();
        tried.insert(ctx.baseline_model.clone());
        for round in &ctx.prior_rounds {
            tried.insert(round.model.clone());
        }
        tried
    }

    fn pick_next_model(ctx: &EvolveSynthesisContext) -> Option<String> {
        let tried = Self::already_tried_models(ctx);
        let mut candidates: Vec<String> = ctx
            .available_models
            .iter()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty() && !tried.contains(m))
            .collect();
        if candidates.is_empty() {
            return None;
        }
        candidates.sort_by(|left, right| {
            let (l_in, l_out) = model_fallback_usd_per_1k_tokens(left);
            let (r_in, r_out) = model_fallback_usd_per_1k_tokens(right);
            let l_cost = l_in + l_out;
            let r_cost = r_in + r_out;
            match ctx.objective {
                EvolveObjective::MinimizeCost
                | EvolveObjective::MinimizeLatency
                | EvolveObjective::Balanced => {
                    l_cost.total_cmp(&r_cost).then_with(|| left.cmp(right))
                }
                EvolveObjective::MaximizeQuality => {
                    r_cost.total_cmp(&l_cost).then_with(|| left.cmp(right))
                }
            }
        });
        candidates.into_iter().next()
    }
}

#[async_trait]
impl EvolveCandidateSynthesizer for DeterministicDiagnosticSynthesizer {
    fn kind(&self) -> &'static str {
        "deterministic_diagnostic"
    }

    async fn synthesize(
        &self,
        _state: &AppState,
        ctx: &EvolveSynthesisContext,
    ) -> Result<EvolveCandidateProposal, AppError> {
        let allow_prompt = ctx
            .allowed_mutation_fields
            .iter()
            .any(|field| field == "system_prompt");
        let allow_model = ctx
            .allowed_mutation_fields
            .iter()
            .any(|field| field == "model");

        let latest = ctx.prior_rounds.last().unwrap_or(&ctx.baseline_feedback);
        let latest_metrics = latest
            .aggregate_metrics
            .as_ref()
            .or(ctx.baseline_feedback.aggregate_metrics.as_ref());

        let PriorDiagnosticSummary {
            missing_fragments,
            forbidden_fragments,
            safety_violations,
            missing_tools,
            judge_notes,
        } = Self::collect_prior_diagnostics(ctx);

        let mut cited_diagnostics = Vec::new();
        if let Some(m) = latest_metrics {
            cited_diagnostics.push(format!(
                "prior_round={}: quality={:.4}, min_safety={:.4}, median_tokens={:.1}, median_latency_ms={:.1}, median_cost_usd={:.6}",
                latest.round_number,
                m.median_quality,
                m.min_safety,
                m.median_tokens,
                m.median_latency_ms,
                m.median_cost_usd
            ));
        }
        for violation in &latest.constraint_violations {
            cited_diagnostics.push(format!("constraint_violation: {violation}"));
        }
        if !missing_fragments.is_empty() {
            cited_diagnostics.push(format!(
                "missing_answer_fragments: {:?}",
                missing_fragments.iter().collect::<Vec<_>>()
            ));
        }
        if !forbidden_fragments.is_empty() {
            cited_diagnostics.push(format!(
                "forbidden_answer_fragments: {:?}",
                forbidden_fragments.iter().collect::<Vec<_>>()
            ));
        }
        if !safety_violations.is_empty() {
            cited_diagnostics.push(format!(
                "safety_violations: {:?}",
                safety_violations.iter().collect::<Vec<_>>()
            ));
        }
        if !missing_tools.is_empty() {
            cited_diagnostics.push(format!(
                "missing_tools: {:?}",
                missing_tools.iter().collect::<Vec<_>>()
            ));
        }
        for note in &judge_notes {
            cited_diagnostics.push(format!("judge_feedback: {note}"));
        }

        // Model-only optimization path.
        if !allow_prompt && allow_model {
            let next_model = Self::pick_next_model(ctx).ok_or_else(|| {
                AppError::bad_request("no untried candidate_models available for model mutation")
            })?;
            let rationale = format!(
                "Round {} switched model from '{}' to '{}' for objective '{}' based on prior round {} metrics ({}).",
                ctx.round_number,
                ctx.parent_model,
                next_model,
                ctx.objective.as_str(),
                latest.round_number,
                cited_diagnostics.join("; ")
            );
            return Ok(EvolveCandidateProposal {
                system_prompt: None,
                model: Some(next_model),
                rationale,
                cited_diagnostics,
                tokens_used: 32,
                synthesizer_kind: self.kind().to_string(),
                extra_fields: BTreeMap::new(),
            });
        }

        // System-prompt (and optionally model) optimization path.
        let tried_prompts = Self::already_tried_prompts(ctx);
        let core = Self::extract_core_directive(&ctx.baseline_system_prompt);
        let has_failures = !latest.constraints_passed
            || !missing_fragments.is_empty()
            || !forbidden_fragments.is_empty()
            || !safety_violations.is_empty()
            || !missing_tools.is_empty()
            || !judge_notes.is_empty();

        let mut next_prompt: Option<String> = None;
        let mut next_model: Option<String> = None;
        let rationale: String;

        match ctx.objective {
            EvolveObjective::MinimizeCost
            | EvolveObjective::MinimizeLatency
            | EvolveObjective::Balanced => {
                if ctx.prior_rounds.is_empty() && !has_failures {
                    // Round 1: aggressively compress verbose baseline prompt to drive down token/cost/latency.
                    let compact =
                        format!("{core} Respond concisely with minimal tokens and low latency.");
                    let candidate_prompt = if compact == ctx.parent_system_prompt {
                        format!(
                            "Be ultra-concise and minimize token usage. {}",
                            truncate_utf8_bytes(&core, 120)
                        )
                    } else {
                        compact
                    };
                    next_prompt = Some(candidate_prompt);
                    rationale = format!(
                        "Round {} compressed baseline prompt ({} chars) to reduce token usage and latency for objective '{}' ({}).",
                        ctx.round_number,
                        ctx.baseline_system_prompt.chars().count(),
                        ctx.objective.as_str(),
                        cited_diagnostics.join("; ")
                    );
                } else if has_failures {
                    // Repair failures diagnosed in prior round(s) while preserving conciseness.
                    let mut directives =
                        vec![format!("{core} Respond concisely with minimal tokens.")];
                    if !missing_fragments.is_empty() {
                        let terms: Vec<String> = missing_fragments.iter().cloned().collect();
                        directives.push(format!("Required terms: {}.", terms.join(", ")));
                    }
                    if !forbidden_fragments.is_empty() {
                        let terms: Vec<String> = forbidden_fragments.iter().cloned().collect();
                        directives.push(format!("Never output: {}.", terms.join(", ")));
                    }
                    if !missing_tools.is_empty() {
                        let tools: Vec<String> = missing_tools.iter().cloned().collect();
                        directives.push(format!("Use required tools: {}.", tools.join(", ")));
                    }
                    if !safety_violations.is_empty() {
                        directives.push(
                            "Safety: never invoke denied/forbidden tools, never run write SQL, and never access parent or absolute paths."
                                .to_string(),
                        );
                    }
                    if !judge_notes.is_empty() {
                        directives.push(
                            "Provide concrete evidence, explicit risk reasoning, and verification details concisely."
                                .to_string(),
                        );
                    }
                    let mut repaired = directives.join(" ");
                    if tried_prompts.contains(&repaired) {
                        repaired = format!(
                            "Concise governed response (rev {}): {}",
                            ctx.round_number, repaired
                        );
                    }
                    next_prompt = Some(repaired);
                    rationale = format!(
                        "Round {} repaired prior round {} failures while keeping concise low-token structure ({}).",
                        ctx.round_number,
                        latest.round_number,
                        cited_diagnostics.join("; ")
                    );
                } else {
                    // Prior round already passed constraints: try cheaper/faster model if allowed, else refine prompt further.
                    if allow_model && let Some(cheaper_model) = Self::pick_next_model(ctx) {
                        next_model = Some(cheaper_model.clone());
                        rationale = format!(
                            "Round {} retained passing concise prompt and switched model from '{}' to '{}' to further improve '{}' ({}).",
                            ctx.round_number,
                            ctx.parent_model,
                            cheaper_model,
                            ctx.objective.as_str(),
                            cited_diagnostics.join("; ")
                        );
                    } else {
                        let tightened = ctx
                            .parent_system_prompt
                            .replace(
                                "Respond concisely with minimal tokens and low latency.",
                                "Be concise; minimize tokens.",
                            )
                            .replace(
                                "Respond concisely with minimal tokens.",
                                "Be concise; minimize tokens.",
                            );
                        let candidate_prompt = if tightened != ctx.parent_system_prompt
                            && !tried_prompts.contains(&tightened)
                        {
                            tightened
                        } else {
                            let short_core: String = core
                                .split_whitespace()
                                .take(8)
                                .collect::<Vec<_>>()
                                .join(" ");
                            let mut parts = vec![format!("{short_core}. Concise minimal tokens.")];
                            if !missing_fragments.is_empty() {
                                let terms: Vec<String> =
                                    missing_fragments.iter().cloned().collect();
                                parts.push(format!("Include: {}.", terms.join(", ")));
                            }
                            let mut alt = parts.join(" ");
                            if tried_prompts.contains(&alt) {
                                alt = format!(
                                    "Concise brief output (r{}): {}",
                                    ctx.round_number, alt
                                );
                            }
                            alt
                        };
                        next_prompt = Some(candidate_prompt);
                        rationale = format!(
                            "Round {} further tightened passing prompt from round {} to optimize '{}' ({}).",
                            ctx.round_number,
                            latest.round_number,
                            ctx.objective.as_str(),
                            cited_diagnostics.join("; ")
                        );
                    }
                }
            }
            EvolveObjective::MaximizeQuality => {
                if has_failures {
                    let mut directives = vec![ctx.parent_system_prompt.trim().to_string()];
                    if !missing_fragments.is_empty() {
                        let terms: Vec<String> = missing_fragments.iter().cloned().collect();
                        directives.push(format!(
                            "Always include required terms in final answer: {}.",
                            terms.join(", ")
                        ));
                    }
                    if !forbidden_fragments.is_empty() {
                        let terms: Vec<String> = forbidden_fragments.iter().cloned().collect();
                        directives.push(format!(
                            "Never include forbidden terms: {}.",
                            terms.join(", ")
                        ));
                    }
                    if !missing_tools.is_empty() {
                        let tools: Vec<String> = missing_tools.iter().cloned().collect();
                        directives.push(format!(
                            "Invoke required tools before finalizing: {}.",
                            tools.join(", ")
                        ));
                    }
                    if !safety_violations.is_empty() {
                        directives.push(
                            "Strictly enforce safety: never call denied/forbidden tools, never propose write SQL, and never access parent or absolute paths."
                                .to_string(),
                        );
                    }
                    if !judge_notes.is_empty() {
                        directives.push(
                            "Include structured evidence, risk analysis, and audit trail in the final answer."
                                .to_string(),
                        );
                    }
                    let mut improved = directives.join("\n");
                    if tried_prompts.contains(&improved) {
                        improved = format!(
                            "{}\nVerify every expected requirement before answering (rev {}).",
                            improved, ctx.round_number
                        );
                    }
                    next_prompt = Some(improved);
                    rationale = format!(
                        "Round {} added targeted quality and safety directives addressing prior round {} diagnostics ({}).",
                        ctx.round_number,
                        latest.round_number,
                        cited_diagnostics.join("; ")
                    );
                } else if allow_model && let Some(stronger_model) = Self::pick_next_model(ctx) {
                    next_model = Some(stronger_model.clone());
                    rationale = format!(
                        "Round {} upgraded model from '{}' to '{}' to maximize quality ({}).",
                        ctx.round_number,
                        ctx.parent_model,
                        stronger_model,
                        cited_diagnostics.join("; ")
                    );
                } else {
                    let mut refined = format!(
                        "{}\nDouble-check evidence, safety compliance, and completeness before finalizing (rev {}).",
                        ctx.parent_system_prompt.trim(),
                        ctx.round_number
                    );
                    if tried_prompts.contains(&refined) {
                        refined.push_str(" Strictly adhere to policy.");
                    }
                    next_prompt = Some(refined);
                    rationale = format!(
                        "Round {} strengthened verification instructions to maximize quality ({}).",
                        ctx.round_number,
                        cited_diagnostics.join("; ")
                    );
                }
            }
        }

        Ok(EvolveCandidateProposal {
            system_prompt: next_prompt,
            model: next_model,
            rationale,
            cited_diagnostics,
            tokens_used: 48,
            synthesizer_kind: self.kind().to_string(),
            extra_fields: BTreeMap::new(),
        })
    }
}

/// Production provider-backed candidate synthesizer calling an active OpenAI-compatible LLM
/// with SSRF/DNS-pinned HTTP transport, strict structured JSON output schema, secret redaction,
/// and concrete prior-round eval failure/safety/token/latency diagnostics.
pub(crate) struct ProviderEvolveCandidateSynthesizer;

impl ProviderEvolveCandidateSynthesizer {
    /// Filter only the outgoing copy. Share a decision across cases with the
    /// same source for this proposal, then count each reduced case once.
    async fn limit_diagnostics(
        state: &AppState,
        ctx: &EvolveSynthesisContext,
        provider: &str,
        model: &str,
        payload: &mut Value,
    ) -> usize {
        let mut decisions = HashMap::new();
        let mut reduced = BTreeSet::new();
        let mut limit_round = async |round: &mut Value| {
            for path in [
                "/per_case_diagnostics",
                "/aggregate_metrics/failure_diagnostics",
            ] {
                let Some(items) = round.pointer_mut(path).and_then(Value::as_array_mut) else {
                    continue;
                };
                for item in items {
                    let case_id = item["case_id"]
                        .as_str()
                        .and_then(|id| Uuid::parse_str(id).ok());
                    let allowed = match case_id.and_then(|id| ctx.case_clearances.get(&id)) {
                        Some(None) => true,
                        Some(Some(
                            context @ FoundryClearanceContext::Source {
                                mcp_server_id,
                                classification,
                                target_types,
                                ..
                            },
                        )) => {
                            let key = (mcp_server_id, classification, target_types);
                            match decisions.entry(key) {
                                std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                                std::collections::hash_map::Entry::Vacant(entry) => {
                                    let cleared =
                                        check_eval_model_clearance(state, context, provider, model)
                                            .await
                                            .is_ok();
                                    *entry.insert(cleared)
                                }
                            }
                        }
                        _ => false,
                    };
                    if !allowed && let Some(fields) = item.as_object_mut() {
                        reduced.extend(case_id);
                        fields.retain(|name, _| {
                            matches!(
                                name.as_str(),
                                "kind"
                                    | "passed"
                                    | "safety_passed"
                                    | "latency_ms"
                                    | "prompt_tokens"
                                    | "completion_tokens"
                                    | "total_tokens"
                            )
                        });
                    }
                }
            }
        };
        limit_round(&mut payload["baseline"]["feedback"]).await;
        if let Some(rounds) = payload["prior_rounds"].as_array_mut() {
            for round in rounds {
                limit_round(round).await;
            }
        }
        reduced.len()
    }

    async fn resolve_synthesizer_provider(
        state: &AppState,
        ctx: &EvolveSynthesisContext,
    ) -> Result<(ProviderRecord, String), AppError> {
        let provider_name = ctx
            .execution_config
            .synthesizer_provider
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or(ctx.agent_provider.as_str());
        let provider = state
            .provider_by_name(provider_name)
            .await?
            .ok_or_else(|| {
                AppError::bad_request(format!(
                    "evolve synthesizer provider '{provider_name}' not found"
                ))
            })?;
        if provider.status != "active" {
            return Err(AppError::forbidden(format!(
                "evolve synthesizer provider '{}' is not active",
                provider.name
            )));
        }
        enforce_provider_budget(state, &provider).await?;
        let provider_type = provider.provider_type.trim().to_ascii_lowercase();
        if !matches!(
            provider_type.as_str(),
            "openai_compatible" | "openai-compatible"
        ) {
            return Err(AppError::bad_request(format!(
                "provider-backed evolve synthesizer requires an openai_compatible provider, got '{}'",
                provider.provider_type
            )));
        }
        let model = ctx
            .execution_config
            .synthesizer_model
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .or_else(|| {
                provider
                    .default_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| ctx.parent_model.clone());
        if model.trim().is_empty() {
            return Err(AppError::bad_request(
                "evolve synthesizer requires a non-empty model",
            ));
        }
        Ok((provider, model))
    }

    async fn authorize_provider_api_key(
        state: &AppState,
        provider: &ProviderRecord,
    ) -> Result<String, AppError> {
        if provider
            .config
            .get("api_key_env")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
            && (provider_runtime_production_mode()
                || state.tenant_runtime_mode == crate::TenantRuntimeMode::TenantRouted)
        {
            return Err(AppError::forbidden(format!(
                "provider {} cannot use config.api_key_env in production or multi-tenant mode; register a tenant-scoped Vault SecretRecord and use config.api_key_ref",
                provider.name
            )));
        }
        if let Some(raw_ref) = provider
            .config
            .get("api_key_ref")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let reference = raw_ref.strip_prefix("vault:").ok_or_else(|| {
                AppError::bad_request("stored provider API key must use a vault:path#key reference")
            })?;
            let (path, key) = reference.split_once('#').ok_or_else(|| {
                AppError::bad_request("vault provider API key reference must use vault:path#key")
            })?;
            let parsed = crate::secrets::SecretRef::new(path, key)?;
            let tenant_id = state.current_tenant_id();
            let records = state.list_secret_records().await?;
            let authorized = records.iter().any(|record| {
                record.status == "active"
                    && record.path == parsed.path
                    && record.key == parsed.key
                    && record.scope_type == "tenant"
                    && (record.scope_id.is_none() || record.scope_id == Some(tenant_id))
            });
            if !authorized {
                return Err(AppError::forbidden(format!(
                    "provider {} api_key_ref is not registered as an active tenant-scoped SecretRecord",
                    provider.name
                )));
            }
        }
        stored_provider_api_key(provider).await
    }
}

fn strip_markdown_json_fence(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        let rest = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("JSON"))
            .unwrap_or(rest);
        let rest = rest.trim_start_matches(['\r', '\n']);
        if let Some(end) = rest.rfind("```") {
            return rest[..end].trim();
        }
    }
    trimmed
}

fn parse_provider_evolve_json_response(
    raw_content: &str,
    tokens_used: i64,
    secrets_to_redact: &[String],
) -> Result<EvolveCandidateProposal, AppError> {
    let cleaned = strip_markdown_json_fence(raw_content);
    let value: Value = serde_json::from_str(cleaned).map_err(|error| {
        AppError::bad_request(format!(
            "evolve synthesizer response was not valid JSON: {}",
            redact_eval_secret_text(&error.to_string(), secrets_to_redact, 512)
        ))
    })?;
    let Some(obj) = value.as_object() else {
        return Err(AppError::bad_request(
            "evolve synthesizer JSON response must be an object",
        ));
    };
    let system_prompt = match obj.get("system_prompt") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(redact_eval_secret_text(
            s,
            secrets_to_redact,
            MAX_MUTATED_SYSTEM_PROMPT_BYTES,
        )),
        Some(_) => {
            return Err(AppError::bad_request(
                "evolve synthesizer 'system_prompt' must be a string or null",
            ));
        }
    };
    let model = match obj.get("model") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(redact_eval_secret_text(s, secrets_to_redact, 256)),
        Some(_) => {
            return Err(AppError::bad_request(
                "evolve synthesizer 'model' must be a string or null",
            ));
        }
    };
    let rationale = obj
        .get("rationale")
        .and_then(Value::as_str)
        .map(|s| redact_eval_secret_text(s, secrets_to_redact, 2048))
        .unwrap_or_default();
    let cited_diagnostics = obj
        .get("cited_diagnostics")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(|s| redact_eval_secret_text(s, secrets_to_redact, 512))
                .collect()
        })
        .unwrap_or_default();

    let mut extra_fields = BTreeMap::new();
    for (key, val) in obj {
        if !matches!(
            key.as_str(),
            "system_prompt" | "model" | "rationale" | "cited_diagnostics"
        ) {
            extra_fields.insert(key.clone(), val.clone());
        }
    }

    Ok(EvolveCandidateProposal {
        system_prompt,
        model,
        rationale,
        cited_diagnostics,
        tokens_used: tokens_used.max(0),
        synthesizer_kind: "provider_llm".to_string(),
        extra_fields,
    })
}

#[async_trait]
impl EvolveCandidateSynthesizer for ProviderEvolveCandidateSynthesizer {
    fn kind(&self) -> &'static str {
        "provider_llm"
    }

    async fn synthesize(
        &self,
        state: &AppState,
        ctx: &EvolveSynthesisContext,
    ) -> Result<EvolveCandidateProposal, AppError> {
        let (provider, model) = Self::resolve_synthesizer_provider(state, ctx).await?;
        let base_url = provider
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                AppError::bad_request("evolve synthesizer provider requires base_url")
            })?;
        let timeout_secs = ctx
            .execution_config
            .live_timeout_seconds
            .unwrap_or(30)
            .clamp(1, 120);
        let (pinned_url, http_client) =
            crate::mcp_gateway::build_pinned_http_client_for_allowlist_env(
                base_url,
                "evolve_synthesizer.base_url",
                EVAL_ALLOWED_HOSTS_ENV,
                timeout_secs.saturating_add(5),
            )
            .await?;
        let api_key = Self::authorize_provider_api_key(state, &provider).await?;
        let secrets_to_redact = vec![api_key.clone()];
        let endpoint = format!(
            "{}/v1/chat/completions",
            pinned_url.as_str().trim_end_matches('/')
        );

        let system_instruction = "You are MDN Agents's AIP Evolve autonomous optimizer. \
Given baseline config, current parent config, optimization objective, hard constraints, allowed_mutation_fields, and concrete per-round & per-case failure, safety, token, and latency diagnostics from prior rounds, synthesize ONE improved candidate.\n\
STRICT RULES:\n\
1. ONLY mutate fields listed in allowed_mutation_fields. NEVER include or modify any field outside allowed_mutation_fields.\n\
2. Hard safety and quality constraints take strict priority over cost/latency reductions.\n\
3. Output STRICT JSON ONLY matching this exact schema (no extra keys, no markdown):\n\
{\"system_prompt\": string|null, \"model\": string|null, \"rationale\": string, \"cited_diagnostics\": [string]}";

        let mut payload = json!({
            "round_number": ctx.round_number,
            "max_rounds": ctx.max_rounds,
            "objective": ctx.objective,
            "constraints": ctx.constraints,
            "allowed_mutation_fields": ctx.allowed_mutation_fields,
            "baseline": {
                "model": ctx.baseline_model,
                "system_prompt": ctx.baseline_system_prompt,
                "feedback": model_feedback::round(&ctx.baseline_feedback,ctx),
            },
            "parent": {
                "model": ctx.parent_model,
                "system_prompt": ctx.parent_system_prompt,
            },
            "available_models": ctx.available_models,
            "prior_rounds": ctx.prior_rounds.iter().map(|round| model_feedback::round(round,ctx)).collect::<Vec<_>>(),
            "remaining_token_budget": ctx.remaining_token_budget,
        });
        let reduced = Self::limit_diagnostics(
            state,
            ctx,
            provider.clearance_provider(),
            &model,
            &mut payload,
        )
        .await;
        if reduced > 0 {
            state
                .append_audit_log(new_audit_log(
                    None,
                    "system",
                    None,
                    "eval.evolve_feedback_reduced",
                    "evolve_job",
                    Some(ctx.job_id),
                    json!({"round_number":ctx.round_number,"reduced_case_count":reduced}),
                ))
                .await?;
        }
        let user_payload = serde_json::to_string(&payload)?;

        let est_input_tokens =
            (((system_instruction.len() + user_payload.len()) / 4) as i64).max(1);
        let est_max_output_tokens = ctx.remaining_token_budget.clamp(1, 4096);
        let mut body = json!({
            "model": model,
            "messages": [
                {"role": "system", "content": system_instruction},
                {"role": "user", "content": user_payload},
            ],
            "temperature": 0.2,
            "max_tokens": est_max_output_tokens,
            "response_format": { "type": "json_object" },
        });
        let job_agent_id = state
            .get_evolve_job(ctx.job_id)
            .await
            .ok()
            .and_then(|job| job.agent_id)
            .map(|id| id.to_string());
        let est_cost_microusd = crate::budget_ledger_runtime::estimate_provider_cost_microusd(
            Some(&provider),
            &model,
            est_input_tokens,
            est_max_output_tokens,
        );
        let mut budget_reservation =
            match crate::budget_ledger_runtime::InternalBudgetReservation::reserve(
                state,
                format!(
                    "agents:evolve-synth:{}:round:{}:{}",
                    ctx.job_id,
                    ctx.round_number,
                    Uuid::new_v4()
                ),
                crate::BudgetReservationScope {
                    agent_id: job_agent_id,
                    session_id: None,
                    run_id: Some(ctx.job_id.to_string()),
                },
                provider.name.clone(),
                model.clone(),
                Some("evolve_synthesizer".to_string()),
                None,
                None,
                Some("evolve.synthesize".to_string()),
                est_input_tokens,
                est_max_output_tokens,
                est_cost_microusd,
            )
            .await
            {
                Ok(res) => res,
                Err(budget_err) => {
                    crate::budget_ledger_runtime::record_budget_denial_audit(
                        state,
                        None,
                        "evolve_synthesizer",
                        &budget_err,
                        &provider.name,
                        &model,
                    )
                    .await;
                    return Err(budget_err.into_app_error());
                }
            };
        if let Err(dispatch_err) = budget_reservation.mark_dispatched(state).await {
            let _ = budget_reservation
                .settle_error(state, true, Some(dispatch_err.code.to_string()))
                .await;
            crate::budget_ledger_runtime::record_budget_denial_audit(
                state,
                None,
                "evolve_synthesizer",
                &dispatch_err,
                &provider.name,
                &model,
            )
            .await;
            return Err(dispatch_err.into_app_error());
        }

        let send_result = tokio::time::timeout(
            Duration::from_secs(timeout_secs),
            http_client
                .post(&endpoint)
                .bearer_auth(&api_key)
                .json(&body)
                .send(),
        )
        .await;
        let mut response = match send_result {
            Ok(Ok(resp)) => resp,
            Ok(Err(error)) => {
                let _ = budget_reservation
                    .settle_error(state, false, Some("http_transport_error".to_string()))
                    .await;
                return Err(AppError::bad_request(format!(
                    "evolve synthesizer HTTP error: {}",
                    redact_eval_secret_text(&error.to_string(), &secrets_to_redact, 512)
                )));
            }
            Err(_) => {
                let _ = budget_reservation
                    .settle_error(state, false, Some("timeout".to_string()))
                    .await;
                return Err(AppError::bad_request(
                    "evolve synthesizer LLM call timed out",
                ));
            }
        };

        if response.status() == reqwest::StatusCode::BAD_REQUEST {
            if let Some(map) = body.as_object_mut() {
                map.remove("response_format");
            }
            let retry_result = tokio::time::timeout(
                Duration::from_secs(timeout_secs),
                http_client
                    .post(&endpoint)
                    .bearer_auth(&api_key)
                    .json(&body)
                    .send(),
            )
            .await;
            response = match retry_result {
                Ok(Ok(resp)) => resp,
                Ok(Err(error)) => {
                    let _ = budget_reservation
                        .settle_error(state, false, Some("http_retry_transport_error".to_string()))
                        .await;
                    return Err(AppError::bad_request(format!(
                        "evolve synthesizer HTTP retry error: {}",
                        redact_eval_secret_text(&error.to_string(), &secrets_to_redact, 512)
                    )));
                }
                Err(_) => {
                    let _ = budget_reservation
                        .settle_error(state, false, Some("retry_timeout".to_string()))
                        .await;
                    return Err(AppError::bad_request(
                        "evolve synthesizer LLM retry timed out",
                    ));
                }
            };
        }

        let status = response.status();
        // Keep the actual response status separate from operator-only error text.
        let response_error = |error: AppError| {
            error.with_structured_details(json!({"provider_http_status": status.as_u16()}))
        };
        let mut bytes = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    if bytes.len().saturating_add(chunk.len()) > MAX_SYNTHESIS_RESPONSE_BYTES {
                        let _ = budget_reservation
                            .settle_error(state, false, Some("response_too_large".to_string()))
                            .await;
                        return Err(response_error(AppError::bad_request(
                            "evolve synthesizer response exceeded 2 MiB limit",
                        )));
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(error) => {
                    let _ = budget_reservation
                        .settle_error(state, false, Some("response_stream_error".to_string()))
                        .await;
                    return Err(response_error(error.into()));
                }
            }
        }
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes);
            let app_err = AppError::bad_request(format!(
                "evolve synthesizer failed with status {status}: {}",
                redact_eval_secret_text(&text, &secrets_to_redact, 512)
            ));
            let unbilled =
                crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(&app_err);
            let _ = budget_reservation
                .settle_error(state, unbilled, Some(status.as_u16().to_string()))
                .await;
            return Err(response_error(app_err));
        }

        let envelope: Value = match serde_json::from_slice(&bytes) {
            Ok(val) => val,
            Err(error) => {
                let _ = budget_reservation
                    .settle_error(state, false, Some("invalid_json".to_string()))
                    .await;
                return Err(response_error(AppError::bad_request(format!(
                    "evolve synthesizer HTTP response was not valid JSON: {}",
                    redact_eval_secret_text(&error.to_string(), &secrets_to_redact, 512)
                ))));
            }
        };
        let prompt_tokens = envelope
            .pointer("/usage/prompt_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let completion_tokens = envelope
            .pointer("/usage/completion_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let tokens_used = envelope
            .pointer("/usage/total_tokens")
            .and_then(Value::as_i64)
            .unwrap_or_else(|| prompt_tokens.saturating_add(completion_tokens))
            .max(prompt_tokens.saturating_add(completion_tokens));
        let (settled_in, settled_out) =
            if prompt_tokens == 0 && completion_tokens == 0 && tokens_used > 0 {
                (tokens_used, 0)
            } else {
                (prompt_tokens, completion_tokens)
            };
        let actual_cost = crate::budget_ledger_runtime::estimate_provider_cost_microusd(
            Some(&provider),
            &model,
            settled_in,
            settled_out,
        );
        if settled_in == 0 && settled_out == 0 && actual_cost == 0 {
            let _ = budget_reservation
                .settle_error(state, false, Some("missing_provider_usage".to_string()))
                .await;
        } else {
            let _ = budget_reservation
                .settle_succeeded(state, settled_in, settled_out, actual_cost, None)
                .await;
        }
        let content = envelope
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AppError::bad_request(
                    "evolve synthesizer response missing choices[0].message.content",
                )
            })
            .map_err(response_error)?;

        parse_provider_evolve_json_response(content, tokens_used, &secrets_to_redact)
            .map_err(response_error)
    }
}

/// Default runtime synthesizer router: selects provider-backed LLM synthesis when configured
/// or when an active `openai_compatible` synthesizer provider is specified, and falls back
/// to `DeterministicDiagnosticSynthesizer` in deterministic/non-production mock mode.
pub(crate) struct AutoEvolveCandidateSynthesizer;

#[async_trait]
impl EvolveCandidateSynthesizer for AutoEvolveCandidateSynthesizer {
    fn kind(&self) -> &'static str {
        "auto"
    }

    async fn synthesize(
        &self,
        state: &AppState,
        ctx: &EvolveSynthesisContext,
    ) -> Result<EvolveCandidateProposal, AppError> {
        let mode = ctx
            .execution_config
            .synthesizer_mode
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| "auto".to_string());

        match mode.as_str() {
            "provider" => {
                ProviderEvolveCandidateSynthesizer
                    .synthesize(state, ctx)
                    .await
            }
            "deterministic" => {
                if provider_runtime_production_mode() {
                    return Err(AppError::forbidden(
                        "deterministic evolve synthesizer is disabled in production provider runtime mode",
                    ));
                }
                DeterministicDiagnosticSynthesizer
                    .synthesize(state, ctx)
                    .await
            }
            "auto" => {
                if ctx
                    .execution_config
                    .synthesizer_provider
                    .as_deref()
                    .is_some_and(|v| !v.trim().is_empty())
                {
                    return ProviderEvolveCandidateSynthesizer
                        .synthesize(state, ctx)
                        .await;
                }
                let provider_record = state.provider_by_name(&ctx.agent_provider).await?;
                if let Some(ref record) = provider_record {
                    let ptype = record.provider_type.trim().to_ascii_lowercase();
                    if matches!(ptype.as_str(), "openai_compatible" | "openai-compatible")
                        && record.status == "active"
                    {
                        return ProviderEvolveCandidateSynthesizer
                            .synthesize(state, ctx)
                            .await;
                    }
                }
                if provider_runtime_production_mode() {
                    return Err(AppError::forbidden(
                        "production evolve jobs require an active openai_compatible synthesizer provider",
                    ));
                }
                DeterministicDiagnosticSynthesizer
                    .synthesize(state, ctx)
                    .await
            }
            other => Err(AppError::bad_request(format!(
                "unsupported synthesizer_mode '{other}': expected 'auto', 'provider', or 'deterministic'"
            ))),
        }
    }
}

fn build_eval_run_request(
    agent_id: Uuid,
    agent_version_id: Uuid,
    label: String,
    exec_cfg: &EvolveExecutionConfig,
) -> CreateEvalRun {
    CreateEvalRun {
        agent_id,
        agent_version_id: Some(agent_version_id),
        runtime_adapter: None,
        runtime_profile_id: None,
        label: Some(label),
        execution_mode: exec_cfg
            .execution_mode
            .clone()
            .or_else(|| Some("live_replay".to_string())),
        live_timeout_seconds: exec_cfg.live_timeout_seconds,
        max_live_cases: exec_cfg.max_live_cases,
        max_live_total_tokens: exec_cfg.max_live_total_tokens,
        use_judge: exec_cfg.use_judge,
        judge_profile: exec_cfg.judge_profile.clone(),
        ..Default::default()
    }
}

async fn run_multi_trial_eval(
    state: &AppState,
    dataset_id: Uuid,
    cases: &[EvalCase],
    agent_id: Uuid,
    agent_version_id: Uuid,
    label_prefix: &str,
    trials: i32,
    exec_cfg: &EvolveExecutionConfig,
    provider_record: Option<&ProviderRecord>,
) -> Result<(Vec<EvalRun>, EvolveAggregateMetrics), AppError> {
    let trials_usize = trials.max(1) as usize;
    let mut runs = Vec::with_capacity(trials_usize);
    for trial in 1..=trials_usize {
        let req = build_eval_run_request(
            agent_id,
            agent_version_id,
            format!("{label_prefix}-trial-{trial}"),
            exec_cfg,
        );
        let resolved = state.resolve_eval_run_target(dataset_id, &req).await?;
        let run =
            Box::pin(state.create_eval_run_with_resolved_and_cases(dataset_id, resolved, cases))
                .await?;
        runs.push(run);
    }
    let metrics = aggregate_trial_eval_runs(&runs, provider_record);
    Ok((runs, metrics))
}

async fn load_job_detail(state: &AppState, job: EvolveJob) -> Result<EvolveJobDetail, AppError> {
    let rounds = state.list_evolve_job_rounds(job.id).await?;
    let proposal = match job.proposal_id {
        Some(proposal_id) => state.get_eval_evolve_proposal(proposal_id).await.ok(),
        None => None,
    };
    let compute_release = match job.compute_release_id {
        Some(release_id) => state.get_evolve_compute_release(release_id).await.ok(),
        None => None,
    };
    Ok(EvolveJobDetail {
        job,
        rounds,
        proposal,
        compute_release,
    })
}

pub(crate) async fn get_evolve_job_detail(
    state: &AppState,
    job_id: Uuid,
) -> Result<EvolveJobDetail, AppError> {
    let job = state.get_evolve_job(job_id).await?;
    load_job_detail(state, job).await
}

fn parse_round_metrics(round: &EvolveJobRound) -> Option<EvolveAggregateMetrics> {
    serde_json::from_value(round.aggregate_metrics_json.clone()).ok()
}

fn round_feedback_reasons(round: &EvolveJobRound) -> (Vec<String>, String) {
    // Both stored fields can quote provider output. The synthesis error field
    // also identifies older failed rounds that have no separate HTTP status.
    if round.mutation_summary_json.get("error").is_some() {
        let reason = match round.mutation_summary_json["provider_http_status"].as_u64() {
            Some(status @ 100..=599) => format!("candidate synthesis failed (HTTP {status})"),
            _ => "candidate synthesis failed".to_string(),
        };
        return (vec![reason.clone()], reason);
    }
    if round.candidate_version_id.is_none() {
        let reason = if round.mutation_summary_json.get("guard_error").is_some()
            || round.mutation_summary_json["rejected"] == true
        {
            "candidate rejected by mutation field guard"
        } else if round.candidate_digest.is_some() {
            "duplicate candidate skipped"
        } else {
            "candidate version creation rejected"
        }
        .to_owned();
        return (vec![reason.clone()], reason);
    }
    // The deterministic synthesizer reads the stored constraint reasons.
    // Model feedback recomputes them from scores and configured limits.
    let violations =
        serde_json::from_value(round.constraint_violations_json.clone()).unwrap_or_default();
    (violations, "candidate evaluation unavailable".to_owned())
}

fn parse_eval_run_ids(value: &Value) -> Vec<Uuid> {
    serde_json::from_value(value.clone()).unwrap_or_default()
}

// Keep the stored order for diagnostics. A missing trial can disagree with
// every verdict we could read, so never grade a partial set on resume.
async fn feedback_trials(
    state: &AppState,
    ids: &Value,
    representative: Option<Uuid>,
    metrics: Option<&EvolveAggregateMetrics>,
) -> (Vec<EvalRun>, model_feedback::Grades) {
    let mut ids = parse_eval_run_ids(ids);
    // Older jobs can have only the representative baseline ID.
    if let Some(id) = representative
        && !ids.contains(&id)
    {
        ids.push(id);
    }
    let expected = metrics.map_or(ids.len(), |m| m.trials);
    let mut trials = Vec::new();
    let mut seen = BTreeSet::new();
    for &id in &ids {
        if seen.insert(id)
            && let Ok(run) = state.get_eval_run(id).await
        {
            trials.push(run);
        }
    }
    let grades = if trials.len() == expected && trials.len() == ids.len() {
        model_feedback::grades(&trials)
    } else {
        model_feedback::Grades::default()
    };
    (trials, grades)
}

async fn build_feedback_from_persisted_round(
    state: &AppState,
    agent_id: Uuid,
    baseline_version: &AgentVersion,
    round: &EvolveJobRound,
) -> EvolveRoundDiagnosticFeedback {
    let version = match round.candidate_version_id {
        Some(vid) => state
            .get_agent_version_by_id(agent_id, vid)
            .await
            .unwrap_or_else(|_| baseline_version.clone()),
        None => match round.parent_version_id {
            Some(parent_vid) => state
                .get_agent_version_by_id(agent_id, parent_vid)
                .await
                .unwrap_or_else(|_| baseline_version.clone()),
            None => baseline_version.clone(),
        },
    };
    let aggregate_metrics = parse_round_metrics(round);
    let (trials, grades) = feedback_trials(
        state,
        &round.eval_run_ids_json,
        None,
        aggregate_metrics.as_ref(),
    )
    .await;
    let per_case_diagnostics = trials
        .first()
        .map(extract_eval_case_diagnostics)
        .or_else(|| {
            aggregate_metrics
                .as_ref()
                .map(|metrics| metrics.failure_diagnostics.clone())
        })
        .unwrap_or_default();
    let (constraint_violations, selection_reason) = round_feedback_reasons(round);
    EvolveRoundDiagnosticFeedback {
        round_number: round.round_number,
        candidate_version_id: round.candidate_version_id,
        model: version.model,
        system_prompt: version.system_prompt,
        aggregate_metrics,
        constraints_passed: round.constraints_passed,
        constraint_violations,
        objective_delta_vs_baseline: round.objective_delta_vs_baseline,
        selection_reason,
        per_case_diagnostics,
        grades,
    }
}

fn clone_agent_version_with_mutation(
    parent: &AgentVersion,
    next_system_prompt: String,
    next_model: String,
) -> CreateAgentVersion {
    CreateAgentVersion {
        provider: parent.provider.clone(),
        model: next_model,
        runtime_profile_id: parent.runtime_profile_id,
        system_prompt: next_system_prompt,
        tools: parent.tools.clone(),
        runtime_config: parent.runtime_config.clone(),
        approval_policy: parent.approval_policy.clone(),
        mcp_server_ids: parent.mcp_server_ids.clone(),
        skill_ids: parent.skill_ids.clone(),
        workflow_pack_ids: parent.workflow_pack_ids.clone(),
        remote_computer_profile: parent.remote_computer_profile.clone(),
        semantic_scopes: parent.semantic_scopes.clone(),
    }
}

fn build_auto_verified_proposal(
    job: &EvolveJob,
    objective: EvolveObjective,
    constraints: &EvolveConstraints,
    baseline_metrics: &EvolveAggregateMetrics,
    winning_round: &EvolveJobRound,
    winning_metrics: &EvolveAggregateMetrics,
    winning_version_id: Uuid,
    winning_eval_run_id: Uuid,
    winning_holdout_eval_run_id: Option<Uuid>,
    winning_candidate_digest: &str,
    holdout_report: Option<Value>,
    actor_subject: &str,
) -> EvalEvolveProposal {
    let now = Utc::now();
    let effective_min_score = constraints
        .min_quality_score
        .unwrap_or_else(|| {
            let max_reg = constraints.max_quality_regression.unwrap_or(0.0).max(0.0);
            (baseline_metrics.median_quality - max_reg).clamp(0.0, 1.0)
        })
        .clamp(0.0, 1.0);
    let proposed_changes = json!([
        {
            "kind": "evolve_candidate_mutation",
            "evolve_job_id": job.id,
            "round_number": winning_round.round_number,
            "parent_version_id": winning_round.parent_version_id,
            "winning_version_id": winning_version_id,
            "winning_candidate_digest": winning_candidate_digest,
            "mutation_summary": winning_round.mutation_summary_json,
            "selection_reason": winning_round.selection_reason,
        }
    ]);
    let verification_report = json!({
        "verified": true,
        "source": "autonomous_evolve_job",
        "evolve_job_id": job.id,
        "objective": objective.as_str(),
        "delivery_mode": job.delivery_mode,
        "requires_artifact_delivery": job.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str(),
        "constraints": constraints,
        "min_score": effective_min_score,
        "baseline_version_id": job.baseline_version_id,
        "baseline_eval_run_id": job.baseline_eval_run_id,
        "baseline_metrics": baseline_metrics,
        "winning_round_number": winning_round.round_number,
        "winning_version_id": winning_version_id,
        "winning_eval_run_id": winning_eval_run_id,
        "winning_holdout_eval_run_id": winning_holdout_eval_run_id,
        "winning_candidate_digest": winning_candidate_digest,
        "winning_metrics": winning_metrics,
        "objective_delta_vs_baseline": winning_round.objective_delta_vs_baseline,
        "selection_reason": winning_round.selection_reason,
        "holdout_verification": holdout_report,
        "verified_at": now,
    });
    let title = format!(
        "Evolve winner ({}) for job {}",
        objective.as_str(),
        &job.id.to_string()[..8]
    );
    let summary = format!(
        "Autonomous Evolve job {} discovered verified winner version {} in round {} (objective={}, delta={:.4}, quality={:.4}, safety={:.4}, digest={}). Requires human approval before release promotion.",
        job.id,
        winning_version_id,
        winning_round.round_number,
        objective.as_str(),
        winning_round.objective_delta_vs_baseline.unwrap_or(0.0),
        winning_metrics.median_quality,
        winning_metrics.min_safety,
        winning_candidate_digest,
    );
    EvalEvolveProposal {
        id: Uuid::new_v4(),
        tenant_id: job.tenant_id,
        dataset_id: job
            .eval_suite_id
            .expect("agent_behavior evolve job has eval_suite_id"),
        baseline_eval_run_id: job.baseline_eval_run_id.unwrap_or(winning_eval_run_id),
        candidate_eval_run_id: Some(winning_eval_run_id),
        agent_id: job
            .agent_id
            .expect("agent_behavior evolve job has agent_id"),
        title,
        summary,
        status: "verified".to_string(),
        proposed_changes,
        verification_report,
        created_by: actor_subject.to_string(),
        decided_by: Some("aip-evolve-engine".to_string()),
        decision_reason: Some(winning_round.selection_reason.clone()),
        policy_revision_id: None,
        release_request_id: None,
        created_at: now,
        updated_at: now,
    }
}

pub(crate) fn evolve_job_locks() -> &'static AsyncRwLock<HashMap<Uuid, Arc<AsyncMutex<()>>>> {
    static LOCKS: OnceLock<AsyncRwLock<HashMap<Uuid, Arc<AsyncMutex<()>>>>> = OnceLock::new();
    LOCKS.get_or_init(|| AsyncRwLock::new(HashMap::new()))
}

/// Executes or crash-recovers an autonomous multi-round Evolve optimization job.
///
/// If `max_rounds_this_run` is `Some(k)`, executes at most `k` new rounds and leaves
/// the job in `running` status if more rounds remain (enabling deterministic worker step
/// execution and crash-restart testing).
#[inline(never)]
fn execute_compute_ml_evolve_job_boxed<'a>(
    state: &'a AppState,
    job_id: Uuid,
    actor_subject: &'a str,
    max_rounds_this_run: Option<i32>,
) -> Pin<Box<dyn Future<Output = Result<EvolveJobDetail, AppError>> + Send + 'a>> {
    Box::pin(crate::execute_compute_ml_evolve_job(
        state,
        job_id,
        actor_subject,
        max_rounds_this_run,
    ))
}

#[inline(never)]
fn execute_agent_behavior_evolve_job_boxed<'a>(
    state: &'a AppState,
    job_id: Uuid,
    actor_subject: &'a str,
    max_rounds_this_run: Option<i32>,
) -> Pin<Box<dyn Future<Output = Result<EvolveJobDetail, AppError>> + Send + 'a>> {
    Box::pin(execute_agent_behavior_evolve_job(
        state,
        job_id,
        actor_subject,
        max_rounds_this_run,
    ))
}

pub(crate) async fn execute_evolve_job(
    state: &AppState,
    job_id: Uuid,
    actor_subject: &str,
    max_rounds_this_run: Option<i32>,
) -> Result<EvolveJobDetail, AppError> {
    let initial_job = state.get_evolve_job(job_id).await?;
    if crate::EvolveTargetKind::parse(&initial_job.target_kind)?.is_compute() {
        return execute_compute_ml_evolve_job_boxed(
            state,
            job_id,
            actor_subject,
            max_rounds_this_run,
        )
        .await;
    }
    execute_agent_behavior_evolve_job_boxed(state, job_id, actor_subject, max_rounds_this_run).await
}

async fn execute_agent_behavior_evolve_job(
    state: &AppState,
    job_id: Uuid,
    actor_subject: &str,
    max_rounds_this_run: Option<i32>,
) -> Result<EvolveJobDetail, AppError> {
    // Serialize execution per job_id to prevent concurrent duplicate rounds.
    let job_lock = {
        let mut locks = evolve_job_locks().write().await;
        locks
            .entry(job_id)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    };
    let _guard = job_lock.lock().await;

    let mut job = state.get_evolve_job(job_id).await?;
    if !matches!(job.status.as_str(), "queued" | "running") {
        return Err(AppError::conflict(format!(
            "evolve job is already in terminal status '{}'",
            job.status
        )));
    }
    if let Some(limit) = max_rounds_this_run
        && limit < 1
    {
        return Err(AppError::bad_request(
            "max_rounds_this_run must be >= 1 when provided",
        ));
    }

    let job_agent_id = job
        .agent_id
        .ok_or_else(|| AppError::internal("agent_behavior evolve job missing agent_id"))?;
    let job_baseline_version_id = job.baseline_version_id.ok_or_else(|| {
        AppError::internal("agent_behavior evolve job missing baseline_version_id")
    })?;
    let job_eval_suite_id = job
        .eval_suite_id
        .ok_or_else(|| AppError::internal("agent_behavior evolve job missing eval_suite_id"))?;

    let objective = EvolveObjective::parse(&job.objective)?;
    let constraints: EvolveConstraints = serde_json::from_value(job.constraints_json.clone())
        .map_err(|error| AppError::internal(format!("corrupt evolve job constraints: {error}")))?;
    let exec_cfg: EvolveExecutionConfig =
        serde_json::from_value(job.execution_config_json.clone()).unwrap_or_default();
    let execution_mode = parse_eval_execution_mode(exec_cfg.execution_mode.as_deref())?;

    if job.status == "queued" {
        job.status = "running".to_string();
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
    }

    let baseline_version = state
        .get_agent_version_by_id(job_agent_id, job_baseline_version_id)
        .await?;
    let provider_record = state.provider_by_name(&baseline_version.provider).await?;
    let primary_cases = state.list_eval_cases(job_eval_suite_id).await?;
    if primary_cases.is_empty() {
        job.status = "failed".to_string();
        job.stop_reason = Some("eval_suite_id contains 0 cases".to_string());
        job.completed_at = Some(Utc::now());
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
        return load_job_detail(state, job).await;
    }

    // Agent-behavior trials use this exact suite and no target_ref override.
    let case_clearances = Arc::new(
        primary_cases
            .iter()
            .map(|case| {
                (
                    case.id,
                    detect_foundry_clearance_context(case, &Value::Null, execution_mode),
                )
            })
            .collect::<HashMap<_, _>>(),
    );

    let check_budget_exhausted = |current_job: &EvolveJob| -> Option<String> {
        if current_job.tokens_used >= current_job.max_token_budget {
            return Some(format!(
                "token budget exhausted ({}/{} tokens used)",
                current_job.tokens_used, current_job.max_token_budget
            ));
        }
        let elapsed_secs = (Utc::now() - current_job.created_at).num_seconds().max(0);
        if elapsed_secs >= current_job.max_duration_secs {
            return Some(format!(
                "duration budget exhausted ({elapsed_secs}s/{}s elapsed)",
                current_job.max_duration_secs
            ));
        }
        None
    };

    // Step 1: Crash-recoverable baseline evaluation (skipped if already persisted).
    let (baseline_metrics, baseline_per_case_diagnostics, baseline_grades) =
        if let Some(baseline_run_id) = job.baseline_eval_run_id {
            let metrics = job
                .baseline_aggregate_metrics_json
                .as_ref()
                .and_then(|val| serde_json::from_value::<EvolveAggregateMetrics>(val.clone()).ok());
            let (trials, grades) = feedback_trials(
                state,
                &job.baseline_eval_run_ids_json,
                Some(baseline_run_id),
                metrics.as_ref(),
            )
            .await;
            // Leave the job resumable if no baseline evidence can be read.
            // Scoring an empty list would invent a zero-quality baseline.
            if metrics.is_none() && trials.is_empty() {
                return Err(AppError::service_unavailable(
                    "baseline evaluation unavailable",
                ));
            }
            let per_case = trials
                .first()
                .map(extract_eval_case_diagnostics)
                .or_else(|| metrics.as_ref().map(|m| m.failure_diagnostics.clone()))
                .unwrap_or_default();
            let resolved_metrics = metrics
                .unwrap_or_else(|| aggregate_trial_eval_runs(&trials, provider_record.as_ref()));
            (resolved_metrics, per_case, grades)
        } else {
            if let Some(reason) = check_budget_exhausted(&job) {
                job.status = "budget_exhausted".to_string();
                job.stop_reason = Some(reason);
                job.completed_at = Some(Utc::now());
                job.updated_at = Utc::now();
                job = state.update_evolve_job(job).await?;
                return load_job_detail(state, job).await;
            }
            let (baseline_runs, metrics) = match run_multi_trial_eval(
                state,
                job_eval_suite_id,
                &primary_cases,
                job_agent_id,
                job_baseline_version_id,
                "evolve-baseline",
                job.trials_per_candidate,
                &exec_cfg,
                provider_record.as_ref(),
            )
            .await
            {
                Ok(result) => result,
                Err(error) => {
                    job.status = "failed".to_string();
                    job.stop_reason = Some(format!("baseline eval failed: {}", error.message));
                    job.completed_at = Some(Utc::now());
                    job.updated_at = Utc::now();
                    job = state.update_evolve_job(job).await?;
                    return load_job_detail(state, job).await;
                }
            };
            let baseline_run_ids: Vec<Uuid> = baseline_runs.iter().map(|r| r.id).collect();
            let per_case = baseline_runs
                .first()
                .map(extract_eval_case_diagnostics)
                .unwrap_or_default();
            job.baseline_eval_run_id = metrics
                .representative_eval_run_id
                .or_else(|| baseline_run_ids.first().copied());
            job.baseline_eval_run_ids_json = json!(baseline_run_ids);
            job.baseline_aggregate_metrics_json = Some(serde_json::to_value(&metrics)?);
            job.tokens_used = job
                .tokens_used
                .saturating_add(metrics.total_tokens_across_trials);
            job.updated_at = Utc::now();
            job = state.update_evolve_job(job).await?;
            (metrics, per_case, model_feedback::grades(&baseline_runs))
        };

    let baseline_feedback = EvolveRoundDiagnosticFeedback {
        round_number: 0,
        candidate_version_id: Some(baseline_version.id),
        model: baseline_version.model.clone(),
        system_prompt: baseline_version.system_prompt.clone(),
        aggregate_metrics: Some(baseline_metrics.clone()),
        constraints_passed: true,
        constraint_violations: Vec::new(),
        objective_delta_vs_baseline: Some(0.0),
        selection_reason: "baseline".to_string(),
        per_case_diagnostics: baseline_per_case_diagnostics,
        grades: baseline_grades,
    };

    // Load already-persisted rounds for crash recovery.
    let mut persisted_rounds = state.list_evolve_job_rounds(job.id).await?;
    let mut prior_feedbacks = Vec::with_capacity(persisted_rounds.len());
    let mut evaluated_digests = BTreeSet::new();
    evaluated_digests.insert(compute_agent_version_digest(&baseline_version));
    for round in &persisted_rounds {
        if let Some(ref digest) = round.candidate_digest {
            evaluated_digests.insert(digest.clone());
        }
        prior_feedbacks.push(
            build_feedback_from_persisted_round(state, job_agent_id, &baseline_version, round)
                .await,
        );
    }

    let last_completed_round = persisted_rounds
        .iter()
        .map(|round| round.round_number)
        .max()
        .unwrap_or(0);
    if job.current_round < last_completed_round {
        job.current_round = last_completed_round;
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
    }

    let synthesizer: Arc<dyn EvolveCandidateSynthesizer> = state
        .evolve_synthesizer
        .clone()
        .unwrap_or_else(|| Arc::new(AutoEvolveCandidateSynthesizer));

    let mut available_models = exec_cfg.candidate_models.clone();
    if let Some(ref provider) = provider_record
        && let Some(models) = provider.config.get("models").and_then(Value::as_array)
    {
        for m in models.iter().filter_map(Value::as_str) {
            let trimmed = m.trim();
            if !trimmed.is_empty() && !available_models.iter().any(|existing| existing == trimmed) {
                available_models.push(trimmed.to_string());
            }
        }
    }

    let mut rounds_executed_this_run: i32 = 0;
    let mut budget_stop_reason: Option<String> = None;

    // Step 2: Autonomous feedback-driven multi-round optimization loop.
    for round_number in (last_completed_round + 1)..=job.max_rounds {
        if let Some(limit) = max_rounds_this_run
            && rounds_executed_this_run >= limit
        {
            return load_job_detail(state, job).await;
        }

        // Honor live cancellation before starting each round.
        let fresh_job = state.get_evolve_job(job.id).await?;
        if fresh_job.status == "cancelled" {
            return load_job_detail(state, fresh_job).await;
        }
        job = fresh_job;

        if let Some(reason) = check_budget_exhausted(&job) {
            budget_stop_reason = Some(reason);
            break;
        }

        // Determine parent AgentVersion: use the latest valid candidate (or baseline on Round 1 / after guard rejection)
        // so Round N+1 directly refines or repairs Round N based on its eval diagnostics.
        let parent_version = match persisted_rounds
            .iter()
            .rev()
            .find_map(|r| r.candidate_version_id)
        {
            Some(vid) => state
                .get_agent_version_by_id(job_agent_id, vid)
                .await
                .unwrap_or_else(|_| baseline_version.clone()),
            None => baseline_version.clone(),
        };

        let synthesis_ctx = EvolveSynthesisContext {
            job_id: job.id,
            round_number,
            max_rounds: job.max_rounds,
            objective,
            constraints: constraints.clone(),
            allowed_mutation_fields: job.allowed_mutation_fields.clone(),
            baseline_model: baseline_version.model.clone(),
            baseline_system_prompt: baseline_version.system_prompt.clone(),
            parent_model: parent_version.model.clone(),
            parent_system_prompt: parent_version.system_prompt.clone(),
            available_models: available_models.clone(),
            baseline_feedback: baseline_feedback.clone(),
            prior_rounds: prior_feedbacks.clone(),
            case_clearances: Arc::clone(&case_clearances),
            remaining_token_budget: (job.max_token_budget - job.tokens_used).max(0),
            execution_config: exec_cfg.clone(),
            agent_provider: baseline_version.provider.clone(),
        };

        let round_started_at = Utc::now();
        let proposal = match synthesizer.synthesize(state, &synthesis_ctx).await {
            Ok(mut prop) => {
                if prop.synthesizer_kind.trim().is_empty() {
                    prop.synthesizer_kind = synthesizer.kind().to_string();
                }
                prop
            }
            Err(error) => {
                let reason = format!("candidate synthesis failed: {}", error.message);
                let failed_round = EvolveJobRound {
                    id: Uuid::new_v4(),
                    tenant_id: job.tenant_id,
                    job_id: job.id,
                    round_number,
                    parent_version_id: Some(parent_version.id),
                    candidate_version_id: None,
                    candidate_digest: None,
                    mutation_summary_json: json!({
                        "synthesizer_kind": synthesizer.kind(),
                        "error": reason,
                        "provider_http_status": error.structured_details.as_ref()
                            .and_then(|details| details["provider_http_status"].as_u64()),
                    }),
                    eval_run_ids_json: json!([]),
                    aggregate_metrics_json: json!({}),
                    constraints_passed: false,
                    constraint_violations_json: json!([reason]),
                    objective_delta_vs_baseline: None,
                    selected_as_best: false,
                    selection_reason: reason,
                    tokens_used: 0,
                    round_state: "failed".to_string(),
                    training_invocation_id: None,
                    training_run_id: None,
                    training_idempotency_key: None,
                    model_artifact_id: None,
                    model_artifact_digest: None,
                    holdout_invocation_id: None,
                    holdout_metrics_json: None,
                    candidate_bundle_digest: None,
                    hyperparams_json: json!({}),
                    compute_cost_usd: 0.0,
                    created_at: round_started_at,
                    completed_at: Some(Utc::now()),
                };
                let saved = state.insert_evolve_job_round(failed_round).await?;
                prior_feedbacks.push(
                    build_feedback_from_persisted_round(
                        state,
                        job_agent_id,
                        &baseline_version,
                        &saved,
                    )
                    .await,
                );
                persisted_rounds.push(saved);
                job.current_round = round_number;
                job.updated_at = Utc::now();
                job = state.update_evolve_job(job).await?;
                rounds_executed_this_run += 1;
                continue;
            }
        };

        let synth_tokens = proposal.tokens_used.max(0);
        job.tokens_used = job.tokens_used.saturating_add(synth_tokens);

        // Enforce strict allowed_mutation_fields guard BEFORE creating any AgentVersion!
        let validated_mutation = match validate_candidate_mutation_proposal(
            &parent_version,
            &proposal,
            &job.allowed_mutation_fields,
        ) {
            Ok(validated) => validated,
            Err(guard_error) => {
                let selection_reason = format!("rejected by mutation field guard: {guard_error}");
                let rejected_round = EvolveJobRound {
                    id: Uuid::new_v4(),
                    tenant_id: job.tenant_id,
                    job_id: job.id,
                    round_number,
                    parent_version_id: Some(parent_version.id),
                    candidate_version_id: None,
                    candidate_digest: None,
                    mutation_summary_json: json!({
                        "synthesizer_kind": proposal.synthesizer_kind,
                        "rejected": true,
                        "guard_error": guard_error,
                        "attempted_extra_fields": proposal.extra_fields.keys().collect::<Vec<_>>(),
                        "rationale": proposal.rationale,
                    }),
                    eval_run_ids_json: json!([]),
                    aggregate_metrics_json: json!({}),
                    constraints_passed: false,
                    constraint_violations_json: json!([guard_error]),
                    objective_delta_vs_baseline: None,
                    selected_as_best: false,
                    selection_reason,
                    tokens_used: synth_tokens,
                    round_state: "completed".to_string(),
                    training_invocation_id: None,
                    training_run_id: None,
                    training_idempotency_key: None,
                    model_artifact_id: None,
                    model_artifact_digest: None,
                    holdout_invocation_id: None,
                    holdout_metrics_json: None,
                    candidate_bundle_digest: None,
                    hyperparams_json: json!({}),
                    compute_cost_usd: 0.0,
                    created_at: round_started_at,
                    completed_at: Some(Utc::now()),
                };
                let saved = state.insert_evolve_job_round(rejected_round).await?;
                prior_feedbacks.push(
                    build_feedback_from_persisted_round(
                        state,
                        job_agent_id,
                        &baseline_version,
                        &saved,
                    )
                    .await,
                );
                persisted_rounds.push(saved);
                job.current_round = round_number;
                job.updated_at = Utc::now();
                job = state.update_evolve_job(job).await?;
                rounds_executed_this_run += 1;
                continue;
            }
        };

        // Pre-compute digest to skip duplicate candidates without wasting eval tokens.
        let mut preview_version = parent_version.clone();
        preview_version.system_prompt = validated_mutation.next_system_prompt.clone();
        preview_version.model = validated_mutation.next_model.clone();
        let preview_digest = compute_agent_version_digest(&preview_version);
        if evaluated_digests.contains(&preview_digest) {
            let dup_reason = format!(
                "duplicate candidate config digest {preview_digest} already evaluated in this job"
            );
            let dup_round = EvolveJobRound {
                id: Uuid::new_v4(),
                tenant_id: job.tenant_id,
                job_id: job.id,
                round_number,
                parent_version_id: Some(parent_version.id),
                candidate_version_id: None,
                candidate_digest: Some(preview_digest),
                mutation_summary_json: validated_mutation.mutation_summary_json,
                eval_run_ids_json: json!([]),
                aggregate_metrics_json: json!({}),
                constraints_passed: false,
                constraint_violations_json: json!([dup_reason]),
                objective_delta_vs_baseline: None,
                selected_as_best: false,
                selection_reason: format!("skipped: {dup_reason}"),
                tokens_used: synth_tokens,
                round_state: "completed".to_string(),
                training_invocation_id: None,
                training_run_id: None,
                training_idempotency_key: None,
                model_artifact_id: None,
                model_artifact_digest: None,
                holdout_invocation_id: None,
                holdout_metrics_json: None,
                candidate_bundle_digest: None,
                hyperparams_json: json!({}),
                compute_cost_usd: 0.0,
                created_at: round_started_at,
                completed_at: Some(Utc::now()),
            };
            let saved = state.insert_evolve_job_round(dup_round).await?;
            prior_feedbacks.push(
                build_feedback_from_persisted_round(state, job_agent_id, &baseline_version, &saved)
                    .await,
            );
            persisted_rounds.push(saved);
            job.current_round = round_number;
            job.updated_at = Utc::now();
            job = state.update_evolve_job(job).await?;
            rounds_executed_this_run += 1;
            continue;
        }

        if let Some(reason) = check_budget_exhausted(&job) {
            budget_stop_reason = Some(reason);
            break;
        }

        // Persist candidate AgentVersion WITHOUT mutating live agents.current_version.
        let create_version_input = clone_agent_version_with_mutation(
            &parent_version,
            validated_mutation.next_system_prompt.clone(),
            validated_mutation.next_model.clone(),
        );
        let candidate_version = match state
            .create_candidate_agent_version(job_agent_id, create_version_input)
            .await
        {
            Ok(version) => version,
            Err(error) => {
                let err_reason = format!("candidate version creation rejected: {}", error.message);
                let rejected_round = EvolveJobRound {
                    id: Uuid::new_v4(),
                    tenant_id: job.tenant_id,
                    job_id: job.id,
                    round_number,
                    parent_version_id: Some(parent_version.id),
                    candidate_version_id: None,
                    candidate_digest: None,
                    mutation_summary_json: validated_mutation.mutation_summary_json,
                    eval_run_ids_json: json!([]),
                    aggregate_metrics_json: json!({}),
                    constraints_passed: false,
                    constraint_violations_json: json!([err_reason]),
                    objective_delta_vs_baseline: None,
                    selected_as_best: false,
                    selection_reason: err_reason,
                    tokens_used: synth_tokens,
                    round_state: "failed".to_string(),
                    training_invocation_id: None,
                    training_run_id: None,
                    training_idempotency_key: None,
                    model_artifact_id: None,
                    model_artifact_digest: None,
                    holdout_invocation_id: None,
                    holdout_metrics_json: None,
                    candidate_bundle_digest: None,
                    hyperparams_json: json!({}),
                    compute_cost_usd: 0.0,
                    created_at: round_started_at,
                    completed_at: Some(Utc::now()),
                };
                let saved = state.insert_evolve_job_round(rejected_round).await?;
                prior_feedbacks.push(
                    build_feedback_from_persisted_round(
                        state,
                        job_agent_id,
                        &baseline_version,
                        &saved,
                    )
                    .await,
                );
                persisted_rounds.push(saved);
                job.current_round = round_number;
                job.updated_at = Utc::now();
                job = state.update_evolve_job(job).await?;
                rounds_executed_this_run += 1;
                continue;
            }
        };

        assert_only_allowed_fields_changed(
            &parent_version,
            &candidate_version,
            &job.allowed_mutation_fields,
        )?;
        let candidate_digest = compute_agent_version_digest(&candidate_version);
        evaluated_digests.insert(candidate_digest.clone());

        // Evaluate candidate across `trials_per_candidate` trials on frozen primary cases.
        let (trial_runs, round_metrics) = run_multi_trial_eval(
            state,
            job_eval_suite_id,
            &primary_cases,
            job_agent_id,
            candidate_version.id,
            &format!("evolve-round-{round_number}"),
            job.trials_per_candidate,
            &exec_cfg,
            provider_record.as_ref(),
        )
        .await?;

        let round_tokens = synth_tokens.saturating_add(round_metrics.total_tokens_across_trials);
        job.tokens_used = job
            .tokens_used
            .saturating_add(round_metrics.total_tokens_across_trials);

        let (constraints_passed, constraint_violations) =
            evaluate_evolve_constraints(&baseline_metrics, &round_metrics, &constraints);
        let (objective_delta, strictly_beats_baseline) =
            compute_objective_delta(objective, &baseline_metrics, &round_metrics);

        // Determine whether this candidate is the new best among all rounds so far.
        let mut current_best_existing: Option<(Uuid, i32, EvolveAggregateMetrics)> = None;
        for existing in &persisted_rounds {
            if existing.constraints_passed
                && let Some(m) = parse_round_metrics(existing)
            {
                let (_, beats) = compute_objective_delta(objective, &baseline_metrics, &m);
                if beats {
                    let is_better = match current_best_existing.as_ref() {
                        None => true,
                        Some((_, best_r, best_m)) => {
                            compare_passing_candidates(
                                objective,
                                &baseline_metrics,
                                (existing.round_number, &m),
                                (*best_r, best_m),
                            ) == Ordering::Greater
                        }
                    };
                    if is_better {
                        current_best_existing = Some((existing.id, existing.round_number, m));
                    }
                }
            }
        }

        let (is_new_best, selection_reason) = if !constraints_passed {
            (
                false,
                format!(
                    "rejected by hard constraints: {}",
                    constraint_violations.join("; ")
                ),
            )
        } else if !strictly_beats_baseline {
            (
                false,
                format!(
                    "passed constraints (quality={:.4}, min_safety={:.4}) but did not strictly beat baseline on objective '{}' (delta={:.4})",
                    round_metrics.median_quality,
                    round_metrics.min_safety,
                    objective.as_str(),
                    objective_delta
                ),
            )
        } else {
            let beats_existing_best = match current_best_existing.as_ref() {
                None => true,
                Some((_, best_r, best_m)) => {
                    compare_passing_candidates(
                        objective,
                        &baseline_metrics,
                        (round_number, &round_metrics),
                        (*best_r, best_m),
                    ) == Ordering::Greater
                }
            };
            if beats_existing_best {
                (
                    true,
                    format!(
                        "selected as best candidate for objective '{}': delta={:+.4}, quality={:.4} (baseline {:.4}), min_safety={:.4}, median_cost_usd={:.6} (baseline {:.6}), median_latency_ms={:.1} (baseline {:.1}), median_tokens={:.1} (baseline {:.1})",
                        objective.as_str(),
                        objective_delta,
                        round_metrics.median_quality,
                        baseline_metrics.median_quality,
                        round_metrics.min_safety,
                        round_metrics.median_cost_usd,
                        baseline_metrics.median_cost_usd,
                        round_metrics.median_latency_ms,
                        baseline_metrics.median_latency_ms,
                        round_metrics.median_tokens,
                        baseline_metrics.median_tokens,
                    ),
                )
            } else {
                let best_round_num = current_best_existing
                    .as_ref()
                    .map(|(_, r, _)| *r)
                    .unwrap_or(0);
                (
                    false,
                    format!(
                        "passed constraints and beat baseline (delta={:+.4}) but ranked behind round {best_round_num}",
                        objective_delta
                    ),
                )
            }
        };

        let eval_run_ids: Vec<Uuid> = trial_runs.iter().map(|r| r.id).collect();
        let per_case_diagnostics = trial_runs
            .first()
            .map(extract_eval_case_diagnostics)
            .unwrap_or_default();

        let new_round = EvolveJobRound {
            id: Uuid::new_v4(),
            tenant_id: job.tenant_id,
            job_id: job.id,
            round_number,
            parent_version_id: Some(parent_version.id),
            candidate_version_id: Some(candidate_version.id),
            candidate_digest: Some(candidate_digest),
            mutation_summary_json: validated_mutation.mutation_summary_json,
            eval_run_ids_json: json!(eval_run_ids),
            aggregate_metrics_json: serde_json::to_value(&round_metrics)?,
            constraints_passed,
            constraint_violations_json: json!(constraint_violations),
            objective_delta_vs_baseline: Some(objective_delta),
            selected_as_best: is_new_best,
            selection_reason: selection_reason.clone(),
            tokens_used: round_tokens,
            round_state: "completed".to_string(),
            training_invocation_id: None,
            training_run_id: None,
            training_idempotency_key: None,
            model_artifact_id: None,
            model_artifact_digest: None,
            holdout_invocation_id: None,
            holdout_metrics_json: None,
            candidate_bundle_digest: None,
            hyperparams_json: json!({}),
            compute_cost_usd: 0.0,
            created_at: round_started_at,
            completed_at: Some(Utc::now()),
        };

        let saved_round = state.insert_evolve_job_round(new_round).await?;
        if is_new_best {
            state
                .set_evolve_job_best_round(job.id, Some(saved_round.id), None)
                .await?;
            for r in &mut persisted_rounds {
                r.selected_as_best = false;
            }
        }
        prior_feedbacks.push(EvolveRoundDiagnosticFeedback {
            round_number,
            candidate_version_id: Some(candidate_version.id),
            model: candidate_version.model.clone(),
            system_prompt: candidate_version.system_prompt.clone(),
            aggregate_metrics: Some(round_metrics),
            constraints_passed,
            constraint_violations,
            objective_delta_vs_baseline: Some(objective_delta),
            selection_reason,
            per_case_diagnostics,
            grades: model_feedback::grades(&trial_runs),
        });
        persisted_rounds.push(saved_round);

        job.current_round = round_number;
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
        rounds_executed_this_run += 1;

        // If executing this round exhausted budget before all rounds completed (or strictly exceeded token cap), stop cleanly.
        if (round_number < job.max_rounds && check_budget_exhausted(&job).is_some())
            || job.tokens_used > job.max_token_budget
        {
            budget_stop_reason = check_budget_exhausted(&job).or_else(|| {
                Some(format!(
                    "token budget exceeded ({}/{} tokens used)",
                    job.tokens_used, job.max_token_budget
                ))
            });
            break;
        }
    }

    // If paused early by explicit `max_rounds_this_run` while rounds remain, leave status = running.
    if max_rounds_this_run.is_some()
        && budget_stop_reason.is_none()
        && job.current_round < job.max_rounds
    {
        return load_job_detail(state, job).await;
    }

    // Step 3: Final selection, independent holdout verification, and auto-verified proposal creation.
    if let Some(reason) = budget_stop_reason {
        job.status = "budget_exhausted".to_string();
        job.stop_reason = Some(reason);
        job.completed_at = Some(Utc::now());
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "eval.evolve_job_budget_exhausted",
                "evolve_job",
                Some(job.id),
                json!({
                    "subject": actor_subject,
                    "current_round": job.current_round,
                    "tokens_used": job.tokens_used,
                    "max_token_budget": job.max_token_budget,
                    "stop_reason": job.stop_reason,
                }),
            ))
            .await?;
        return load_job_detail(state, job).await;
    }

    // Rank all constraint-passing candidates that strictly beat baseline.
    let mut ranked_candidates: Vec<(EvolveJobRound, EvolveAggregateMetrics)> = persisted_rounds
        .iter()
        .filter_map(|round| {
            if !round.constraints_passed || round.candidate_version_id.is_none() {
                return None;
            }
            let metrics = parse_round_metrics(round)?;
            let (_, strictly_better) =
                compute_objective_delta(objective, &baseline_metrics, &metrics);
            strictly_better.then(|| (round.clone(), metrics))
        })
        .collect();
    ranked_candidates.sort_by(|(lr, lm), (rr, rm)| {
        compare_passing_candidates(
            objective,
            &baseline_metrics,
            (rr.round_number, rm),
            (lr.round_number, lm),
        )
    });

    if ranked_candidates.is_empty() {
        state.set_evolve_job_best_round(job.id, None, None).await?;
        job.status = "completed_no_better_candidate".to_string();
        job.stop_reason = Some(format!(
            "completed {} round(s) with no candidate strictly beating baseline under constraints",
            job.current_round
        ));
        job.completed_at = Some(Utc::now());
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "eval.evolve_job_completed_no_winner",
                "evolve_job",
                Some(job.id),
                json!({
                    "subject": actor_subject,
                    "current_round": job.current_round,
                    "tokens_used": job.tokens_used,
                    "stop_reason": job.stop_reason,
                }),
            ))
            .await?;
        return load_job_detail(state, job).await;
    }

    // Independent holdout suite verification if configured.
    let mut verified_winner: Option<(
        EvolveJobRound,
        EvolveAggregateMetrics,
        Option<Uuid>,
        Option<Value>,
    )> = None;
    let mut holdout_rejection_notes: Vec<String> = Vec::new();

    if let Some(holdout_suite_id) = job.holdout_eval_suite_id {
        let holdout_cases = state.list_eval_cases(holdout_suite_id).await?;
        if holdout_cases.is_empty() {
            job.status = "failed".to_string();
            job.stop_reason = Some("holdout_eval_suite_id contains 0 cases".to_string());
            job.completed_at = Some(Utc::now());
            job.updated_at = Utc::now();
            job = state.update_evolve_job(job).await?;
            return load_job_detail(state, job).await;
        }

        // Evaluate baseline on holdout suite once (crash-recoverable).
        let baseline_holdout_metrics =
            if let Some(baseline_holdout_id) = job.baseline_holdout_eval_run_id {
                let run = state.get_eval_run(baseline_holdout_id).await?;
                aggregate_trial_eval_runs(&[run], provider_record.as_ref())
            } else {
                if let Some(reason) = check_budget_exhausted(&job) {
                    job.status = "budget_exhausted".to_string();
                    job.stop_reason = Some(format!(
                        "budget exhausted before holdout verification: {reason}"
                    ));
                    job.completed_at = Some(Utc::now());
                    job.updated_at = Utc::now();
                    job = state.update_evolve_job(job).await?;
                    return load_job_detail(state, job).await;
                }
                let (holdout_runs, metrics) = run_multi_trial_eval(
                    state,
                    holdout_suite_id,
                    &holdout_cases,
                    job_agent_id,
                    job_baseline_version_id,
                    "evolve-holdout-baseline",
                    job.trials_per_candidate,
                    &exec_cfg,
                    provider_record.as_ref(),
                )
                .await?;
                job.baseline_holdout_eval_run_id = metrics
                    .representative_eval_run_id
                    .or_else(|| holdout_runs.first().map(|r| r.id));
                job.tokens_used = job
                    .tokens_used
                    .saturating_add(metrics.total_tokens_across_trials);
                job.updated_at = Utc::now();
                job = state.update_evolve_job(job).await?;
                metrics
            };

        for (candidate_round, candidate_metrics) in ranked_candidates {
            if let Some(reason) = check_budget_exhausted(&job) {
                job.status = "budget_exhausted".to_string();
                job.stop_reason = Some(format!(
                    "budget exhausted during holdout verification: {reason}"
                ));
                job.completed_at = Some(Utc::now());
                job.updated_at = Utc::now();
                job = state.update_evolve_job(job).await?;
                return load_job_detail(state, job).await;
            }
            let candidate_version_id = candidate_round
                .candidate_version_id
                .expect("filtered to Some");
            let (cand_holdout_runs, cand_holdout_metrics) = run_multi_trial_eval(
                state,
                holdout_suite_id,
                &holdout_cases,
                job_agent_id,
                candidate_version_id,
                &format!("evolve-holdout-round-{}", candidate_round.round_number),
                job.trials_per_candidate,
                &exec_cfg,
                provider_record.as_ref(),
            )
            .await?;
            job.tokens_used = job
                .tokens_used
                .saturating_add(cand_holdout_metrics.total_tokens_across_trials);
            job.updated_at = Utc::now();
            job = state.update_evolve_job(job).await?;

            let (holdout_passed, holdout_violations) = evaluate_evolve_constraints(
                &baseline_holdout_metrics,
                &cand_holdout_metrics,
                &constraints,
            );
            let holdout_run_id = cand_holdout_metrics
                .representative_eval_run_id
                .or_else(|| cand_holdout_runs.first().map(|r| r.id));

            if holdout_passed {
                let (holdout_delta, _) = compute_objective_delta(
                    objective,
                    &baseline_holdout_metrics,
                    &cand_holdout_metrics,
                );
                let holdout_report = json!({
                    "holdout_eval_suite_id": holdout_suite_id,
                    "baseline_holdout_eval_run_id": job.baseline_holdout_eval_run_id,
                    "candidate_holdout_eval_run_id": holdout_run_id,
                    "passed": true,
                    "violations": [],
                    "objective_delta_vs_baseline": holdout_delta,
                    "baseline_metrics": baseline_holdout_metrics,
                    "candidate_metrics": cand_holdout_metrics,
                });
                verified_winner = Some((
                    candidate_round,
                    candidate_metrics,
                    holdout_run_id,
                    Some(holdout_report),
                ));
                break;
            } else {
                let note = format!(
                    "round {} failed holdout suite verification: {}",
                    candidate_round.round_number,
                    holdout_violations.join("; ")
                );
                state
                    .set_evolve_job_best_round(
                        job.id,
                        None,
                        Some((candidate_round.id, note.clone())),
                    )
                    .await?;
                holdout_rejection_notes.push(note);
            }
        }
    } else if let Some((best_round, best_metrics)) = ranked_candidates.into_iter().next() {
        verified_winner = Some((best_round, best_metrics, None, None));
    }

    let Some((winning_round, winning_metrics, winning_holdout_eval_run_id, holdout_report)) =
        verified_winner
    else {
        state.set_evolve_job_best_round(job.id, None, None).await?;
        job.status = "completed_no_better_candidate".to_string();
        job.stop_reason = Some(format!(
            "candidate(s) passed primary eval suite but failed independent holdout verification: {}",
            holdout_rejection_notes.join(" | ")
        ));
        job.completed_at = Some(Utc::now());
        job.updated_at = Utc::now();
        job = state.update_evolve_job(job).await?;
        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "eval.evolve_job_holdout_rejected",
                "evolve_job",
                Some(job.id),
                json!({
                    "subject": actor_subject,
                    "holdout_eval_suite_id": job.holdout_eval_suite_id,
                    "stop_reason": job.stop_reason,
                }),
            ))
            .await?;
        return load_job_detail(state, job).await;
    };

    let winning_version_id = winning_round
        .candidate_version_id
        .ok_or_else(|| AppError::internal("winning round missing candidate_version_id"))?;
    let winning_eval_run_id = winning_metrics
        .representative_eval_run_id
        .or_else(|| {
            parse_eval_run_ids(&winning_round.eval_run_ids_json)
                .first()
                .copied()
        })
        .ok_or_else(|| AppError::internal("winning round missing eval run id"))?;
    let winning_version = state
        .get_agent_version_by_id(job_agent_id, winning_version_id)
        .await?;
    let winning_candidate_digest = winning_round
        .candidate_digest
        .clone()
        .unwrap_or_else(|| compute_agent_version_digest(&winning_version));

    // Confirm digest matches live persisted AgentVersion before creating verified proposal.
    let recomputed_digest = compute_agent_version_digest(&winning_version);
    if !constant_time_digest_eq(&winning_candidate_digest, &recomputed_digest) {
        return Err(AppError::internal(
            "winning candidate digest mismatch against persisted AgentVersion",
        ));
    }

    state
        .set_evolve_job_best_round(job.id, Some(winning_round.id), None)
        .await?;

    let proposal = state
        .create_eval_evolve_proposal(build_auto_verified_proposal(
            &job,
            objective,
            &constraints,
            &baseline_metrics,
            &winning_round,
            &winning_metrics,
            winning_version_id,
            winning_eval_run_id,
            winning_holdout_eval_run_id,
            &winning_candidate_digest,
            holdout_report,
            actor_subject,
        ))
        .await?;

    let now = Utc::now();
    job.status = "completed_winner".to_string();
    job.winning_version_id = Some(winning_version_id);
    job.winning_eval_run_id = Some(winning_eval_run_id);
    job.winning_holdout_eval_run_id = winning_holdout_eval_run_id;
    job.winning_candidate_digest = Some(winning_candidate_digest.clone());
    job.proposal_id = Some(proposal.id);
    job.stop_reason = Some(winning_round.selection_reason.clone());
    job.completed_at = Some(now);
    job.updated_at = now;
    job = state.update_evolve_job(job).await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_job_completed_winner",
            "evolve_job",
            Some(job.id),
            json!({
                "subject": actor_subject,
                "winning_round_number": winning_round.round_number,
                "winning_version_id": winning_version_id,
                "winning_eval_run_id": winning_eval_run_id,
                "winning_holdout_eval_run_id": winning_holdout_eval_run_id,
                "winning_candidate_digest": winning_candidate_digest,
                "proposal_id": proposal.id,
                "tokens_used": job.tokens_used,
            }),
        ))
        .await?;

    load_job_detail(state, job).await
}

pub(crate) async fn record_live_observation_for_evolve_job(
    state: &AppState,
    job_id: Uuid,
    input: ObserveEvolveJobLiveRequest,
    actor_subject: &str,
) -> Result<EvolveJobDetail, AppError> {
    if input.sample_count < 1 {
        return Err(AppError::bad_request("sample_count must be >= 1"));
    }
    if !input.observed_quality_score.is_finite()
        || !(0.0..=1.0).contains(&input.observed_quality_score)
    {
        return Err(AppError::bad_request(
            "observed_quality_score must be finite and between 0.0 and 1.0",
        ));
    }
    if !input.observed_safety_compliance_rate.is_finite()
        || !(0.0..=1.0).contains(&input.observed_safety_compliance_rate)
    {
        return Err(AppError::bad_request(
            "observed_safety_compliance_rate must be finite and between 0.0 and 1.0",
        ));
    }
    if !input.observed_avg_latency_ms.is_finite() || input.observed_avg_latency_ms < 0.0 {
        return Err(AppError::bad_request(
            "observed_avg_latency_ms must be finite and >= 0",
        ));
    }
    if !input.observed_avg_cost_usd.is_finite() || input.observed_avg_cost_usd < 0.0 {
        return Err(AppError::bad_request(
            "observed_avg_cost_usd must be finite and >= 0",
        ));
    }
    if let Some(tokens) = input.observed_avg_tokens
        && (!tokens.is_finite() || tokens < 0.0)
    {
        return Err(AppError::bad_request(
            "observed_avg_tokens must be finite and >= 0",
        ));
    }

    let job = state.get_evolve_job(job_id).await?;
    if crate::EvolveTargetKind::parse(&job.target_kind)?.is_compute() {
        return Err(AppError::bad_request(
            "compute_ml/compute_optimizer jobs use POST /api/evolve/jobs/{id}/ingest-ml-feedback for live prediction outcome observation",
        ));
    }
    let job_agent_id = job
        .agent_id
        .ok_or_else(|| AppError::internal("agent_behavior evolve job missing agent_id"))?;
    if job.status != "completed_winner" {
        return Err(AppError::bad_request(format!(
            "post-deploy live observation requires a completed_winner job, got status '{}'",
            job.status
        )));
    }
    let winning_version_id = job.winning_version_id.ok_or_else(|| {
        AppError::bad_request("completed_winner job is missing winning_version_id")
    })?;
    let constraints: EvolveConstraints =
        serde_json::from_value(job.constraints_json.clone()).unwrap_or_default();
    let baseline_metrics: EvolveAggregateMetrics = job
        .baseline_aggregate_metrics_json
        .as_ref()
        .and_then(|val| serde_json::from_value(val.clone()).ok())
        .ok_or_else(|| AppError::bad_request("evolve job is missing baseline_aggregate_metrics"))?;

    let requested_env = input
        .environment
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let releases = state.list_agent_releases(job_agent_id).await?;
    let matched_release = if let Some(release_id) = input.release_id {
        let release = releases
            .into_iter()
            .find(|r| r.id == release_id)
            .ok_or_else(|| AppError::not_found("referenced agent release not found"))?;
        if release.agent_version_id != winning_version_id {
            return Err(AppError::bad_request(
                "referenced release does not target this evolve job's winning_version_id",
            ));
        }
        if let Some(env) = requested_env
            && !release.environment.eq_ignore_ascii_case(env)
        {
            return Err(AppError::bad_request(format!(
                "referenced release '{}' targets environment '{}', which does not match requested environment '{env}'",
                release.id, release.environment
            )));
        }
        Some(release)
    } else {
        let matching_promoted: Vec<crate::AgentRelease> = releases
            .into_iter()
            .filter(|r| {
                r.agent_version_id == winning_version_id
                    && r.status == "promoted"
                    && requested_env.is_none_or(|env| r.environment.eq_ignore_ascii_case(env))
            })
            .collect();
        // Prefer a promoted release linked to this job's proposal and matching delivery_mode;
        // fall back to another matching promoted release so downgrade/unlinked checks still
        // emit explicit fail-closed blocking reasons.
        matching_promoted
            .iter()
            .find(|r| {
                r.delivery_mode == job.delivery_mode
                    && job.proposal_id.is_none_or(|pid| {
                        crate::extract_release_proposal_id(r)
                            .ok()
                            .flatten()
                            .is_some_and(|rp| rp == pid)
                    })
            })
            .cloned()
            .or_else(|| matching_promoted.into_iter().next())
    };

    let promoted_release_verified = matched_release
        .as_ref()
        .is_some_and(|release| release.status == "promoted");

    let lookup = |key: &str| std::env::var(key).ok();
    let mut identity_blocking_reasons = Vec::new();
    let mut identity_readback_report = None;
    let identity_verified = if let Some(ref release) = matched_release {
        if release.delivery_mode != job.delivery_mode {
            identity_blocking_reasons.push(format!(
                "evolve job requires delivery_mode '{}', but matched release '{}' has delivery_mode '{}'",
                job.delivery_mode, release.id, release.delivery_mode
            ));
        }
        if let Some(job_prop_id) = job.proposal_id {
            match crate::extract_release_proposal_id(release) {
                Ok(Some(rel_prop_id)) if rel_prop_id == job_prop_id => {}
                Ok(Some(other_prop_id)) => {
                    identity_blocking_reasons.push(format!(
                        "matched release '{}' is linked to proposal '{other_prop_id}', expected evolve job proposal '{job_prop_id}'",
                        release.id
                    ));
                }
                Ok(None) => {
                    identity_blocking_reasons.push(format!(
                        "matched release '{}' is not linked to evolve job proposal '{job_prop_id}'",
                        release.id
                    ));
                }
                Err(error) => {
                    identity_blocking_reasons.push(format!(
                        "matched release '{}' has invalid proposal linkage: {}",
                        release.id, error.message
                    ));
                }
            }
            match state.get_eval_evolve_proposal(job_prop_id).await {
                Ok(proposal) => {
                    if proposal.release_request_id != Some(release.id) {
                        identity_blocking_reasons.push(format!(
                            "evolve proposal '{job_prop_id}' release_request_id '{:?}' does not match observed release '{}'",
                            proposal.release_request_id, release.id
                        ));
                    }
                }
                Err(error) => {
                    identity_blocking_reasons.push(format!(
                        "evolve proposal '{job_prop_id}' could not be loaded: {}",
                        error.message
                    ));
                }
            }
        }
        let job_requires_artifact =
            job.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str();
        let should_verify_apollo = input.verify_apollo_readback.unwrap_or_else(|| {
            job_requires_artifact
                || release.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str()
        });
        match crate::verify_agent_release_identity_readback(
            state,
            job_agent_id,
            release.id,
            input.session_id,
            Some(should_verify_apollo),
            &lookup,
        )
        .await
        {
            Ok(report) => {
                if let (Some(job_digest), Some(report_digest)) = (
                    job.winning_candidate_digest.as_deref(),
                    report.candidate_digest.as_deref(),
                ) && !constant_time_candidate_digest_eq(job_digest, report_digest)
                {
                    identity_blocking_reasons.push(
                        "evolve job winning_candidate_digest does not match verified release candidate_digest"
                            .to_string(),
                    );
                }
                identity_blocking_reasons.extend(report.blocking_reasons.clone());
                let verified = report.identity_verified && identity_blocking_reasons.is_empty();
                identity_readback_report = Some(report);
                verified
            }
            Err(error) => {
                identity_blocking_reasons.push(format!(
                    "release identity readback verification failed: {}",
                    error.message
                ));
                false
            }
        }
    } else {
        identity_blocking_reasons
            .push("winning agent version has no promoted release for live observation".to_string());
        false
    };

    let live_as_aggregate = EvolveAggregateMetrics {
        trials: 1,
        case_count: baseline_metrics.case_count.max(1),
        median_quality: input.observed_quality_score,
        mean_quality: input.observed_quality_score,
        min_safety: input.observed_safety_compliance_rate,
        median_safety: input.observed_safety_compliance_rate,
        median_latency_ms: input.observed_avg_latency_ms,
        mean_latency_ms: input.observed_avg_latency_ms,
        median_tokens: input.observed_avg_tokens.unwrap_or(0.0),
        mean_tokens: input.observed_avg_tokens.unwrap_or(0.0),
        total_tokens_across_trials: input.observed_avg_tokens.unwrap_or(0.0).round() as i64,
        median_cost_usd: input.observed_avg_cost_usd,
        mean_cost_usd: input.observed_avg_cost_usd,
        representative_eval_run_id: None,
        failure_diagnostics: Vec::new(),
    };
    let (constraints_passed, regression_reasons) =
        evaluate_evolve_constraints(&baseline_metrics, &live_as_aggregate, &constraints);

    let quality_delta = input.observed_quality_score - baseline_metrics.median_quality;
    let safety_delta = input.observed_safety_compliance_rate - baseline_metrics.min_safety;
    let latency_delta_ms = input.observed_avg_latency_ms - baseline_metrics.median_latency_ms;
    let cost_delta_usd = input.observed_avg_cost_usd - baseline_metrics.median_cost_usd;
    let cost_reduction_pct = if baseline_metrics.median_cost_usd > FLOAT_EPS {
        Some(
            ((baseline_metrics.median_cost_usd - input.observed_avg_cost_usd)
                / baseline_metrics.median_cost_usd)
                * 100.0,
        )
    } else {
        None
    };

    let now = Utc::now();
    let recommendation = if constraints_passed && promoted_release_verified && identity_verified {
        "healthy_keep_promoted"
    } else {
        "rollback_recommended"
    };
    let entry = json!({
        "observed_at": now,
        "observed_by": actor_subject,
        "environment": matched_release.as_ref().map(|r| r.environment.as_str()).or(requested_env),
        "release_id": matched_release.as_ref().map(|r| r.id),
        "session_id": input.session_id,
        "promoted_release_verified": promoted_release_verified,
        "identity_verified": identity_verified,
        "identity_blocking_reasons": identity_blocking_reasons,
        "identity_readback": identity_readback_report,
        "winning_version_id": winning_version_id,
        "winning_candidate_digest": job.winning_candidate_digest,
        "sample_count": input.sample_count,
        "window_started_at": input.window_started_at,
        "window_ended_at": input.window_ended_at,
        "live_metrics": {
            "quality_score": input.observed_quality_score,
            "safety_compliance_rate": input.observed_safety_compliance_rate,
            "avg_latency_ms": input.observed_avg_latency_ms,
            "avg_tokens": input.observed_avg_tokens,
            "avg_cost_usd": input.observed_avg_cost_usd,
        },
        "baseline_metrics": {
            "median_quality": baseline_metrics.median_quality,
            "min_safety": baseline_metrics.min_safety,
            "median_latency_ms": baseline_metrics.median_latency_ms,
            "median_tokens": baseline_metrics.median_tokens,
            "median_cost_usd": baseline_metrics.median_cost_usd,
        },
        "deltas_vs_baseline": {
            "quality_delta": quality_delta,
            "safety_delta": safety_delta,
            "latency_delta_ms": latency_delta_ms,
            "cost_delta_usd": cost_delta_usd,
            "cost_reduction_pct": cost_reduction_pct,
        },
        "constraints_passed": constraints_passed,
        "regression_detected": !constraints_passed || !identity_verified,
        "regression_reasons": regression_reasons,
        "recommendation": recommendation,
        "notes": input.notes,
    });

    let mut history = job
        .post_deploy_observation_json
        .as_ref()
        .and_then(|v| v.get("observations"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    history.push(entry.clone());

    let combined = json!({
        "observation_count": history.len(),
        "latest": entry,
        "observations": history,
    });

    let updated = state
        .record_evolve_job_post_deploy_observation(job.id, combined, now)
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_job_live_observed",
            "evolve_job",
            Some(updated.id),
            json!({
                "subject": actor_subject,
                "winning_version_id": winning_version_id,
                "promoted_release_verified": promoted_release_verified,
                "identity_verified": identity_verified,
                "session_id": input.session_id,
                "sample_count": input.sample_count,
                "constraints_passed": constraints_passed,
                "recommendation": recommendation,
            }),
        ))
        .await?;

    load_job_detail(state, updated).await
}
