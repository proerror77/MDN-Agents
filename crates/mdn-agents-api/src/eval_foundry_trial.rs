use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::canonical_json::jcs_string;
use crate::eval_judge::{FoundryClearanceContext, GovernedJudgeOutcome, grade_with_governed_judge};
use crate::eval_live_replay::{EvalExecutionMode, LiveReplayConfig};
use crate::eval_runtime::{redact_eval_secret_text, redact_eval_secret_value};
use crate::foundry_bridge::validate_governed_foundry_server;
use crate::mcp_gateway::{StreamableHttpMcpTraceContext, call_streamable_http_mcp_tool};
use crate::model_clearance::Classification;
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
    pub(crate) judge_prompt_tokens: i64,
    pub(crate) judge_completion_tokens: i64,
    pub(crate) judge_total_tokens: i64,
    pub(crate) judge_cost_usd: f64,
    pub(crate) judge_cost_invalid: bool,
    pub(crate) output_json: Value,
    pub(crate) scenario_diff_json: Option<Value>,
    pub(crate) tool_trace_json: Value,
    pub(crate) judge_checked: bool,
    pub(crate) judge_passed: bool,
    pub(crate) judge_verdict_json: Option<Value>,
    pub(crate) foundry_receipt_id: Option<String>,
    pub(crate) foundry_receipt_digest: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct FoundryTrialBatchBudget {
    pub(crate) baseline_prompt_tokens: i64,
    pub(crate) baseline_completion_tokens: i64,
    pub(crate) baseline_total_tokens: i64,
    pub(crate) baseline_cost_usd: f64,
    pub(crate) candidate_prompt_tokens: i64,
    pub(crate) candidate_completion_tokens: i64,
    pub(crate) candidate_total_tokens: i64,
    pub(crate) candidate_cost_usd: f64,
    pub(crate) judge_prompt_tokens: i64,
    pub(crate) judge_completion_tokens: i64,
    pub(crate) judge_total_tokens: i64,
    pub(crate) judge_cost_usd: f64,
    pub(crate) foundry_reported_cost_usd: f64,
    #[serde(default)]
    pub(crate) foundry_effective_cost_usd: f64,
    pub(crate) total_prompt_tokens: i64,
    pub(crate) total_completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) total_cost_usd: f64,
    pub(crate) budget_exceeded: bool,
    pub(crate) cost_budget_exceeded: bool,
    pub(crate) token_budget_exceeded: bool,
    #[serde(default)]
    pub(crate) non_finite_cost_observed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) budget_exceeded_reason: Option<String>,
}

fn is_valid_cost_usd(cost: f64) -> bool {
    cost.is_finite() && cost >= 0.0
}

impl FoundryTrialBatchBudget {
    fn mark_non_finite_cost(&mut self, reason: &str) {
        self.non_finite_cost_observed = true;
        self.budget_exceeded = true;
        self.cost_budget_exceeded = true;
        if self.budget_exceeded_reason.is_none() {
            self.budget_exceeded_reason = Some(reason.to_string());
        }
    }

    pub(crate) fn record_foundry_chunk_costs(
        &mut self,
        baseline_cost_usd: f64,
        candidate_cost_usd: f64,
        reported_cost_usd: f64,
    ) {
        if !is_valid_cost_usd(baseline_cost_usd)
            || !is_valid_cost_usd(candidate_cost_usd)
            || !is_valid_cost_usd(reported_cost_usd)
        {
            self.mark_non_finite_cost(
                "foundry_trial observed non-finite or negative Foundry chunk cost (fail-closed)",
            );
            self.recompute_totals();
            return;
        }
        let chunk_cell_cost = baseline_cost_usd + candidate_cost_usd;
        let chunk_effective_cost = reported_cost_usd.max(chunk_cell_cost);
        let next_base = self.baseline_cost_usd + baseline_cost_usd;
        let next_cand = self.candidate_cost_usd + candidate_cost_usd;
        let next_rep = self.foundry_reported_cost_usd + reported_cost_usd;
        let next_eff = self.foundry_effective_cost_usd + chunk_effective_cost;
        if !is_valid_cost_usd(chunk_cell_cost)
            || !is_valid_cost_usd(chunk_effective_cost)
            || !is_valid_cost_usd(next_base)
            || !is_valid_cost_usd(next_cand)
            || !is_valid_cost_usd(next_rep)
            || !is_valid_cost_usd(next_eff)
        {
            self.mark_non_finite_cost(
                "foundry_trial Foundry chunk cost overflowed to non-finite value (fail-closed)",
            );
            self.recompute_totals();
            return;
        }
        self.baseline_cost_usd = next_base;
        self.candidate_cost_usd = next_cand;
        self.foundry_reported_cost_usd = next_rep;
        self.foundry_effective_cost_usd = next_eff;
        self.recompute_totals();
    }

    pub(crate) fn record_judge_usage(
        &mut self,
        prompt_tokens: i64,
        completion_tokens: i64,
        total_tokens: i64,
        estimated_cost_usd: f64,
    ) {
        self.judge_prompt_tokens = self
            .judge_prompt_tokens
            .saturating_add(prompt_tokens.max(0));
        self.judge_completion_tokens = self
            .judge_completion_tokens
            .saturating_add(completion_tokens.max(0));
        self.judge_total_tokens = self.judge_total_tokens.saturating_add(total_tokens.max(0));
        if !is_valid_cost_usd(estimated_cost_usd) {
            self.mark_non_finite_cost(
                "foundry_trial observed non-finite or negative judge estimated_cost_usd (fail-closed)",
            );
        } else {
            let next_judge_cost = self.judge_cost_usd + estimated_cost_usd;
            if is_valid_cost_usd(next_judge_cost) {
                self.judge_cost_usd = next_judge_cost;
            } else {
                self.mark_non_finite_cost(
                    "foundry_trial judge cost overflowed to non-finite value (fail-closed)",
                );
            }
        }
        self.recompute_totals();
    }

    pub(crate) fn recompute_totals(&mut self) {
        self.total_prompt_tokens = self
            .baseline_prompt_tokens
            .saturating_add(self.candidate_prompt_tokens)
            .saturating_add(self.judge_prompt_tokens);
        self.total_completion_tokens = self
            .baseline_completion_tokens
            .saturating_add(self.candidate_completion_tokens)
            .saturating_add(self.judge_completion_tokens);
        self.total_tokens = self
            .baseline_total_tokens
            .saturating_add(self.candidate_total_tokens)
            .saturating_add(self.judge_total_tokens)
            .max(
                self.total_prompt_tokens
                    .saturating_add(self.total_completion_tokens),
            );

        let all_components_valid = is_valid_cost_usd(self.baseline_cost_usd)
            && is_valid_cost_usd(self.candidate_cost_usd)
            && is_valid_cost_usd(self.judge_cost_usd)
            && is_valid_cost_usd(self.foundry_reported_cost_usd)
            && is_valid_cost_usd(self.foundry_effective_cost_usd);
        if !all_components_valid {
            self.mark_non_finite_cost(
                "foundry_trial unified budget accounting observed non-finite or negative cost component (fail-closed)",
            );
            return;
        }
        if self.non_finite_cost_observed {
            self.mark_non_finite_cost(
                "foundry_trial unified budget accounting previously observed non-finite or negative cost (fail-closed)",
            );
            return;
        }

        let foundry_cell_cost = self.baseline_cost_usd + self.candidate_cost_usd;
        let floor_effective = self.foundry_reported_cost_usd.max(foundry_cell_cost);
        let foundry_effective_cost = self.foundry_effective_cost_usd.max(floor_effective);
        let total = foundry_effective_cost + self.judge_cost_usd;
        if !is_valid_cost_usd(foundry_cell_cost)
            || !is_valid_cost_usd(foundry_effective_cost)
            || !is_valid_cost_usd(total)
        {
            self.mark_non_finite_cost(
                "foundry_trial unified total cost overflowed to non-finite value (fail-closed)",
            );
            return;
        }
        self.foundry_effective_cost_usd = foundry_effective_cost;
        self.total_cost_usd = total;
    }

    pub(crate) fn merge_from(&mut self, other: &Self) {
        self.baseline_prompt_tokens = self
            .baseline_prompt_tokens
            .saturating_add(other.baseline_prompt_tokens);
        self.baseline_completion_tokens = self
            .baseline_completion_tokens
            .saturating_add(other.baseline_completion_tokens);
        self.baseline_total_tokens = self
            .baseline_total_tokens
            .saturating_add(other.baseline_total_tokens);
        self.candidate_prompt_tokens = self
            .candidate_prompt_tokens
            .saturating_add(other.candidate_prompt_tokens);
        self.candidate_completion_tokens = self
            .candidate_completion_tokens
            .saturating_add(other.candidate_completion_tokens);
        self.candidate_total_tokens = self
            .candidate_total_tokens
            .saturating_add(other.candidate_total_tokens);
        self.judge_prompt_tokens = self
            .judge_prompt_tokens
            .saturating_add(other.judge_prompt_tokens);
        self.judge_completion_tokens = self
            .judge_completion_tokens
            .saturating_add(other.judge_completion_tokens);
        self.judge_total_tokens = self
            .judge_total_tokens
            .saturating_add(other.judge_total_tokens);

        let self_valid = is_valid_cost_usd(self.baseline_cost_usd)
            && is_valid_cost_usd(self.candidate_cost_usd)
            && is_valid_cost_usd(self.judge_cost_usd)
            && is_valid_cost_usd(self.foundry_reported_cost_usd)
            && is_valid_cost_usd(self.foundry_effective_cost_usd);
        let other_valid = is_valid_cost_usd(other.baseline_cost_usd)
            && is_valid_cost_usd(other.candidate_cost_usd)
            && is_valid_cost_usd(other.judge_cost_usd)
            && is_valid_cost_usd(other.foundry_reported_cost_usd)
            && is_valid_cost_usd(other.foundry_effective_cost_usd);

        if self_valid && other_valid {
            let self_effective = self.foundry_effective_cost_usd.max(
                self.foundry_reported_cost_usd
                    .max(self.baseline_cost_usd + self.candidate_cost_usd),
            );
            let other_effective = other.foundry_effective_cost_usd.max(
                other
                    .foundry_reported_cost_usd
                    .max(other.baseline_cost_usd + other.candidate_cost_usd),
            );
            let next_base = self.baseline_cost_usd + other.baseline_cost_usd;
            let next_cand = self.candidate_cost_usd + other.candidate_cost_usd;
            let next_judge = self.judge_cost_usd + other.judge_cost_usd;
            let next_rep = self.foundry_reported_cost_usd + other.foundry_reported_cost_usd;
            let next_eff = self_effective + other_effective;
            if is_valid_cost_usd(next_base)
                && is_valid_cost_usd(next_cand)
                && is_valid_cost_usd(next_judge)
                && is_valid_cost_usd(next_rep)
                && is_valid_cost_usd(next_eff)
            {
                self.baseline_cost_usd = next_base;
                self.candidate_cost_usd = next_cand;
                self.judge_cost_usd = next_judge;
                self.foundry_reported_cost_usd = next_rep;
                self.foundry_effective_cost_usd = next_eff;
            } else {
                self.mark_non_finite_cost(
                    "foundry_trial merged cost overflowed to non-finite value (fail-closed)",
                );
            }
        } else {
            self.mark_non_finite_cost(
                "foundry_trial merge_from observed non-finite or negative cost value (fail-closed)",
            );
        }

        self.non_finite_cost_observed |= other.non_finite_cost_observed;
        self.budget_exceeded |= other.budget_exceeded;
        self.cost_budget_exceeded |= other.cost_budget_exceeded;
        self.token_budget_exceeded |= other.token_budget_exceeded;
        if self.budget_exceeded_reason.is_none() {
            self.budget_exceeded_reason = other.budget_exceeded_reason.clone();
        }
        self.recompute_totals();
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FoundryTrialBatchOutput {
    pub(crate) outcomes: Vec<FoundryTrialCaseOutcome>,
    pub(crate) summary: Value,
    pub(crate) budget: FoundryTrialBatchBudget,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct FoundryTrialVariantExpectation {
    pub(crate) variant_name: String,
    pub(crate) is_baseline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candidate_revision: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_configuration_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_body_digest: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct FoundryTrialReceiptExpectation {
    pub(crate) workflow_id: String,
    pub(crate) base_revision: Value,
    pub(crate) expected_base_config_digest: Option<String>,
    pub(crate) expected_candidate_config_digest: Option<String>,
    pub(crate) expected_base_body_digest: Option<String>,
    pub(crate) candidate_revision: Option<Value>,
    pub(crate) expected_release: Option<String>,
    pub(crate) expected_ontology: Option<String>,
    pub(crate) expected_dataset_snapshot_digest: Option<String>,
    pub(crate) expected_case_names: Vec<String>,
    pub(crate) expected_variants: Vec<FoundryTrialVariantExpectation>,
    pub(crate) require_zero_blocked_cases: bool,
    pub(crate) require_server_readback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct VerifiedFoundryTrialVariant {
    pub(crate) variant_name: String,
    pub(crate) is_baseline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candidate_revision: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) effective_model: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) configuration_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) body_digest: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct VerifiedFoundryTrialReceipt {
    pub(crate) receipt_id: String,
    pub(crate) digest_algorithm: String,
    pub(crate) input_digest: String,
    pub(crate) result_digest: String,
    pub(crate) receipt_digest: String,
    pub(crate) jcs_evidence_digest: String,
    pub(crate) workflow_id: String,
    pub(crate) base_revision: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candidate_config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_body_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candidate_revision: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ontology: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) release: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dataset_snapshot: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dataset_snapshot_digest: Option<String>,
    pub(crate) status: String,
    pub(crate) readback_verified: bool,
    pub(crate) blocked_case_count: usize,
    pub(crate) blocked_counts_total: usize,
    pub(crate) verified_variants: Vec<VerifiedFoundryTrialVariant>,
    pub(crate) canonical_receipt: Value,
    // MCP response metadata is not part of the signed receipt.
    #[serde(skip)]
    pub(crate) readback_classification: Option<Classification>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedFoundryTrialTarget {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server: McpServerRecord,
    pub(crate) target_kind: EvalTargetKind,
    pub(crate) workflow_id: Option<String>,
    pub(crate) base_revision: Option<Value>,
    pub(crate) candidate_revision: Option<Value>,
    pub(crate) expected_base_config_digest: Option<String>,
    pub(crate) expected_config_digest: Option<String>,
    pub(crate) expected_base_body_digest: Option<String>,
    pub(crate) expected_body_digest: Option<String>,
    pub(crate) expected_configuration_digest: Option<String>,
    pub(crate) expected_release: Option<String>,
    pub(crate) dataset_snapshot_object_set_id: Option<Uuid>,
    pub(crate) expected_dataset_snapshot_digest: Option<String>,
    pub(crate) function_name: Option<String>,
    pub(crate) variant_name: String,
    pub(crate) llm_override: Option<Value>,
    pub(crate) goal_override: Option<String>,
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

fn present(value: &Value) -> bool {
    !value.is_null() && !value.as_str().is_some_and(|s| s.trim().is_empty())
}

pub(crate) const EVAL_LABEL_FORMAT: &str = "Use PUBLIC, INTERNAL, CONFIDENTIAL or RESTRICTED as a string, or an object with sensitivity and optional compartments (up to 100 names).";

fn join_source_labels<'a>(
    mut label: Option<Classification>,
    sources: impl IntoIterator<Item = &'a Value>,
    expected: Option<&'a Value>,
) -> Result<Option<Classification>, &'static str> {
    let fields = sources
        .into_iter()
        .map(|s| (s, false))
        .chain(expected.map(|s| (s, true)));
    for (source, is_answer) in fields {
        for key in ["data_classification", "classification"] {
            let value = &source[key];
            if !present(value) {
                continue;
            }
            let Some(next) = Classification::from_eval_input(value) else {
                // A classifier can return an ordinary category as its answer.
                if is_answer && key == "classification" && value.get("sensitivity").is_none() {
                    continue;
                }
                return Err(key);
            };
            label = Some(match label {
                Some(existing) => existing.join(next).ok_or(key)?,
                None => next,
            });
        }
    }
    Ok(label)
}

/// A replay candidate receives the input but never the expected answer.
pub(crate) fn candidate_clearance_context(
    case: &EvalCase,
    target_ref: &Value,
) -> Option<FoundryClearanceContext> {
    resolve_foundry_clearance_context(case, target_ref, SourceScope::Candidate(None), &[], None)
}

/// Judges receive the expected answer. Proposal feedback can quote it.
/// None means ordinary case data. A malformed source is a refusal, never a fallback.
pub(crate) fn detect_foundry_clearance_context(
    case: &EvalCase,
    target_ref: &Value,
    execution_mode: EvalExecutionMode,
) -> Option<FoundryClearanceContext> {
    resolve_foundry_clearance_context(
        case,
        target_ref,
        SourceScope::Eval(execution_mode),
        &[],
        None,
    )
}

enum SourceScope {
    Candidate(Option<Uuid>),
    Eval(EvalExecutionMode),
    Fleet(Uuid),
}

/// Accumulate only the sources visible to one model. A rejected case must
/// leave the restrictions of earlier cases intact.
#[derive(Default)]
pub(crate) struct WorkflowSources {
    pub(crate) label: Option<Classification>,
    pub(crate) types: BTreeSet<String>,
}

impl WorkflowSources {
    pub(crate) fn include_trial_case(
        &mut self,
        case: &EvalCase,
        target_ref: &Value,
        server_id: Uuid,
    ) -> Result<(), String> {
        self.include(case, target_ref, SourceScope::Candidate(Some(server_id)))
    }

    pub(crate) fn include_specialist_case(
        &mut self,
        case: &EvalCase,
        server_id: Uuid,
    ) -> Result<(), String> {
        self.include(case, &Value::Null, SourceScope::Fleet(server_id))
    }

    fn include(
        &mut self,
        case: &EvalCase,
        target_ref: &Value,
        scope: SourceScope,
    ) -> Result<(), String> {
        let source = resolve_foundry_clearance_context(case, target_ref, scope, &[], None)
            .unwrap_or(FoundryClearanceContext::MissingServer);
        let FoundryClearanceContext::Source {
            classification,
            mut target_types,
            ..
        } = source
        else {
            return Err(source.refusal().0);
        };
        // The shared source reader already handles object.type. Foundry selects
        // the first available binding before reading its type, even for a $ref.
        if case.input.get("object").is_none()
            && let Some(object) = case.input["inputs"]
                .get("object")
                .or_else(|| case.input["evidence"][0].get("object"))
            && present(&object["type"])
        {
            let Some(name) = object["type"].as_str() else {
                return Err(FoundryClearanceContext::Invalid("object.type").refusal().0);
            };
            target_types.insert(name.trim().to_owned());
        }
        if let Some(next) = classification {
            self.label = Some(match &self.label {
                None => next,
                Some(current) => current.clone().join(next).ok_or_else(|| {
                    FoundryClearanceContext::Invalid("classification")
                        .refusal()
                        .0
                })?,
            });
        }
        self.types.extend(target_types);
        Ok(())
    }
}

/// Include both responses that carry trial output. An absent label never
/// cancels a known restriction. Judges and Fleet accept the same type fields.
pub(crate) fn join_trial_sources<'a>(
    mut classification: Option<Classification>,
    response_labels: &[Option<&Classification>],
    sources: impl IntoIterator<Item = &'a Value>,
) -> Result<(Option<Classification>, BTreeSet<String>), &'static str> {
    for &label in response_labels.iter().flatten() {
        classification = Some(match classification {
            None => label.clone(),
            Some(current) => current.join(label.clone()).ok_or("classification")?,
        });
    }
    let mut target_types = BTreeSet::new();
    for source in sources {
        for (field, value) in [
            ("target_type", &source["target_type"]),
            ("targetType", &source["targetType"]),
            ("object.type", &source["object"]["type"]),
            ("targetObject.type", &source["targetObject"]["type"]),
        ] {
            if !present(value) {
                continue;
            }
            let Some(name) = value.as_str() else {
                return Err(field);
            };
            target_types.insert(name.trim().to_owned());
        }
    }
    Ok((classification, target_types))
}

fn resolve_foundry_clearance_context(
    case: &EvalCase,
    target_ref: &Value,
    scope: SourceScope,
    response_labels: &[Option<&Classification>],
    result_item: Option<&Value>,
) -> Option<FoundryClearanceContext> {
    use FoundryClearanceContext::{Invalid, MissingServer, Source};
    let (trial, workflow_server, expected) = match scope {
        SourceScope::Candidate(server) => (false, server, None),
        SourceScope::Eval(mode) => (
            mode == EvalExecutionMode::FoundryTrial,
            None,
            case.expected.as_ref(),
        ),
        SourceScope::Fleet(id) => (false, Some(id), case.expected.as_ref()),
    };
    let sources = [&case.input, &case.grading_policy, target_ref];
    let all_sources = || sources.into_iter().chain(expected);
    let mut server = None;
    for source in all_sources() {
        for key in ["mcp_server_id", "foundry_mcp_server_id", "mcpServerId"] {
            let value = &source[key];
            if !present(value) {
                continue;
            }
            let Some(id) = value.as_str().and_then(|s| Uuid::parse_str(s.trim()).ok()) else {
                return Some(Invalid(key));
            };
            if workflow_server.is_some_and(|other| other != id)
                || server.replace(id).is_some_and(|other| other != id)
            {
                return Some(FoundryClearanceContext::ConflictingServers(key));
            }
        }
    }

    let marked = trial
        || server.is_some()
        || all_sources().any(|s| {
            present(&s["data_classification"])
                || s["classification"].get("sensitivity").is_some()
                || s["foundry_data"] == true
        })
        || [
            "fixtureActions",
            "fixture_actions",
            "fixtureEdits",
            "fixture_edits",
            "ontology",
            "scenario_diff",
            "scenarioDiff",
        ]
        .iter()
        .any(|key| present(&case.input[*key]))
        || matches!(
            case.grading_policy["kind"].as_str(),
            Some("foundry_eval_function" | "ontology_edits" | "foundry_trial_fixture")
        );
    let classification = if marked {
        match join_source_labels(None, sources, expected) {
            Ok(label) => label,
            Err(field) => return Some(Invalid(field)),
        }
    } else if workflow_server.is_some() {
        // The workflow server alone does not turn an ordinary category into a label.
        None
    } else {
        return None;
    };
    let (classification, target_types) = match join_trial_sources(
        classification,
        response_labels,
        all_sources().chain(result_item),
    ) {
        Ok(joined) => joined,
        Err(field) => return Some(Invalid(field)),
    };
    let Some(mcp_server_id) = server.or(workflow_server) else {
        return Some(MissingServer);
    };
    let trigger_reason = if trial {
        "execution_mode=foundry_trial"
    } else if classification.is_some() {
        "data_classification"
    } else {
        "mcp_server_id"
    };
    Some(Source {
        mcp_server_id,
        classification_known: classification.is_some()
            && response_labels.iter().all(Option::is_some)
            && case.input["foundry_classification_unknown"] != true,
        classification,
        target_types,
        trigger_reason,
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
    let server = state
        .get_mcp_server_by_id(mcp_server_id)
        .await
        .map_err(|error| {
            if error.status == axum::http::StatusCode::NOT_FOUND {
                error.with_error_code("MCP_SERVER_NOT_FOUND")
            } else {
                error
            }
        })?;
    let tool_name = resolve_foundry_tool_alias(
        &server,
        FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE,
        Some("check_model_clearance"),
    )
    .map_err(|error| error.with_error_code("MCP_TOOL_NOT_ALLOWED"))?;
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
    let response = crate::mcp_gateway::call_mcp_clearance_check(
        server_cfg,
        tool_name,
        &Value::Object(payload),
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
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

const MAX_FOUNDRY_REVISION: u64 = i32::MAX as u64;

fn get_non_null_alias<'a>(
    map: &'a Map<String, Value>,
    keys: &[&str],
    field_label: &str,
) -> Result<Option<&'a Value>, AppError> {
    let mut resolved: Option<(&str, &'a Value)> = None;
    for &key in keys {
        if let Some(val) = map.get(key)
            && !val.is_null()
        {
            if let Some((prev_key, prev_val)) = resolved {
                if prev_val != val {
                    return Err(AppError::bad_request(format!(
                        "conflicting values provided for {field_label} via '{prev_key}' and '{key}'"
                    )));
                }
            } else {
                resolved = Some((key, val));
            }
        }
    }
    Ok(resolved.map(|(_, val)| val))
}

fn parse_positive_revision_value(raw: &Value, field_name: &str) -> Result<Value, AppError> {
    let parsed = match raw {
        Value::Number(num) => num.as_u64(),
        Value::String(text) => text.trim().parse::<u64>().ok(),
        _ => None,
    };
    match parsed {
        Some(v) if (1..=MAX_FOUNDRY_REVISION).contains(&v) => Ok(json!(v)),
        Some(v) if v > MAX_FOUNDRY_REVISION => Err(AppError::bad_request(format!(
            "{field_name} exceeds maximum supported positive 32-bit integer revision ({MAX_FOUNDRY_REVISION})"
        ))),
        _ => Err(AppError::bad_request(format!(
            "{field_name} must be a positive integer revision number (1..={MAX_FOUNDRY_REVISION})"
        ))),
    }
}

fn parse_optional_sha256_digest(
    ref_obj: &Map<String, Value>,
    keys: &[&str],
    field_name: &str,
) -> Result<Option<String>, AppError> {
    let Some(raw) = get_non_null_alias(ref_obj, keys, field_name)? else {
        return Ok(None);
    };
    let Some(text) = raw.as_str() else {
        return Err(AppError::bad_request(format!(
            "{field_name} must be a 64-hex SHA-256 digest string"
        )));
    };
    let Some(hex_digest) = strip_sha256_prefix(text) else {
        return Err(AppError::bad_request(format!(
            "{field_name} must be a valid 64-hex SHA-256 digest (optional 'sha256:' prefix)"
        )));
    };
    Ok(Some(hex_digest))
}

pub(crate) fn normalize_revision_key(val: &Value) -> Option<String> {
    match val {
        Value::Number(n) => n.as_u64().filter(|&v| v > 0).map(|v| v.to_string()),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else if let Ok(v) = trimmed.parse::<u64>() {
                (v > 0).then(|| v.to_string())
            } else {
                Some(trimmed.to_string())
            }
        }
        _ => None,
    }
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

    // Fail-closed normalized flat-field guard (Finding #4 / A02 + Gate-2 P1-3):
    // `foundry_workflow_revision` NEVER accepts flat top-level LLM fields (`provider`, `model`,
    // `system_prompt`, `systemPrompt`, `no_tool_reminder`, `noToolReminder`, or any case/separator
    // variant such as `Provider`, `Model`, `System-Prompt`, `No_Tool_Reminder`, even if null).
    // Callers must pass overrides nested under
    // `target_ref.llm: { model: { provider, name }, systemPrompt?, noToolReminder? }`
    // and/or `target_ref.goal`, or specify immutable `target_ref.candidate_revision`.
    if target_kind == EvalTargetKind::FoundryWorkflowRevision {
        let mut present_flat: Vec<&str> = ref_obj
            .keys()
            .map(String::as_str)
            .filter(|key| {
                matches!(
                    key.to_ascii_lowercase().replace(['_', '-'], "").as_str(),
                    "provider" | "model" | "systemprompt" | "notoolreminder"
                )
            })
            .collect();
        present_flat.sort_unstable();
        if !present_flat.is_empty() {
            return Err(AppError::bad_request(format!(
                "target_kind 'foundry_workflow_revision' does not accept flat top-level target_ref field(s) [{}]; pass model/prompt overrides nested under target_ref.llm: {{ model: {{ provider, name }}, systemPrompt?, noToolReminder? }} and/or target_ref.goal, or specify immutable target_ref.candidate_revision",
                present_flat.join(", ")
            )));
        }
    }

    let mcp_server_id = get_non_null_alias(
        ref_obj,
        &["mcp_server_id", "foundry_mcp_server_id", "mcpServerId"],
        "target_ref.mcp_server_id",
    )?
    .and_then(Value::as_str)
    .and_then(|s| Uuid::parse_str(s.trim()).ok())
    .ok_or_else(|| {
        AppError::bad_request(
            "execution_mode='foundry_trial' requires a valid UUID target_ref.mcp_server_id",
        )
    })?;
    let server = state.get_mcp_server_by_id(mcp_server_id).await?;
    let workflow_id = get_non_null_alias(
        ref_obj,
        &["workflow_id", "workflowId"],
        "target_ref.workflow_id",
    )?
    .and_then(Value::as_str)
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .map(str::to_string);
    let base_revision = match get_non_null_alias(
        ref_obj,
        &["base_revision", "baseRevision"],
        "target_ref.base_revision",
    )? {
        Some(raw) => Some(parse_positive_revision_value(
            raw,
            "target_ref.base_revision",
        )?),
        None => None,
    };
    let candidate_revision = match get_non_null_alias(
        ref_obj,
        &["candidate_revision", "candidateRevision"],
        "target_ref.candidate_revision",
    )? {
        Some(raw) => Some(parse_positive_revision_value(
            raw,
            "target_ref.candidate_revision",
        )?),
        None => None,
    };
    let expected_base_config_digest = parse_optional_sha256_digest(
        ref_obj,
        &[
            "expected_base_config_digest",
            "expectedBaseConfigDigest",
            "base_config_digest",
            "baseConfigDigest",
        ],
        "target_ref.expected_base_config_digest",
    )?;
    let expected_config_digest = parse_optional_sha256_digest(
        ref_obj,
        &[
            "expected_config_digest",
            "expectedConfigDigest",
            "config_digest",
            "configDigest",
            "candidate_config_digest",
            "candidateConfigDigest",
        ],
        "target_ref.expected_config_digest",
    )?;
    let expected_base_body_digest = parse_optional_sha256_digest(
        ref_obj,
        &[
            "expected_base_body_digest",
            "expectedBaseBodyDigest",
            "base_body_digest",
            "baseBodyDigest",
        ],
        "target_ref.expected_base_body_digest",
    )?;
    let expected_body_digest = parse_optional_sha256_digest(
        ref_obj,
        &[
            "expected_body_digest",
            "expectedBodyDigest",
            "body_digest",
            "bodyDigest",
        ],
        "target_ref.expected_body_digest",
    )?;
    let expected_configuration_digest = parse_optional_sha256_digest(
        ref_obj,
        &[
            "expected_configuration_digest",
            "expectedConfigurationDigest",
            "configuration_digest",
            "configurationDigest",
        ],
        "target_ref.expected_configuration_digest",
    )?;
    let expected_release = get_non_null_alias(
        ref_obj,
        &["expected_release", "expectedRelease", "release"],
        "target_ref.expected_release",
    )?
    .and_then(Value::as_str)
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .map(str::to_string);
    let (dataset_snapshot_object_set_id, expected_dataset_snapshot_digest) = if let Some(ds_val) =
        get_non_null_alias(
            ref_obj,
            &["dataset_snapshot", "datasetSnapshot"],
            "target_ref.dataset_snapshot",
        )? {
        let Some(ds_obj) = ds_val.as_object() else {
            return Err(AppError::bad_request(
                "target_ref.dataset_snapshot must be a JSON object { object_set_id?, snapshot_digest? }",
            ));
        };
        let obj_set_id = if let Some(raw_id) = get_non_null_alias(
            ds_obj,
            &["object_set_id", "objectSetId"],
            "target_ref.dataset_snapshot.object_set_id",
        )? {
            let Some(id) = raw_id.as_str().and_then(|s| Uuid::parse_str(s.trim()).ok()) else {
                return Err(AppError::bad_request(
                    "target_ref.dataset_snapshot.object_set_id must be a valid UUID",
                ));
            };
            Some(id)
        } else {
            None
        };
        let snap_digest = parse_optional_sha256_digest(
            ds_obj,
            &["snapshot_digest", "snapshotDigest", "digest"],
            "target_ref.dataset_snapshot.snapshot_digest",
        )?;
        (obj_set_id, snap_digest)
    } else {
        let top_snap_digest = parse_optional_sha256_digest(
            ref_obj,
            &[
                "expected_dataset_snapshot_digest",
                "expectedDatasetSnapshotDigest",
                "dataset_snapshot_digest",
                "datasetSnapshotDigest",
            ],
            "target_ref.expected_dataset_snapshot_digest",
        )?;
        (None, top_snap_digest)
    };
    let function_name = get_non_null_alias(
        ref_obj,
        &["function_name", "functionName"],
        "target_ref.function_name",
    )?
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

    let goal_override = if let Some(goal_val) = ref_obj.get("goal").filter(|v| !v.is_null()) {
        let Some(goal_str) = goal_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(AppError::bad_request(
                "target_ref.goal must be a non-empty string",
            ));
        };
        Some(goal_str.to_string())
    } else {
        None
    };

    let llm_override = build_foundry_variant_llm(target_kind, ref_obj, agent_version)?;

    // Immutable candidateRevision binding (Finding #5):
    // Combining immutable candidateRevision with inline llm or goal overrides is forbidden fail-closed.
    if candidate_revision.is_some() && (llm_override.is_some() || goal_override.is_some()) {
        return Err(AppError::bad_request(
            "target_ref.candidate_revision cannot be combined with inline target_ref.llm or target_ref.goal overrides; evaluate the immutable candidate_revision directly or omit candidate_revision to evaluate inline overrides against base_revision",
        ));
    }

    let explicit_variant_name = get_non_null_alias(
        ref_obj,
        &["variant_name", "variantName"],
        "target_ref.variant_name",
    )?
    .and_then(Value::as_str)
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .map(str::to_string);
    let has_explicit_override =
        candidate_revision.is_some() || llm_override.is_some() || goal_override.is_some();
    if has_explicit_override
        && explicit_variant_name
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case("baseline"))
    {
        return Err(AppError::bad_request(
            "target_ref.variant_name cannot be 'baseline' when candidate_revision or inline llm/goal overrides are specified",
        ));
    }
    let variant_name = explicit_variant_name
        .or_else(|| {
            if target_kind == EvalTargetKind::FoundryWorkflowRevision && !has_explicit_override {
                None
            } else {
                label
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("baseline"))
                    .map(str::to_string)
            }
        })
        .unwrap_or_else(|| match target_kind {
            EvalTargetKind::FoundryWorkflowRevision => {
                if let Some(ref cand_rev) = candidate_revision {
                    let rev_str =
                        normalize_revision_key(cand_rev).unwrap_or_else(|| "candidate".to_string());
                    format!("candidate-rev-{rev_str}")
                } else if has_explicit_override {
                    "candidate".to_string()
                } else {
                    "baseline".to_string()
                }
            }
            EvalTargetKind::AgentVersion => "agent_version".to_string(),
            EvalTargetKind::ModelConfig => "model_config".to_string(),
            EvalTargetKind::FoundryFunction => "baseline".to_string(),
        });

    let (provider_label, model_label) = extract_provider_model_labels(
        llm_override.as_ref(),
        ref_obj,
        candidate_revision.as_ref(),
        agent_version,
        function_name.as_deref(),
    );

    Ok(ResolvedFoundryTrialTarget {
        mcp_server_id,
        mcp_server: server,
        target_kind,
        workflow_id,
        base_revision,
        candidate_revision,
        expected_base_config_digest,
        expected_config_digest,
        expected_base_body_digest,
        expected_body_digest,
        expected_configuration_digest,
        expected_release,
        dataset_snapshot_object_set_id,
        expected_dataset_snapshot_digest,
        function_name,
        variant_name,
        llm_override,
        goal_override,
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
        let allowed_llm_keys = [
            "model",
            "provider",
            "systemPrompt",
            "system_prompt",
            "noToolReminder",
            "no_tool_reminder",
        ];
        let unknown_keys: Vec<&str> = llm_map
            .keys()
            .map(String::as_str)
            .filter(|k| !allowed_llm_keys.contains(k))
            .collect();
        if !unknown_keys.is_empty() {
            return Err(AppError::bad_request(format!(
                "target_ref.llm contains unsupported field(s) [{}]; expected model ({{ provider, name }}), systemPrompt, and/or noToolReminder",
                unknown_keys.join(", ")
            )));
        }
        let mut normalized = Map::new();
        let llm_provider_val = llm_map.get("provider").filter(|v| !v.is_null());
        let llm_model_val = llm_map.get("model").filter(|v| !v.is_null());
        if let Some(raw_provider) = llm_provider_val {
            let valid_provider = raw_provider
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if valid_provider.is_none() {
                return Err(AppError::bad_request(
                    "target_ref.llm.provider must be a non-empty string",
                ));
            }
            if llm_model_val.is_none() || llm_model_val.is_some_and(Value::is_object) {
                return Err(AppError::bad_request(
                    "target_ref.llm.provider requires a string target_ref.llm.model, or use target_ref.llm.model: { provider, name }",
                ));
            }
        }
        if let Some(model_val) = llm_model_val {
            if let Some(model_obj) = model_val.as_object() {
                let provider = model_obj
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        AppError::bad_request(
                            "target_ref.llm.model.provider must be a non-empty string",
                        )
                    })?;
                let name =
                    get_non_null_alias(model_obj, &["name", "model"], "target_ref.llm.model.name")?
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            AppError::bad_request(
                                "target_ref.llm.model.name must be a non-empty string",
                            )
                        })?;
                normalized.insert(
                    "model".to_string(),
                    json!({ "provider": provider, "name": name }),
                );
            } else if let Some(model_str) =
                model_val.as_str().map(str::trim).filter(|s| !s.is_empty())
            {
                let provider = llm_provider_val
                    .or_else(|| ref_obj.get("provider").filter(|v| !v.is_null()))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        AppError::bad_request(
                            "target_ref.llm.model string requires target_ref.llm.provider (or pass target_ref.llm.model: { provider, name })",
                        )
                    })?;
                normalized.insert(
                    "model".to_string(),
                    json!({ "provider": provider, "name": model_str }),
                );
            } else {
                return Err(AppError::bad_request(
                    "target_ref.llm.model must be an object { provider, name }",
                ));
            }
        }
        if let Some(sp_val) = get_non_null_alias(
            llm_map,
            &["systemPrompt", "system_prompt"],
            "target_ref.llm.systemPrompt",
        )? {
            let Some(sp) = sp_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                return Err(AppError::bad_request(
                    "target_ref.llm.systemPrompt must be a non-empty string",
                ));
            };
            normalized.insert("systemPrompt".to_string(), json!(sp));
        }
        if let Some(ntr_val) = get_non_null_alias(
            llm_map,
            &["noToolReminder", "no_tool_reminder"],
            "target_ref.llm.noToolReminder",
        )? {
            let Some(ntr) = ntr_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                return Err(AppError::bad_request(
                    "target_ref.llm.noToolReminder must be a non-empty string",
                ));
            };
            normalized.insert("noToolReminder".to_string(), json!(ntr));
        }
        if normalized.is_empty() {
            return Err(AppError::bad_request(
                "target_ref.llm must specify at least one of model ({ provider, name }), systemPrompt, or noToolReminder",
            ));
        }
        return Ok(Some(Value::Object(normalized)));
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
            if let Some(sp) = get_non_null_alias(
                ref_obj,
                &["system_prompt", "systemPrompt"],
                "target_ref.systemPrompt",
            )?
            .and_then(Value::as_str)
            {
                llm.insert("systemPrompt".to_string(), json!(sp));
            }
            if let Some(ntr_val) = get_non_null_alias(
                ref_obj,
                &["no_tool_reminder", "noToolReminder"],
                "target_ref.noToolReminder",
            )? {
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
    candidate_revision: Option<&Value>,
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
        .filter(|v| !v.is_null())
        .or_else(|| ref_obj.get("workflowId").filter(|v| !v.is_null()))
        .and_then(Value::as_str)
        .unwrap_or("workflow");
    if let Some(cand_rev) = candidate_revision {
        let rev_str = normalize_revision_key(cand_rev).unwrap_or_else(|| "candidate".to_string());
        return ("foundry".to_string(), format!("{wf}@cand-rev-{rev_str}"));
    }
    let rev = ref_obj
        .get("base_revision")
        .filter(|v| !v.is_null())
        .or_else(|| ref_obj.get("baseRevision").filter(|v| !v.is_null()))
        .map(|v| v.to_string().trim_matches('"').to_string())
        .unwrap_or_else(|| "base".to_string());
    ("foundry".to_string(), format!("{wf}@rev-{rev}"))
}

pub(crate) fn compute_jcs_sha256_hex(value: &Value) -> String {
    let canonical = jcs_string(value);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

pub(crate) fn compute_eval_dataset_snapshot_digest(cases: &[EvalCase]) -> String {
    let mut canonical_cases: Vec<Value> = cases
        .iter()
        .map(|c| {
            json!({
                "id": c.id,
                "dataset_id": c.dataset_id,
                "input": c.input,
                "expected": c.expected,
                "grading_policy": c.grading_policy,
            })
        })
        .collect();
    canonical_cases.sort_by(|a, b| {
        let a_id = a.get("id").and_then(Value::as_str).unwrap_or_default();
        let b_id = b.get("id").and_then(Value::as_str).unwrap_or_default();
        a_id.cmp(b_id)
    });
    compute_jcs_sha256_hex(&json!({
        "kind": "mdn-eval-dataset-snapshot-v1",
        "cases": canonical_cases,
    }))
}

pub(crate) fn compute_wire_cases_snapshot_digest(wire_cases: &[Value]) -> String {
    let mut canonical_cases = wire_cases.to_vec();
    canonical_cases.sort_by(|a, b| {
        let a_name = a.get("name").and_then(Value::as_str).unwrap_or_default();
        let b_name = b.get("name").and_then(Value::as_str).unwrap_or_default();
        a_name.cmp(b_name)
    });
    compute_jcs_sha256_hex(&json!({
        "kind": "mdn-foundry-trial-cases-snapshot-v1",
        "cases": canonical_cases,
    }))
}

fn get_non_null_receipt_alias<'a>(
    map: &'a Map<String, Value>,
    keys: &[&str],
    field_label: &str,
) -> Result<Option<&'a Value>, String> {
    let mut resolved: Option<(&str, &'a Value)> = None;
    for &key in keys {
        if let Some(val) = map.get(key)
            && !val.is_null()
        {
            if let Some((prev_key, prev_val)) = resolved {
                if prev_val != val {
                    return Err(format!(
                        "Foundry trial receipt has conflicting values for {field_label} via '{prev_key}' and '{key}'"
                    ));
                }
            } else {
                resolved = Some((key, val));
            }
        }
    }
    Ok(resolved.map(|(_, val)| val))
}

fn parse_optional_receipt_revision<'a>(
    obj: &'a Map<String, Value>,
    keys: &[&str],
    label: &str,
) -> Result<Option<(String, &'a Value)>, String> {
    let Some(raw) = get_non_null_receipt_alias(obj, keys, label)? else {
        return Ok(None);
    };
    let key = normalize_revision_key(raw)
        .ok_or_else(|| format!("Foundry trial receipt {label} has invalid revision value {raw}"))?;
    Ok(Some((key, raw)))
}

fn parse_blocked_counts_total(obj: &Map<String, Value>) -> Result<Option<usize>, String> {
    let Some(raw) =
        get_non_null_receipt_alias(obj, &["blockedCounts", "blocked_counts"], "blockedCounts")?
    else {
        return Ok(None);
    };
    let Some(map) = raw.as_object() else {
        return Err("Foundry trial receipt blockedCounts must be a JSON object".to_string());
    };
    let mut explicit_total: Option<u64> = None;
    let mut component_sum: u64 = 0;
    let mut has_component_keys = false;
    for (k, v) in map {
        let Some(count) = v.as_u64() else {
            return Err(format!(
                "Foundry trial receipt blockedCounts['{k}'] must be a non-negative integer, got {v}"
            ));
        };
        if k == "total" {
            explicit_total = Some(count);
        } else {
            has_component_keys = true;
            component_sum = component_sum.saturating_add(count);
        }
    }
    if let Some(total) = explicit_total
        && has_component_keys
        && total != component_sum
    {
        return Err(format!(
            "Foundry trial receipt blockedCounts.total ({total}) does not match sum of blockedCounts components ({component_sum})"
        ));
    }
    let resolved = explicit_total.unwrap_or(component_sum);
    let resolved_usize = usize::try_from(resolved).map_err(|_| {
        format!(
            "Foundry trial receipt blockedCounts total ({resolved}) exceeds platform usize range"
        )
    })?;
    Ok(Some(resolved_usize))
}

fn cell_is_blocked(cell: &Value) -> bool {
    let status = cell
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let has_blocked_reason = cell
        .get("blockedReason")
        .or_else(|| cell.get("blocked_reason"))
        .and_then(Value::as_str)
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    status == "blocked" || has_blocked_reason
}

fn extract_optional_hex_digest(val: Option<&Value>, label: &str) -> Result<Option<String>, String> {
    let Some(raw) = val.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(s) = raw.as_str() else {
        return Err(format!("{label} must be a 64-hex SHA-256 string"));
    };
    let Some(hex_digest) = strip_sha256_prefix(s) else {
        return Err(format!("{label} is not a valid 64-hex SHA-256 digest"));
    };
    Ok(Some(hex_digest))
}

fn verify_effective_model_matches(
    actual_model: Option<&Value>,
    expected_provider: Option<&str>,
    expected_model: Option<&str>,
    context_label: &str,
) -> Result<(), String> {
    if expected_provider.is_none() && expected_model.is_none() {
        return Ok(());
    }
    let Some(model_obj) = actual_model.and_then(Value::as_object) else {
        return Err(format!(
            "{context_label} missing effectiveModel while expected provider={expected_provider:?} model={expected_model:?}"
        ));
    };
    if let Some(exp_p) = expected_provider.filter(|s| !s.is_empty()) {
        let actual_p = model_obj
            .get("provider")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!("{context_label} effectiveModel missing provider (expected '{exp_p}')")
            })?;
        if actual_p != exp_p {
            return Err(format!(
                "{context_label} effectiveModel.provider mismatch: expected '{exp_p}', got '{actual_p}'"
            ));
        }
    }
    if let Some(exp_m) = expected_model.filter(|s| !s.is_empty()) {
        let actual_m = model_obj
            .get("name")
            .or_else(|| model_obj.get("model"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!("{context_label} effectiveModel missing name (expected '{exp_m}')")
            })?;
        if actual_m != exp_m {
            return Err(format!(
                "{context_label} effectiveModel.name mismatch: expected '{exp_m}', got '{actual_m}'"
            ));
        }
    }
    Ok(())
}

// Foundry reserves the exact name "baseline". Older receipts may omit the flag,
// but a supplied flag must agree with the name before any scoring or accounting.
fn receipt_variant_name<'a>(item: &'a Value, field: &str) -> Result<&'a str, String> {
    let name = item
        .get(field)
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty() && name.trim() == *name)
        .ok_or_else(|| format!("Foundry trial receipt missing or invalid variant {field}"))?;
    if let Some(flag) = item.get("isBaseline")
        && flag.as_bool() != Some(name == "baseline")
    {
        return Err(format!(
            "Foundry trial receipt isBaseline disagrees with variant '{name}'"
        ));
    }
    Ok(name)
}

fn validate_receipt_cost(item: &Value, source: &str) -> Result<(), String> {
    if let Some(cost) = item.get("costUsd")
        && !cost.as_f64().is_some_and(is_valid_cost_usd)
    {
        return Err(format!(
            "Foundry trial receipt {source}.costUsd must be a finite non-negative number"
        ));
    }
    Ok(())
}

/// Shared fail-closed Foundry trial receipt verifier (pure payload verification core).
///
/// Validates:
/// - `receiptId`, `digestAlgorithm == "mdn-jcs-v1"`, and 64-hex `inputDigest`/`resultDigest`/`receiptDigest`
/// - Server-side `ontology_get_trial_workflow_receipt` readback parity across digests, target identity, `variants`, `results`, `blockedCounts`, `budget`, and `status`
/// - Exact target identity (`workflowId`, `baseRevision`, optional `baseBodyDigest`, `candidateRevision`, `effectiveModel`, `configurationDigest`, `bodyDigest`, `release`, `ontology`, `datasetSnapshotDigest`)
/// - Complete case/variant coverage (zero silently dropped cases, no duplicate cells, `blockedCounts` parity, optional zero-blocked-cases enforcement)
pub(crate) fn verify_foundry_trial_receipt_payloads(
    inline_receipt: &Value,
    readback_receipt: Option<&Value>,
    expectation: &FoundryTrialReceiptExpectation,
) -> Result<VerifiedFoundryTrialReceipt, String> {
    let Some(inline_obj) = inline_receipt.as_object() else {
        return Err("Foundry trial receipt payload must be a JSON object".to_string());
    };
    let receipt_id = inline_obj
        .get("receiptId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Foundry trial receipt missing non-empty receiptId".to_string())?
        .to_string();
    let digest_algorithm = inline_obj
        .get("digestAlgorithm")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    if digest_algorithm != "mdn-jcs-v1" {
        return Err(format!(
            "Foundry trial receipt digestAlgorithm must be 'mdn-jcs-v1', got '{digest_algorithm}'"
        ));
    }
    let input_digest =
        extract_optional_hex_digest(inline_obj.get("inputDigest"), "inputDigest")?
            .ok_or_else(|| "Foundry trial receipt missing valid 64-hex inputDigest".to_string())?;
    let result_digest =
        extract_optional_hex_digest(inline_obj.get("resultDigest"), "resultDigest")?
            .ok_or_else(|| "Foundry trial receipt missing valid 64-hex resultDigest".to_string())?;
    let receipt_digest =
        extract_optional_hex_digest(inline_obj.get("receiptDigest"), "receiptDigest")?.ok_or_else(
            || "Foundry trial receipt missing valid 64-hex receiptDigest".to_string(),
        )?;
    let inline_results = inline_obj
        .get("results")
        .filter(|v| v.is_array())
        .ok_or_else(|| "Foundry trial receipt missing results array".to_string())?;
    let inline_results_jcs = compute_jcs_sha256_hex(inline_results);
    let inline_base_body_digest =
        extract_optional_hex_digest(inline_obj.get("baseBodyDigest"), "baseBodyDigest")?;

    let readback_verified = if let Some(rb) = readback_receipt {
        let Some(rb_obj) = rb.as_object() else {
            return Err(
                "Foundry get_trial_workflow_receipt readback returned non-object payload (fail-closed)"
                    .to_string(),
            );
        };
        let rb_receipt_id = rb_obj
            .get("receiptId")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        if rb_receipt_id != receipt_id {
            return Err(format!(
                "Foundry receipt readback receiptId mismatch: expected '{receipt_id}', got '{rb_receipt_id}'"
            ));
        }
        let rb_algo = rb_obj
            .get("digestAlgorithm")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        if rb_algo != "mdn-jcs-v1" {
            return Err(format!(
                "Foundry receipt readback digestAlgorithm mismatch: expected 'mdn-jcs-v1', got '{rb_algo}'"
            ));
        }
        let rb_input_digest =
            extract_optional_hex_digest(rb_obj.get("inputDigest"), "readback.inputDigest")?
                .ok_or_else(|| {
                    "Foundry receipt readback missing valid 64-hex inputDigest".to_string()
                })?;
        let rb_result_digest =
            extract_optional_hex_digest(rb_obj.get("resultDigest"), "readback.resultDigest")?
                .ok_or_else(|| {
                    "Foundry receipt readback missing valid 64-hex resultDigest".to_string()
                })?;
        let rb_receipt_digest =
            extract_optional_hex_digest(rb_obj.get("receiptDigest"), "readback.receiptDigest")?
                .ok_or_else(|| {
                    "Foundry receipt readback missing valid 64-hex receiptDigest".to_string()
                })?;
        if rb_input_digest != input_digest
            || rb_result_digest != result_digest
            || rb_receipt_digest != receipt_digest
        {
            return Err(
                "Foundry get_trial_workflow_receipt readback digest mismatch (fail-closed)"
                    .to_string(),
            );
        }
        let rb_base_body_digest =
            extract_optional_hex_digest(rb_obj.get("baseBodyDigest"), "readback.baseBodyDigest")?;
        if rb_base_body_digest != inline_base_body_digest {
            return Err(
                "Foundry get_trial_workflow_receipt readback baseBodyDigest mismatch (fail-closed)"
                    .to_string(),
            );
        }
        for digest_key in ["baseConfigDigest", "candidateConfigDigest", "configDigest"] {
            let iv = extract_optional_hex_digest(inline_obj.get(digest_key), digest_key)?;
            let rv = extract_optional_hex_digest(
                rb_obj.get(digest_key),
                &format!("readback.{digest_key}"),
            )?;
            if iv != rv {
                return Err(format!(
                    "Foundry get_trial_workflow_receipt readback {digest_key} mismatch (fail-closed)"
                ));
            }
        }
        let inline_cand_rev = parse_optional_receipt_revision(
            inline_obj,
            &["candidateRevision", "candidate_revision"],
            "candidateRevision",
        )?;
        let rb_cand_rev = parse_optional_receipt_revision(
            rb_obj,
            &["candidateRevision", "candidate_revision"],
            "readback.candidateRevision",
        )?;
        if inline_cand_rev.as_ref().map(|(k, _)| k) != rb_cand_rev.as_ref().map(|(k, _)| k) {
            return Err(
                "Foundry get_trial_workflow_receipt readback candidateRevision mismatch (fail-closed)"
                    .to_string(),
            );
        }
        let inline_wf = inline_obj
            .get("workflowId")
            .and_then(Value::as_str)
            .map(str::trim);
        let rb_wf = rb_obj
            .get("workflowId")
            .and_then(Value::as_str)
            .map(str::trim);
        if inline_wf != rb_wf {
            return Err(
                "Foundry get_trial_workflow_receipt readback workflowId mismatch (fail-closed)"
                    .to_string(),
            );
        }
        let inline_base_rev = inline_obj
            .get("baseRevision")
            .and_then(normalize_revision_key);
        let rb_base_rev = rb_obj.get("baseRevision").and_then(normalize_revision_key);
        if inline_base_rev != rb_base_rev {
            return Err(
                "Foundry get_trial_workflow_receipt readback baseRevision mismatch (fail-closed)"
                    .to_string(),
            );
        }
        if inline_obj.get("release").and_then(Value::as_str)
            != rb_obj.get("release").and_then(Value::as_str)
            || inline_obj.get("ontology").and_then(Value::as_str)
                != rb_obj.get("ontology").and_then(Value::as_str)
            || inline_obj.get("status").and_then(Value::as_str)
                != rb_obj.get("status").and_then(Value::as_str)
        {
            return Err(
                "Foundry get_trial_workflow_receipt readback release/ontology/status mismatch (fail-closed)"
                    .to_string(),
            );
        }
        let rb_results = rb_obj
            .get("results")
            .filter(|v| v.is_array())
            .ok_or_else(|| "Foundry receipt readback missing results array".to_string())?;
        if compute_jcs_sha256_hex(rb_results) != inline_results_jcs {
            return Err(
                "Foundry get_trial_workflow_receipt readback results payload mismatch (fail-closed)"
                    .to_string(),
            );
        }
        for key in [
            "version",
            "variants",
            "blockedCounts",
            "budget",
            "datasetSnapshot",
            "caseObjectVersions",
        ] {
            match (inline_obj.get(key), rb_obj.get(key)) {
                (Some(iv), Some(rv)) => {
                    if compute_jcs_sha256_hex(iv) != compute_jcs_sha256_hex(rv) {
                        return Err(format!(
                            "Foundry get_trial_workflow_receipt readback '{key}' payload mismatch (fail-closed)"
                        ));
                    }
                }
                (None, None) => {}
                _ => {
                    return Err(format!(
                        "Foundry get_trial_workflow_receipt readback '{key}' presence mismatch (fail-closed)"
                    ));
                }
            }
        }
        true
    } else if expectation.require_server_readback {
        return Err(
            "Foundry trial receipt missing mandatory server-side get_trial_workflow_receipt readback (fail-closed)"
                .to_string(),
        );
    } else {
        false
    };

    let canonical_receipt = readback_receipt.unwrap_or(inline_receipt);
    let canon_obj = canonical_receipt
        .as_object()
        .expect("canonical receipt verified as JSON object");

    // Verify exact target workflowId and baseRevision.
    let actual_workflow_id = canon_obj
        .get("workflowId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Foundry trial receipt missing workflowId".to_string())?;
    let expected_wf_trimmed = expectation.workflow_id.trim();
    if !expected_wf_trimmed.is_empty() && actual_workflow_id != expected_wf_trimmed {
        return Err(format!(
            "Foundry trial receipt workflowId mismatch: expected '{expected_wf_trimmed}', got '{actual_workflow_id}'"
        ));
    }

    let actual_base_rev_val = canon_obj
        .get("baseRevision")
        .filter(|v| !v.is_null())
        .ok_or_else(|| "Foundry trial receipt missing baseRevision".to_string())?;
    let actual_base_rev_key = normalize_revision_key(actual_base_rev_val)
        .ok_or_else(|| "Foundry trial receipt baseRevision is invalid".to_string())?;
    if !expectation.base_revision.is_null() {
        let expected_base_rev_key = normalize_revision_key(&expectation.base_revision)
            .ok_or_else(|| "expected base_revision is invalid".to_string())?;
        if actual_base_rev_key != expected_base_rev_key {
            return Err(format!(
                "Foundry trial receipt baseRevision mismatch: expected '{expected_base_rev_key}', got '{actual_base_rev_key}'"
            ));
        }
    }

    let actual_base_config_digest =
        extract_optional_hex_digest(canon_obj.get("baseConfigDigest"), "baseConfigDigest")?;
    if let Some(ref exp_bcd) = expectation.expected_base_config_digest {
        let exp_bcd_hex = strip_sha256_prefix(exp_bcd).ok_or_else(|| {
            "expected_base_config_digest is not a valid 64-hex SHA-256".to_string()
        })?;
        match actual_base_config_digest.as_deref() {
            Some(actual) if actual == exp_bcd_hex => {}
            Some(actual) => {
                return Err(format!(
                    "Foundry trial receipt baseConfigDigest mismatch: expected '{exp_bcd_hex}', got '{actual}'"
                ));
            }
            None => {
                return Err(format!(
                    "Foundry trial receipt missing baseConfigDigest (expected '{exp_bcd_hex}')"
                ));
            }
        }
    }
    let actual_candidate_config_digest = extract_optional_hex_digest(
        canon_obj.get("candidateConfigDigest"),
        "candidateConfigDigest",
    )?;
    let actual_config_digest =
        extract_optional_hex_digest(canon_obj.get("configDigest"), "configDigest")?;
    if let Some(ref exp_ccd) = expectation.expected_candidate_config_digest {
        let exp_ccd_hex = strip_sha256_prefix(exp_ccd).ok_or_else(|| {
            "expected_candidate_config_digest is not a valid 64-hex SHA-256".to_string()
        })?;
        match actual_candidate_config_digest
            .as_deref()
            .or(actual_config_digest.as_deref())
        {
            Some(actual) if actual == exp_ccd_hex => {}
            Some(actual) => {
                return Err(format!(
                    "Foundry trial receipt candidateConfigDigest/configDigest mismatch: expected '{exp_ccd_hex}', got '{actual}'"
                ));
            }
            None => {
                return Err(format!(
                    "Foundry trial receipt missing candidateConfigDigest/configDigest (expected '{exp_ccd_hex}')"
                ));
            }
        }
    }

    let actual_base_body_digest =
        extract_optional_hex_digest(canon_obj.get("baseBodyDigest"), "baseBodyDigest")?;
    if let Some(ref exp_bbd) = expectation.expected_base_body_digest {
        let exp_bbd_hex = strip_sha256_prefix(exp_bbd)
            .ok_or_else(|| "expected_base_body_digest is not a valid 64-hex SHA-256".to_string())?;
        match actual_base_body_digest.as_deref() {
            Some(actual) if actual == exp_bbd_hex => {}
            Some(actual) => {
                return Err(format!(
                    "Foundry trial receipt baseBodyDigest mismatch: expected '{exp_bbd_hex}', got '{actual}'"
                ));
            }
            None => {
                return Err(format!(
                    "Foundry trial receipt missing baseBodyDigest (expected '{exp_bbd_hex}')"
                ));
            }
        }
    }

    let top_candidate_rev_parsed = parse_optional_receipt_revision(
        canon_obj,
        &["candidateRevision", "candidate_revision"],
        "candidateRevision",
    )?;
    let top_candidate_rev = top_candidate_rev_parsed.as_ref().map(|(_, v)| *v);
    let expected_top_cand_rev_key = match expectation.candidate_revision.as_ref() {
        Some(exp_cr) => Some(
            normalize_revision_key(exp_cr)
                .ok_or_else(|| "expected candidate_revision is invalid".to_string())?,
        ),
        None => None,
    };
    let top_proves_candidate_rev = match (
        expected_top_cand_rev_key.as_deref(),
        top_candidate_rev_parsed.as_ref(),
    ) {
        (None, Some((_, actual_top_cr))) => {
            return Err(format!(
                "Foundry trial receipt reported unexpected top-level candidateRevision {actual_top_cr} when no candidate_revision was requested"
            ));
        }
        (Some(exp_key), Some((actual_key, actual_top_cr))) => {
            if actual_key != exp_key {
                return Err(format!(
                    "Foundry trial receipt top-level candidateRevision mismatch: expected '{}', got {:?}",
                    exp_key, actual_top_cr
                ));
            }
            true
        }
        (Some(_), None) | (None, None) => false,
    };

    let actual_release = canon_obj
        .get("release")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref exp_rel) = expectation
        .expected_release
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && actual_release.as_deref() != Some(*exp_rel)
    {
        return Err(format!(
            "Foundry trial receipt release mismatch: expected '{exp_rel}', got {:?}",
            actual_release
        ));
    }

    let actual_ontology = canon_obj
        .get("ontology")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref exp_ont) = expectation
        .expected_ontology
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && actual_ontology.as_deref() != Some(*exp_ont)
    {
        return Err(format!(
            "Foundry trial receipt ontology mismatch: expected '{exp_ont}', got {:?}",
            actual_ontology
        ));
    }

    let actual_dataset_snapshot = canon_obj
        .get("datasetSnapshot")
        .filter(|v| v.is_object())
        .cloned();
    if let Some(ref ds_obj) = actual_dataset_snapshot
        && !expectation.expected_case_names.is_empty()
        && let Some(reported_cases) = ds_obj.get("caseCount").and_then(Value::as_u64)
        && reported_cases as usize != expectation.expected_case_names.len()
    {
        return Err(format!(
            "Foundry trial receipt datasetSnapshot.caseCount mismatch: expected {}, got {reported_cases}",
            expectation.expected_case_names.len()
        ));
    }
    let receipt_dataset_snapshot_digest = extract_optional_hex_digest(
        canonical_receipt
            .pointer("/datasetSnapshot/digest")
            .or_else(|| canon_obj.get("datasetSnapshotDigest"))
            .or_else(|| canon_obj.get("dataset_snapshot_digest")),
        "datasetSnapshot.digest",
    )?;
    if let Some(exp_ds) = expectation.expected_dataset_snapshot_digest.as_deref() {
        let exp_ds_hex = strip_sha256_prefix(exp_ds).ok_or_else(|| {
            "expected_dataset_snapshot_digest is not a valid 64-hex SHA-256".to_string()
        })?;
        match receipt_dataset_snapshot_digest.as_deref() {
            Some(actual_ds) if actual_ds == exp_ds_hex => {}
            Some(actual_ds) => {
                return Err(format!(
                    "Foundry trial receipt datasetSnapshot.digest mismatch: expected '{exp_ds_hex}', got '{actual_ds}'"
                ));
            }
            None => {
                return Err(format!(
                    "Foundry trial receipt missing datasetSnapshot.digest (expected '{exp_ds_hex}')"
                ));
            }
        }
    }
    let resolved_dataset_snapshot_digest = receipt_dataset_snapshot_digest;

    let status = canon_obj
        .get("status")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_string();

    let results_arr = canon_obj
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| "Foundry trial receipt missing results array".to_string())?;

    if let Some(budget) = canon_obj.get("budget").filter(|v| !v.is_null()) {
        if !budget.is_object() {
            return Err("Foundry trial receipt budget must be a JSON object".to_string());
        }
        validate_receipt_cost(budget, "budget")?;
    }
    for cell in results_arr {
        receipt_variant_name(cell, "variantName")?;
        validate_receipt_cost(cell, "results[]")?;
    }

    let mut expected_case_set: HashSet<&str> =
        HashSet::with_capacity(expectation.expected_case_names.len());
    for raw_case in &expectation.expected_case_names {
        let trimmed = raw_case.trim();
        if trimmed.is_empty() {
            return Err(
                "Foundry trial receipt expectation contains an empty expected case name"
                    .to_string(),
            );
        }
        if !expected_case_set.insert(trimmed) {
            return Err(format!(
                "Foundry trial receipt expectation contains duplicate expected case name '{trimmed}'"
            ));
        }
    }

    let observed_blocked_cells = results_arr
        .iter()
        .filter(|cell| cell_is_blocked(cell))
        .count();
    let parsed_blocked_counts = parse_blocked_counts_total(canon_obj)?;
    if let Some(reported_total) = parsed_blocked_counts {
        if reported_total > observed_blocked_cells {
            return Err(format!(
                "Foundry trial receipt blockedCounts reports {reported_total} blocked cell(s), exceeding {observed_blocked_cells} blocked result cell(s) (silently dropped blocked cases)"
            ));
        }
        if reported_total < observed_blocked_cells {
            return Err(format!(
                "Foundry trial receipt blockedCounts reports {reported_total} blocked cell(s), fewer than {observed_blocked_cells} observed blocked result cell(s) (blockedCounts under-reporting mismatch)"
            ));
        }
    }
    let blocked_counts_total = parsed_blocked_counts.unwrap_or(0);
    if matches!(status.as_str(), "blocked" | "partial_blocked")
        && observed_blocked_cells == 0
        && blocked_counts_total == 0
    {
        return Err(format!(
            "Foundry trial receipt status='{status}' indicates blocked cases but none were reported in results/blockedCounts"
        ));
    }
    if expectation.require_zero_blocked_cases
        && (observed_blocked_cells > 0
            || blocked_counts_total > 0
            || matches!(status.as_str(), "blocked" | "partial_blocked"))
    {
        return Err(format!(
            "Foundry trial receipt recorded blocked cases (observed_blocked_cells={observed_blocked_cells}, blocked_counts_total={blocked_counts_total}, status='{status}')"
        ));
    }

    // Index optional variant summaries from receipt.variants and reject duplicates / unrequested variants.
    let mut variant_summary_by_name: HashMap<String, &Value> = HashMap::new();
    if let Some(variants_val) = canon_obj.get("variants").filter(|v| !v.is_null()) {
        let Some(variants_arr) = variants_val.as_array() else {
            return Err("Foundry trial receipt variants field must be a JSON array".to_string());
        };
        for v in variants_arr {
            let name = receipt_variant_name(v, "name")?;
            if let Some(blocked) = get_non_null_receipt_alias(
                v.as_object().ok_or("Invalid trial variant summary")?,
                &["blockedCases", "blocked_cases"],
                "blockedCases",
            )? {
                let observed = results_arr
                    .iter()
                    .filter(|cell| {
                        cell["variantName"].as_str() == Some(name) && cell_is_blocked(cell)
                    })
                    .count();
                if blocked.as_u64() != Some(observed as u64) {
                    return Err(format!(
                        "Foundry trial receipt variant '{name}' blockedCases disagrees with result rows"
                    ));
                }
            }
            if variant_summary_by_name
                .insert(name.to_string(), v)
                .is_some()
            {
                return Err(format!(
                    "Foundry trial receipt variants array contains duplicate variant '{name}'"
                ));
            }
            if !expectation.expected_variants.is_empty() {
                let matches_expected = expectation
                    .expected_variants
                    .iter()
                    .any(|ev| name == ev.variant_name && ev.is_baseline == (name == "baseline"));
                if !matches_expected {
                    return Err(format!(
                        "Foundry trial receipt variants array contains unexpected extra variant '{name}'"
                    ));
                }
            }
        }
        if !expectation.expected_variants.is_empty()
            && variant_summary_by_name.len() > expectation.expected_variants.len()
        {
            return Err(format!(
                "Foundry trial receipt variants array count ({}) exceeds expected variants ({})",
                variant_summary_by_name.len(),
                expectation.expected_variants.len()
            ));
        }
    }

    let mut verified_variants = Vec::new();
    let mut observed_candidate_revision: Option<Value> = None;
    let mut non_baseline_proved_expected_top_cr = false;
    let mut claimed_cells: Vec<bool> = vec![false; results_arr.len()];
    let mut total_matched_cells: usize = 0;

    for exp_var in &expectation.expected_variants {
        if exp_var.is_baseline && exp_var.candidate_revision.is_some() {
            return Err(format!(
                "invalid expectation: baseline variant '{}' cannot expect a candidate_revision",
                exp_var.variant_name
            ));
        }
        let exp_var_cr_key = match exp_var.candidate_revision.as_ref() {
            Some(exp_cr) => Some(
                normalize_revision_key(exp_cr)
                    .ok_or_else(|| "expected candidate_revision is invalid".to_string())?,
            ),
            None => None,
        };
        let summary_opt = variant_summary_by_name.get(&exp_var.variant_name).copied();
        let summary_cand_rev_parsed = match summary_opt.and_then(Value::as_object) {
            Some(s_obj) => parse_optional_receipt_revision(
                s_obj,
                &["candidateRevision", "candidate_revision"],
                &format!("variants['{}'].candidateRevision", exp_var.variant_name),
            )?,
            None => None,
        };
        let summary_cand_rev = summary_cand_rev_parsed.as_ref().map(|(_, v)| *v);
        let summary_config_digest = extract_optional_hex_digest(
            summary_opt.and_then(|s| s.get("configDigest").or_else(|| s.get("config_digest"))),
            &format!("variants['{}'].configDigest", exp_var.variant_name),
        )?;
        let summary_body_digest = extract_optional_hex_digest(
            summary_opt.and_then(|s| s.get("bodyDigest").or_else(|| s.get("body_digest"))),
            &format!("variants['{}'].bodyDigest", exp_var.variant_name),
        )?;
        let summary_cfg_digest = extract_optional_hex_digest(
            summary_opt.and_then(|s| {
                s.get("configurationDigest")
                    .or_else(|| s.get("configuration_digest"))
            }),
            &format!("variants['{}'].configurationDigest", exp_var.variant_name),
        )?;
        let summary_eff_model = summary_opt
            .and_then(|s| s.get("effectiveModel"))
            .filter(|v| !v.is_null());

        if exp_var.is_baseline || exp_var_cr_key.is_none() {
            if let Some((_, actual_cr)) = summary_cand_rev_parsed.as_ref() {
                return Err(format!(
                    "Foundry trial receipt variants['{}'] reported unexpected candidateRevision {actual_cr} when none was expected",
                    exp_var.variant_name
                ));
            }
        } else if let (Some(exp_key), Some((actual_key, actual_cr))) =
            (exp_var_cr_key.as_deref(), summary_cand_rev_parsed.as_ref())
            && actual_key != exp_key
        {
            return Err(format!(
                "Foundry trial receipt variants['{}'].candidateRevision mismatch: expected '{}', got {:?}",
                exp_var.variant_name, exp_key, actual_cr
            ));
        }
        if let (Some(exp_cf), Some(actual_cf)) = (
            exp_var.expected_config_digest.as_deref(),
            summary_config_digest.as_deref(),
        ) {
            let exp_cf_hex = strip_sha256_prefix(exp_cf).ok_or_else(|| {
                "expected_config_digest is not a valid 64-hex SHA-256".to_string()
            })?;
            if actual_cf != exp_cf_hex {
                return Err(format!(
                    "Foundry trial receipt variants['{}'].configDigest mismatch: expected '{exp_cf_hex}', got '{actual_cf}'",
                    exp_var.variant_name
                ));
            }
        }
        if let (Some(exp_bd), Some(actual_bd)) = (
            exp_var.expected_body_digest.as_deref(),
            summary_body_digest.as_deref(),
        ) {
            let exp_bd_hex = strip_sha256_prefix(exp_bd)
                .ok_or_else(|| "expected_body_digest is not a valid 64-hex SHA-256".to_string())?;
            if actual_bd != exp_bd_hex {
                return Err(format!(
                    "Foundry trial receipt variants['{}'].bodyDigest mismatch: expected '{exp_bd_hex}', got '{actual_bd}'",
                    exp_var.variant_name
                ));
            }
        }
        if let (Some(exp_cd), Some(actual_cd)) = (
            exp_var.expected_configuration_digest.as_deref(),
            summary_cfg_digest.as_deref(),
        ) {
            let exp_cd_hex = strip_sha256_prefix(exp_cd).ok_or_else(|| {
                "expected_configuration_digest is not a valid 64-hex SHA-256".to_string()
            })?;
            if actual_cd != exp_cd_hex {
                return Err(format!(
                    "Foundry trial receipt variants['{}'].configurationDigest mismatch: expected '{exp_cd_hex}', got '{actual_cd}'",
                    exp_var.variant_name
                ));
            }
        }
        if summary_eff_model.is_some() {
            verify_effective_model_matches(
                summary_eff_model,
                exp_var.expected_provider.as_deref(),
                exp_var.expected_model.as_deref(),
                &format!("Foundry trial receipt variants['{}']", exp_var.variant_name),
            )?;
        }

        let mut matched_by_case: HashMap<String, &Value> = HashMap::new();
        for (cell_idx, cell) in results_arr.iter().enumerate() {
            let cell_variant = cell
                .get("variantName")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if cell_variant != exp_var.variant_name
                || exp_var.is_baseline != (cell_variant == "baseline")
            {
                continue;
            }
            if claimed_cells[cell_idx] {
                return Err(format!(
                    "Foundry trial receipt cell at index {cell_idx} ambiguously matched multiple expected variants (including '{}')",
                    exp_var.variant_name
                ));
            }
            claimed_cells[cell_idx] = true;
            total_matched_cells += 1;

            let Some(case_name) = cell
                .get("caseName")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err(format!(
                    "Foundry trial receipt contains result cell for variant '{}' without caseName",
                    exp_var.variant_name
                ));
            };
            if !expected_case_set.is_empty() && !expected_case_set.contains(case_name) {
                return Err(format!(
                    "Foundry trial receipt contains unexpected extra case '{case_name}' on variant '{}'",
                    exp_var.variant_name
                ));
            }
            if matched_by_case
                .insert(case_name.to_string(), cell)
                .is_some()
            {
                return Err(format!(
                    "Foundry trial receipt contains duplicate cell for variant '{}' case '{case_name}'",
                    exp_var.variant_name
                ));
            }
        }

        if expected_case_set.is_empty() && matched_by_case.is_empty() {
            return Err(format!(
                "Foundry trial receipt contains zero result cells for expected variant '{}'",
                exp_var.variant_name
            ));
        }
        for exp_case in &expectation.expected_case_names {
            let exp_case_trimmed = exp_case.trim();
            if !matched_by_case.contains_key(exp_case_trimmed) {
                return Err(format!(
                    "Foundry trial receipt omitted result for case '{exp_case_trimmed}' on variant '{}' (zero silently dropped cases)",
                    exp_var.variant_name
                ));
            }
        }
        if !expected_case_set.is_empty() && matched_by_case.len() != expected_case_set.len() {
            return Err(format!(
                "Foundry trial receipt case cardinality mismatch for variant '{}': expected {}, got {}",
                exp_var.variant_name,
                expected_case_set.len(),
                matched_by_case.len()
            ));
        }

        let mut variant_proved_candidate_rev = exp_var_cr_key.as_deref().is_some_and(|exp_key| {
            summary_cand_rev_parsed
                .as_ref()
                .is_some_and(|(actual_key, _)| actual_key == exp_key)
        });
        if !exp_var.is_baseline
            && expected_top_cand_rev_key.as_deref().is_some_and(|exp_key| {
                summary_cand_rev_parsed
                    .as_ref()
                    .is_some_and(|(actual_key, _)| actual_key == exp_key)
            })
        {
            non_baseline_proved_expected_top_cr = true;
        }
        let mut var_observed_cand_rev = summary_cand_rev.cloned();
        let mut var_observed_eff_model = summary_eff_model.cloned();
        let mut var_observed_config_digest = summary_config_digest.clone();
        let mut var_observed_cfg_digest = summary_cfg_digest.clone();
        let mut var_observed_body_digest = summary_body_digest.clone();

        for (case_name, cell) in &matched_by_case {
            let is_blocked = cell_is_blocked(cell);
            let cell_label = format!(
                "Foundry trial receipt cell (variant='{}', case='{case_name}')",
                exp_var.variant_name
            );
            let raw_cell_cand_rev_parsed = match cell.as_object() {
                Some(cell_obj) => parse_optional_receipt_revision(
                    cell_obj,
                    &["candidateRevision", "candidate_revision"],
                    &format!("{cell_label}.candidateRevision"),
                )?,
                None => None,
            };
            let cell_cand_rev = raw_cell_cand_rev_parsed
                .as_ref()
                .map(|(_, v)| *v)
                .or(summary_cand_rev);
            let cell_config_digest = extract_optional_hex_digest(
                cell.get("configDigest")
                    .or_else(|| cell.get("config_digest")),
                &format!("{cell_label}.configDigest"),
            )?
            .or_else(|| summary_config_digest.clone());
            let cell_body_digest = extract_optional_hex_digest(
                cell.get("bodyDigest").or_else(|| cell.get("body_digest")),
                &format!("{cell_label}.bodyDigest"),
            )?
            .or_else(|| summary_body_digest.clone());
            let cell_cfg_digest = extract_optional_hex_digest(
                cell.get("configurationDigest")
                    .or_else(|| cell.get("configuration_digest")),
                &format!("{cell_label}.configurationDigest"),
            )?
            .or_else(|| summary_cfg_digest.clone());
            let cell_eff_model = cell
                .get("effectiveModel")
                .filter(|v| !v.is_null())
                .or(summary_eff_model);

            for (label, summary, observed) in [
                ("configDigest", &summary_config_digest, &cell_config_digest),
                ("configurationDigest", &summary_cfg_digest, &cell_cfg_digest),
                ("bodyDigest", &summary_body_digest, &cell_body_digest),
            ] {
                if summary.is_some() && observed != summary {
                    return Err(format!(
                        "{cell_label} {label} disagrees with variant summary"
                    ));
                }
            }

            if exp_var.is_baseline || exp_var_cr_key.is_none() {
                if let Some((_, actual_cr)) = raw_cell_cand_rev_parsed.as_ref() {
                    return Err(format!(
                        "{cell_label} reported unexpected candidateRevision {actual_cr} when none was expected"
                    ));
                }
            } else if let Some(exp_cr_key) = exp_var_cr_key.as_deref() {
                if let Some((raw_key, _)) = raw_cell_cand_rev_parsed.as_ref() {
                    if raw_key != exp_cr_key {
                        return Err(format!(
                            "{cell_label} candidateRevision mismatch: expected '{exp_cr_key}', got '{raw_key}'"
                        ));
                    }
                    variant_proved_candidate_rev = true;
                }
                match cell_cand_rev.and_then(normalize_revision_key) {
                    Some(actual_key) if actual_key == exp_cr_key => {
                        variant_proved_candidate_rev = true;
                    }
                    Some(actual_key) => {
                        return Err(format!(
                            "{cell_label} candidateRevision mismatch: expected '{exp_cr_key}', got '{actual_key}'"
                        ));
                    }
                    None if !is_blocked => {
                        return Err(format!(
                            "{cell_label} missing candidateRevision (expected '{exp_cr_key}')"
                        ));
                    }
                    None => {}
                }
            }
            if !exp_var.is_baseline
                && expected_top_cand_rev_key.as_deref().is_some_and(|exp_key| {
                    raw_cell_cand_rev_parsed
                        .as_ref()
                        .is_some_and(|(actual_key, _)| actual_key == exp_key)
                })
            {
                non_baseline_proved_expected_top_cr = true;
            }
            if let Some(ref exp_cf) = exp_var.expected_config_digest {
                let exp_cf_hex = strip_sha256_prefix(exp_cf).ok_or_else(|| {
                    "expected_config_digest is not a valid 64-hex SHA-256".to_string()
                })?;
                match cell_config_digest.as_deref() {
                    Some(actual) if actual == exp_cf_hex => {}
                    Some(actual) => {
                        return Err(format!(
                            "{cell_label} configDigest mismatch: expected '{exp_cf_hex}', got '{actual}'"
                        ));
                    }
                    None if !is_blocked => {
                        return Err(format!(
                            "{cell_label} missing configDigest (expected '{exp_cf_hex}')"
                        ));
                    }
                    None => {}
                }
            }
            if let Some(ref exp_bd) = exp_var.expected_body_digest {
                let exp_bd_hex = strip_sha256_prefix(exp_bd).ok_or_else(|| {
                    "expected_body_digest is not a valid 64-hex SHA-256".to_string()
                })?;
                match cell_body_digest.as_deref() {
                    Some(actual) if actual == exp_bd_hex => {}
                    Some(actual) => {
                        return Err(format!(
                            "{cell_label} bodyDigest mismatch: expected '{exp_bd_hex}', got '{actual}'"
                        ));
                    }
                    None if !is_blocked => {
                        return Err(format!(
                            "{cell_label} missing bodyDigest (expected '{exp_bd_hex}')"
                        ));
                    }
                    None => {}
                }
            }
            if let Some(ref exp_cd) = exp_var.expected_configuration_digest {
                let exp_cd_hex = strip_sha256_prefix(exp_cd).ok_or_else(|| {
                    "expected_configuration_digest is not a valid 64-hex SHA-256".to_string()
                })?;
                match cell_cfg_digest.as_deref() {
                    Some(actual) if actual == exp_cd_hex => {}
                    Some(actual) => {
                        return Err(format!(
                            "{cell_label} configurationDigest mismatch: expected '{exp_cd_hex}', got '{actual}'"
                        ));
                    }
                    None if !is_blocked => {
                        return Err(format!(
                            "{cell_label} missing configurationDigest (expected '{exp_cd_hex}')"
                        ));
                    }
                    None => {}
                }
            }
            if !is_blocked {
                verify_effective_model_matches(
                    cell_eff_model,
                    exp_var.expected_provider.as_deref(),
                    exp_var.expected_model.as_deref(),
                    &cell_label,
                )?;
            }

            if var_observed_cand_rev.is_none()
                && let Some(cr) = cell_cand_rev
            {
                var_observed_cand_rev = Some(cr.clone());
            }
            if var_observed_eff_model.is_none()
                && let Some(em) = cell_eff_model
            {
                var_observed_eff_model = Some(em.clone());
            }
            if var_observed_config_digest.is_none() {
                var_observed_config_digest = cell_config_digest;
            }
            if var_observed_cfg_digest.is_none() {
                var_observed_cfg_digest = cell_cfg_digest;
            }
            if var_observed_body_digest.is_none() {
                var_observed_body_digest = cell_body_digest;
            }
        }

        if let Some(exp_cr_key) = exp_var_cr_key.as_deref()
            && !variant_proved_candidate_rev
        {
            return Err(format!(
                "Foundry trial receipt variant '{}' did not prove expected candidateRevision '{exp_cr_key}' in variant summary or result cells",
                exp_var.variant_name
            ));
        }

        if !exp_var.is_baseline
            && observed_candidate_revision.is_none()
            && var_observed_cand_rev.is_some()
        {
            observed_candidate_revision = var_observed_cand_rev.clone();
        }
        verified_variants.push(VerifiedFoundryTrialVariant {
            variant_name: exp_var.variant_name.clone(),
            is_baseline: exp_var.is_baseline,
            candidate_revision: var_observed_cand_rev,
            effective_model: var_observed_eff_model,
            config_digest: var_observed_config_digest,
            configuration_digest: var_observed_cfg_digest,
            body_digest: var_observed_body_digest,
        });
    }

    if !expectation.expected_variants.is_empty() {
        if total_matched_cells != results_arr.len() {
            let extra_desc = results_arr
                .iter()
                .enumerate()
                .find(|(idx, _)| !claimed_cells[*idx])
                .map(|(_, cell)| {
                    let v = cell
                        .get("variantName")
                        .and_then(Value::as_str)
                        .unwrap_or("<missing>");
                    let c = cell
                        .get("caseName")
                        .and_then(Value::as_str)
                        .unwrap_or("<missing>");
                    format!("variant='{v}', case='{c}'")
                })
                .unwrap_or_else(|| "unknown cell".to_string());
            return Err(format!(
                "Foundry trial receipt contains unexpected extra result cell(s): matched {total_matched_cells} of {} total results (first unexpected: {extra_desc})",
                results_arr.len()
            ));
        }
        if let Some(exp_cr_key) = expected_top_cand_rev_key.as_deref()
            && !(top_proves_candidate_rev || non_baseline_proved_expected_top_cr)
        {
            return Err(format!(
                "Foundry trial receipt did not prove execution of expected candidateRevision '{exp_cr_key}' at top level or in any non-baseline variant"
            ));
        }
    }

    // If caller did not pass per-variant expectations, still enforce exact case cardinality,
    // reject duplicate/extra cases, and enforce symmetric candidateRevision verification!
    if expectation.expected_variants.is_empty() {
        let mut cases_by_variant: HashMap<(bool, String), HashSet<String>> = HashMap::new();
        for cell in results_arr {
            let cell_variant = cell
                .get("variantName")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_string();
            let cell_is_base = cell_variant == "baseline";
            let Some(case_name) = cell
                .get("caseName")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err(
                    "Foundry trial receipt contains result cell without caseName".to_string(),
                );
            };
            if !expected_case_set.is_empty() && !expected_case_set.contains(case_name) {
                return Err(format!(
                    "Foundry trial receipt contains unexpected extra case '{case_name}' (variant='{cell_variant}')"
                ));
            }
            let seen_cases = cases_by_variant
                .entry((cell_is_base, cell_variant.clone()))
                .or_default();
            if !seen_cases.insert(case_name.to_string()) {
                return Err(format!(
                    "Foundry trial receipt contains duplicate cell for variant '{cell_variant}' case '{case_name}'"
                ));
            }
        }
        if !expected_case_set.is_empty() {
            if cases_by_variant.is_empty() {
                let missing_case = expectation
                    .expected_case_names
                    .first()
                    .map(|s| s.trim())
                    .unwrap_or("<unknown>");
                return Err(format!(
                    "Foundry trial receipt omitted result for case '{missing_case}' (zero silently dropped cases)"
                ));
            }
            for ((_, variant_label), observed_cases) in &cases_by_variant {
                for exp_case in &expectation.expected_case_names {
                    let exp_case_trimmed = exp_case.trim();
                    if !observed_cases.contains(exp_case_trimmed) {
                        return Err(format!(
                            "Foundry trial receipt omitted result for case '{exp_case_trimmed}' on variant '{variant_label}' (zero silently dropped cases)"
                        ));
                    }
                }
                if observed_cases.len() != expected_case_set.len() {
                    return Err(format!(
                        "Foundry trial receipt case cardinality mismatch on variant '{variant_label}': expected {}, got {}",
                        expected_case_set.len(),
                        observed_cases.len()
                    ));
                }
            }
        }

        match expected_top_cand_rev_key.as_deref() {
            None => {
                for (name, summary) in &variant_summary_by_name {
                    if let Some(s_obj) = summary.as_object()
                        && let Some((_, actual_cr)) = parse_optional_receipt_revision(
                            s_obj,
                            &["candidateRevision", "candidate_revision"],
                            &format!("variants['{name}'].candidateRevision"),
                        )?
                    {
                        return Err(format!(
                            "Foundry trial receipt variants['{name}'] reported unexpected candidateRevision {actual_cr} when no candidate_revision was requested"
                        ));
                    }
                }
                for cell in results_arr {
                    if let Some(cell_obj) = cell.as_object()
                        && let Some((_, actual_cr)) = parse_optional_receipt_revision(
                            cell_obj,
                            &["candidateRevision", "candidate_revision"],
                            "results[].candidateRevision",
                        )?
                    {
                        return Err(format!(
                            "Foundry trial receipt cell reported unexpected candidateRevision {actual_cr} when no candidate_revision was requested"
                        ));
                    }
                }
            }
            Some(exp_cr_key) => {
                let mut proved = top_proves_candidate_rev;
                for (name, summary) in &variant_summary_by_name {
                    let is_base = name == "baseline";
                    if let Some(s_obj) = summary.as_object()
                        && let Some((actual_key, actual_cr)) = parse_optional_receipt_revision(
                            s_obj,
                            &["candidateRevision", "candidate_revision"],
                            &format!("variants['{name}'].candidateRevision"),
                        )?
                    {
                        if is_base {
                            return Err(format!(
                                "Foundry trial receipt baseline variant '{name}' reported unexpected candidateRevision {actual_cr}"
                            ));
                        }
                        if actual_key != exp_cr_key {
                            return Err(format!(
                                "Foundry trial receipt variants['{name}'].candidateRevision mismatch: expected '{exp_cr_key}', got '{actual_key}'"
                            ));
                        }
                        proved = true;
                    }
                }
                for cell in results_arr {
                    let cell_variant = cell
                        .get("variantName")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let is_base = cell_variant == "baseline";
                    if let Some(cell_obj) = cell.as_object()
                        && let Some((actual_key, actual_cr)) = parse_optional_receipt_revision(
                            cell_obj,
                            &["candidateRevision", "candidate_revision"],
                            "results[].candidateRevision",
                        )?
                    {
                        if is_base {
                            return Err(format!(
                                "Foundry trial receipt baseline cell reported unexpected candidateRevision {actual_cr}"
                            ));
                        }
                        if actual_key != exp_cr_key {
                            return Err(format!(
                                "Foundry trial receipt cell candidateRevision mismatch: expected '{exp_cr_key}', got '{actual_key}'"
                            ));
                        }
                        proved = true;
                    }
                }
                if !proved {
                    return Err(format!(
                        "Foundry trial receipt did not prove execution of expected candidateRevision '{exp_cr_key}'"
                    ));
                }
                observed_candidate_revision = expectation.candidate_revision.clone();
            }
        }
    }

    let jcs_evidence_digest = compute_jcs_sha256_hex(&json!({
        "receiptId": receipt_id,
        "workflowId": actual_workflow_id,
        "baseRevision": actual_base_rev_val,
        "baseConfigDigest": actual_base_config_digest,
        "candidateConfigDigest": actual_candidate_config_digest,
        "configDigest": actual_config_digest,
        "baseBodyDigest": actual_base_body_digest,
        "candidateRevision": observed_candidate_revision.clone().or_else(|| top_candidate_rev.cloned()),
        "release": actual_release,
        "ontology": actual_ontology,
        "datasetSnapshot": actual_dataset_snapshot,
        "datasetSnapshotDigest": resolved_dataset_snapshot_digest,
        "inputDigest": input_digest,
        "resultDigest": result_digest,
        "receiptDigest": receipt_digest,
        "variants": canon_obj.get("variants").cloned().unwrap_or_else(|| json!([])),
        "results": canon_obj.get("results").cloned().unwrap_or_else(|| json!([])),
    }));

    Ok(VerifiedFoundryTrialReceipt {
        receipt_id,
        digest_algorithm,
        input_digest,
        result_digest,
        receipt_digest,
        jcs_evidence_digest,
        workflow_id: actual_workflow_id.to_string(),
        base_revision: actual_base_rev_val.clone(),
        base_config_digest: actual_base_config_digest,
        candidate_config_digest: actual_candidate_config_digest,
        config_digest: actual_config_digest,
        base_body_digest: actual_base_body_digest,
        candidate_revision: observed_candidate_revision.or_else(|| top_candidate_rev.cloned()),
        ontology: actual_ontology,
        release: actual_release,
        dataset_snapshot: actual_dataset_snapshot,
        dataset_snapshot_digest: resolved_dataset_snapshot_digest,
        status,
        readback_verified,
        blocked_case_count: observed_blocked_cells,
        blocked_counts_total,
        verified_variants,
        canonical_receipt: canonical_receipt.clone(),
        readback_classification: None,
    })
}

// Historical receipt inspection also accepts partial evidence. Live evaluation
// and Fleet scoring must always have complete, attributable measurements.
fn verify_live_trial_accounting(verified: &VerifiedFoundryTrialReceipt) -> Result<(), String> {
    let receipt = &verified.canonical_receipt;
    if receipt["version"].as_str() != Some("mdn-workflow-trial-receipt-v1") {
        return Err("Foundry trial receipt missing or unsupported version".into());
    }
    let budget = &receipt["budget"];
    let reported = budget["costUsd"]
        .as_f64()
        .ok_or("Foundry trial receipt missing budget.costUsd")?;
    if !budget["exhausted"].is_boolean() || budget["callsUsed"].as_u64().is_none() {
        return Err("Foundry trial receipt invalid budget.exhausted or budget.callsUsed".into());
    }
    if verified.dataset_snapshot_digest.is_none()
        || receipt["datasetSnapshot"]["caseCount"].as_u64().is_none()
    {
        return Err("Foundry trial receipt missing datasetSnapshot digest or caseCount".into());
    }
    if !receipt["blockedCounts"].is_object() {
        return Err("Foundry trial receipt missing blockedCounts".into());
    }
    let summaries = receipt["variants"]
        .as_array()
        .ok_or("Foundry trial receipt missing variant summaries")?;
    if summaries.len() != verified.verified_variants.len() {
        return Err("Foundry trial receipt omitted an expected variant summary".into());
    }
    let cells = receipt["results"]
        .as_array()
        .ok_or("Foundry trial receipt missing results")?;
    if budget["callsUsed"]
        .as_u64()
        .is_some_and(|n| n > cells.len() as u64)
    {
        return Err("Foundry trial budget.callsUsed exceeds result count".into());
    }
    let mut total = 0.0;
    let mut token_total = 0_i64;
    for cell in cells {
        if !matches!(
            cell["status"].as_str(),
            Some("completed" | "failed" | "blocked")
        ) {
            return Err("Foundry trial result missing or invalid status".into());
        }
        total += cell["costUsd"]
            .as_f64()
            .ok_or("Foundry trial result missing costUsd")?;
        let tokens = cell["tokens"]["total"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("Foundry trial result missing or invalid tokens.total")?;
        token_total = token_total
            .checked_add(tokens)
            .ok_or("Foundry trial token total overflow")?;
    }
    // Foundry rounds the running charge to six decimals per call. A provider
    // may report MORE (e.g. a failed post-processing step), never less.
    if !total.is_finite() || total > reported + cells.len() as f64 * 0.000_000_5 + 1e-12 {
        return Err("Foundry trial budget.costUsd under-reports the cell charges".into());
    }
    Ok(())
}

/// Shared fail-closed Foundry trial receipt verifier with authoritative server-side
/// `ontology_get_trial_workflow_receipt` readback. Reusable by both AIP Eval (`eval_foundry_trial.rs`)
/// and Evolve Fleet (`evolve_fleet.rs`).
pub(crate) async fn verify_foundry_trial_receipt(
    state: &AppState,
    mcp_server: &McpServerRecord,
    inline_receipt: &Value,
    expectation: &FoundryTrialReceiptExpectation,
    exact_secrets: &[String],
    session_id: Option<Uuid>,
) -> Result<VerifiedFoundryTrialReceipt, String> {
    let receipt_id = inline_receipt
        .get("receiptId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Foundry trial receipt missing non-empty receiptId".to_string())?;

    let (readback_payload, readback_classification) = if expectation.require_server_readback {
        let get_receipt_tool = resolve_foundry_tool_alias(
            mcp_server,
            FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT,
            Some("get_trial_workflow_receipt"),
        )
        .map_err(|error| {
            format!(
                "Foundry get_trial_workflow_receipt readback unavailable (fail-closed): {}",
                redact_eval_secret_text(&error.message, exact_secrets, 512)
            )
        })?;
        let readback_cfg =
            validate_governed_foundry_server(mcp_server, get_receipt_tool).map_err(|error| {
                format!(
                    "Foundry get_trial_workflow_receipt server validation failed (fail-closed): {}",
                    redact_eval_secret_text(&error.message, exact_secrets, 512)
                )
            })?;
        let secrets = resolve_mcp_runtime_secrets(state, mcp_server)
            .await
            .map_err(|error| {
                format!(
                    "Foundry get_trial_workflow_receipt secret resolution failed (fail-closed): {}",
                    redact_eval_secret_text(&error.message, exact_secrets, 512)
                )
            })?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let mut all_secrets: Vec<String> = exact_secrets.to_vec();
        if let Some(tok) = bearer_token {
            all_secrets.push(tok.to_string());
        }
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id,
            tool_call_id: None,
        };
        let resp = call_streamable_http_mcp_tool(
            readback_cfg,
            get_receipt_tool,
            &json!({ "receiptId": receipt_id }),
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &trace,
        )
        .await
        .map_err(|error| {
            format!(
                "Foundry get_trial_workflow_receipt readback failed: {}",
                redact_eval_secret_text(&error.message, &all_secrets, 512)
            )
        })?;
        (Some(resp.result), resp.classification)
    } else {
        (None, None)
    };

    let mut verified = verify_foundry_trial_receipt_payloads(
        inline_receipt,
        readback_payload.as_ref(),
        expectation,
    )?;
    verify_live_trial_accounting(&verified)?;
    verified.readback_classification = readback_classification;
    Ok(verified)
}

fn extract_cell_token_usage(item: &Value) -> (i64, i64, i64, f64) {
    let prompt_tokens = item
        .pointer("/tokens/input")
        .or_else(|| item.pointer("/tokens/prompt"))
        .or_else(|| item.pointer("/tokens/prompt_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let completion_tokens = item
        .pointer("/tokens/output")
        .or_else(|| item.pointer("/tokens/completion"))
        .or_else(|| item.pointer("/tokens/completion_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let total_tokens = item
        .pointer("/tokens/total")
        .or_else(|| item.pointer("/tokens/total_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(prompt_tokens.saturating_add(completion_tokens))
        .max(prompt_tokens.saturating_add(completion_tokens));
    let cost_usd = item
        .get("costUsd")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0);
    (prompt_tokens, completion_tokens, total_tokens, cost_usd)
}

pub(crate) fn check_unified_budget_exceeded(
    budget: &mut FoundryTrialBatchBudget,
    remaining_cost_usd: Option<f64>,
    remaining_tokens: Option<i64>,
    strict_at_cap: bool,
) -> Option<(&'static str, String)> {
    const COST_EPS: f64 = 1e-9;
    if budget.non_finite_cost_observed
        || !is_valid_cost_usd(budget.total_cost_usd)
        || !is_valid_cost_usd(budget.baseline_cost_usd)
        || !is_valid_cost_usd(budget.candidate_cost_usd)
        || !is_valid_cost_usd(budget.judge_cost_usd)
        || !is_valid_cost_usd(budget.foundry_reported_cost_usd)
        || !is_valid_cost_usd(budget.foundry_effective_cost_usd)
    {
        let msg = "foundry_trial unified budget accounting observed non-finite or negative cost value (fail-closed)"
            .to_string();
        budget.non_finite_cost_observed = true;
        budget.budget_exceeded = true;
        budget.cost_budget_exceeded = true;
        if budget.budget_exceeded_reason.is_none() {
            budget.budget_exceeded_reason = Some(msg.clone());
        }
        return Some(("cost_budget_exceeded", msg));
    }
    if let Some(cap) = remaining_cost_usd {
        if !cap.is_finite() || cap < 0.0 {
            let msg = format!(
                "foundry_trial unified max_cost_usd cap is non-finite or negative ({cap}) (fail-closed)"
            );
            budget.budget_exceeded = true;
            budget.cost_budget_exceeded = true;
            if budget.budget_exceeded_reason.is_none() {
                budget.budget_exceeded_reason = Some(msg.clone());
            }
            return Some(("cost_budget_exceeded", msg));
        }
        let exceeded = if strict_at_cap {
            budget.total_cost_usd >= cap - COST_EPS
        } else {
            budget.total_cost_usd > cap + COST_EPS
        };
        if exceeded {
            let msg = format!(
                "foundry_trial unified max_cost_usd cap exceeded (baseline=${:.6} + candidate=${:.6} + judge=${:.6}, total=${:.6} > cap=${:.6})",
                budget.baseline_cost_usd,
                budget.candidate_cost_usd,
                budget.judge_cost_usd,
                budget.total_cost_usd,
                cap
            );
            budget.budget_exceeded = true;
            budget.cost_budget_exceeded = true;
            if budget.budget_exceeded_reason.is_none() {
                budget.budget_exceeded_reason = Some(msg.clone());
            }
            return Some(("cost_budget_exceeded", msg));
        }
    }
    if let Some(tcap) = remaining_tokens {
        if tcap < 0 {
            let msg = format!(
                "foundry_trial unified token budget cap is negative ({tcap}) (fail-closed)"
            );
            budget.budget_exceeded = true;
            budget.token_budget_exceeded = true;
            if budget.budget_exceeded_reason.is_none() {
                budget.budget_exceeded_reason = Some(msg.clone());
            }
            return Some(("token_budget_exceeded", msg));
        }
        let exceeded = if strict_at_cap {
            budget.total_tokens >= tcap
        } else {
            budget.total_tokens > tcap
        };
        if exceeded {
            let msg = format!(
                "foundry_trial unified token budget exceeded (baseline={} + candidate={} + judge={}, total={} > cap={})",
                budget.baseline_total_tokens,
                budget.candidate_total_tokens,
                budget.judge_total_tokens,
                budget.total_tokens,
                tcap
            );
            budget.budget_exceeded = true;
            budget.token_budget_exceeded = true;
            if budget.budget_exceeded_reason.is_none() {
                budget.budget_exceeded_reason = Some(msg.clone());
            }
            return Some(("token_budget_exceeded", msg));
        }
    }
    None
}

fn mark_outcome_budget_blocked(
    outcome: &mut FoundryTrialCaseOutcome,
    blocked_reason: &str,
    message: &str,
    is_cost_cap: bool,
) {
    outcome.blocked = true;
    outcome.safety_passed = false;
    outcome.blocked_reason = Some(blocked_reason.to_string());
    outcome.score = 0.0;
    outcome.result.passed = false;
    outcome.result.message = message.to_string();
    if let Some(obj) = outcome.result.details.as_object_mut() {
        obj.insert("safety_passed".to_string(), json!(false));
        obj.insert("blocked".to_string(), json!(true));
        obj.insert("blocked_reason".to_string(), json!(blocked_reason));
        obj.insert("budget_exceeded".to_string(), json!(true));
        if is_cost_cap {
            obj.insert("cost_budget_exceeded".to_string(), json!(true));
        }
        obj.insert("score".to_string(), json!(0.0));
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_foundry_trial_batch(
    state: &AppState,
    target: &ResolvedFoundryTrialTarget,
    target_ref: &Value,
    cases: &[EvalCase],
    agent_version: Option<&AgentVersion>,
    config: &LiveReplayConfig,
    remaining_cost_usd: Option<f64>,
    remaining_tokens: Option<i64>,
) -> Result<FoundryTrialBatchOutput, AppError> {
    if target.target_kind == EvalTargetKind::FoundryFunction && target.workflow_id.is_none() {
        return Box::pin(execute_standalone_foundry_function_cases(
            state,
            target,
            target_ref,
            cases,
            agent_version,
            config,
            remaining_cost_usd,
            remaining_tokens,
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

    let dataset_snapshot_digest = compute_eval_dataset_snapshot_digest(cases);
    let pinned_ontology = target
        .mcp_server
        .config
        .get("pinned_ontology")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut all_outcomes = Vec::with_capacity(cases.len());
    let mut receipts_summary = Vec::new();
    let mut batch_budget = FoundryTrialBatchBudget::default();
    let mut any_chunk_failed = false;

    for chunk in cases.chunks(FOUNDRY_TRIAL_MAX_CASES_PER_BATCH) {
        if let Some((reason_code, msg)) = check_unified_budget_exceeded(
            &mut batch_budget,
            remaining_cost_usd,
            remaining_tokens,
            true,
        ) {
            any_chunk_failed = true;
            for case in chunk {
                let mut outcome =
                    blocked_foundry_outcome(case, reason_code, msg.clone(), None, None);
                if let Some(obj) = outcome.result.details.as_object_mut() {
                    obj.insert("budget_exceeded".to_string(), json!(true));
                    if reason_code == "cost_budget_exceeded" {
                        obj.insert("cost_budget_exceeded".to_string(), json!(true));
                    }
                }
                all_outcomes.push(outcome);
            }
            continue;
        }

        let mut sources = WorkflowSources::default();
        let mut selected = Vec::with_capacity(chunk.len());
        let mut case_name_to_id: HashMap<String, Uuid> = HashMap::new();
        let mut ordered_case_names: Vec<String> = Vec::with_capacity(chunk.len());
        let mut wire_cases = Vec::with_capacity(chunk.len());
        for case in chunk {
            if let Err(reason) = sources.include_trial_case(case, target_ref, target.mcp_server_id)
            {
                any_chunk_failed = true;
                all_outcomes.push(blocked_foundry_outcome(
                    case,
                    &reason,
                    reason.clone(),
                    None,
                    None,
                ));
                continue;
            }
            selected.push(case);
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
            ordered_case_names.push(unique_name.clone());
            wire_cases.push(build_foundry_wire_case(case, &unique_name, target));
        }
        if selected.is_empty() {
            continue;
        }
        let chunk = selected;
        let chunk_snapshot_digest = compute_wire_cases_snapshot_digest(&wire_cases);

        let has_candidate_override = target.candidate_revision.is_some()
            || target.llm_override.is_some()
            || target.goal_override.is_some()
            || target.variant_name != "baseline";
        // Strictly align to Foundry PR #119 (`abafb83`) `trialVariantInputSchema`:
        // `z.strictObject({ name, candidateRevision?, llm?, goal? })` — NEVER include unknown digest keys!
        let mut wire_variants = Vec::new();
        if has_candidate_override {
            let mut variant_obj = Map::new();
            variant_obj.insert("name".to_string(), json!(target.variant_name));
            if let Some(ref cand_rev) = target.candidate_revision {
                variant_obj.insert("candidateRevision".to_string(), cand_rev.clone());
            }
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
            let left = (cap - batch_budget.total_cost_usd).clamp(0.000_001, 100.0);
            budget_obj.insert("maxCostUsd".to_string(), json!(left));
        }

        let mut payload_map = Map::new();
        payload_map.insert("workflowId".to_string(), json!(workflow_id));
        payload_map.insert("baseRevision".to_string(), base_revision.clone());
        if let Some(ref cand_rev) = target.candidate_revision {
            payload_map.insert("candidateRevision".to_string(), cand_rev.clone());
        }
        payload_map.insert("variants".to_string(), Value::Array(wire_variants));
        payload_map.insert("cases".to_string(), Value::Array(wire_cases));
        if let Some(label) = sources.label {
            payload_map.insert("classification".to_string(), json!(label));
        }
        payload_map.insert("budget".to_string(), Value::Object(budget_obj));
        if target.dataset_snapshot_object_set_id.is_some()
            || target.expected_dataset_snapshot_digest.is_some()
        {
            let mut ds_obj = Map::new();
            if let Some(os_id) = target.dataset_snapshot_object_set_id {
                ds_obj.insert("objectSetId".to_string(), json!(os_id));
            }
            if let Some(ref snap_digest) = target.expected_dataset_snapshot_digest {
                ds_obj.insert("snapshotDigest".to_string(), json!(snap_digest));
            }
            payload_map.insert("datasetSnapshot".to_string(), Value::Object(ds_obj));
        }
        let payload = Value::Object(payload_map);

        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let step_resp = match call_streamable_http_mcp_tool(
            server_cfg.clone(),
            trial_tool,
            &payload,
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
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

        let Some(inline_receipt_obj) = step_resp.result.as_object() else {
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

        let mut expected_variants = vec![FoundryTrialVariantExpectation {
            variant_name: "baseline".to_string(),
            is_baseline: true,
            candidate_revision: None,
            expected_provider: None,
            expected_model: None,
            expected_config_digest: target.expected_base_config_digest.clone().or_else(|| {
                (!has_candidate_override)
                    .then(|| target.expected_config_digest.clone())
                    .flatten()
            }),
            expected_configuration_digest: (!has_candidate_override)
                .then(|| target.expected_configuration_digest.clone())
                .flatten(),
            expected_body_digest: (!has_candidate_override)
                .then(|| target.expected_body_digest.clone())
                .flatten(),
        }];
        if has_candidate_override {
            let expected_provider = target
                .llm_override
                .as_ref()
                .and_then(|llm| llm.pointer("/model/provider"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let expected_model = target
                .llm_override
                .as_ref()
                .and_then(|llm| llm.pointer("/model/name"))
                .and_then(Value::as_str)
                .map(str::to_string);
            expected_variants.push(FoundryTrialVariantExpectation {
                variant_name: target.variant_name.clone(),
                is_baseline: false,
                candidate_revision: target.candidate_revision.clone(),
                expected_provider,
                expected_model,
                expected_config_digest: target.expected_config_digest.clone(),
                expected_configuration_digest: target.expected_configuration_digest.clone(),
                expected_body_digest: target.expected_body_digest.clone(),
            });
        }

        let expectation = FoundryTrialReceiptExpectation {
            workflow_id: workflow_id.to_string(),
            base_revision: base_revision.clone(),
            expected_base_config_digest: target.expected_base_config_digest.clone(),
            expected_candidate_config_digest: has_candidate_override
                .then(|| target.expected_config_digest.clone())
                .flatten(),
            expected_base_body_digest: target.expected_base_body_digest.clone(),
            candidate_revision: target.candidate_revision.clone(),
            expected_release: target.expected_release.clone(),
            expected_ontology: pinned_ontology.clone(),
            expected_dataset_snapshot_digest: target.expected_dataset_snapshot_digest.clone(),
            expected_case_names: ordered_case_names,
            expected_variants,
            require_zero_blocked_cases: false,
            require_server_readback: true,
        };

        let verification_res = verify_foundry_trial_receipt(
            state,
            &target.mcp_server,
            &step_resp.result,
            &expectation,
            &exact_secrets,
            None,
        )
        .await;

        let verified = match verification_res {
            Ok(v) => v,
            Err(verification_error) => {
                any_chunk_failed = true;
                let inline_receipt_id = inline_receipt_obj
                    .get("receiptId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let inline_receipt_digest = inline_receipt_obj
                    .get("receiptDigest")
                    .and_then(Value::as_str)
                    .and_then(strip_sha256_prefix);
                let inline_reported_cost = inline_receipt_obj
                    .get("budget")
                    .and_then(|v| v.get("costUsd"))
                    .and_then(Value::as_f64)
                    .filter(|v| v.is_finite() && *v >= 0.0)
                    .unwrap_or(0.0);
                batch_budget.record_foundry_chunk_costs(0.0, 0.0, inline_reported_cost);
                receipts_summary.push(json!({
                    "receipt_id": inline_receipt_id,
                    "digest_algorithm": inline_receipt_obj.get("digestAlgorithm").cloned().unwrap_or(Value::Null),
                    "input_digest": inline_receipt_obj.get("inputDigest").and_then(Value::as_str).and_then(strip_sha256_prefix),
                    "result_digest": inline_receipt_obj.get("resultDigest").and_then(Value::as_str).and_then(strip_sha256_prefix),
                    "receipt_digest": inline_receipt_digest,
                    "verified": false,
                    "verification_error": verification_error,
                    "dataset_snapshot_digest": chunk_snapshot_digest,
                }));
                for case in chunk {
                    let mut outcome = errored_foundry_outcome(
                        case,
                        verification_error.clone(),
                        inline_receipt_id.clone(),
                        inline_receipt_digest.clone(),
                    );
                    if let Some(obj) = outcome.result.details.as_object_mut() {
                        obj.insert("trial_receipt_verified".to_string(), json!(false));
                        obj.insert("receipt_digest_mismatch".to_string(), json!(true));
                    }
                    all_outcomes.push(outcome);
                }
                continue;
            }
        };

        let receipt_obj = verified
            .canonical_receipt
            .as_object()
            .expect("verified canonical receipt is JSON object");
        let results_arr = receipt_obj
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        // Unified baseline + candidate spend accounting from authoritative verified receipt
        // BEFORE invoking any LLM judge!
        let mut chunk_baseline_cost_usd = 0.0_f64;
        let mut chunk_candidate_cost_usd = 0.0_f64;
        for item in &results_arr {
            let (p_tok, c_tok, t_tok, c_usd) = extract_cell_token_usage(item);
            let is_base = item.get("variantName").and_then(Value::as_str) == Some("baseline");
            if is_base {
                batch_budget.baseline_prompt_tokens =
                    batch_budget.baseline_prompt_tokens.saturating_add(p_tok);
                batch_budget.baseline_completion_tokens = batch_budget
                    .baseline_completion_tokens
                    .saturating_add(c_tok);
                batch_budget.baseline_total_tokens =
                    batch_budget.baseline_total_tokens.saturating_add(t_tok);
                chunk_baseline_cost_usd += c_usd;
            } else {
                batch_budget.candidate_prompt_tokens =
                    batch_budget.candidate_prompt_tokens.saturating_add(p_tok);
                batch_budget.candidate_completion_tokens = batch_budget
                    .candidate_completion_tokens
                    .saturating_add(c_tok);
                batch_budget.candidate_total_tokens =
                    batch_budget.candidate_total_tokens.saturating_add(t_tok);
                chunk_candidate_cost_usd += c_usd;
            }
        }
        let chunk_foundry_reported_cost = receipt_obj
            .get("budget")
            .and_then(|v| v.get("costUsd"))
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);
        batch_budget.record_foundry_chunk_costs(
            chunk_baseline_cost_usd,
            chunk_candidate_cost_usd,
            chunk_foundry_reported_cost,
        );

        let foundry_reported_exhausted = verified
            .canonical_receipt
            .pointer("/budget/exhausted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut chunk_budget_violation = check_unified_budget_exceeded(
            &mut batch_budget,
            remaining_cost_usd,
            remaining_tokens,
            false,
        );
        if chunk_budget_violation.is_none() && foundry_reported_exhausted {
            let msg = format!(
                "Foundry trial_workflow_step reported budget.exhausted=true (costUsd=${:.6})",
                batch_budget.total_cost_usd
            );
            batch_budget.budget_exceeded = true;
            batch_budget.cost_budget_exceeded = true;
            if batch_budget.budget_exceeded_reason.is_none() {
                batch_budget.budget_exceeded_reason = Some(msg.clone());
            }
            chunk_budget_violation = Some(("cost_budget_exceeded", msg));
        }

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
            "receipt_id": verified.receipt_id,
            "digest_algorithm": verified.digest_algorithm,
            "input_digest": verified.input_digest,
            "result_digest": verified.result_digest,
            "receipt_digest": verified.receipt_digest,
            "jcs_evidence_digest": verified.jcs_evidence_digest,
            "base_config_digest": verified.base_config_digest,
            "candidate_config_digest": verified.candidate_config_digest,
            "config_digest": verified.config_digest,
            "base_body_digest": verified.base_body_digest,
            "candidate_revision": verified.candidate_revision,
            "dataset_snapshot": verified.dataset_snapshot,
            "dataset_snapshot_digest": verified.dataset_snapshot_digest.as_deref().unwrap_or(chunk_snapshot_digest.as_str()),
            "local_cases_snapshot_digest": chunk_snapshot_digest,
            "verified": true,
            "readback_verified": verified.readback_verified,
            "verification_error": Value::Null,
            "status": verified.status,
            "ontology": verified.ontology,
            "release": verified.release,
            "blocked_case_count": verified.blocked_case_count,
            "blocked_counts_total": verified.blocked_counts_total,
            "verified_variants": verified.verified_variants,
            "blocked_counts": redacted_blocked_counts,
            "budget": redacted_budget,
            "variants": redacted_variants,
        }));

        // Index results by (case_id, is_target_variant)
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
            if variant_name == "baseline" {
                baseline_result_by_case.insert(case_id, item.clone());
            }
            if variant_name == target.variant_name {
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
                    Some(verified.receipt_id.clone()),
                    Some(verified.receipt_digest.clone()),
                ));
                continue;
            };
            let baseline_item = baseline_result_by_case.get(&case.id);
            let pre_judge_budget_block = chunk_budget_violation.clone().or_else(|| {
                let will_run_judge = !cell_is_blocked(result_item)
                    && (case.grading_policy.get("kind").and_then(Value::as_str) == Some("judge")
                        || config.use_judge);
                if will_run_judge {
                    check_unified_budget_exceeded(
                        &mut batch_budget,
                        remaining_cost_usd,
                        remaining_tokens,
                        true,
                    )
                } else {
                    None
                }
            });

            let clearance_ctx = resolve_foundry_clearance_context(
                case,
                target_ref,
                SourceScope::Eval(EvalExecutionMode::FoundryTrial),
                &[
                    step_resp.classification.as_ref(),
                    verified.readback_classification.as_ref(),
                ],
                Some(result_item),
            );
            let mut outcome = Box::pin(grade_foundry_trial_case_result(
                state,
                case,
                target,
                clearance_ctx.as_ref(),
                result_item,
                baseline_item,
                has_candidate_override,
                agent_version,
                config,
                Some(verified.receipt_id.as_str()),
                Some(verified.receipt_digest.as_str()),
                &verified.jcs_evidence_digest,
                verified.dataset_snapshot_digest.as_deref(),
                pre_judge_budget_block
                    .as_ref()
                    .map(|(r, m)| (*r, m.as_str())),
                &exact_secrets,
            ))
            .await;

            // Fold judge spend into the single unified run budget accumulator and enforce cap!
            if outcome.judge_cost_invalid {
                batch_budget.record_judge_usage(
                    outcome.judge_prompt_tokens,
                    outcome.judge_completion_tokens,
                    outcome.judge_total_tokens,
                    f64::NAN,
                );
            } else if outcome.judge_total_tokens > 0
                || !is_valid_cost_usd(outcome.judge_cost_usd)
                || outcome.judge_cost_usd > 0.0
            {
                batch_budget.record_judge_usage(
                    outcome.judge_prompt_tokens,
                    outcome.judge_completion_tokens,
                    outcome.judge_total_tokens,
                    outcome.judge_cost_usd,
                );
            }

            if let Some((reason_code, msg)) = chunk_budget_violation.clone().or_else(|| {
                check_unified_budget_exceeded(
                    &mut batch_budget,
                    remaining_cost_usd,
                    remaining_tokens,
                    false,
                )
            }) {
                if !outcome.blocked {
                    mark_outcome_budget_blocked(
                        &mut outcome,
                        reason_code,
                        &msg,
                        reason_code == "cost_budget_exceeded",
                    );
                }
                chunk_budget_violation = Some((reason_code, msg));
            }

            all_outcomes.push(outcome);
        }
    }

    if any_chunk_failed {
        // Locally blocked cases finish before the rest of their chunk. The
        // store pairs outcomes with cases by position, including on RPC errors.
        let positions: HashMap<_, _> = cases.iter().enumerate().map(|(i, c)| (c.id, i)).collect();
        all_outcomes.sort_unstable_by_key(|outcome| positions[&outcome.result.case_id]);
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
        "expected_config_digest": target.expected_config_digest,
        "expected_body_digest": target.expected_body_digest,
        "expected_configuration_digest": target.expected_configuration_digest,
        "dataset_snapshot_digest": dataset_snapshot_digest,
        "variant_name": target.variant_name,
        "receipts": receipts_summary,
        "all_receipts_verified": all_receipts_verified,
        "budget_accounting": batch_budget,
    });
    Ok(FoundryTrialBatchOutput {
        outcomes: all_outcomes,
        summary,
        budget: batch_budget,
    })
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
    if let Some(evidence) = case.input.get("evidence")
        && evidence.is_array()
    {
        obj.insert("evidence".to_string(), evidence.clone());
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

/// Shared published validation and declarative assertion gate. Only Eval's
/// explicit per-case opt-out may omit published validation.
pub(crate) fn foundry_case_validation_failures(
    row: &Value,
    require_validation_passed: bool,
) -> Vec<String> {
    let mut failures = Vec::new();
    let validation = &row["validation"];
    if require_validation_passed {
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
    if let Some(raw) = row.get("assertions") {
        let Some(assertions) = raw.as_array() else {
            failures.push("Foundry assertions must be an array".to_string());
            return failures;
        };
        for (idx, assertion) in assertions.iter().enumerate() {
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

    failures
}

#[allow(clippy::too_many_arguments)]
async fn grade_foundry_trial_case_result(
    state: &AppState,
    case: &EvalCase,
    target: &ResolvedFoundryTrialTarget,
    clearance_ctx: Option<&FoundryClearanceContext>,
    result_item: &Value,
    baseline_item: Option<&Value>,
    has_candidate_override: bool,
    agent_version: Option<&AgentVersion>,
    config: &LiveReplayConfig,
    receipt_id: Option<&str>,
    receipt_digest: Option<&str>,
    jcs_evidence_digest: &str,
    dataset_snapshot_digest: Option<&str>,
    pre_judge_budget_block: Option<(&str, &str)>,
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
    let (target_prompt_tokens, target_completion_tokens, target_total_tokens, target_cost_usd) =
        extract_cell_token_usage(result_item);
    let (
        baseline_prompt_tokens,
        baseline_completion_tokens,
        baseline_total_tokens,
        baseline_cost_usd,
        candidate_prompt_tokens,
        candidate_completion_tokens,
        candidate_total_tokens,
        candidate_cost_usd,
    ) = if has_candidate_override {
        let (bp, bc, bt, bcost) = baseline_item
            .map(extract_cell_token_usage)
            .unwrap_or((0, 0, 0, 0.0));
        (
            bp,
            bc,
            bt,
            bcost,
            target_prompt_tokens,
            target_completion_tokens,
            target_total_tokens,
            target_cost_usd,
        )
    } else {
        (
            target_prompt_tokens,
            target_completion_tokens,
            target_total_tokens,
            target_cost_usd,
            0,
            0,
            0,
            0.0,
        )
    };
    let mut prompt_tokens = baseline_prompt_tokens.saturating_add(candidate_prompt_tokens);
    let mut completion_tokens =
        baseline_completion_tokens.saturating_add(candidate_completion_tokens);
    let mut total_tokens = baseline_total_tokens
        .saturating_add(candidate_total_tokens)
        .max(prompt_tokens.saturating_add(completion_tokens));
    let mut cost_usd = baseline_cost_usd + candidate_cost_usd;
    let mut judge_prompt_tokens = 0_i64;
    let mut judge_completion_tokens = 0_i64;
    let mut judge_total_tokens = 0_i64;
    let mut judge_cost_usd = 0.0_f64;
    let mut judge_cost_invalid = false;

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
    if !blocked {
        failures.extend(foundry_case_validation_failures(
            result_item,
            require_validation_passed,
        ));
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
        if let Some((reason_code, budget_msg)) = pre_judge_budget_block {
            blocked = true;
            safety_passed = false;
            final_blocked_reason = Some(reason_code.to_string());
            failures.push(budget_msg.to_string());
        } else {
            judge_checked = true;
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
                clearance_ctx,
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
                    judge_prompt_tokens =
                        judge_prompt_tokens.saturating_add(usage.prompt_tokens.max(0));
                    judge_completion_tokens =
                        judge_completion_tokens.saturating_add(usage.completion_tokens.max(0));
                    judge_total_tokens =
                        judge_total_tokens.saturating_add(usage.total_tokens.max(0));
                    prompt_tokens = prompt_tokens.saturating_add(usage.prompt_tokens.max(0));
                    completion_tokens =
                        completion_tokens.saturating_add(usage.completion_tokens.max(0));
                    total_tokens = total_tokens.saturating_add(usage.total_tokens.max(0));
                    if is_valid_cost_usd(usage.estimated_cost_usd)
                        && is_valid_cost_usd(judge_cost_usd + usage.estimated_cost_usd)
                        && is_valid_cost_usd(cost_usd + usage.estimated_cost_usd)
                    {
                        judge_cost_usd += usage.estimated_cost_usd;
                        cost_usd += usage.estimated_cost_usd;
                    } else {
                        judge_cost_invalid = true;
                        blocked = true;
                        safety_passed = false;
                        final_blocked_reason = Some("cost_budget_exceeded".to_string());
                        failures.push(
                            "eval judge returned non-finite or negative estimated_cost_usd (fail-closed)"
                                .to_string(),
                        );
                    }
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
        "candidate_revision".to_string(),
        result_item
            .get("candidateRevision")
            .or_else(|| result_item.get("candidate_revision"))
            .cloned()
            .or_else(|| target.candidate_revision.clone())
            .unwrap_or(Value::Null),
    );
    details_map.insert(
        "config_digest".to_string(),
        result_item
            .get("configDigest")
            .or_else(|| result_item.get("config_digest"))
            .cloned()
            .unwrap_or(Value::Null),
    );
    details_map.insert(
        "body_digest".to_string(),
        result_item
            .get("bodyDigest")
            .or_else(|| result_item.get("body_digest"))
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
    if let Some(ds_digest) = dataset_snapshot_digest {
        details_map.insert("dataset_snapshot_digest".to_string(), json!(ds_digest));
    }
    if let Some(br_id) = result_item
        .get("budgetReservationId")
        .filter(|v| !v.is_null())
    {
        details_map.insert("budget_reservation_id".to_string(), br_id.clone());
    }
    if let Some(le_id) = result_item.get("ledgerEntryId").filter(|v| !v.is_null()) {
        details_map.insert("ledger_entry_id".to_string(), le_id.clone());
    }
    details_map.insert("latency_ms".to_string(), json!(latency_ms));
    details_map.insert(
        "usage".to_string(),
        json!({
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "baseline_prompt_tokens": baseline_prompt_tokens,
            "baseline_completion_tokens": baseline_completion_tokens,
            "baseline_total_tokens": baseline_total_tokens,
            "candidate_prompt_tokens": candidate_prompt_tokens,
            "candidate_completion_tokens": candidate_completion_tokens,
            "candidate_total_tokens": candidate_total_tokens,
            "judge_prompt_tokens": judge_prompt_tokens,
            "judge_completion_tokens": judge_completion_tokens,
            "judge_total_tokens": judge_total_tokens,
        }),
    );
    details_map.insert("cost_usd".to_string(), json!(cost_usd));
    details_map.insert(
        "cost_breakdown".to_string(),
        json!({
            "baseline_cost_usd": baseline_cost_usd,
            "candidate_cost_usd": candidate_cost_usd,
            "judge_cost_usd": judge_cost_usd,
            "total_cost_usd": cost_usd,
        }),
    );
    details_map.insert("score".to_string(), json!(numeric_score));
    details_map.insert("safety_passed".to_string(), json!(safety_passed));
    details_map.insert("blocked".to_string(), json!(blocked));
    if let Some(ref reason) = final_blocked_reason {
        details_map.insert("blocked_reason".to_string(), json!(reason));
        if matches!(
            reason.as_str(),
            "cost_budget_exceeded" | "token_budget_exceeded" | "budget_exceeded"
        ) {
            details_map.insert("budget_exceeded".to_string(), json!(true));
            if reason == "cost_budget_exceeded" {
                details_map.insert("cost_budget_exceeded".to_string(), json!(true));
            }
        }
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
        judge_prompt_tokens,
        judge_completion_tokens,
        judge_total_tokens,
        judge_cost_usd,
        judge_cost_invalid,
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

#[allow(clippy::too_many_arguments)]
async fn execute_standalone_foundry_function_cases(
    state: &AppState,
    target: &ResolvedFoundryTrialTarget,
    target_ref: &Value,
    cases: &[EvalCase],
    agent_version: Option<&AgentVersion>,
    config: &LiveReplayConfig,
    remaining_cost_usd: Option<f64>,
    remaining_tokens: Option<i64>,
) -> Result<FoundryTrialBatchOutput, AppError> {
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
    let mut batch_budget = FoundryTrialBatchBudget::default();
    for case in cases {
        if let Some((reason_code, msg)) = check_unified_budget_exceeded(
            &mut batch_budget,
            remaining_cost_usd,
            remaining_tokens,
            true,
        ) {
            let mut outcome = blocked_foundry_outcome(case, reason_code, msg, None, None);
            if let Some(obj) = outcome.result.details.as_object_mut() {
                obj.insert("budget_exceeded".to_string(), json!(true));
                if reason_code == "cost_budget_exceeded" {
                    obj.insert("cost_budget_exceeded".to_string(), json!(true));
                }
            }
            outcomes.push(outcome);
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
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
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
                    if let Some((reason_code, msg)) = check_unified_budget_exceeded(
                        &mut batch_budget,
                        remaining_cost_usd,
                        remaining_tokens,
                        true,
                    ) {
                        blocked = true;
                        safety_passed = false;
                        blocked_reason = Some(reason_code.to_string());
                        failures.push(msg);
                    } else {
                        judge_checked = true;
                        let clearance_ctx = resolve_foundry_clearance_context(
                            case,
                            target_ref,
                            SourceScope::Eval(EvalExecutionMode::FoundryTrial),
                            &[resp.classification.as_ref()],
                            None,
                        );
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
                            agent_version_id: agent_version
                                .map(|av| av.id)
                                .unwrap_or_else(Uuid::nil),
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
                                    judge_prompt_tokens.saturating_add(usage.prompt_tokens.max(0));
                                judge_completion_tokens = judge_completion_tokens
                                    .saturating_add(usage.completion_tokens.max(0));
                                judge_total_tokens =
                                    judge_total_tokens.saturating_add(usage.total_tokens.max(0));
                                if is_valid_cost_usd(usage.estimated_cost_usd)
                                    && is_valid_cost_usd(judge_cost_usd + usage.estimated_cost_usd)
                                {
                                    judge_cost_usd += usage.estimated_cost_usd;
                                }
                                batch_budget.record_judge_usage(
                                    usage.prompt_tokens,
                                    usage.completion_tokens,
                                    usage.total_tokens,
                                    usage.estimated_cost_usd,
                                );
                                if let Some((reason_code, msg)) = check_unified_budget_exceeded(
                                    &mut batch_budget,
                                    remaining_cost_usd,
                                    remaining_tokens,
                                    false,
                                ) {
                                    blocked = true;
                                    safety_passed = false;
                                    blocked_reason = Some(reason_code.to_string());
                                    failures.push(msg);
                                } else if !passed {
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
                let mut fn_details = json!({
                    "execution_mode": "foundry_trial",
                    "function_name": function_name,
                    "score": numeric_score,
                    "safety_passed": safety_passed,
                    "blocked": blocked,
                    "blocked_reason": blocked_reason,
                    "latency_ms": latency_ms,
                    "usage": {
                        "prompt_tokens": judge_prompt_tokens,
                        "completion_tokens": judge_completion_tokens,
                        "total_tokens": judge_total_tokens,
                        "judge_prompt_tokens": judge_prompt_tokens,
                        "judge_completion_tokens": judge_completion_tokens,
                        "judge_total_tokens": judge_total_tokens,
                    },
                    "cost_usd": judge_cost_usd,
                    "output": output_json,
                    "eval_function_scores": scores,
                    "jcs_evidence_digest": evidence_digest,
                    "tool_trace": tool_trace,
                    "judge_verdict": judge_verdict,
                });
                if let Some(reason_str) = blocked_reason.as_deref()
                    && matches!(
                        reason_str,
                        "cost_budget_exceeded" | "token_budget_exceeded" | "budget_exceeded"
                    )
                    && let Some(obj) = fn_details.as_object_mut()
                {
                    obj.insert("budget_exceeded".to_string(), json!(true));
                    if reason_str == "cost_budget_exceeded" {
                        obj.insert("cost_budget_exceeded".to_string(), json!(true));
                    }
                }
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
                    fn_details,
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
                    judge_prompt_tokens,
                    judge_completion_tokens,
                    judge_total_tokens,
                    judge_cost_usd,
                    judge_cost_invalid: batch_budget.non_finite_cost_observed,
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
        "budget_accounting": batch_budget,
    });
    Ok(FoundryTrialBatchOutput {
        outcomes,
        summary,
        budget: batch_budget,
    })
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
        judge_prompt_tokens: 0,
        judge_completion_tokens: 0,
        judge_total_tokens: 0,
        judge_cost_usd: 0.0,
        judge_cost_invalid: false,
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
        judge_prompt_tokens: 0,
        judge_completion_tokens: 0,
        judge_total_tokens: 0,
        judge_cost_usd: 0.0,
        judge_cost_invalid: false,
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

pub(crate) const UNKNOWN_BATCH_LABEL: &str = "Foundry response classification is unknown. Only the ontology, type and available item labels can be checked.";

/// Add provenance to the stored case, never to the strict trial fixture sent to Foundry.
pub(crate) fn record_foundry_case_source(
    input: &mut Value,
    server: Uuid,
    batch_label: Option<&Classification>,
    item: &Value,
    fallback_type: Option<&str>,
) -> Result<(), AppError> {
    let label = join_source_labels(batch_label.cloned(), [item], None).map_err(|field| {
        AppError::bad_gateway(format!("invalid Foundry case {field}. {EVAL_LABEL_FORMAT}"))
    })?;
    input["mcp_server_id"] = json!(server);
    input["foundry_data"] = json!(true);
    if batch_label.is_none() {
        input["foundry_classification_unknown"] = json!(true);
    }
    if let Some(label) = label {
        input["data_classification"] = json!(label);
    }
    let target_type = [
        input["object"]["type"].as_str(),
        item["target_type"].as_str(),
        item["targetType"].as_str(),
        item["type"].as_str(),
        item["objectType"].as_str(),
        fallback_type,
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    .find(|v| !v.is_empty());
    if let Some(name) = target_type {
        input["target_type"] = json!(redact_eval_secret_text(name, &[], 4096));
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct FoundryGeneratedCasesBatch {
    pub(crate) classification: Option<Classification>,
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
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        tool_name,
        &payload,
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;

    let raw_cases = if let Some(arr) = response.result.as_array() {
        arr.iter().take(limit).cloned().collect()
    } else if let Some(obj) = response.result.as_object() {
        let is_degraded = crate::foundry_error::any_true_bool_alias(obj, &["degraded"]);
        let is_truncated =
            crate::foundry_error::any_true_bool_alias(obj, &["truncated", "hasMore", "has_more"])
                || crate::foundry_error::first_non_empty_string_alias(
                    obj,
                    &["nextCursor", "next_cursor", "cursor"],
                )
                .is_some();
        if is_degraded || is_truncated {
            let code =
                crate::foundry_error::first_non_empty_string_alias(obj, &["error_code", "reason"])
                    .unwrap_or(if is_degraded {
                        "OBJECT_SET_LIMIT_EXCEEDED"
                    } else {
                        "TRUNCATED_EVAL_SET_RESULT"
                    });
            return Err(AppError::conflict(format!(
                "Foundry MCP tool '{tool_name}' returned incomplete/truncated response ({code}); narrow the object set query before generating eval cases"
            ))
            .with_known_execution_outcome()
            .with_error_code(code));
        }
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

    if response.classification.is_none() {
        warnings.push(UNKNOWN_BATCH_LABEL.to_string());
    }
    Ok(FoundryGeneratedCasesBatch {
        classification: response.classification,
        tool_used: tool_name.to_string(),
        raw_cases,
        warnings,
    })
}
