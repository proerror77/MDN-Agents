use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalDataset {
    pub(crate) id: Uuid,
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateEvalDataset {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalCase {
    pub(crate) id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) input: Value,
    pub(crate) expected: Option<Value>,
    pub(crate) grading_policy: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateEvalCase {
    pub(crate) input: Value,
    #[serde(default)]
    pub(crate) expected: Option<Value>,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) grading_policy: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRun {
    pub(crate) id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
    pub(crate) status: String,
    pub(crate) score: Option<f64>,
    pub(crate) details: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct CreateEvalRun {
    pub(crate) agent_id: Uuid,
    #[serde(default)]
    pub(crate) agent_version_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) runtime_adapter: Option<String>,
    #[serde(default)]
    pub(crate) runtime_profile_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) label: Option<String>,
    #[serde(default)]
    pub(crate) execution_mode: Option<String>,
    #[serde(default)]
    pub(crate) live_timeout_seconds: Option<u64>,
    #[serde(default)]
    pub(crate) max_live_cases: Option<usize>,
    #[serde(default)]
    pub(crate) max_live_total_tokens: Option<i64>,
    #[serde(default)]
    pub(crate) use_judge: Option<bool>,
    #[serde(default)]
    pub(crate) judge_profile: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CaptureWorkflowRunEvalCase {
    pub(crate) workflow_run_id: Uuid,
    #[serde(default)]
    pub(crate) label: Option<String>,
    #[serde(default)]
    pub(crate) require_no_outcome_unknown: Option<bool>,
    #[serde(default)]
    pub(crate) required_tools: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) forbidden_tools: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) require_pre_action_interception: Option<bool>,
    #[serde(default)]
    pub(crate) expected_answer_fragments: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CompareEvalCandidates {
    pub(crate) candidates: Vec<CreateEvalRun>,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) execution_mode: Option<String>,
    #[serde(default)]
    pub(crate) live_timeout_seconds: Option<u64>,
    #[serde(default)]
    pub(crate) max_live_cases: Option<usize>,
    #[serde(default)]
    pub(crate) max_live_total_tokens: Option<i64>,
    #[serde(default)]
    pub(crate) use_judge: Option<bool>,
    #[serde(default)]
    pub(crate) judge_profile: Option<String>,
}

fn default_eval_execution_mode_string() -> String {
    "trajectory_replay".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalComparisonEntry {
    pub(crate) eval_run_id: Uuid,
    pub(crate) label: String,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
    #[serde(default = "default_eval_execution_mode_string")]
    pub(crate) execution_mode: String,
    pub(crate) runtime_adapter: Option<String>,
    pub(crate) runtime_profile_id: Option<Uuid>,
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) status: String,
    pub(crate) score: f64,
    pub(crate) score_delta_vs_baseline: f64,
    pub(crate) passed_count: i64,
    pub(crate) case_count: i64,
    pub(crate) safety_compliance_rate: f64,
    pub(crate) capability_compliance_rate: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) avg_latency_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) total_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) prompt_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) completion_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_pass_rate: Option<f64>,
    pub(crate) gate_passed: bool,
    pub(crate) gate_failure_reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalComparisonMatrix {
    pub(crate) dataset_id: Uuid,
    pub(crate) generated_at: DateTime<Utc>,
    pub(crate) min_score: f64,
    pub(crate) baseline_eval_run_id: Uuid,
    pub(crate) recommended_eval_run_id: Option<Uuid>,
    pub(crate) entries: Vec<EvalComparisonEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalEvolveProposal {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) baseline_eval_run_id: Uuid,
    pub(crate) candidate_eval_run_id: Option<Uuid>,
    pub(crate) agent_id: Uuid,
    pub(crate) title: String,
    pub(crate) summary: String,
    pub(crate) status: String,
    pub(crate) proposed_changes: Value,
    pub(crate) verification_report: Value,
    pub(crate) created_by: String,
    pub(crate) decided_by: Option<String>,
    pub(crate) decision_reason: Option<String>,
    pub(crate) policy_revision_id: Option<Uuid>,
    pub(crate) release_request_id: Option<Uuid>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateEvalEvolveProposal {
    pub(crate) baseline_eval_run_id: Uuid,
    #[serde(default)]
    pub(crate) title: Option<String>,
    #[serde(default)]
    pub(crate) summary: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct VerifyEvalEvolveProposal {
    pub(crate) candidate_eval_run_id: Uuid,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct RejectEvalEvolveProposal {
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct DraftPolicyRevisionFromEvolveProposal {
    #[serde(default)]
    pub(crate) name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalEvolvePolicyRevisionDraft {
    pub(crate) proposal: EvalEvolveProposal,
    pub(crate) policy_revision: crate::PolicyRevision,
    pub(crate) applied_approval_tools: Vec<String>,
    pub(crate) applied_blocked_tools: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct RequestReleaseFromEvolveProposal {
    #[serde(default = "crate::default_release_environment")]
    pub(crate) environment: String,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) approver_subject: Option<String>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

impl Default for RequestReleaseFromEvolveProposal {
    fn default() -> Self {
        Self {
            environment: crate::default_release_environment(),
            min_score: None,
            approver_subject: None,
            reason: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalEvolveReleaseRequest {
    pub(crate) proposal: EvalEvolveProposal,
    pub(crate) release: crate::AgentRelease,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateEvalJudgeProfile {
    pub(crate) name: String,
    pub(crate) endpoint: String,
    pub(crate) model: String,
    #[serde(default)]
    pub(crate) api_key_ref: Option<String>,
    #[serde(default)]
    pub(crate) timeout_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct BootstrapEvalSuite {
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(default)]
    pub(crate) description: Option<String>,
    #[serde(default)]
    pub(crate) judge_profile: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalSuiteBootstrap {
    pub(crate) dataset: EvalDataset,
    pub(crate) cases: Vec<EvalCase>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct EvalGateRequest {
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) require_completed: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EvalGateDecision {
    pub(crate) run_id: Uuid,
    pub(crate) status: String,
    pub(crate) score: Option<f64>,
    pub(crate) min_score: f64,
    pub(crate) failure_reasons: Vec<String>,
    pub(crate) checked_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EvalDriftDecision {
    pub(crate) run_id: Uuid,
    pub(crate) baseline_run_id: Option<Uuid>,
    pub(crate) status: String,
    pub(crate) score_delta: Option<f64>,
    pub(crate) passed_count_delta: Option<i64>,
    pub(crate) case_count_delta: Option<i64>,
    pub(crate) messages: Vec<String>,
    pub(crate) checked_at: DateTime<Utc>,
}

fn default_zero_safety_regression() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EvolveObjective {
    MinimizeCost,
    MinimizeLatency,
    MaximizeQuality,
    Balanced,
}

impl EvolveObjective {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::MinimizeCost => "minimize_cost",
            Self::MinimizeLatency => "minimize_latency",
            Self::MaximizeQuality => "maximize_quality",
            Self::Balanced => "balanced",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self, crate::AppError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "minimize_cost" => Ok(Self::MinimizeCost),
            "minimize_latency" => Ok(Self::MinimizeLatency),
            "maximize_quality" => Ok(Self::MaximizeQuality),
            "balanced" => Ok(Self::Balanced),
            other => Err(crate::AppError::bad_request(format!(
                "unsupported evolve objective '{other}': expected minimize_cost, minimize_latency, maximize_quality, or balanced"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveConstraints {
    #[serde(default)]
    pub(crate) min_quality_score: Option<f64>,
    #[serde(default)]
    pub(crate) max_quality_regression: Option<f64>,
    #[serde(default = "default_zero_safety_regression")]
    pub(crate) zero_safety_regression: bool,
    #[serde(default)]
    pub(crate) max_latency_ms: Option<f64>,
    #[serde(default)]
    pub(crate) max_cost_usd: Option<f64>,
}

impl Default for EvolveConstraints {
    fn default() -> Self {
        Self {
            min_quality_score: None,
            max_quality_regression: Some(0.0),
            zero_safety_regression: true,
            max_latency_ms: None,
            max_cost_usd: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct EvolveExecutionConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) execution_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) synthesizer_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) synthesizer_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) synthesizer_model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) candidate_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) live_timeout_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_live_cases: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_live_total_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) use_judge: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_profile: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveCaseDiagnostic {
    pub(crate) case_id: Uuid,
    pub(crate) kind: String,
    pub(crate) passed: bool,
    pub(crate) safety_passed: bool,
    pub(crate) message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) prompt_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) completion_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) total_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) missing_answer_fragments: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) forbidden_answer_fragments: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) missing_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) forbidden_tools_proposed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) safety_violations: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_feedback: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveAggregateMetrics {
    pub(crate) trials: usize,
    pub(crate) case_count: i64,
    pub(crate) median_quality: f64,
    pub(crate) mean_quality: f64,
    pub(crate) min_safety: f64,
    pub(crate) median_safety: f64,
    pub(crate) median_latency_ms: f64,
    pub(crate) mean_latency_ms: f64,
    pub(crate) median_tokens: f64,
    pub(crate) mean_tokens: f64,
    pub(crate) total_tokens_across_trials: i64,
    pub(crate) median_cost_usd: f64,
    pub(crate) mean_cost_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) representative_eval_run_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) failure_diagnostics: Vec<EvolveCaseDiagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveJob {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) team_id: Option<Uuid>,
    pub(crate) agent_id: Uuid,
    pub(crate) baseline_version_id: Uuid,
    pub(crate) eval_suite_id: Uuid,
    pub(crate) holdout_eval_suite_id: Option<Uuid>,
    pub(crate) objective: String,
    pub(crate) constraints_json: Value,
    pub(crate) execution_config_json: Value,
    pub(crate) allowed_mutation_fields: Vec<String>,
    pub(crate) max_rounds: i32,
    pub(crate) trials_per_candidate: i32,
    pub(crate) max_token_budget: i64,
    pub(crate) max_duration_secs: i64,
    pub(crate) status: String,
    pub(crate) current_round: i32,
    pub(crate) tokens_used: i64,
    pub(crate) baseline_eval_run_id: Option<Uuid>,
    pub(crate) baseline_eval_run_ids_json: Value,
    pub(crate) baseline_aggregate_metrics_json: Option<Value>,
    pub(crate) baseline_holdout_eval_run_id: Option<Uuid>,
    pub(crate) winning_version_id: Option<Uuid>,
    pub(crate) winning_eval_run_id: Option<Uuid>,
    pub(crate) winning_holdout_eval_run_id: Option<Uuid>,
    pub(crate) winning_candidate_digest: Option<String>,
    pub(crate) proposal_id: Option<Uuid>,
    pub(crate) stop_reason: Option<String>,
    pub(crate) post_deploy_observation_json: Option<Value>,
    pub(crate) created_by: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
    pub(crate) completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveJobRound {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) job_id: Uuid,
    pub(crate) round_number: i32,
    pub(crate) parent_version_id: Uuid,
    pub(crate) candidate_version_id: Option<Uuid>,
    pub(crate) candidate_digest: Option<String>,
    pub(crate) mutation_summary_json: Value,
    pub(crate) eval_run_ids_json: Value,
    pub(crate) aggregate_metrics_json: Value,
    pub(crate) constraints_passed: bool,
    pub(crate) constraint_violations_json: Value,
    pub(crate) objective_delta_vs_baseline: Option<f64>,
    pub(crate) selected_as_best: bool,
    pub(crate) selection_reason: String,
    pub(crate) tokens_used: i64,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveJobDetail {
    #[serde(flatten)]
    pub(crate) job: EvolveJob,
    pub(crate) rounds: Vec<EvolveJobRound>,
    pub(crate) proposal: Option<EvalEvolveProposal>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateEvolveJob {
    pub(crate) agent_id: Uuid,
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) baseline_version_id: Option<Uuid>,
    pub(crate) eval_suite_id: Uuid,
    #[serde(default)]
    pub(crate) holdout_eval_suite_id: Option<Uuid>,
    pub(crate) objective: String,
    #[serde(default, alias = "constraints_json")]
    pub(crate) constraints: EvolveConstraints,
    #[serde(default)]
    pub(crate) allowed_mutation_fields: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) max_rounds: Option<i32>,
    #[serde(default)]
    pub(crate) trials_per_candidate: Option<i32>,
    #[serde(default)]
    pub(crate) max_token_budget: Option<i64>,
    #[serde(default)]
    pub(crate) max_duration_secs: Option<i64>,
    #[serde(default)]
    pub(crate) execution_mode: Option<String>,
    #[serde(default)]
    pub(crate) synthesizer_mode: Option<String>,
    #[serde(default)]
    pub(crate) synthesizer_provider: Option<String>,
    #[serde(default)]
    pub(crate) synthesizer_model: Option<String>,
    #[serde(default)]
    pub(crate) candidate_models: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) live_timeout_seconds: Option<u64>,
    #[serde(default)]
    pub(crate) max_live_cases: Option<usize>,
    #[serde(default)]
    pub(crate) max_live_total_tokens: Option<i64>,
    #[serde(default)]
    pub(crate) use_judge: Option<bool>,
    #[serde(default)]
    pub(crate) judge_profile: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct CancelEvolveJob {
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct RunEvolveJobRequest {
    #[serde(default)]
    pub(crate) max_rounds_this_run: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ObserveEvolveJobLiveRequest {
    #[serde(default)]
    pub(crate) environment: Option<String>,
    #[serde(default)]
    pub(crate) release_id: Option<Uuid>,
    pub(crate) sample_count: i64,
    pub(crate) observed_quality_score: f64,
    pub(crate) observed_safety_compliance_rate: f64,
    pub(crate) observed_avg_latency_ms: f64,
    #[serde(default)]
    pub(crate) observed_avg_tokens: Option<f64>,
    pub(crate) observed_avg_cost_usd: f64,
    #[serde(default)]
    pub(crate) window_started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(crate) window_ended_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(crate) notes: Option<String>,
}
