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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CreateEvalCase {
    pub(crate) input: Value,
    #[serde(default)]
    pub(crate) expected: Option<Value>,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) grading_policy: Value,
}

pub(crate) fn default_eval_target_kind_string() -> String {
    EvalTargetKind::AgentVersion.as_str().to_string()
}

pub(crate) fn default_eval_trials_per_case() -> i32 {
    1
}

fn deserialize_uuid_or_null<'de, D>(deserializer: D) -> Result<Uuid, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<Uuid>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_else(Uuid::nil))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EvalTargetKind {
    #[default]
    AgentVersion,
    FoundryWorkflowRevision,
    FoundryFunction,
    ModelConfig,
}

impl EvalTargetKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::AgentVersion => "agent_version",
            Self::FoundryWorkflowRevision => "foundry_workflow_revision",
            Self::FoundryFunction => "foundry_function",
            Self::ModelConfig => "model_config",
        }
    }

    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, crate::AppError> {
        let Some(trimmed) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(Self::AgentVersion);
        };
        match trimmed.to_ascii_lowercase().as_str() {
            "agent_version" => Ok(Self::AgentVersion),
            "foundry_workflow_revision" => Ok(Self::FoundryWorkflowRevision),
            "foundry_function" => Ok(Self::FoundryFunction),
            "model_config" => Ok(Self::ModelConfig),
            other => Err(crate::AppError::bad_request(format!(
                "unsupported target_kind '{other}': expected agent_version, foundry_workflow_revision, foundry_function, or model_config"
            ))),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct EvaluationEvidence {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "candidateBundleDigest",
        alias = "bundle_digest",
        alias = "bundleDigest"
    )]
    pub(crate) candidate_bundle_digest: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "ontologyRelease"
    )]
    pub(crate) ontology_release: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "agentVersion"
    )]
    pub(crate) agent_version: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "workflowVersion"
    )]
    pub(crate) workflow_version: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "datasetRevision"
    )]
    pub(crate) dataset_revision: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "evaluationSuiteDigest"
    )]
    pub(crate) evaluation_suite_digest: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "policyDigest"
    )]
    pub(crate) policy_digest: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "executionResult"
    )]
    pub(crate) execution_result: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRun {
    pub(crate) id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
    #[serde(default = "default_eval_target_kind_string")]
    pub(crate) target_kind: String,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) target_ref: Value,
    #[serde(default = "default_eval_trials_per_case")]
    pub(crate) trials_per_case: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_cost_usd: Option<f64>,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) aggregate_stats: Value,
    pub(crate) status: String,
    pub(crate) score: Option<f64>,
    pub(crate) details: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct CreateEvalRun {
    #[serde(default, deserialize_with = "deserialize_uuid_or_null")]
    pub(crate) agent_id: Uuid,
    #[serde(default)]
    pub(crate) agent_version_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) target_kind: Option<String>,
    #[serde(default)]
    pub(crate) target_ref: Option<Value>,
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
    pub(crate) trials_per_case: Option<i32>,
    #[serde(default)]
    pub(crate) max_cost_usd: Option<f64>,
    #[serde(default)]
    pub(crate) use_judge: Option<bool>,
    #[serde(default)]
    pub(crate) judge_profile: Option<String>,
    #[serde(default, alias = "evaluationEvidence")]
    pub(crate) evaluation_evidence: Option<EvaluationEvidence>,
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
    pub(crate) trials_per_case: Option<i32>,
    #[serde(default)]
    pub(crate) max_cost_usd: Option<f64>,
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
    #[serde(default = "default_eval_target_kind_string")]
    pub(crate) target_kind: String,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) target_ref: Value,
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
    #[serde(default = "default_eval_trials_per_case")]
    pub(crate) trials_per_case: i32,
    pub(crate) safety_compliance_rate: f64,
    pub(crate) capability_compliance_rate: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pass_at_1: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pass_at_k: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) mean_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) median_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) score_stddev: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_p50_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_p95_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) avg_latency_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) total_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) prompt_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) completion_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) estimated_cost_usd: Option<f64>,
    #[serde(default)]
    pub(crate) blocked_cases: i64,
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

pub(crate) fn default_evolve_delivery_mode_string() -> String {
    EvolveDeliveryMode::BehaviorConfigOnly.as_str().to_string()
}

pub(crate) fn default_evolve_target_kind_string() -> String {
    EvolveTargetKind::AgentBehavior.as_str().to_string()
}

pub(crate) fn default_evolve_round_state_string() -> String {
    "completed".to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EvolveTargetKind {
    #[default]
    AgentBehavior,
    ComputeMl,
    ComputeOptimizer,
}

impl EvolveTargetKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::AgentBehavior => "agent_behavior",
            Self::ComputeMl => "compute_ml",
            Self::ComputeOptimizer => "compute_optimizer",
        }
    }

    pub(crate) fn is_compute(self) -> bool {
        matches!(self, Self::ComputeMl | Self::ComputeOptimizer)
    }

    pub(crate) fn parse(raw: &str) -> Result<Self, crate::AppError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "agent_behavior" => Ok(Self::AgentBehavior),
            "compute_ml" => Ok(Self::ComputeMl),
            "compute_optimizer" => Ok(Self::ComputeOptimizer),
            other => Err(crate::AppError::bad_request(format!(
                "unsupported target_kind '{other}': expected agent_behavior, compute_ml, or compute_optimizer"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EvolveDeliveryMode {
    #[default]
    BehaviorConfigOnly,
    ArtifactBacked,
}

impl EvolveDeliveryMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::BehaviorConfigOnly => "behavior_config_only",
            Self::ArtifactBacked => "artifact_backed",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self, crate::AppError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "behavior_config_only" => Ok(Self::BehaviorConfigOnly),
            "artifact_backed" => Ok(Self::ArtifactBacked),
            other => Err(crate::AppError::bad_request(format!(
                "unsupported delivery_mode '{other}': expected behavior_config_only or artifact_backed"
            ))),
        }
    }
}

/// Strict 6-key canonical `snake_case` Evolve provenance wire contract aligned 100% with
/// `MDN-Apollo` PR #14 (`evolve-provenance.mjs` / `signing.mjs` / `spoke-rs`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApolloEvolveProvenance {
    pub(crate) candidate_digest: String,
    pub(crate) proposal_id: String,
    pub(crate) eval_run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) holdout_eval_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) agent_version_id: Option<String>,
    pub(crate) delivery_mode: String,
}

impl ApolloEvolveProvenance {
    pub(crate) fn validate_and_normalize(self) -> Result<Self, crate::AppError> {
        let candidate_digest = self.candidate_digest.trim().to_string();
        if candidate_digest.len() != 64
            || !candidate_digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(crate::AppError::bad_request(
                "invalid_evolve_provenance: candidate_digest must be a 64-character lowercase hex SHA-256 digest without sha256: prefix",
            ));
        }
        let validate_safe_id = |raw: &str, field: &str| -> Result<String, crate::AppError> {
            let trimmed = raw.trim();
            let valid = !trimmed.is_empty()
                && trimmed.len() <= 128
                && trimmed
                    .as_bytes()
                    .first()
                    .is_some_and(|b| b.is_ascii_alphanumeric())
                && trimmed
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'));
            if !valid {
                return Err(crate::AppError::bad_request(format!(
                    "invalid_evolve_provenance: {field} must be a safe identifier (1-128 chars matching [a-zA-Z0-9_.:-])"
                )));
            }
            Ok(trimmed.to_string())
        };
        let proposal_id = validate_safe_id(&self.proposal_id, "proposal_id")?;
        let eval_run_id = validate_safe_id(&self.eval_run_id, "eval_run_id")?;
        let holdout_eval_run_id = match self.holdout_eval_run_id {
            Some(ref raw) if !raw.trim().is_empty() => {
                Some(validate_safe_id(raw, "holdout_eval_run_id")?)
            }
            _ => None,
        };
        let agent_version_id = match self.agent_version_id {
            Some(ref raw) if !raw.trim().is_empty() => {
                Some(validate_safe_id(raw, "agent_version_id")?)
            }
            _ => None,
        };
        let delivery_mode = EvolveDeliveryMode::parse(&self.delivery_mode)?
            .as_str()
            .to_string();
        Ok(Self {
            candidate_digest,
            proposal_id,
            eval_run_id,
            holdout_eval_run_id,
            agent_version_id,
            delivery_mode,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerifyAgentReleaseReadbackRequest {
    #[serde(default)]
    pub(crate) session_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) verify_apollo_live: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReleaseIdentityStageCheck {
    pub(crate) verified: bool,
    pub(crate) status: String,
    pub(crate) reasons: Vec<String>,
    pub(crate) evidence: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReleaseIdentityReadbackReport {
    pub(crate) release_id: Uuid,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
    pub(crate) environment: String,
    pub(crate) delivery_mode: String,
    pub(crate) candidate_digest: Option<String>,
    pub(crate) candidate_digest_hex: Option<String>,
    pub(crate) apollo_archive_digest: Option<String>,
    pub(crate) identity_verified: bool,
    pub(crate) blocking_reasons: Vec<String>,
    pub(crate) evaluation: ReleaseIdentityStageCheck,
    pub(crate) approval: ReleaseIdentityStageCheck,
    pub(crate) deployment: ReleaseIdentityStageCheck,
    pub(crate) live_runtime: ReleaseIdentityStageCheck,
    pub(crate) verified_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RequestReleaseFromEvolveProposal {
    #[serde(default = "crate::default_release_environment")]
    pub(crate) environment: String,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) approver_subject: Option<String>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
    #[serde(default)]
    pub(crate) delivery_mode: Option<EvolveDeliveryMode>,
    #[serde(default)]
    pub(crate) apollo: Option<crate::ApolloReleasePolicyInput>,
    #[serde(
        default,
        alias = "archive_digest",
        alias = "archiveDigest",
        alias = "artifactDigest"
    )]
    pub(crate) artifact_digest: Option<String>,
    #[serde(default, alias = "expectedCandidateDigest")]
    pub(crate) expected_candidate_digest: Option<String>,
}

impl Default for RequestReleaseFromEvolveProposal {
    fn default() -> Self {
        Self {
            environment: crate::default_release_environment(),
            min_score: None,
            approver_subject: None,
            reason: None,
            delivery_mode: None,
            apollo: None,
            artifact_digest: None,
            expected_candidate_digest: None,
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
    #[serde(default)]
    pub(crate) endpoint: String,
    pub(crate) model: String,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) provider_name: Option<String>,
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
    #[serde(default = "default_evolve_target_kind_string")]
    pub(crate) target_kind: String,
    pub(crate) agent_id: Option<Uuid>,
    pub(crate) baseline_version_id: Option<Uuid>,
    pub(crate) eval_suite_id: Option<Uuid>,
    pub(crate) holdout_eval_suite_id: Option<Uuid>,
    pub(crate) objective: String,
    #[serde(default = "default_evolve_delivery_mode_string")]
    pub(crate) delivery_mode: String,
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
    #[serde(default)]
    pub(crate) foundry_mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) training_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) inference_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) holdout_eval_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) baseline_model_artifact_id: Option<String>,
    #[serde(default)]
    pub(crate) baseline_model_digest: Option<String>,
    #[serde(default)]
    pub(crate) holdout_dataset_config_json: Option<Value>,
    #[serde(default)]
    pub(crate) drift_policy_json: Option<Value>,
    #[serde(default)]
    pub(crate) max_compute_budget_usd: Option<f64>,
    #[serde(default)]
    pub(crate) compute_cost_used_usd: f64,
    #[serde(default)]
    pub(crate) parent_job_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) retrain_chain_depth: i32,
    #[serde(default)]
    pub(crate) winning_training_run_id: Option<String>,
    #[serde(default)]
    pub(crate) winning_model_artifact_id: Option<String>,
    #[serde(default)]
    pub(crate) winning_model_digest: Option<String>,
    #[serde(default)]
    pub(crate) winning_candidate_bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) compute_release_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) active_binding_id: Option<String>,
    #[serde(default)]
    pub(crate) last_feedback_cursor: Option<String>,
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
    pub(crate) parent_version_id: Option<Uuid>,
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
    #[serde(default = "default_evolve_round_state_string")]
    pub(crate) round_state: String,
    #[serde(default)]
    pub(crate) training_invocation_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) training_run_id: Option<String>,
    #[serde(default)]
    pub(crate) training_idempotency_key: Option<String>,
    #[serde(default)]
    pub(crate) model_artifact_id: Option<String>,
    #[serde(default)]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) holdout_invocation_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) holdout_metrics_json: Option<Value>,
    #[serde(default)]
    pub(crate) candidate_bundle_digest: Option<String>,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) hyperparams_json: Value,
    #[serde(default)]
    pub(crate) compute_cost_usd: f64,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveComputeRelease {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) team_id: Option<Uuid>,
    pub(crate) evolve_job_id: Uuid,
    pub(crate) foundry_mcp_server_id: Uuid,
    pub(crate) inference_compute_endpoint_id: Uuid,
    pub(crate) training_run_id: String,
    pub(crate) model_artifact_id: String,
    pub(crate) model_artifact_digest: String,
    pub(crate) candidate_bundle_digest: String,
    pub(crate) bundle_policy: String,
    pub(crate) environment: String,
    pub(crate) delivery_mode: String,
    pub(crate) apollo_archive_digest: String,
    pub(crate) apollo_policy_json: Value,
    pub(crate) evolve_provenance_json: Value,
    pub(crate) status: String,
    pub(crate) previous_binding_json: Option<Value>,
    pub(crate) active_binding_id: Option<String>,
    pub(crate) reload_receipt_json: Option<Value>,
    pub(crate) promotion_readback_json: Option<Value>,
    pub(crate) requested_by: String,
    pub(crate) approver_subject: Option<String>,
    pub(crate) decision_by: Option<String>,
    pub(crate) decided_at: Option<DateTime<Utc>>,
    pub(crate) decision_reason: Option<String>,
    pub(crate) promoted_by: Option<String>,
    pub(crate) promoted_at: Option<DateTime<Utc>>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveJobDetail {
    #[serde(flatten)]
    pub(crate) job: EvolveJob,
    pub(crate) rounds: Vec<EvolveJobRound>,
    pub(crate) proposal: Option<EvalEvolveProposal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compute_release: Option<EvolveComputeRelease>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateEvolveJob {
    #[serde(default)]
    pub(crate) target_kind: Option<EvolveTargetKind>,
    #[serde(default)]
    pub(crate) agent_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) baseline_version_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) eval_suite_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) holdout_eval_suite_id: Option<Uuid>,
    pub(crate) objective: String,
    #[serde(default)]
    pub(crate) delivery_mode: Option<EvolveDeliveryMode>,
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
    // Compute ML / Optimizer target fields (target_kind IN ('compute_ml', 'compute_optimizer'))
    #[serde(default)]
    pub(crate) foundry_mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) training_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) inference_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) holdout_eval_compute_endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) baseline_model_artifact_id: Option<String>,
    #[serde(default)]
    pub(crate) baseline_model_digest: Option<String>,
    #[serde(default, alias = "holdout_dataset_config_json")]
    pub(crate) holdout_dataset_config: Option<Value>,
    #[serde(default, alias = "drift_policy_json")]
    pub(crate) drift_policy: Option<Value>,
    #[serde(default)]
    pub(crate) max_compute_budget_usd: Option<f64>,
    #[serde(default, alias = "execution_config_json")]
    pub(crate) execution_config: Option<Value>,
    #[serde(default)]
    pub(crate) parameter_bounds: Option<Value>,
    #[serde(default)]
    pub(crate) baseline_hyperparams: Option<Value>,
    #[serde(default)]
    pub(crate) model_name: Option<String>,
    #[serde(default)]
    pub(crate) artifact_kind: Option<String>,
    #[serde(default)]
    pub(crate) ontology_release: Option<String>,
    #[serde(default)]
    pub(crate) bundle_policy: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RequestEvolveComputeRelease {
    #[serde(default = "crate::default_release_environment")]
    pub(crate) environment: String,
    #[serde(default)]
    pub(crate) delivery_mode: Option<EvolveDeliveryMode>,
    #[serde(default)]
    pub(crate) bundle_policy: Option<String>,
    #[serde(default)]
    pub(crate) approver_subject: Option<String>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
    #[serde(default)]
    pub(crate) apollo: Option<crate::ApolloReleasePolicyInput>,
    #[serde(
        default,
        alias = "archive_digest",
        alias = "archiveDigest",
        alias = "artifactDigest"
    )]
    pub(crate) artifact_digest: Option<String>,
    #[serde(default, alias = "expectedModelDigest")]
    pub(crate) expected_model_digest: Option<String>,
    #[serde(default, alias = "expectedBundleDigest")]
    pub(crate) expected_bundle_digest: Option<String>,
}

impl Default for RequestEvolveComputeRelease {
    fn default() -> Self {
        Self {
            environment: crate::default_release_environment(),
            delivery_mode: None,
            bundle_policy: None,
            approver_subject: None,
            reason: None,
            apollo: None,
            artifact_digest: None,
            expected_model_digest: None,
            expected_bundle_digest: None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DecideEvolveComputeReleaseRequest {
    #[serde(default)]
    pub(crate) reason: Option<String>,
    #[serde(default)]
    pub(crate) require_verified_reload: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RollbackEvolveComputeReleaseRequest {
    #[serde(default)]
    pub(crate) reason: Option<String>,
    #[serde(default)]
    pub(crate) target_artifact_digest: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IngestMlFeedbackRequest {
    #[serde(default)]
    pub(crate) since_observed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(crate) until_observed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(crate) page_limit: Option<u32>,
    #[serde(default)]
    pub(crate) max_pages: Option<u32>,
    #[serde(default)]
    pub(crate) auto_queue_retrain: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct IngestMlFeedbackResponse {
    pub(crate) job: EvolveJob,
    pub(crate) recommendation: String,
    pub(crate) reasons: Vec<String>,
    pub(crate) summary: Value,
    pub(crate) outcomes_fetched: usize,
    pub(crate) pages_fetched: u32,
    pub(crate) next_cursor: Option<String>,
    pub(crate) retrain_job: Option<EvolveJob>,
    pub(crate) retrain_suppressed_reason: Option<String>,
    pub(crate) observed_at: DateTime<Utc>,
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
    #[serde(default)]
    pub(crate) session_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) verify_apollo_readback: Option<bool>,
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct EvalRunAggregateStats {
    pub(crate) trials_per_case: i32,
    pub(crate) total_trials: i64,
    pub(crate) passed_trials: i64,
    pub(crate) pass_at_1: f64,
    pub(crate) pass_at_k: f64,
    pub(crate) pass_all_k: f64,
    pub(crate) mean_score: f64,
    pub(crate) median_score: f64,
    pub(crate) score_stddev: f64,
    pub(crate) min_score: f64,
    pub(crate) max_score: f64,
    pub(crate) latency_p50_ms: f64,
    pub(crate) latency_p95_ms: f64,
    pub(crate) avg_latency_ms: f64,
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
    pub(crate) blocked_cases: i64,
    pub(crate) blocked_trials: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) trial_run_scores: Vec<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trial_run_score_stddev: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRunCaseTrial {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) eval_run_id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) case_id: Uuid,
    pub(crate) trial_index: i32,
    pub(crate) kind: String,
    pub(crate) passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) score: Option<f64>,
    pub(crate) safety_passed: bool,
    pub(crate) blocked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_ms: Option<i64>,
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
    pub(crate) output_json: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) scenario_diff_json: Option<Value>,
    pub(crate) tool_trace_json: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_verdict_json: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_digest: Option<String>,
    pub(crate) details_json: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRunCaseDetail {
    pub(crate) case_id: Uuid,
    pub(crate) kind: String,
    pub(crate) passed: bool,
    pub(crate) score: f64,
    pub(crate) safety_passed: bool,
    pub(crate) blocked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) blocked_reason: Option<String>,
    pub(crate) message: String,
    pub(crate) input: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected: Option<Value>,
    pub(crate) grading_policy: Value,
    pub(crate) output: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) scenario_diff: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_verdict: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_rationale: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_ms: Option<i64>,
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_digest: Option<String>,
    pub(crate) trials: Vec<EvalRunCaseTrial>,
    pub(crate) details: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRunDetail {
    pub(crate) run: EvalRun,
    pub(crate) dataset_name: String,
    pub(crate) target_kind: String,
    pub(crate) target_ref: Value,
    pub(crate) execution_mode: String,
    pub(crate) trials_per_case: i32,
    pub(crate) aggregate_stats: EvalRunAggregateStats,
    pub(crate) cases: Vec<EvalRunCaseDetail>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRunTraceStep {
    pub(crate) step_index: usize,
    pub(crate) turn: usize,
    pub(crate) step_type: String,
    pub(crate) name: String,
    pub(crate) status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_ms: Option<i64>,
    pub(crate) input: Value,
    pub(crate) output: Value,
    pub(crate) metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRunCaseTrace {
    pub(crate) case_id: Uuid,
    pub(crate) trial_index: i32,
    pub(crate) kind: String,
    pub(crate) passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) score: Option<f64>,
    pub(crate) blocked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latency_ms: Option<i64>,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) context_packet: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) scenario_diff: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_verdict: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_digest: Option<String>,
    pub(crate) steps: Vec<EvalRunTraceStep>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalRunTracesResponse {
    pub(crate) eval_run_id: Uuid,
    pub(crate) dataset_id: Uuid,
    pub(crate) execution_mode: String,
    pub(crate) target_kind: String,
    pub(crate) case_traces: Vec<EvalRunCaseTrace>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct EvalRunTracesQuery {
    #[serde(default)]
    pub(crate) case_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) trial_index: Option<i32>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct EvalRunExportQuery {
    #[serde(default)]
    pub(crate) format: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct EvalDatasetMetricsHistoryQuery {
    #[serde(default)]
    pub(crate) target_kind: Option<String>,
    #[serde(default)]
    pub(crate) execution_mode: Option<String>,
    #[serde(default)]
    pub(crate) model: Option<String>,
    #[serde(default)]
    pub(crate) agent_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalDatasetMetricsPoint {
    pub(crate) eval_run_id: Uuid,
    pub(crate) created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) label: Option<String>,
    pub(crate) target_kind: String,
    pub(crate) target_ref: Value,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
    pub(crate) execution_mode: String,
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) score: Option<f64>,
    pub(crate) passed_count: i64,
    pub(crate) case_count: i64,
    pub(crate) trials_per_case: i32,
    pub(crate) pass_at_1: f64,
    pub(crate) pass_at_k: f64,
    pub(crate) mean_score: f64,
    pub(crate) score_stddev: f64,
    pub(crate) safety_compliance_rate: f64,
    pub(crate) latency_p50_ms: f64,
    pub(crate) latency_p95_ms: f64,
    pub(crate) avg_latency_ms: f64,
    pub(crate) total_tokens: i64,
    pub(crate) estimated_cost_usd: f64,
    pub(crate) blocked_cases: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) judge_pass_rate: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvalDatasetMetricsHistory {
    pub(crate) dataset_id: Uuid,
    pub(crate) dataset_name: String,
    pub(crate) total_runs: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) latest_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) best_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) score_trend_delta: Option<f64>,
    pub(crate) distinct_models: Vec<String>,
    pub(crate) distinct_targets: Vec<String>,
    pub(crate) points: Vec<EvalDatasetMetricsPoint>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct GenerateEvalCasesRequest {
    pub(crate) source_kind: String,
    #[serde(default)]
    pub(crate) workflow_run_ids: Option<Vec<Uuid>>,
    #[serde(default)]
    pub(crate) session_ids: Option<Vec<Uuid>>,
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) object_type: Option<String>,
    #[serde(default)]
    pub(crate) object_set: Option<Value>,
    #[serde(default)]
    pub(crate) workflow_id: Option<String>,
    #[serde(default)]
    pub(crate) base_revision: Option<Value>,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
    #[serde(default)]
    pub(crate) grading_kind: Option<String>,
    #[serde(default)]
    pub(crate) rubric: Option<String>,
    #[serde(default)]
    pub(crate) judge_profile: Option<String>,
    #[serde(default)]
    pub(crate) persist: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct GenerateEvalCasesResponse {
    pub(crate) dataset_id: Uuid,
    pub(crate) source_kind: String,
    pub(crate) persisted: bool,
    pub(crate) draft_cases: Vec<CreateEvalCase>,
    pub(crate) created_cases: Vec<EvalCase>,
    pub(crate) warnings: Vec<String>,
}
