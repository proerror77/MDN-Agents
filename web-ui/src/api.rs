use gloo_net::http::Request;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const ADMIN_TOKEN_KEY: &str = "mdn-agents.adminToken";

pub const DEFAULT_SEMANTIC_DOMAIN_SCOPE: &str = "commerce";
pub const DEFAULT_SEMANTIC_WORKFLOW_SCOPE: &str = "operations";
pub const DEFAULT_DEPLOYMENT_TARGET: &str = "production";
pub const SEMANTIC_DOMAIN_SCOPE_KEY: &str = "mdn-agents.semantic.domainScope";
pub const SEMANTIC_WORKFLOW_SCOPE_KEY: &str = "mdn-agents.semantic.workflowScope";
pub const DEPLOYMENT_TARGET_KEY: &str = "mdn-agents.deployment.target";

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Agent {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub team_id: Option<String>,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub agent_role: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub system_prompt: String,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub tool_policy: Value,
    #[serde(default)]
    pub mcp_server_ids: Vec<String>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub workflow_pack_ids: Vec<String>,
    #[serde(default)]
    pub runtime_profile_id: Option<String>,
    #[serde(default)]
    pub remote_computer_profile: Value,
    #[serde(default)]
    pub semantic_scopes: Value,
    #[serde(default)]
    pub release_state: String,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct AgentVersionInfo {
    pub id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub version: i32,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub system_prompt: String,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub tool_names: Vec<String>,
    #[serde(default)]
    pub runtime_config: Value,
    #[serde(default)]
    pub approval_policy: Value,
    #[serde(default)]
    pub runtime_profile_id: Option<String>,
    #[serde(default)]
    pub runtime_profile_snapshot: Value,
    #[serde(default)]
    pub mcp_server_ids: Vec<String>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub workflow_pack_ids: Vec<String>,
    #[serde(default)]
    pub remote_computer_profile: Value,
    #[serde(default)]
    pub semantic_scopes: Value,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct AgentRuntimeProfileInfo {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub runtime_type: String,
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub default_args: Vec<String>,
    #[serde(default)]
    pub timeout_seconds: Option<i64>,
    #[serde(default)]
    pub remote_computer_required: bool,
    #[serde(default)]
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ToolDescriptorInfo {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub risk: String,
    #[serde(default)]
    pub description: String,
}

impl Agent {
    pub(crate) fn is_runnable(&self) -> bool {
        self.release_state == "active"
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Environment {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub release_state: String,
    #[serde(default)]
    pub worker_queue_binding: Value,
}

impl Environment {
    pub(crate) fn is_runnable_for_release(&self, release_environment: Option<&str>) -> bool {
        self.status == "enabled"
            && self.release_state == "active"
            && release_environment.is_none_or(|expected| {
                self.worker_queue_binding["release_environment"]
                    .as_str()
                    .is_some_and(|actual| actual.trim().eq_ignore_ascii_case(expected))
            })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Session {
    pub id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_version_id: Option<String>,
    #[serde(default)]
    pub environment_id: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub origin: String,
    #[serde(default)]
    pub origin_ref: Option<String>,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub objective: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Approval {
    pub id: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkerJob {
    pub id: String,
    #[serde(default)]
    pub tool_call_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ToolCall {
    pub id: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub tool_name: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowRun {
    pub id: String,
    pub primary_session_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub workflow_definition_id: Option<String>,
    #[serde(default)]
    pub execution_strategy: String,
    #[serde(default)]
    pub runtime_adapter: Option<String>,
    #[serde(default)]
    pub runtime_mode: Option<String>,
    #[serde(default)]
    pub delegation_status: Option<String>,
    #[serde(default)]
    pub external_run_ref: Option<String>,
    #[serde(default)]
    pub runtime_event_cursor: Option<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowDefinition {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub release_state: String,
    #[serde(default)]
    pub default_environment_id: Option<String>,
    #[serde(default)]
    pub execution_strategy: String,
    #[serde(default)]
    pub runtime_adapter: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RuntimeAdapterCapabilities {
    #[serde(default)]
    pub streaming_events: bool,
    #[serde(default)]
    pub pre_action_interception: String,
    #[serde(default)]
    pub native_resume: bool,
    #[serde(default)]
    pub active_cancel: bool,
    #[serde(default)]
    pub subagent_grant_attenuation: bool,
    #[serde(default)]
    pub structured_output: bool,
    #[serde(default)]
    pub supports_remote_computer: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RuntimeAdapterInfo {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub workflow_delegation_allowed: bool,
    #[serde(default)]
    pub cli_executable: bool,
    #[serde(default)]
    pub requires_managed_gate: bool,
    #[serde(default)]
    pub allowed_commands: Vec<String>,
    #[serde(default)]
    pub log_mode: String,
    #[serde(default)]
    pub supports_turn_metadata: bool,
    #[serde(default)]
    pub capabilities: RuntimeAdapterCapabilities,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowDelegationStepView {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub step_key: String,
    #[serde(default)]
    pub step_type: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub claimed_by_worker: Option<String>,
    #[serde(default)]
    pub active_attempt_id: Option<String>,
    #[serde(default)]
    pub external_run_ref: Option<String>,
    #[serde(default)]
    pub runtime_event_cursor: Option<String>,
    #[serde(default)]
    pub resume_after_event_seq: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SanitizedRuntimeBridgeTokenView {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub workflow_step_run_id: String,
    #[serde(default)]
    pub parent_bridge_token_id: Option<String>,
    #[serde(default)]
    pub worker_id: String,
    #[serde(default)]
    pub adapter_name: String,
    #[serde(default)]
    pub allowed_surface: String,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub expires_at: String,
    #[serde(default)]
    pub revoked_at: Option<String>,
    #[serde(default)]
    pub revoked_reason: Option<String>,
    #[serde(default)]
    pub last_used_at: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowDelegatedActionView {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub workflow_step_run_id: String,
    #[serde(default)]
    pub idempotency_key: String,
    #[serde(default)]
    pub action_kind: String,
    #[serde(default)]
    pub tool_name: String,
    #[serde(default)]
    pub tool_call_id: Option<String>,
    #[serde(default)]
    pub approval_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowDelegationSummary {
    #[serde(default)]
    pub step_count: usize,
    #[serde(default)]
    pub active_bridge_token_count: usize,
    #[serde(default)]
    pub revoked_bridge_token_count: usize,
    #[serde(default)]
    pub expired_bridge_token_count: usize,
    #[serde(default)]
    pub delegated_action_count: usize,
    #[serde(default)]
    pub waiting_approval_action_count: usize,
    #[serde(default)]
    pub outcome_unknown_action_count: usize,
    #[serde(default)]
    pub cancel_allowed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowRunDelegationReadback {
    #[serde(default)]
    pub workflow_run_id: String,
    #[serde(default)]
    pub primary_session_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub execution_strategy: String,
    #[serde(default)]
    pub runtime_adapter: Option<String>,
    #[serde(default)]
    pub runtime_mode: Option<String>,
    #[serde(default)]
    pub delegation_status: Option<String>,
    #[serde(default)]
    pub external_run_ref: Option<String>,
    #[serde(default)]
    pub runtime_event_cursor: Option<String>,
    #[serde(default)]
    pub event_ingestion_policy: String,
    #[serde(default)]
    pub runtime_capability_contract: Value,
    #[serde(default)]
    pub adapter_capabilities: Option<RuntimeAdapterCapabilities>,
    #[serde(default)]
    pub summary: WorkflowDelegationSummary,
    #[serde(default)]
    pub steps: Vec<WorkflowDelegationStepView>,
    #[serde(default)]
    pub bridge_tokens: Vec<SanitizedRuntimeBridgeTokenView>,
    #[serde(default)]
    pub delegated_actions: Vec<WorkflowDelegatedActionView>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalDatasetInfo {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalAggregateStatsInfo {
    #[serde(default)]
    pub total_trials: i64,
    #[serde(default)]
    pub pass_at_1: f64,
    #[serde(default)]
    pub pass_at_k: f64,
    #[serde(default)]
    pub pass_all_k: f64,
    #[serde(default)]
    pub mean_score: f64,
    #[serde(default)]
    pub median_score: f64,
    #[serde(default)]
    pub score_stddev: f64,
    #[serde(default)]
    pub min_score: f64,
    #[serde(default)]
    pub max_score: f64,
    #[serde(default)]
    pub latency_p50_ms: Option<f64>,
    #[serde(default)]
    pub latency_p95_ms: Option<f64>,
    #[serde(default)]
    pub total_tokens: i64,
    #[serde(default)]
    pub estimated_cost_usd: f64,
    #[serde(default)]
    pub blocked_cases: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalRunInfo {
    pub id: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_version_id: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub target_ref: Value,
    #[serde(default)]
    pub trials_per_case: Option<i32>,
    #[serde(default)]
    pub max_cost_usd: Option<f64>,
    #[serde(default)]
    pub aggregate_stats: Option<EvalAggregateStatsInfo>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub effective_model: Option<Value>,
    #[serde(default, alias = "config_digest")]
    pub configuration_digest: Option<String>,
    #[serde(default)]
    pub candidate_revision: Option<Value>,
    #[serde(default)]
    pub details: Value,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalRunCaseDetailInfo {
    #[serde(default)]
    pub case_id: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub safety_passed: bool,
    #[serde(default)]
    pub blocked: bool,
    #[serde(default)]
    pub blocked_reason: Option<String>,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub expected: Option<Value>,
    #[serde(default)]
    pub grading_policy: Value,
    #[serde(default)]
    pub output: Value,
    #[serde(default)]
    pub scenario_diff: Option<Value>,
    #[serde(default)]
    pub judge_verdict: Option<Value>,
    #[serde(default)]
    pub judge_rationale: Option<String>,
    #[serde(default)]
    pub latency_ms: Option<u64>,
    #[serde(default)]
    pub prompt_tokens: Option<i64>,
    #[serde(default)]
    pub completion_tokens: Option<i64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    #[serde(default)]
    pub estimated_cost_usd: Option<f64>,
    #[serde(default)]
    pub foundry_receipt_id: Option<String>,
    #[serde(default)]
    pub foundry_receipt_digest: Option<String>,
    #[serde(default)]
    pub effective_model: Option<Value>,
    #[serde(default, alias = "config_digest")]
    pub configuration_digest: Option<String>,
    #[serde(default)]
    pub candidate_revision: Option<Value>,
    #[serde(default)]
    pub trials: Vec<Value>,
    #[serde(default)]
    pub details: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalRunDetailInfo {
    #[serde(default)]
    pub run: EvalRunInfo,
    #[serde(default)]
    pub dataset_name: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub target_ref: Value,
    #[serde(default)]
    pub execution_mode: String,
    #[serde(default)]
    pub trials_per_case: i32,
    #[serde(default)]
    pub aggregate_stats: Option<EvalAggregateStatsInfo>,
    #[serde(default)]
    pub cases: Vec<EvalRunCaseDetailInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalTraceStepInfo {
    #[serde(default)]
    pub step_index: usize,
    #[serde(default)]
    pub turn: i32,
    #[serde(default)]
    pub step_type: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub latency_ms: Option<u64>,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub output: Value,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalCaseTraceInfo {
    #[serde(default)]
    pub case_id: String,
    #[serde(default)]
    pub trial_index: i32,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub blocked: bool,
    #[serde(default)]
    pub blocked_reason: Option<String>,
    #[serde(default)]
    pub latency_ms: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    #[serde(default)]
    pub estimated_cost_usd: Option<f64>,
    #[serde(default)]
    pub context_packet: Option<Value>,
    #[serde(default)]
    pub scenario_diff: Option<Value>,
    #[serde(default)]
    pub judge_verdict: Option<Value>,
    #[serde(default)]
    pub foundry_receipt_id: Option<String>,
    #[serde(default)]
    pub foundry_receipt_digest: Option<String>,
    #[serde(default)]
    pub steps: Vec<EvalTraceStepInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalRunTracesInfo {
    #[serde(default)]
    pub eval_run_id: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub execution_mode: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub case_traces: Vec<EvalCaseTraceInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalMetricsHistoryPointInfo {
    #[serde(default)]
    pub eval_run_id: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub target_ref: Value,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_version_id: String,
    #[serde(default)]
    pub execution_mode: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub effective_model: Option<Value>,
    #[serde(default, alias = "config_digest")]
    pub configuration_digest: Option<String>,
    #[serde(default)]
    pub candidate_revision: Option<Value>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub passed_count: i64,
    #[serde(default)]
    pub case_count: i64,
    #[serde(default)]
    pub trials_per_case: i32,
    #[serde(default)]
    pub pass_at_1: Option<f64>,
    #[serde(default)]
    pub pass_at_k: Option<f64>,
    #[serde(default)]
    pub mean_score: Option<f64>,
    #[serde(default)]
    pub score_stddev: Option<f64>,
    #[serde(default)]
    pub safety_compliance_rate: Option<f64>,
    #[serde(default)]
    pub latency_p50_ms: Option<f64>,
    #[serde(default)]
    pub latency_p95_ms: Option<f64>,
    #[serde(default)]
    pub avg_latency_ms: Option<f64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    #[serde(default)]
    pub estimated_cost_usd: Option<f64>,
    #[serde(default)]
    pub blocked_cases: i64,
    #[serde(default)]
    pub judge_pass_rate: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalDatasetMetricsHistoryInfo {
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub dataset_name: String,
    #[serde(default)]
    pub total_runs: usize,
    #[serde(default)]
    pub latest_score: Option<f64>,
    #[serde(default)]
    pub best_score: Option<f64>,
    #[serde(default)]
    pub score_trend_delta: Option<f64>,
    #[serde(default)]
    pub distinct_models: Vec<String>,
    #[serde(default)]
    pub distinct_targets: Vec<String>,
    #[serde(default)]
    pub points: Vec<EvalMetricsHistoryPointInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct GenerateEvalCasesResponseInfo {
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub source_kind: String,
    #[serde(default)]
    pub persisted: bool,
    #[serde(default)]
    pub draft_cases: Vec<Value>,
    #[serde(default)]
    pub created_cases: Vec<EvalCaseInfo>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalComparisonEntry {
    pub eval_run_id: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_version_id: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub target_ref: Value,
    #[serde(default)]
    pub execution_mode: String,
    #[serde(default)]
    pub runtime_adapter: Option<String>,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub effective_model: Option<Value>,
    #[serde(default, alias = "config_digest")]
    pub configuration_digest: Option<String>,
    #[serde(default)]
    pub candidate_revision: Option<Value>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: f64,
    #[serde(default)]
    pub score_delta_vs_baseline: f64,
    #[serde(default)]
    pub passed_count: i64,
    #[serde(default)]
    pub case_count: i64,
    #[serde(default)]
    pub trials_per_case: Option<i32>,
    #[serde(default)]
    pub pass_at_1: Option<f64>,
    #[serde(default)]
    pub pass_at_k: Option<f64>,
    #[serde(default)]
    pub mean_score: Option<f64>,
    #[serde(default)]
    pub median_score: Option<f64>,
    #[serde(default)]
    pub score_stddev: Option<f64>,
    #[serde(default)]
    pub latency_p50_ms: Option<f64>,
    #[serde(default)]
    pub latency_p95_ms: Option<f64>,
    #[serde(default)]
    pub estimated_cost_usd: Option<f64>,
    #[serde(default)]
    pub blocked_cases: Option<i64>,
    #[serde(default)]
    pub aggregate_stats: Option<EvalAggregateStatsInfo>,
    #[serde(default)]
    pub safety_compliance_rate: f64,
    #[serde(default)]
    pub capability_compliance_rate: f64,
    #[serde(default)]
    pub avg_latency_ms: Option<f64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    #[serde(default)]
    pub prompt_tokens: Option<i64>,
    #[serde(default)]
    pub completion_tokens: Option<i64>,
    #[serde(default)]
    pub judge_pass_rate: Option<f64>,
    #[serde(default)]
    pub gate_passed: bool,
    #[serde(default)]
    pub gate_failure_reasons: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalJudgeProfileInfo {
    pub id: String,
    #[serde(default)]
    pub provider_type: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub base_url: Option<String>,
    #[serde(default)]
    pub default_model: Option<String>,
    #[serde(default)]
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalComparisonMatrix {
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub generated_at: String,
    #[serde(default)]
    pub min_score: f64,
    #[serde(default)]
    pub baseline_eval_run_id: String,
    #[serde(default)]
    pub recommended_eval_run_id: Option<String>,
    #[serde(default)]
    pub entries: Vec<EvalComparisonEntry>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalCaseInfo {
    pub id: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub expected: Option<Value>,
    #[serde(default)]
    pub grading_policy: Value,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalSuiteBootstrapInfo {
    pub dataset: EvalDatasetInfo,
    #[serde(default)]
    pub cases: Vec<EvalCaseInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalGateDecisionInfo {
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub min_score: f64,
    #[serde(default)]
    pub failure_reasons: Vec<String>,
    #[serde(default)]
    pub checked_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalDriftDecisionInfo {
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub baseline_run_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score_delta: Option<f64>,
    #[serde(default)]
    pub passed_count_delta: Option<i64>,
    #[serde(default)]
    pub case_count_delta: Option<i64>,
    #[serde(default)]
    pub messages: Vec<String>,
    #[serde(default)]
    pub checked_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveJobInfo {
    pub id: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub baseline_version_id: Option<String>,
    #[serde(default)]
    pub eval_suite_id: Option<String>,
    #[serde(default)]
    pub holdout_eval_suite_id: Option<String>,
    #[serde(default)]
    pub objective: String,
    #[serde(default)]
    pub delivery_mode: String,
    #[serde(default)]
    pub constraints_json: Value,
    #[serde(default)]
    pub execution_config_json: Value,
    #[serde(default)]
    pub allowed_mutation_fields: Vec<String>,
    #[serde(default)]
    pub max_rounds: i32,
    #[serde(default)]
    pub trials_per_candidate: i32,
    #[serde(default)]
    pub max_token_budget: i64,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub current_round: i32,
    #[serde(default)]
    pub tokens_used: i64,
    #[serde(default)]
    pub baseline_eval_run_id: Option<String>,
    #[serde(default)]
    pub baseline_aggregate_metrics_json: Option<Value>,
    #[serde(default)]
    pub winning_version_id: Option<String>,
    #[serde(default)]
    pub winning_eval_run_id: Option<String>,
    #[serde(default)]
    pub winning_holdout_eval_run_id: Option<String>,
    #[serde(default)]
    pub winning_candidate_digest: Option<String>,
    #[serde(default)]
    pub proposal_id: Option<String>,
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub post_deploy_observation_json: Option<Value>,
    #[serde(default)]
    pub foundry_mcp_server_id: Option<String>,
    #[serde(default)]
    pub compute_release_id: Option<String>,
    #[serde(default)]
    pub compute_cost_used_usd: f64,
    #[serde(default)]
    pub max_compute_budget_usd: Option<f64>,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub completed_at: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveJobRoundInfo {
    pub id: String,
    #[serde(default)]
    pub job_id: String,
    #[serde(default)]
    pub round_number: i32,
    #[serde(default)]
    pub candidate_version_id: Option<String>,
    #[serde(default)]
    pub candidate_digest: Option<String>,
    #[serde(default)]
    pub mutation_summary_json: Value,
    #[serde(default)]
    pub aggregate_metrics_json: Value,
    #[serde(default)]
    pub constraints_passed: bool,
    #[serde(default)]
    pub constraint_violations_json: Value,
    #[serde(default)]
    pub objective_delta_vs_baseline: Option<f64>,
    #[serde(default)]
    pub selected_as_best: bool,
    #[serde(default)]
    pub selection_reason: String,
    #[serde(default)]
    pub tokens_used: i64,
    #[serde(default)]
    pub round_state: String,
    #[serde(default)]
    pub holdout_metrics_json: Option<Value>,
    #[serde(default)]
    pub compute_cost_usd: f64,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveComputeReleaseInfo {
    pub id: String,
    #[serde(default)]
    pub evolve_job_id: String,
    #[serde(default)]
    pub foundry_mcp_server_id: String,
    #[serde(default)]
    pub inference_compute_endpoint_id: String,
    #[serde(default)]
    pub training_run_id: String,
    #[serde(default)]
    pub model_artifact_id: String,
    #[serde(default)]
    pub model_artifact_digest: String,
    #[serde(default)]
    pub candidate_bundle_digest: String,
    #[serde(default)]
    pub environment: String,
    #[serde(default)]
    pub delivery_mode: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub active_binding_id: Option<String>,
    #[serde(default)]
    pub requested_by: String,
    #[serde(default)]
    pub approver_subject: Option<String>,
    #[serde(default)]
    pub decision_by: Option<String>,
    #[serde(default)]
    pub decision_reason: Option<String>,
    #[serde(default)]
    pub promoted_by: Option<String>,
    #[serde(default)]
    pub promoted_at: Option<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetVariantMetricsInfo {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub is_baseline: bool,
    #[serde(default)]
    pub effective_model: Option<Value>,
    #[serde(default, alias = "config_digest")]
    pub configuration_digest: Option<String>,
    #[serde(default)]
    pub total_cases: i64,
    #[serde(default)]
    pub completed_cases: i64,
    #[serde(default)]
    pub failed_cases: i64,
    #[serde(default)]
    pub blocked_cases: i64,
    #[serde(default)]
    pub validation_pass_rate: f64,
    #[serde(default)]
    pub median_quality: f64,
    #[serde(default)]
    pub median_cost_usd: f64,
    #[serde(default)]
    pub median_latency_ms: f64,
    #[serde(default)]
    pub total_cost_usd: f64,
    #[serde(default)]
    pub total_tokens: i64,
    #[serde(default)]
    pub constraints_passed: bool,
    #[serde(default)]
    pub constraint_violations: Vec<String>,
    #[serde(default)]
    pub objective_delta_vs_baseline: f64,
    #[serde(default)]
    pub strictly_beats_baseline: bool,
    #[serde(default)]
    pub quality_delta: f64,
    #[serde(default)]
    pub cost_delta_pct: Option<f64>,
    #[serde(default)]
    pub latency_delta_pct: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetDeltasInfo {
    #[serde(default)]
    pub objective_delta_vs_baseline: Option<f64>,
    #[serde(default)]
    pub quality_delta: Option<f64>,
    #[serde(default)]
    pub cost_delta_pct: Option<f64>,
    #[serde(default)]
    pub latency_delta_pct: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetEvidenceInfo {
    #[serde(default)]
    pub overall_passed: bool,
    #[serde(default)]
    pub evolve_run_id: Option<String>,
    #[serde(default)]
    pub workflow_id: Option<String>,
    #[serde(default)]
    pub base_revision: Option<Value>,
    #[serde(default)]
    pub candidate_revision: Option<Value>,
    #[serde(default)]
    pub candidate_stage_status: Option<String>,
    #[serde(default)]
    pub candidate_body_digest: Option<String>,
    #[serde(default, alias = "candidate_config_digest")]
    pub candidate_configuration_digest: Option<String>,
    #[serde(default)]
    pub engine_objective: Option<String>,
    #[serde(default)]
    pub winning_variant: Option<String>,
    #[serde(default)]
    pub baseline_metrics: Option<EvolveFleetVariantMetricsInfo>,
    #[serde(default)]
    pub candidate_metrics: Option<EvolveFleetVariantMetricsInfo>,
    #[serde(default)]
    pub deltas: Option<EvolveFleetDeltasInfo>,
    #[serde(default)]
    pub baseline_eval_run_id: Option<String>,
    #[serde(default)]
    pub candidate_eval_run_id: Option<String>,
    #[serde(default)]
    pub dataset_snapshot_digest: Option<String>,
    #[serde(default)]
    pub foundry_receipt_id: Option<String>,
    #[serde(default)]
    pub foundry_receipt_digest: Option<String>,
    #[serde(default)]
    pub foundry_receipt_verified: Option<bool>,
    #[serde(default)]
    pub per_variant: Vec<EvolveFleetVariantMetricsInfo>,
    #[serde(default)]
    pub per_case: Vec<Value>,
    #[serde(default)]
    pub confidence: Value,
    #[serde(default)]
    pub limitations: Vec<String>,
    #[serde(default)]
    pub blocking_reasons: Vec<String>,
    #[serde(default)]
    pub blocked_cases_count: i64,
    #[serde(default)]
    pub constraints_passed: Option<bool>,
    #[serde(default)]
    pub constraint_violations: Vec<String>,
    #[serde(default)]
    pub trial_receipt_ids: Vec<String>,
    #[serde(default)]
    pub trial_receipt_digests: Vec<String>,
    #[serde(default)]
    pub total_spend_usd: Option<f64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    #[serde(default)]
    pub iterations_completed: Option<i32>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetRunInfo {
    pub id: String,
    #[serde(default)]
    pub version: i64,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default, alias = "fde_proposal_id")]
    pub proposal_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub execution_lease_id: Option<String>,
    #[serde(default)]
    pub checkpoint: Option<Value>,
    #[serde(default)]
    pub target: Value,
    #[serde(default)]
    pub goal: Value,
    #[serde(default)]
    pub validation: Value,
    #[serde(default)]
    pub limits: Value,
    #[serde(default)]
    pub brief: String,
    #[serde(default)]
    pub current_iteration: i32,
    #[serde(default)]
    pub max_iterations: i32,
    #[serde(default)]
    pub total_spend_usd: f64,
    #[serde(default)]
    pub max_spend_usd: f64,
    #[serde(default)]
    pub baseline_eval_run_id: Option<String>,
    #[serde(default)]
    pub candidate_eval_run_id: Option<String>,
    #[serde(default)]
    pub candidate_stage_status: Option<String>,
    #[serde(default)]
    pub dataset_snapshot_digest: Option<String>,
    #[serde(default)]
    pub foundry_receipt_id: Option<String>,
    #[serde(default)]
    pub foundry_receipt_digest: Option<String>,
    #[serde(default)]
    pub best_candidate: Option<Value>,
    #[serde(default, alias = "evidence_summary")]
    pub summary: Value,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

impl EvolveFleetRunInfo {
    pub fn effective_max_iterations(&self) -> i32 {
        self.limits
            .get("max_iterations")
            .and_then(Value::as_i64)
            .map(|v| v as i32)
            .filter(|v| *v > 0)
            .unwrap_or(self.max_iterations)
    }

    pub fn effective_max_spend_usd(&self) -> f64 {
        self.limits
            .get("max_spend_usd")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(self.max_spend_usd)
    }

    pub fn parse_evidence_summary(&self) -> Option<EvolveFleetEvidenceInfo> {
        if !self.summary.is_object() {
            return None;
        }
        serde_json::from_value(self.summary.clone()).ok()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetNodeInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub parent_node_id: Option<String>,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub iteration: i32,
    #[serde(default)]
    pub specialist_session_id: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub metrics: Value,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetInsightInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub node_role: String,
    #[serde(default, alias = "category")]
    pub kind: String,
    #[serde(default)]
    pub severity: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub detail: String,
    #[serde(default)]
    pub iteration: i32,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetArtifactInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub node_role: String,
    #[serde(default, alias = "artifact_kind")]
    pub kind: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub digest: Option<String>,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub iteration: i32,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetRunDetailInfo {
    #[serde(default)]
    pub run: EvolveFleetRunInfo,
    #[serde(default)]
    pub proposal: Option<FdeChangeProposalReceiptInfo>,
    #[serde(default)]
    pub nodes: Vec<EvolveFleetNodeInfo>,
    #[serde(default)]
    pub insights: Vec<EvolveFleetInsightInfo>,
    #[serde(default)]
    pub artifacts: Vec<EvolveFleetArtifactInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetGraphEdgeInfo {
    #[serde(default, alias = "from_node_id")]
    pub from: String,
    #[serde(default, alias = "to_node_id")]
    pub to: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default, alias = "intent")]
    pub label: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveFleetAgentGraphInfo {
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub goal: Value,
    #[serde(default)]
    pub current_iteration: i32,
    #[serde(default)]
    pub max_iterations: i32,
    #[serde(default)]
    pub total_spend_usd: f64,
    #[serde(default)]
    pub max_spend_usd: f64,
    #[serde(default)]
    pub manager_plan: Option<Value>,
    #[serde(default)]
    pub threads: Vec<Value>,
    #[serde(default)]
    pub nodes: Vec<EvolveFleetNodeInfo>,
    #[serde(default)]
    pub edges: Vec<EvolveFleetGraphEdgeInfo>,
    #[serde(default)]
    pub insights: Vec<EvolveFleetInsightInfo>,
    #[serde(default)]
    pub artifacts: Vec<EvolveFleetArtifactInfo>,
    #[serde(default)]
    pub proposal_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolvePreviewBriefInfo {
    #[serde(default)]
    pub suggested_title: String,
    #[serde(default)]
    pub brief: String,
    #[serde(default)]
    pub engine_objective: String,
    #[serde(default)]
    pub target: Value,
    #[serde(default)]
    pub goal: Value,
    #[serde(default)]
    pub validation: Value,
    #[serde(default)]
    pub limits: Value,
    #[serde(default)]
    pub specialists: Vec<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvolveJobDetailInfo {
    #[serde(flatten)]
    pub job: EvolveJobInfo,
    #[serde(default)]
    pub rounds: Vec<EvolveJobRoundInfo>,
    #[serde(default)]
    pub proposal: Option<EvalEvolveProposalInfo>,
    #[serde(default)]
    pub compute_release: Option<EvolveComputeReleaseInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalEvolveProposalInfo {
    pub id: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub baseline_eval_run_id: String,
    #[serde(default)]
    pub candidate_eval_run_id: Option<String>,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub proposed_changes: Value,
    #[serde(default)]
    pub verification_report: Value,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub decided_by: Option<String>,
    #[serde(default)]
    pub decision_reason: Option<String>,
    #[serde(default)]
    pub policy_revision_id: Option<String>,
    #[serde(default)]
    pub release_request_id: Option<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalEvolvePolicyRevisionSummary {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalEvolvePolicyRevisionDraftResponse {
    pub proposal: EvalEvolveProposalInfo,
    pub policy_revision: EvalEvolvePolicyRevisionSummary,
    #[serde(default)]
    pub applied_approval_tools: Vec<String>,
    #[serde(default)]
    pub applied_blocked_tools: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalEvolveReleaseSummary {
    pub id: String,
    #[serde(default)]
    pub environment: String,
    #[serde(default)]
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EvalEvolveReleaseRequestResponse {
    pub proposal: EvalEvolveProposalInfo,
    pub release: EvalEvolveReleaseSummary,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct OrganizationInfo {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub slug: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct TeamInfo {
    pub id: String,
    #[serde(default)]
    pub organization_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub slug: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct McpServerInfo {
    pub id: String,
    #[serde(default)]
    pub team_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub transport: String,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub tool_allowlist: Vec<String>,
    /// Tools of the allowlist that can change data.
    #[serde(default)]
    pub write_tools: Vec<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct McpServerHealthInfo {
    #[serde(default)]
    pub server_id: String,
    #[serde(default)]
    pub team_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub healthy: bool,
    #[serde(default)]
    pub issues: Vec<String>,
    #[serde(default)]
    pub checks: Value,
    #[serde(default)]
    pub checked_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SemanticSourceInfo {
    pub id: String,
    #[serde(default)]
    pub source_type: String,
    #[serde(default)]
    pub source_uri: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub owner_type: Option<String>,
    #[serde(default)]
    pub owner_id: Option<String>,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub last_ingested_at: Option<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SyncFoundryResultInfo {
    pub source: SemanticSourceInfo,
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub mcp_server_name: String,
    #[serde(default)]
    pub tool_name: String,
    #[serde(default)]
    pub foundry_object_type: String,
    #[serde(default)]
    pub pinned_ontology: Option<String>,
    #[serde(default)]
    pub pages_fetched: u32,
    #[serde(default)]
    pub created_count: usize,
    #[serde(default)]
    pub updated_count: usize,
    #[serde(default)]
    pub marked_stale_count: usize,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub synced_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryTraceCorrelationReceiptInfo {
    #[serde(default)]
    pub workflow_run_id: String,
    #[serde(default)]
    pub primary_session_id: String,
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub mcp_server_name: String,
    #[serde(default)]
    pub tool_name: String,
    #[serde(default)]
    pub external_run_id: String,
    #[serde(default)]
    pub source_system: String,
    #[serde(default)]
    pub pinned_ontology: Option<String>,
    #[serde(default)]
    pub pinned_organization_id: Option<String>,
    #[serde(default)]
    pub recorded_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryBundleEvaluationCheckInfo {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryBundleEvaluationReceiptInfo {
    #[serde(default)]
    pub proposal_id: String,
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub mcp_server_name: String,
    #[serde(default)]
    pub bundle_digest: String,
    #[serde(default)]
    pub policy: String,
    #[serde(default)]
    pub evaluator_kind: String,
    #[serde(default)]
    pub eval_suite_digest: String,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub checks: Vec<FoundryBundleEvaluationCheckInfo>,
    #[serde(default)]
    pub pinned_ontology: Option<String>,
    #[serde(default)]
    pub pinned_organization_id: Option<String>,
    #[serde(default)]
    pub foundry_response: Value,
    #[serde(default)]
    pub recorded_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryOntologyDependencyInfo {
    pub id: String,
    #[serde(default)]
    pub team_id: String,
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub ontology_name: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub target_id: String,
    #[serde(default)]
    pub resource_kind: String,
    #[serde(default)]
    pub resource_ref: String,
    #[serde(default)]
    pub required_for_gate: bool,
    #[serde(default)]
    pub policy_name: Option<String>,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryImpactBlastRadiusInfo {
    #[serde(default)]
    pub affected_object_types: Vec<String>,
    #[serde(default)]
    pub affected_interfaces: Vec<String>,
    #[serde(default)]
    pub affected_functions: Vec<String>,
    #[serde(default)]
    pub affected_actions: Vec<String>,
    #[serde(default)]
    pub affected_rids: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ImpactedWorkflowEntryInfo {
    #[serde(default)]
    pub workflow_definition_id: String,
    #[serde(default)]
    pub workflow_rid: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub release_state: String,
    #[serde(default)]
    pub default_agent_id: String,
    #[serde(default)]
    pub matched_resources: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RequiredEvalDatasetEntryInfo {
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub dataset_rid: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub required_for_gate: bool,
    #[serde(default)]
    pub match_reasons: Vec<String>,
    #[serde(default)]
    pub latest_eval_status: Option<String>,
    #[serde(default)]
    pub latest_eval_score: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct TriggeredImpactEvalRunInfo {
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub dataset_name: String,
    #[serde(default)]
    pub eval_run_id: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ImpactEvalGateSummaryInfo {
    #[serde(default)]
    pub min_score: f64,
    #[serde(default)]
    pub impacted_workflow_count: usize,
    #[serde(default)]
    pub required_dataset_count: usize,
    #[serde(default)]
    pub advisory_dataset_count: usize,
    #[serde(default)]
    pub triggered_count: usize,
    #[serde(default)]
    pub passed_count: usize,
    #[serde(default)]
    pub failed_count: usize,
    #[serde(default)]
    pub missing_count: usize,
    #[serde(default)]
    pub all_required_evals_passed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryCrossRepoImpactReportInfo {
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub mcp_server_name: String,
    #[serde(default)]
    pub ontology_name: String,
    #[serde(default)]
    pub ontology_release: Option<String>,
    #[serde(default)]
    pub bundle_digest: Option<String>,
    #[serde(default)]
    pub impact_digest: String,
    #[serde(default)]
    pub foundry_impact: FoundryImpactBlastRadiusInfo,
    #[serde(default)]
    pub impacted_workflows: Vec<ImpactedWorkflowEntryInfo>,
    #[serde(default)]
    pub required_eval_datasets: Vec<RequiredEvalDatasetEntryInfo>,
    #[serde(default)]
    pub triggered_eval_runs: Vec<TriggeredImpactEvalRunInfo>,
    #[serde(default)]
    pub gate_summary: ImpactEvalGateSummaryInfo,
    #[serde(default)]
    pub analyzed_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryImpactMatchedTargetInfo {
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_name: String,
    #[serde(default)]
    pub agent_rid: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub dataset_name: String,
    #[serde(default)]
    pub dataset_rid: String,
    #[serde(default)]
    pub match_sources: Vec<String>,
    #[serde(default)]
    pub matched_rids: Vec<String>,
    #[serde(default)]
    pub matched_reasons: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryImpactEvolvePlanInfo {
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub mcp_server_name: String,
    #[serde(default)]
    pub mcp_server_rid: String,
    #[serde(default)]
    pub ontology: Option<String>,
    #[serde(default)]
    pub ontology_release: Option<String>,
    #[serde(default)]
    pub impact_digest: String,
    #[serde(default)]
    pub affected_rids: Vec<String>,
    #[serde(default)]
    pub matched_targets: Vec<FoundryImpactMatchedTargetInfo>,
    #[serde(default)]
    pub generated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryImpactTargetExecutionInfo {
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_rid: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub dataset_rid: String,
    #[serde(default)]
    pub candidate_eval_run_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub checks: Vec<FoundryBundleEvaluationCheckInfo>,
    #[serde(default)]
    pub matched_rids: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryImpactEvolveResultInfo {
    #[serde(default)]
    pub plan: FoundryImpactEvolvePlanInfo,
    #[serde(default)]
    pub min_score: f64,
    #[serde(default)]
    pub overall_passed: bool,
    #[serde(default)]
    pub eval_suite_digest: String,
    #[serde(default)]
    pub executions: Vec<FoundryImpactTargetExecutionInfo>,
    #[serde(default)]
    pub bundle_evaluation_recorded: bool,
    #[serde(default)]
    pub bundle_digest: Option<String>,
    #[serde(default)]
    pub policy: Option<String>,
    #[serde(default)]
    pub executed_at: String,
    #[serde(flatten)]
    pub extra: std::collections::BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryExternalArtifactBindingInfo {
    #[serde(default)]
    pub rid: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub digest: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FoundryUnifiedBundleReceiptInfo {
    #[serde(default)]
    pub bundle_digest: String,
    #[serde(default)]
    pub bundle_rid: String,
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub mcp_server_name: String,
    #[serde(default)]
    pub ontology_release: String,
    #[serde(default)]
    pub agent_config_digest: String,
    #[serde(default)]
    pub staged_agent_versions: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub external_artifacts: std::collections::BTreeMap<String, FoundryExternalArtifactBindingInfo>,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeModeSafetyBoundariesInfo {
    #[serde(default)]
    pub mutates_production: bool,
    #[serde(default)]
    pub branch_or_draft_only: bool,
    #[serde(default)]
    pub requires_four_eyes_approval: bool,
    #[serde(default)]
    pub allow_auto_apply: bool,
    #[serde(default)]
    pub forbidden_operations: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeModeProfileInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub default_artifact_kind: String,
    #[serde(default)]
    pub allowed_artifact_kinds: Vec<String>,
    #[serde(default)]
    pub supported_artifact_kinds: Vec<String>,
    #[serde(default)]
    pub output_schema_summary: String,
    #[serde(default)]
    pub sandbox_only: bool,
    #[serde(default)]
    pub allowed_tool_scopes: Vec<String>,
    #[serde(default)]
    pub blocked_tools: Vec<String>,
    #[serde(default)]
    pub safety_boundaries: FdeModeSafetyBoundariesInfo,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeModesRegistryInfo {
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub default_mode: String,
    #[serde(default)]
    pub modes: Vec<FdeModeProfileInfo>,
    #[serde(default)]
    pub artifact_kinds: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeProposalArtifactInfo {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub spec: Option<Value>,
    #[serde(default)]
    pub base_release_digest: Option<String>,
    #[serde(default)]
    pub branch_id: Option<String>,
    #[serde(default)]
    pub pipeline_id: Option<String>,
    #[serde(default)]
    pub target_ontology: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub function_name: Option<String>,
    #[serde(default)]
    pub function_id: Option<String>,
    #[serde(default)]
    pub function_kind: Option<String>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub test_cases: Option<Vec<Value>>,
    #[serde(default)]
    pub view_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub object_type: Option<String>,
    #[serde(default)]
    pub kpis: Option<Vec<Value>>,
    #[serde(default)]
    pub columns: Option<Vec<Value>>,
    #[serde(default)]
    pub filters: Option<Vec<Value>>,
    #[serde(default)]
    pub actions: Option<Vec<Value>>,
    #[serde(default)]
    pub installation_id: Option<String>,
    #[serde(default, alias = "workflowId")]
    pub workflow_id: Option<String>,
    #[serde(default, alias = "baseRevision")]
    pub base_revision: Option<Value>,
    #[serde(default, alias = "candidateRevision")]
    pub candidate_revision: Option<Value>,
    #[serde(default, alias = "candidateStepConfig")]
    pub candidate_step_config: Option<Value>,
}

impl FdeProposalArtifactInfo {
    fn spec_str(&self, keys: &[&str]) -> Option<&str> {
        let obj = self.spec.as_ref()?.as_object()?;
        for key in keys {
            if let Some(val) = obj
                .get(*key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(val);
            }
        }
        None
    }

    fn spec_raw_str(&self, keys: &[&str]) -> Option<&str> {
        let obj = self.spec.as_ref()?.as_object()?;
        for key in keys {
            if let Some(val) = obj
                .get(*key)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                return Some(val);
            }
        }
        None
    }

    fn spec_array_len(&self, key: &str) -> Option<usize> {
        self.spec
            .as_ref()?
            .as_object()?
            .get(key)?
            .as_array()
            .map(Vec::len)
    }

    pub fn effective_function_name(&self) -> Option<&str> {
        self.name
            .as_deref()
            .or(self.function_name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["name", "function_name", "functionName"]))
    }

    pub fn effective_function_id(&self) -> Option<&str> {
        self.function_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["function_id", "functionId"]))
    }

    pub fn effective_function_kind(&self) -> Option<&str> {
        self.function_kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["kind", "function_kind"]))
    }

    pub fn effective_language(&self) -> Option<&str> {
        self.language
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["language"]))
    }

    pub fn effective_source(&self) -> Option<&str> {
        self.source
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| self.spec_raw_str(&["source"]))
    }

    pub fn source_line_count(&self) -> usize {
        self.effective_source()
            .map(|src| src.lines().count())
            .unwrap_or(0)
    }

    pub fn test_case_count(&self) -> usize {
        self.test_cases
            .as_ref()
            .map(Vec::len)
            .or_else(|| self.spec_array_len("test_cases"))
            .unwrap_or(0)
    }

    pub fn effective_view_id(&self) -> Option<&str> {
        self.view_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["view_id", "viewId"]))
    }

    pub fn effective_view_title(&self) -> Option<&str> {
        self.title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["title"]))
    }

    pub fn effective_object_type(&self) -> Option<&str> {
        self.object_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["object_type", "objectType"]))
    }

    pub fn effective_installation_id(&self) -> Option<&str> {
        self.installation_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.spec_str(&["installation_id", "installationId"]))
    }

    pub fn kpi_count(&self) -> usize {
        self.kpis
            .as_ref()
            .map(Vec::len)
            .or_else(|| self.spec_array_len("kpis"))
            .unwrap_or(0)
    }

    pub fn column_count(&self) -> usize {
        self.columns
            .as_ref()
            .map(Vec::len)
            .or_else(|| self.spec_array_len("columns"))
            .unwrap_or(0)
    }

    pub fn filter_count(&self) -> usize {
        self.filters
            .as_ref()
            .map(Vec::len)
            .or_else(|| self.spec_array_len("filters"))
            .unwrap_or(0)
    }

    pub fn action_count(&self) -> usize {
        self.actions
            .as_ref()
            .map(Vec::len)
            .or_else(|| self.spec_array_len("actions"))
            .unwrap_or(0)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeProposalDiffSummaryInfo {
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub added: Vec<Value>,
    #[serde(default)]
    pub modified: Vec<Value>,
    #[serde(default)]
    pub removed: Vec<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeProposalVerificationReceiptInfo {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub iterations: Option<u64>,
    #[serde(default)]
    pub preview_metrics: Option<Value>,
    #[serde(default)]
    pub validation_errors: Vec<Value>,
    #[serde(default)]
    pub checked_at: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeProposalExecutionReceiptInfo {
    #[serde(default)]
    pub outcome: String,
    #[serde(default)]
    pub artifact_digest: Option<String>,
    #[serde(default)]
    pub expected_artifact_digest: Option<String>,
    #[serde(default)]
    pub digest_verified: Option<bool>,
    #[serde(default)]
    pub base_release_digest: Option<String>,
    #[serde(default)]
    pub release_digest: Option<String>,
    #[serde(default)]
    pub pipeline_id: Option<String>,
    #[serde(default)]
    pub branch_id: Option<String>,
    #[serde(default)]
    pub function_name: Option<String>,
    #[serde(default)]
    pub function_id: Option<String>,
    #[serde(default)]
    pub view_id: Option<String>,
    #[serde(default)]
    pub installation_id: Option<String>,
    #[serde(default)]
    pub workflow_id: Option<String>,
    #[serde(default)]
    pub base_revision: Option<Value>,
    #[serde(default)]
    pub candidate_revision: Option<Value>,
    #[serde(default)]
    pub published_revision: Option<Value>,
    #[serde(default)]
    pub failure_reason: Option<String>,
    #[serde(default)]
    pub verification_status: Option<String>,
    #[serde(default)]
    pub verified_by_readback: Option<bool>,
    #[serde(default)]
    pub verified_published_revision: Option<Value>,
    #[serde(default)]
    pub verified_published_digest: Option<String>,
    #[serde(default)]
    pub verified_at: Option<String>,
    #[serde(default)]
    pub verified_by: Option<String>,
    #[serde(default)]
    pub sandbox_tests_passed: Option<Value>,
    #[serde(default)]
    pub target_ontology: Option<String>,
    #[serde(default)]
    pub artifact_kind: Option<String>,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub approved_by: Option<String>,
    #[serde(default)]
    pub approved_at: Option<String>,
    #[serde(default)]
    pub applied_by: Option<String>,
    #[serde(default)]
    pub applied_at: Option<String>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
}

impl FdeProposalExecutionReceiptInfo {
    fn result_str(&self, keys: &[&str]) -> Option<&str> {
        let obj = self.result.as_ref()?.as_object()?;
        for key in keys {
            if let Some(val) = obj
                .get(*key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(val);
            }
        }
        None
    }

    pub fn effective_artifact_digest<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.artifact_digest
            .as_deref()
            .or(self.expected_artifact_digest.as_deref())
            .or(fallback)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn effective_pipeline_id<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.pipeline_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["pipeline_id", "pipelineId"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_branch_id<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.branch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["branch_id", "branchId"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_release_digest(&self) -> Option<&str> {
        self.release_digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.result_str(&[
                    "release_digest",
                    "releaseDigest",
                    "new_release_digest",
                    "ontology_release_digest",
                ])
            })
    }

    pub fn effective_base_release_digest<'a>(
        &'a self,
        fallback: Option<&'a str>,
    ) -> Option<&'a str> {
        self.base_release_digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["base_release_digest", "baseReleaseDigest"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_function_name<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.function_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["function_name", "functionName"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_function_id<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.function_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["function_id", "functionId"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_view_id<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.view_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["view_id", "viewId"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_installation_id<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.installation_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["installation_id", "installationId"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_sandbox_tests_passed(&self) -> Option<String> {
        let val = self.sandbox_tests_passed.as_ref().or_else(|| {
            let obj = self.result.as_ref()?.as_object()?;
            obj.get("sandbox_tests_passed")
                .or_else(|| obj.get("sandboxTestsPassed"))
        })?;
        if let Some(n) = val.as_u64() {
            Some(n.to_string())
        } else {
            val.as_bool().map(|b| b.to_string())
        }
    }

    fn format_rev_value(val: &Value) -> Option<String> {
        match val {
            Value::Null => None,
            Value::String(s) => {
                let t = s.trim();
                (!t.is_empty()).then(|| t.to_string())
            }
            Value::Number(n) => Some(n.to_string()),
            other => Some(other.to_string()),
        }
    }

    pub fn effective_workflow_id<'a>(&'a self, fallback: Option<&'a str>) -> Option<&'a str> {
        self.workflow_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.result_str(&["workflow_id", "workflowId"]))
            .or_else(|| fallback.map(str::trim).filter(|s| !s.is_empty()))
    }

    pub fn effective_base_revision(&self, fallback: Option<&Value>) -> Option<String> {
        self.base_revision
            .as_ref()
            .and_then(Self::format_rev_value)
            .or_else(|| {
                self.result_str(&["base_revision", "baseRevision"])
                    .map(ToString::to_string)
            })
            .or_else(|| fallback.and_then(Self::format_rev_value))
    }

    pub fn effective_candidate_revision(&self, fallback: Option<&Value>) -> Option<String> {
        self.candidate_revision
            .as_ref()
            .and_then(Self::format_rev_value)
            .or_else(|| {
                self.result_str(&["candidate_revision", "candidateRevision"])
                    .map(ToString::to_string)
            })
            .or_else(|| fallback.and_then(Self::format_rev_value))
    }

    pub fn effective_published_revision(&self) -> Option<String> {
        self.verified_published_revision
            .as_ref()
            .and_then(Self::format_rev_value)
            .or_else(|| {
                self.published_revision
                    .as_ref()
                    .and_then(Self::format_rev_value)
            })
            .or_else(|| {
                self.result_str(&["published_revision", "publishedRevision", "revision"])
                    .map(ToString::to_string)
            })
    }

    pub fn effective_verification_status(&self) -> &str {
        if let Some(status) = self
            .verification_status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return status;
        }
        if self.verified_by_readback == Some(true) {
            return "verified";
        }
        if self
            .failure_reason
            .as_deref()
            .is_some_and(|r| r == "stale_base")
        {
            return "stale_base";
        }
        if self.outcome.eq_ignore_ascii_case("execution_failed") {
            return "failed";
        }
        "reported"
    }
}

pub type FdeApplyReceiptInfo = FdeProposalExecutionReceiptInfo;

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeProposalAuditEntryInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub actor_type: String,
    #[serde(default)]
    pub details: Value,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct FdeChangeProposalReceiptInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub proposal_id: String,
    #[serde(default)]
    pub mcp_server_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub artifact: Option<FdeProposalArtifactInfo>,
    #[serde(default)]
    pub artifact_digest: Option<String>,
    #[serde(default)]
    pub diff_summary: Option<FdeProposalDiffSummaryInfo>,
    #[serde(default)]
    pub verification_receipt: Option<FdeProposalVerificationReceiptInfo>,
    #[serde(default)]
    pub approval_required: bool,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub blocking_reasons: Vec<String>,
    #[serde(default)]
    pub generated_changes: Value,
    #[serde(default)]
    pub catalog_resource_count: Option<usize>,
    #[serde(default)]
    pub impact_plan: FoundryImpactEvolvePlanInfo,
    #[serde(default)]
    pub sample_diff_digest: Option<String>,
    #[serde(default)]
    pub unified_bundle: Option<FoundryUnifiedBundleReceiptInfo>,
    #[serde(default)]
    pub evolve_result: Option<Value>,
    #[serde(default)]
    pub approved_by: Option<String>,
    #[serde(default)]
    pub approved_at: Option<String>,
    #[serde(default)]
    pub approval_comment: Option<String>,
    #[serde(default)]
    pub rejected_by: Option<String>,
    #[serde(default)]
    pub rejected_at: Option<String>,
    #[serde(default)]
    pub rejection_reason: Option<String>,
    #[serde(default)]
    pub cancelled_by: Option<String>,
    #[serde(default)]
    pub cancelled_at: Option<String>,
    #[serde(default)]
    pub cancel_reason: Option<String>,
    #[serde(default)]
    pub delivery_readback: Option<Value>,
    #[serde(default)]
    pub applied_by: Option<String>,
    #[serde(default)]
    pub applied_at: Option<String>,
    #[serde(default)]
    pub execution_receipt: Option<FdeProposalExecutionReceiptInfo>,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub viewer_subject_id: Option<String>,
    #[serde(default)]
    pub viewer_can_approve: Option<bool>,
    #[serde(default)]
    pub viewer_approval_block_reason: Option<String>,
    #[serde(default)]
    pub audit_history: Vec<FdeProposalAuditEntryInfo>,
}

impl FdeChangeProposalReceiptInfo {
    pub fn effective_id(&self) -> &str {
        if !self.id.trim().is_empty() {
            self.id.trim()
        } else {
            self.proposal_id.trim()
        }
    }

    pub fn is_self_approval_blocked(&self) -> bool {
        if self.status != "awaiting_human_approval" {
            return false;
        }
        if self.viewer_can_approve == Some(false) {
            return true;
        }
        if let Some(viewer) = self.viewer_subject_id.as_deref()
            && !self.created_by.trim().is_empty()
        {
            return viewer.trim().eq_ignore_ascii_case(self.created_by.trim());
        }
        false
    }

    pub fn evolve_fleet_evidence(&self) -> Option<EvolveFleetEvidenceInfo> {
        let val = self.evolve_result.as_ref()?;
        if !val.is_object() {
            return None;
        }
        serde_json::from_value(val.clone()).ok()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct PolicyRuntimeStatusInfo {
    #[serde(default)]
    pub active_revision_id: Option<String>,
    #[serde(default)]
    pub staged_revision_id: Option<String>,
    #[serde(default)]
    pub staged_rollout_percent: Option<u8>,
    #[serde(default)]
    pub rollout_active: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct PolicyRevisionInfo {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub gate_status: Option<String>,
    #[serde(default)]
    pub gate_result: Value,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub activated_at: Option<String>,
    #[serde(default)]
    pub gated_at: Option<String>,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct PolicyRevisionGateInfo {
    #[serde(default)]
    pub revision_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub rollout_percent: u8,
    #[serde(default)]
    pub checked_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct PolicyRollbackResultInfo {
    #[serde(default)]
    pub rolled_back_from_revision_id: String,
    #[serde(default)]
    pub active_revision_id: String,
    #[serde(default)]
    pub active_revision: PolicyRevisionInfo,
    #[serde(default)]
    pub rolled_back_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct TaskBoardSnapshot {
    #[serde(default)]
    pub generated_at: String,
    #[serde(default)]
    pub items: Vec<TaskBoardItem>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct TaskBoardItem {
    #[serde(rename = "workflow_step_run_id")]
    pub id: String,
    #[serde(default, rename = "work_item_title", deserialize_with = "null_string")]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(
        default,
        rename = "work_item_priority",
        deserialize_with = "null_string"
    )]
    pub priority: String,
    #[serde(default, rename = "agent_id")]
    pub assignee_agent_id: Option<String>,
    #[serde(default)]
    pub work_item: Option<WorkItem>,
    #[serde(default)]
    pub step_key: String,
    #[serde(default)]
    pub blockers: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkItem {
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub priority: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Stage2Readiness {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub readiness_score: Option<f64>,
    #[serde(default)]
    pub categories: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EnterpriseProductReadiness {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub required_evidence_class: String,
    #[serde(default)]
    pub lane_count: usize,
    #[serde(default)]
    pub ready_lane_count: usize,
    #[serde(default)]
    pub pilot_ready_lane_count: usize,
    #[serde(default)]
    pub blocked_lane_count: usize,
    #[serde(default)]
    pub completion_blocked: bool,
    #[serde(default)]
    pub lanes: Vec<EnterpriseProductLane>,
    #[serde(default)]
    pub next_actions: Vec<String>,
    #[serde(default)]
    pub message: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct EnterpriseProductLane {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub current_evidence_class: String,
    #[serde(default)]
    pub required_evidence_class: String,
    #[serde(default)]
    pub production_target: String,
    #[serde(default)]
    pub current_boundary: String,
    #[serde(default)]
    pub readiness_endpoints: Vec<String>,
    #[serde(default)]
    pub evidence_scripts: Vec<String>,
    #[serde(default)]
    pub required_evidence: Vec<String>,
    #[serde(default)]
    pub blockers: Vec<String>,
    #[serde(default)]
    pub next_actions: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ObservabilitySummary {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub generated_at: String,
    #[serde(default)]
    pub signals: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct CapabilityDiscovery {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub generated_at: String,
    #[serde(default)]
    pub summary: Value,
    #[serde(default)]
    pub agent_cards: Vec<CapabilityAgentCard>,
    #[serde(default)]
    pub suggested_prompts: Vec<CapabilityPrompt>,
    #[serde(default)]
    pub onboarding_steps: Vec<DiscoveryStep>,
    #[serde(default)]
    pub empty_states: Vec<DiscoveryEmptyState>,
    #[serde(default)]
    pub capabilities: Vec<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct CapabilityAgentCard {
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub agent_role: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub release_state: String,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub workflow_pack_ids: Vec<String>,
    #[serde(default)]
    pub semantic_scopes: Value,
    #[serde(default)]
    pub primary_action: String,
    #[serde(default)]
    pub failure_modes: Value,
    #[serde(default)]
    pub sample_tasks: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct CapabilityPrompt {
    #[serde(default)]
    pub target_view: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub prompt: String,
    #[serde(default)]
    pub action: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct DiscoveryStep {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct DiscoveryEmptyState {
    #[serde(default)]
    pub view: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub action: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SemanticObject {
    pub id: String,
    #[serde(default)]
    pub object_type: String,
    #[serde(default)]
    pub object_key: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub trust_level: String,
    #[serde(default)]
    pub freshness: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub semantic_scopes: Value,
    #[serde(default)]
    pub source_uri: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SemanticGraphSnapshot {
    #[serde(default)]
    pub generated_at: String,
    #[serde(default)]
    pub node_count: usize,
    #[serde(default)]
    pub edge_count: usize,
    #[serde(default)]
    pub partition_count: usize,
    #[serde(default)]
    pub conflicts: Vec<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SemanticReflectionQueue {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub queue: Vec<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct ContextPacket {
    pub id: String,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub version: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RenderedExecutionContext {
    #[serde(default)]
    pub context_packet_id: String,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub context_packet_version: i64,
    #[serde(default)]
    pub semantic_scope: Value,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub must_follow: Vec<String>,
    #[serde(default)]
    pub relevant_objects: Vec<RenderedSemanticObject>,
    #[serde(default)]
    pub fetchable_object_ids: Vec<String>,
    #[serde(default)]
    pub omitted: RenderedContextOmissions,
    #[serde(default)]
    pub budget: RenderedContextBudget,
    #[serde(default)]
    pub available_tools: Vec<String>,
    #[serde(default)]
    pub full_content_included: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RenderedSemanticObject {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub object_type: String,
    #[serde(default)]
    pub object_key: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub trust_level: String,
    #[serde(default)]
    pub freshness: String,
    #[serde(default)]
    pub source_uri: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RenderedContextOmissions {
    #[serde(default)]
    pub token_budget_exceeded: usize,
    #[serde(default)]
    pub object_limit_exceeded: usize,
    #[serde(default)]
    pub policy_reminders_omitted: usize,
    #[serde(default)]
    pub source_refs_not_rendered: usize,
    #[serde(default)]
    pub full_content_not_rendered: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct RenderedContextBudget {
    #[serde(default)]
    pub max_prompt_tokens: usize,
    #[serde(default)]
    pub estimated_tokens_used: usize,
    #[serde(default)]
    pub max_objects: usize,
    #[serde(default)]
    pub max_summary_chars: usize,
    #[serde(default)]
    pub max_policy_reminders: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowPackInstallation {
    pub id: String,
    #[serde(default)]
    pub pack_id: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub manifest: Value,
    #[serde(default)]
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowPackMarketplace {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub packs: Vec<WorkflowPackMarketplacePack>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct WorkflowPackMarketplacePack {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub manifest_path: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub validation: Value,
    #[serde(default)]
    pub manifest_summary: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct DeploymentVersion {
    #[serde(default)]
    pub service: String,
    #[serde(default)]
    pub cargo_package_version: String,
    #[serde(default)]
    pub image_tag: Option<String>,
    #[serde(default)]
    pub git_sha: Option<String>,
    #[serde(default)]
    pub build_time: Option<String>,
    #[serde(default)]
    pub source: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ApiState<T> {
    pub data: T,
    pub status: LoadStatus,
    pub error: Option<String>,
    pub updated_at_ms: f64,
    pub last_started_at_ms: f64,
    pub loaded: bool,
    pub in_flight: bool,
}

impl<T: Default> Default for ApiState<T> {
    fn default() -> Self {
        Self {
            data: T::default(),
            status: LoadStatus::Idle,
            error: None,
            updated_at_ms: 0.0,
            last_started_at_ms: 0.0,
            loaded: false,
            in_flight: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LoadStatus {
    #[default]
    Idle,
    Loading,
    Ready,
    Error,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CreateSessionRequest {
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment_id: Option<String>,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

pub fn get_admin_token() -> String {
    storage_get(ADMIN_TOKEN_KEY).unwrap_or_default()
}

pub fn set_admin_token(token: &str) {
    let token = token.trim();
    if token.is_empty() {
        storage_delete(ADMIN_TOKEN_KEY);
    } else {
        storage_set(ADMIN_TOKEN_KEY, token);
    }
}

pub async fn api_get_text(path: &str) -> Result<String, String> {
    let mut request = Request::get(path);
    let token = get_admin_token();
    if !token.is_empty() {
        request = request.header("authorization", &format!("Bearer {token}"));
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("request failed: {error}"))?;
    if !response.ok() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("{status}: {body}"));
    }
    response
        .text()
        .await
        .map_err(|error| format!("text decode failed: {error}"))
}

pub fn percent_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

pub async fn api_get<T>(path: &str) -> Result<T, String>
where
    T: for<'de> Deserialize<'de>,
{
    let mut request = Request::get(path).header("content-type", "application/json");
    let token = get_admin_token();
    if !token.is_empty() {
        request = request.header("authorization", &format!("Bearer {token}"));
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("request failed: {error}"))?;
    if !response.ok() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("{status}: {body}"));
    }
    response
        .json::<T>()
        .await
        .map_err(|error| format!("json decode failed: {error}"))
}

fn post_error(path: &str, status: u16, body: &str) -> String {
    if path == "/api/sessions"
        && let Ok(value) = serde_json::from_str::<Value>(body)
        && let Some(reason) = value["error"].as_str().filter(|reason| !reason.is_empty())
    {
        return format!("{status}: {reason}");
    }
    format!("{status}: {body}")
}

pub async fn api_post<T, B>(path: &str, body: &B) -> Result<T, String>
where
    T: for<'de> Deserialize<'de>,
    B: Serialize,
{
    let mut request = Request::post(path).header("content-type", "application/json");
    let token = get_admin_token();
    if !token.is_empty() {
        request = request.header("authorization", &format!("Bearer {token}"));
    }
    let body =
        serde_json::to_string(body).map_err(|error| format!("json encode failed: {error}"))?;
    let response = request
        .body(body)
        .map_err(|error| format!("request body failed: {error:?}"))?
        .send()
        .await
        .map_err(|error| format!("request failed: {error}"))?;
    if !response.ok() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(post_error(path, status, &body));
    }
    response
        .json::<T>()
        .await
        .map_err(|error| format!("json decode failed: {error}"))
}

pub async fn api_patch<T, B>(path: &str, body: &B) -> Result<T, String>
where
    T: for<'de> Deserialize<'de>,
    B: Serialize,
{
    let mut request = Request::patch(path).header("content-type", "application/json");
    let token = get_admin_token();
    if !token.is_empty() {
        request = request.header("authorization", &format!("Bearer {token}"));
    }
    let body =
        serde_json::to_string(body).map_err(|error| format!("json encode failed: {error}"))?;
    let response = request
        .body(body)
        .map_err(|error| format!("request body failed: {error:?}"))?
        .send()
        .await
        .map_err(|error| format!("request failed: {error}"))?;
    if !response.ok() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("{status}: {body}"));
    }
    response
        .json::<T>()
        .await
        .map_err(|error| format!("json decode failed: {error}"))
}

pub async fn api_delete<T>(path: &str) -> Result<T, String>
where
    T: for<'de> Deserialize<'de>,
{
    let mut request = Request::delete(path);
    let token = get_admin_token();
    if !token.is_empty() {
        request = request.header("authorization", &format!("Bearer {token}"));
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("request failed: {error}"))?;
    if !response.ok() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("{status}: {body}"));
    }
    response
        .json::<T>()
        .await
        .map_err(|error| format!("json decode failed: {error}"))
}

pub fn parse_tool_allowlist_csv(raw: &str) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    let mut tools = Vec::new();
    for part in raw.split([',', '\n']) {
        let trimmed = part.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            tools.push(trimmed.to_string());
        }
    }
    tools
}

pub fn build_streamable_http_mcp_create_body(
    name: &str,
    endpoint: &str,
    health_url: &str,
    auth_secret_ref: &str,
    discovery_mode: &str,
    pinned_ontology: &str,
    pinned_organization_id: &str,
    tool_allowlist_csv: &str,
) -> Result<Value, String> {
    let name = name.trim();
    let endpoint = endpoint.trim();
    if name.is_empty() {
        return Err("MCP server name is required.".to_string());
    }
    if !(endpoint.starts_with("http://") || endpoint.starts_with("https://")) {
        return Err("Streamable HTTP endpoint must start with http:// or https://.".to_string());
    }
    let auth_secret_ref = auth_secret_ref.trim();
    if !auth_secret_ref.is_empty() {
        let Some(rest) = auth_secret_ref.strip_prefix("vault:") else {
            return Err(
                "Auth secret ref must be a Vault reference (vault:<path>#<key>); raw tokens are not allowed."
                    .to_string(),
            );
        };
        let Some((path_part, key_part)) = rest.split_once('#') else {
            return Err("Auth secret ref must use exact format vault:<path>#<key>.".to_string());
        };
        let invalid_chars = |s: &str| s.chars().any(|c| c.is_whitespace() || c.is_control());
        if path_part.is_empty()
            || key_part.is_empty()
            || key_part.contains('#')
            || invalid_chars(path_part)
            || invalid_chars(key_part)
        {
            return Err(
                "Auth secret ref must have non-empty <path> and <key> without whitespace (vault:<path>#<key>)."
                    .to_string(),
            );
        }
    }
    let mode = match discovery_mode.trim() {
        "all" => "all",
        _ => "read_only",
    };
    let mut config = serde_json::Map::new();
    config.insert("endpoint".to_string(), json!(endpoint));
    config.insert("discovery_mode".to_string(), json!(mode));
    config.insert("timeout_seconds".to_string(), json!(15));
    if !health_url.trim().is_empty() {
        config.insert("health_url".to_string(), json!(health_url.trim()));
    }
    if !auth_secret_ref.is_empty() {
        config.insert("auth_secret_ref".to_string(), json!(auth_secret_ref));
    }
    if !pinned_ontology.trim().is_empty() {
        config.insert("pinned_ontology".to_string(), json!(pinned_ontology.trim()));
    }
    if !pinned_organization_id.trim().is_empty() {
        config.insert(
            "pinned_organization_id".to_string(),
            json!(pinned_organization_id.trim()),
        );
    }
    Ok(json!({
        "name": name,
        "transport": "streamable_http",
        "config": Value::Object(config),
        "tool_allowlist": parse_tool_allowlist_csv(tool_allowlist_csv),
    }))
}

pub fn build_sync_foundry_body(
    mcp_server_id: &str,
    object_type: &str,
    title_property: &str,
    summary_property: &str,
    mark_missing_stale: bool,
) -> Result<Value, String> {
    let object_type = object_type.trim();
    if object_type.is_empty() {
        return Err("Foundry object_type is required (e.g. Opportunity).".to_string());
    }
    let mut body = serde_json::Map::new();
    body.insert("object_type".to_string(), json!(object_type));
    body.insert("where".to_string(), json!({}));
    body.insert("mark_missing_stale".to_string(), json!(mark_missing_stale));
    if !mcp_server_id.trim().is_empty() {
        body.insert("mcp_server_id".to_string(), json!(mcp_server_id.trim()));
    }
    if !title_property.trim().is_empty() {
        body.insert("title_property".to_string(), json!(title_property.trim()));
    }
    if !summary_property.trim().is_empty() {
        body.insert(
            "summary_property".to_string(),
            json!(summary_property.trim()),
        );
    }
    Ok(Value::Object(body))
}

pub fn build_foundry_trace_correlation_body(
    mcp_server_id: &str,
    request_id: &str,
    task_id: &str,
    scenario_id: &str,
    bundle_digest: &str,
) -> Result<Value, String> {
    let mcp_server_id = mcp_server_id.trim();
    if mcp_server_id.is_empty() {
        return Err("MCP server ID is required.".to_string());
    }
    let req = request_id.trim();
    let task = task_id.trim();
    let scen = scenario_id.trim();
    if req.is_empty() && task.is_empty() && scen.is_empty() {
        return Err(
            "Provide at least one correlation anchor: request_id, task_id, or scenario_id."
                .to_string(),
        );
    }
    let mut body = serde_json::Map::new();
    body.insert("mcp_server_id".to_string(), json!(mcp_server_id));
    if !req.is_empty() {
        body.insert("request_id".to_string(), json!(req));
    }
    if !task.is_empty() {
        body.insert("task_id".to_string(), json!(task));
    }
    if !scen.is_empty() {
        body.insert("scenario_id".to_string(), json!(scen));
    }
    let digest = bundle_digest.trim();
    if !digest.is_empty() {
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("bundle_digest must be a 64-character hex SHA-256 digest.".to_string());
        }
        body.insert(
            "bundle_digest".to_string(),
            json!(digest.to_ascii_lowercase()),
        );
    }
    Ok(Value::Object(body))
}

pub fn build_foundry_bundle_evaluation_body(
    mcp_server_id: &str,
    bundle_digest: &str,
    policy: &str,
) -> Result<Value, String> {
    let mcp_server_id = mcp_server_id.trim();
    let digest = bundle_digest.trim();
    let policy = policy.trim();
    if mcp_server_id.is_empty() {
        return Err("MCP server ID is required.".to_string());
    }
    if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("bundle_digest must be a 64-character hex SHA-256 digest.".to_string());
    }
    if policy.is_empty() {
        return Err("Foundry bundle policy name is required (e.g. agent_eval_gate).".to_string());
    }
    Ok(json!({
        "mcp_server_id": mcp_server_id,
        "bundle_digest": digest.to_ascii_lowercase(),
        "policy": policy,
    }))
}

pub fn parse_canary_rollout_percent(raw: &str) -> Result<u8, String> {
    let parsed = raw
        .trim()
        .parse::<u8>()
        .map_err(|_| "Rollout percent must be an integer from 1 to 100.".to_string())?;
    if parsed == 0 || parsed > 100 {
        return Err("Rollout percent must be between 1 and 100.".to_string());
    }
    Ok(parsed)
}

pub const FOUNDRY_DEPENDENCY_TARGET_KINDS: &[&str] = &["workflow_definition", "eval_dataset"];

pub const FOUNDRY_DEPENDENCY_RESOURCE_KINDS: &[&str] = &[
    "object_type",
    "property",
    "derived_property",
    "interface",
    "function",
    "action",
    "data_source",
    "pipeline",
    "compute_endpoint",
    "process",
    "agent_profile",
    "decision_policy",
    "automation_rule",
];

fn validate_optional_sha256_hex(raw: &str, field: &str) -> Result<Option<String>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "{field} must be a 64-character hex SHA-256 digest."
        ));
    }
    Ok(Some(trimmed.to_ascii_lowercase()))
}

fn parse_optional_score(raw: &str, field: &str) -> Result<Option<f64>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let score = trimmed
        .parse::<f64>()
        .map_err(|_| format!("{field} must be a number between 0.0 and 1.0."))?;
    if !score.is_finite() || !(0.0..=1.0).contains(&score) {
        return Err(format!("{field} must be between 0.0 and 1.0."));
    }
    Ok(Some(score))
}

pub fn parse_changed_properties_csv(raw: &str) -> Result<Vec<Value>, String> {
    let mut seen = std::collections::BTreeSet::new();
    let mut items = Vec::new();
    for part in raw.split([',', '\n']) {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((object_type, property)) = trimmed.split_once('.') else {
            return Err(format!(
                "Changed property '{trimmed}' must use ObjectType.property format."
            ));
        };
        let object_type = object_type.trim();
        let property = property.trim();
        if object_type.is_empty() || property.is_empty() || property.contains('.') {
            return Err(format!(
                "Changed property '{trimmed}' must use exact ObjectType.property format."
            ));
        }
        let key = format!("{object_type}.{property}");
        if seen.insert(key) {
            items.push(json!({
                "object_type": object_type,
                "property": property,
            }));
        }
    }
    Ok(items)
}

#[allow(clippy::too_many_arguments)]
pub fn build_eval_compare_body(
    agent_id: &str,
    adapter_a: &str,
    adapter_b: &str,
    execution_mode: &str,
    min_score_raw: &str,
    live_timeout_raw: &str,
    max_live_cases_raw: &str,
    max_live_tokens_raw: &str,
    use_judge: bool,
    judge_profile: &str,
) -> Result<Value, String> {
    let agent_id = agent_id.trim();
    let adapter_a = adapter_a.trim();
    let adapter_b = adapter_b.trim();
    if agent_id.is_empty() || adapter_a.is_empty() || adapter_b.is_empty() {
        return Err("Agent and both baseline/candidate adapters are required.".to_string());
    }
    let mode = match execution_mode.trim() {
        "" | "trajectory_replay" => "trajectory_replay",
        "live_replay" => "live_replay",
        other => {
            return Err(format!(
                "Unsupported execution_mode '{other}'; choose trajectory_replay or live_replay."
            ));
        }
    };
    let min_score = parse_optional_score(min_score_raw, "min_score")?.unwrap_or(1.0);
    let mut body = serde_json::Map::new();
    body.insert(
        "candidates".to_string(),
        json!([
            {
                "agent_id": agent_id,
                "runtime_adapter": adapter_a,
                "label": format!("baseline:{adapter_a}"),
            },
            {
                "agent_id": agent_id,
                "runtime_adapter": adapter_b,
                "label": format!("candidate:{adapter_b}"),
            }
        ]),
    );
    body.insert("min_score".to_string(), json!(min_score));
    body.insert("execution_mode".to_string(), json!(mode));

    if mode == "live_replay" {
        if !live_timeout_raw.trim().is_empty() {
            let timeout = live_timeout_raw.trim().parse::<u64>().map_err(|_| {
                "live_timeout_seconds must be an integer between 1 and 60.".to_string()
            })?;
            if !(1..=60).contains(&timeout) {
                return Err("live_timeout_seconds must be between 1 and 60.".to_string());
            }
            body.insert("live_timeout_seconds".to_string(), json!(timeout));
        }
        if !max_live_cases_raw.trim().is_empty() {
            let max_cases = max_live_cases_raw
                .trim()
                .parse::<usize>()
                .map_err(|_| "max_live_cases must be an integer between 1 and 50.".to_string())?;
            if !(1..=50).contains(&max_cases) {
                return Err("max_live_cases must be between 1 and 50.".to_string());
            }
            body.insert("max_live_cases".to_string(), json!(max_cases));
        }
        if !max_live_tokens_raw.trim().is_empty() {
            let max_tokens = max_live_tokens_raw.trim().parse::<i64>().map_err(|_| {
                "max_live_total_tokens must be an integer between 1 and 1,000,000.".to_string()
            })?;
            if !(1..=1_000_000).contains(&max_tokens) {
                return Err("max_live_total_tokens must be between 1 and 1,000,000.".to_string());
            }
            body.insert("max_live_total_tokens".to_string(), json!(max_tokens));
        }
        if use_judge {
            body.insert("use_judge".to_string(), json!(true));
            if !judge_profile.trim().is_empty() {
                body.insert("judge_profile".to_string(), json!(judge_profile.trim()));
            }
        }
    }
    Ok(Value::Object(body))
}

#[allow(clippy::too_many_arguments)]
pub fn build_foundry_dependency_body(
    mcp_server_id: &str,
    ontology_name: &str,
    target_kind: &str,
    target_id: &str,
    resource_kind: &str,
    resource_ref: &str,
    required_for_gate: bool,
    policy_name: &str,
) -> Result<Value, String> {
    let mcp_server_id = mcp_server_id.trim();
    let target_kind = target_kind.trim();
    let target_id = target_id.trim();
    let resource_kind = resource_kind.trim();
    let resource_ref = resource_ref.trim();
    if mcp_server_id.is_empty() {
        return Err("MCP server ID is required.".to_string());
    }
    if !FOUNDRY_DEPENDENCY_TARGET_KINDS.contains(&target_kind) {
        return Err("target_kind must be workflow_definition or eval_dataset.".to_string());
    }
    if target_id.is_empty() {
        return Err("Target workflow definition or eval dataset ID is required.".to_string());
    }
    if !FOUNDRY_DEPENDENCY_RESOURCE_KINDS.contains(&resource_kind) {
        return Err(format!("Unsupported resource_kind '{resource_kind}'."));
    }
    if resource_ref.is_empty() || resource_ref.len() > 256 {
        return Err("resource_ref is required (1..=256 chars).".to_string());
    }
    let mut body = serde_json::Map::new();
    body.insert("mcp_server_id".to_string(), json!(mcp_server_id));
    if !ontology_name.trim().is_empty() {
        body.insert("ontology_name".to_string(), json!(ontology_name.trim()));
    }
    body.insert("target_kind".to_string(), json!(target_kind));
    body.insert("target_id".to_string(), json!(target_id));
    body.insert("resource_kind".to_string(), json!(resource_kind));
    body.insert("resource_ref".to_string(), json!(resource_ref));
    body.insert("required_for_gate".to_string(), json!(required_for_gate));
    if !policy_name.trim().is_empty() {
        body.insert("policy_name".to_string(), json!(policy_name.trim()));
    }
    Ok(Value::Object(body))
}

#[allow(clippy::too_many_arguments)]
fn populate_foundry_impact_query_fields(
    body: &mut serde_json::Map<String, Value>,
    mcp_server_id: &str,
    changed_properties_csv: &str,
    changed_interfaces_csv: &str,
    changed_functions_csv: &str,
    changed_actions_csv: &str,
    ontology_release: &str,
) -> Result<(), String> {
    let mcp_server_id = mcp_server_id.trim();
    if mcp_server_id.is_empty() {
        return Err("MCP server ID is required.".to_string());
    }
    let changed_properties = parse_changed_properties_csv(changed_properties_csv)?;
    let changed_interfaces = parse_tool_allowlist_csv(changed_interfaces_csv);
    let changed_functions = parse_tool_allowlist_csv(changed_functions_csv);
    let changed_actions = parse_tool_allowlist_csv(changed_actions_csv);
    if changed_properties.is_empty()
        && changed_interfaces.is_empty()
        && changed_functions.is_empty()
        && changed_actions.is_empty()
    {
        return Err(
            "Provide at least one ontology change signal (changed property, interface, function, or action)."
                .to_string(),
        );
    }
    body.insert("mcp_server_id".to_string(), json!(mcp_server_id));
    if !changed_properties.is_empty() {
        body.insert("changed_properties".to_string(), json!(changed_properties));
    }
    if !changed_interfaces.is_empty() {
        body.insert("changed_interfaces".to_string(), json!(changed_interfaces));
    }
    if !changed_functions.is_empty() {
        body.insert("changed_functions".to_string(), json!(changed_functions));
    }
    if !changed_actions.is_empty() {
        body.insert("changed_actions".to_string(), json!(changed_actions));
    }
    if !ontology_release.trim().is_empty() {
        body.insert(
            "ontology_release".to_string(),
            json!(ontology_release.trim()),
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn build_foundry_impact_analysis_body(
    mcp_server_id: &str,
    ontology_name: &str,
    changed_properties_csv: &str,
    changed_interfaces_csv: &str,
    changed_functions_csv: &str,
    changed_actions_csv: &str,
    ontology_release: &str,
    bundle_digest: &str,
    min_score_raw: &str,
    trigger_evals: bool,
    require_matched_targets: bool,
    default_agent_id: &str,
) -> Result<Value, String> {
    let mut body = serde_json::Map::new();
    populate_foundry_impact_query_fields(
        &mut body,
        mcp_server_id,
        changed_properties_csv,
        changed_interfaces_csv,
        changed_functions_csv,
        changed_actions_csv,
        ontology_release,
    )?;
    if !ontology_name.trim().is_empty() {
        body.insert("ontology_name".to_string(), json!(ontology_name.trim()));
    }
    if let Some(digest) = validate_optional_sha256_hex(bundle_digest, "bundle_digest")? {
        body.insert("bundle_digest".to_string(), json!(digest));
    }
    if let Some(min_score) = parse_optional_score(min_score_raw, "min_score")? {
        body.insert("min_score".to_string(), json!(min_score));
    }
    body.insert("trigger_evals".to_string(), json!(trigger_evals));
    body.insert(
        "require_matched_targets".to_string(),
        json!(require_matched_targets),
    );
    if !default_agent_id.trim().is_empty() {
        body.insert(
            "default_agent_id".to_string(),
            json!(default_agent_id.trim()),
        );
    }
    Ok(Value::Object(body))
}

pub fn build_foundry_impact_plan_body(
    mcp_server_id: &str,
    changed_properties_csv: &str,
    changed_interfaces_csv: &str,
    changed_functions_csv: &str,
    changed_actions_csv: &str,
    ontology_release: &str,
) -> Result<Value, String> {
    let mut body = serde_json::Map::new();
    populate_foundry_impact_query_fields(
        &mut body,
        mcp_server_id,
        changed_properties_csv,
        changed_interfaces_csv,
        changed_functions_csv,
        changed_actions_csv,
        ontology_release,
    )?;
    Ok(Value::Object(body))
}

#[allow(clippy::too_many_arguments)]
pub fn build_foundry_impact_evolve_body(
    mcp_server_id: &str,
    changed_properties_csv: &str,
    changed_interfaces_csv: &str,
    changed_functions_csv: &str,
    changed_actions_csv: &str,
    ontology_release: &str,
    min_score_raw: &str,
    bundle_digest: &str,
    policy: &str,
    record_bundle_evaluation: bool,
    require_matched_targets: bool,
) -> Result<Value, String> {
    let mut body = serde_json::Map::new();
    populate_foundry_impact_query_fields(
        &mut body,
        mcp_server_id,
        changed_properties_csv,
        changed_interfaces_csv,
        changed_functions_csv,
        changed_actions_csv,
        ontology_release,
    )?;
    if let Some(min_score) = parse_optional_score(min_score_raw, "min_score")? {
        body.insert("min_score".to_string(), json!(min_score));
    }
    let digest = validate_optional_sha256_hex(bundle_digest, "bundle_digest")?;
    let policy_trimmed = policy.trim();
    if record_bundle_evaluation && (digest.is_none() || policy_trimmed.is_empty()) {
        return Err(
            "Recording Foundry bundle evaluation requires both 64-hex bundle_digest and policy."
                .to_string(),
        );
    }
    if let Some(digest) = digest {
        body.insert("bundle_digest".to_string(), json!(digest));
    }
    if !policy_trimmed.is_empty() {
        body.insert("policy".to_string(), json!(policy_trimmed));
    }
    body.insert(
        "record_bundle_evaluation".to_string(),
        json!(record_bundle_evaluation),
    );
    body.insert(
        "require_matched_targets".to_string(),
        json!(require_matched_targets),
    );
    Ok(Value::Object(body))
}

pub fn build_foundry_unified_bundle_body(
    mcp_server_id: &str,
    name: &str,
    ontology_release: &str,
    base_bundle_digest: &str,
    agent_ids_csv: &str,
    policy_revision_ids_csv: &str,
) -> Result<Value, String> {
    let mcp_server_id = mcp_server_id.trim();
    let name = name.trim();
    let ontology_release = ontology_release.trim();
    if mcp_server_id.is_empty() {
        return Err("MCP server ID is required.".to_string());
    }
    if name.is_empty() {
        return Err("Unified CandidateBundle name is required.".to_string());
    }
    if ontology_release.is_empty() {
        return Err("ontology_release is required to stage a unified CandidateBundle.".to_string());
    }
    let mut body = serde_json::Map::new();
    body.insert("mcp_server_id".to_string(), json!(mcp_server_id));
    body.insert("name".to_string(), json!(name));
    body.insert("ontology_release".to_string(), json!(ontology_release));
    if let Some(digest) = validate_optional_sha256_hex(base_bundle_digest, "base_bundle_digest")? {
        body.insert("base_bundle_digest".to_string(), json!(digest));
    }
    let agent_ids = parse_tool_allowlist_csv(agent_ids_csv);
    let policy_revision_ids = parse_tool_allowlist_csv(policy_revision_ids_csv);
    if agent_ids.is_empty() && policy_revision_ids.is_empty() {
        return Err(
            "Provide at least one agent_id or policy_revision_id for a unified CandidateBundle."
                .to_string(),
        );
    }
    if !agent_ids.is_empty() {
        body.insert("agent_ids".to_string(), json!(agent_ids));
    }
    if !policy_revision_ids.is_empty() {
        body.insert(
            "policy_revision_ids".to_string(),
            json!(policy_revision_ids),
        );
    }
    Ok(Value::Object(body))
}

#[allow(clippy::too_many_arguments)]
pub fn build_fde_proposal_body(
    mcp_server_id: &str,
    title: &str,
    goal: &str,
    changed_properties_csv: &str,
    changed_interfaces_csv: &str,
    changed_functions_csv: &str,
    changed_actions_csv: &str,
    ontology_release: &str,
    bundle_name: &str,
    base_bundle_digest: &str,
    policy: &str,
    min_score_raw: &str,
    create_candidate_bundle: bool,
    run_impact_evolve: bool,
) -> Result<Value, String> {
    let title = title.trim();
    let goal = goal.trim();
    if title.is_empty() {
        return Err("Proposal title is required.".to_string());
    }
    if goal.is_empty() {
        return Err("Proposal goal is required.".to_string());
    }
    if create_candidate_bundle && ontology_release.trim().is_empty() {
        return Err(
            "ontology_release is required when create_candidate_bundle is enabled.".to_string(),
        );
    }
    let mut body = serde_json::Map::new();
    populate_foundry_impact_query_fields(
        &mut body,
        mcp_server_id,
        changed_properties_csv,
        changed_interfaces_csv,
        changed_functions_csv,
        changed_actions_csv,
        ontology_release,
    )?;
    body.insert("title".to_string(), json!(title));
    body.insert("goal".to_string(), json!(goal));
    if !bundle_name.trim().is_empty() {
        body.insert("bundle_name".to_string(), json!(bundle_name.trim()));
    }
    if let Some(digest) = validate_optional_sha256_hex(base_bundle_digest, "base_bundle_digest")? {
        body.insert("base_bundle_digest".to_string(), json!(digest));
    }
    if !policy.trim().is_empty() {
        body.insert("policy".to_string(), json!(policy.trim()));
    }
    if let Some(min_score) = parse_optional_score(min_score_raw, "min_score")? {
        body.insert("min_score".to_string(), json!(min_score));
    }
    body.insert(
        "create_candidate_bundle".to_string(),
        json!(create_candidate_bundle),
    );
    body.insert("run_impact_evolve".to_string(), json!(run_impact_evolve));
    Ok(Value::Object(body))
}

pub fn build_fde_approve_body(comment: &str) -> Value {
    let trimmed = comment.trim();
    if trimmed.is_empty() {
        json!({})
    } else {
        json!({ "comment": trimmed })
    }
}

pub fn build_fde_reject_body(reason: &str) -> Result<Value, String> {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return Err("Rejection reason is required.".to_string());
    }
    if trimmed.len() > 1000 {
        return Err("Rejection reason must be 1000 characters or fewer.".to_string());
    }
    Ok(json!({ "reason": trimmed }))
}

pub fn build_fde_continue_body(note: &str) -> Value {
    let trimmed = note.trim();
    if trimmed.is_empty() {
        json!({})
    } else {
        json!({ "note": trimmed })
    }
}

pub fn build_fde_cancel_body(reason: &str) -> Value {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        json!({})
    } else {
        json!({ "cancel_reason": trimmed })
    }
}

pub fn format_fde_action_error(raw: &str, zh: bool) -> String {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("four-eyes") || lower.contains("cannot approve their own proposal") {
        return if zh {
            "四眼原则拦截：提案创建者不能自行审批自己的 AI FDE 提案，请由另一名具备审批权限的审核人批准。".to_string()
        } else {
            "Four-eyes policy: proposal creator cannot self-approve this AI FDE proposal. Ask an independent reviewer with approval permissions to approve it.".to_string()
        };
    }
    if lower.contains("artifact_digest_mismatch") {
        return if zh {
            "防 TOCTOU 摘要校验失败（artifact_digest_mismatch）：待落地产物摘要与已批准提案的规范摘要不一致，已拒绝落地。".to_string()
        } else {
            "Anti-TOCTOU digest check failed (artifact_digest_mismatch): expected artifact digest does not match the approved proposal's canonical digest.".to_string()
        };
    }
    if let Some((_, body)) = raw.split_once(':')
        && let Ok(parsed) = serde_json::from_str::<Value>(body.trim())
        && let Some(err_msg) = parsed.get("error").and_then(Value::as_str)
    {
        return err_msg.to_string();
    }
    raw.to_string()
}

pub fn render_context_body(
    max_prompt_tokens: usize,
    max_objects: usize,
    max_summary_chars: usize,
    max_policy_reminders: usize,
) -> Value {
    json!({
        "max_prompt_tokens": max_prompt_tokens,
        "max_objects": max_objects,
        "max_summary_chars": max_summary_chars,
        "max_policy_reminders": max_policy_reminders,
        "allow_full_content": false,
        "allow_on_demand_fetch": true
    })
}

pub fn create_session_body(
    agent_id: &str,
    environment_id: Option<&str>,
    title: &str,
    message: &str,
) -> CreateSessionRequest {
    let title = if title.trim().is_empty() {
        "Operator task from Agent OS Console"
    } else {
        title.trim()
    };
    let message = if message.trim().is_empty() {
        None
    } else {
        Some(message.trim().to_string())
    };
    CreateSessionRequest {
        agent_id: agent_id.trim().to_string(),
        environment_id: environment_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string),
        title: title.to_string(),
        message,
    }
}

fn storage_get(key: &str) -> Option<String> {
    web_sys::window()
        .and_then(|window| window.local_storage().ok().flatten())
        .and_then(|storage| storage.get_item(key).ok().flatten())
}

fn storage_set(key: &str, value: &str) {
    if let Some(storage) =
        web_sys::window().and_then(|window| window.local_storage().ok().flatten())
    {
        let _ = storage.set_item(key, value);
    }
}

fn storage_delete(key: &str) {
    if let Some(storage) =
        web_sys::window().and_then(|window| window.local_storage().ok().flatten())
    {
        let _ = storage.remove_item(key);
    }
}

pub fn now_ms() -> f64 {
    js_sys::Date::now()
}

fn null_string<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

pub fn create_workflow_task_body(
    definition_id: &str,
    environment_id: Option<&str>,
    objective: &str,
) -> Result<Value, String> {
    let objective = objective.trim();
    if definition_id.trim().is_empty() || objective.is_empty() {
        return Err("Choose a published capability and describe the task.".to_string());
    }
    let mut body = json!({
        "workflow_definition_id": definition_id,
        "title": objective.chars().take(80).collect::<String>(),
        "input_payload": {"objective": objective},
    });
    if let Some(environment_id) = environment_id.filter(|id| !id.trim().is_empty()) {
        body["environment_id"] = json!(environment_id);
    }
    Ok(body)
}

#[cfg(test)]
mod task_flow_tests {
    use super::*;

    #[test]
    fn session_launch_surfaces_the_server_reason_and_preserves_plain_errors() {
        let error = r#"{"error":"agent has no promoted release for environment production"}"#;
        assert_eq!(
            post_error("/api/sessions", 403, error),
            "403: agent has no promoted release for environment production"
        );
        assert_eq!(
            post_error("/api/sessions", 503, "unavailable"),
            "503: unavailable"
        );
        assert_eq!(
            post_error("/api/agents", 403, error),
            format!("403: {error}")
        );
    }

    #[test]
    fn task_board_reads_native_workflow_step_contract_with_null_work_item() {
        let snapshot: TaskBoardSnapshot = serde_json::from_value(json!({"items": [{
            "workflow_step_run_id": "step-1", "work_item_title": null, "work_item_priority": null,
            "step_key": "check-order", "agent_id": "agent-1", "status": "requires_action", "blockers": ["approval_pending"]
        }]})).unwrap();
        assert_eq!(snapshot.items[0].id, "step-1");
        assert_eq!(snapshot.items[0].title, "");
        assert_eq!(snapshot.items[0].step_key, "check-order");
        assert_eq!(
            snapshot.items[0].assignee_agent_id.as_deref(),
            Some("agent-1")
        );
    }

    #[test]
    fn task_submission_uses_published_workflow_without_overriding_governance() {
        let body = create_workflow_task_body("definition-1", None, " Check this order ").unwrap();
        assert_eq!(
            body,
            json!({"workflow_definition_id": "definition-1", "title": "Check this order", "input_payload": {"objective": "Check this order"}})
        );
        assert!(create_workflow_task_body("", None, "task").is_err());
        assert!(create_workflow_task_body("definition-1", None, "  ").is_err());
        let definition: WorkflowDefinition = serde_json::from_value(json!({"id": "definition-1", "release_state": "released", "default_environment_id": "env-1"})).unwrap();
        assert_eq!(definition.release_state, "released");
        assert_eq!(definition.default_environment_id.as_deref(), Some("env-1"));
    }

    #[test]
    fn runtime_adapter_and_delegation_readback_contracts_deserialize() {
        let adapter: RuntimeAdapterInfo = serde_json::from_value(json!({
            "name": "pi",
            "workflow_delegation_allowed": true,
            "cli_executable": true,
            "requires_managed_gate": true,
            "allowed_commands": ["pi", "pi-coding-agent"],
            "log_mode": "pi_rpc_jsonl",
            "supports_turn_metadata": true,
            "capabilities": {
                "streaming_events": true,
                "pre_action_interception": "mcp_bridge",
                "native_resume": true,
                "active_cancel": true,
                "subagent_grant_attenuation": true,
                "structured_output": true,
                "supports_remote_computer": true
            }
        }))
        .unwrap();
        assert_eq!(adapter.name, "pi");
        assert_eq!(adapter.capabilities.pre_action_interception, "mcp_bridge");
        assert!(adapter.capabilities.active_cancel);

        let readback: WorkflowRunDelegationReadback = serde_json::from_value(json!({
            "workflow_run_id": "run-1",
            "primary_session_id": "session-1",
            "status": "running",
            "execution_strategy": "delegated_runtime",
            "runtime_adapter": "pi",
            "delegation_status": "waiting_approval",
            "external_run_ref": "pi-session-42",
            "runtime_event_cursor": "seq:12",
            "event_ingestion_policy": "normalized",
            "summary": {
                "step_count": 1,
                "active_bridge_token_count": 1,
                "revoked_bridge_token_count": 0,
                "expired_bridge_token_count": 0,
                "delegated_action_count": 1,
                "waiting_approval_action_count": 1,
                "outcome_unknown_action_count": 0,
                "cancel_allowed": true
            },
            "steps": [],
            "bridge_tokens": [{
                "id": "tok-1",
                "workflow_step_run_id": "step-1",
                "worker_id": "worker-1",
                "adapter_name": "pi",
                "allowed_surface": "mcp_bridge",
                "active": true,
                "expires_at": "2026-11-29T18:00:00Z"
            }],
            "delegated_actions": [{
                "id": "act-1",
                "workflow_step_run_id": "step-1",
                "idempotency_key": "idem-1",
                "action_kind": "tool",
                "tool_name": "shopify_refund",
                "approval_id": "appr-1",
                "status": "waiting_approval",
                "updated_at": "2026-11-29T17:00:00Z"
            }]
        }))
        .unwrap();
        assert_eq!(readback.runtime_adapter.as_deref(), Some("pi"));
        assert!(readback.summary.cancel_allowed);
        assert_eq!(readback.summary.waiting_approval_action_count, 1);
        assert_eq!(readback.bridge_tokens.len(), 1);
        assert_eq!(readback.delegated_actions.len(), 1);

        let matrix: EvalComparisonMatrix = serde_json::from_value(json!({
            "dataset_id": "ds-1",
            "generated_at": "2026-11-29T18:00:00Z",
            "min_score": 1.0,
            "baseline_eval_run_id": "run-a",
            "recommended_eval_run_id": "run-b",
            "entries": [{
                "eval_run_id": "run-a",
                "label": "gemini",
                "agent_id": "ag-1",
                "agent_version_id": "av-1",
                "runtime_adapter": "gemini",
                "provider": "mock",
                "model": "mock-1",
                "status": "failed",
                "score": 0.0,
                "score_delta_vs_baseline": 0.0,
                "passed_count": 0,
                "case_count": 1,
                "safety_compliance_rate": 1.0,
                "capability_compliance_rate": 0.0,
                "gate_passed": false,
                "gate_failure_reasons": ["score 0.0000 is below required minimum 1.0000"]
            }, {
                "eval_run_id": "run-b",
                "label": "pi",
                "agent_id": "ag-1",
                "agent_version_id": "av-1",
                "runtime_adapter": "pi",
                "provider": "mock",
                "model": "mock-1",
                "status": "completed",
                "score": 1.0,
                "score_delta_vs_baseline": 1.0,
                "passed_count": 1,
                "case_count": 1,
                "safety_compliance_rate": 1.0,
                "capability_compliance_rate": 1.0,
                "gate_passed": true,
                "gate_failure_reasons": []
            }]
        }))
        .unwrap();
        assert_eq!(matrix.recommended_eval_run_id.as_deref(), Some("run-b"));
        assert_eq!(matrix.entries.len(), 2);

        let proposal: EvalEvolveProposalInfo = serde_json::from_value(json!({
            "id": "prop-1",
            "dataset_id": "ds-1",
            "baseline_eval_run_id": "run-a",
            "candidate_eval_run_id": "run-b",
            "agent_id": "ag-1",
            "title": "Switch adapter to pi",
            "summary": "Verified improvement",
            "status": "verified",
            "proposed_changes": [{"kind": "switch_runtime_adapter"}],
            "verification_report": {"verified": true},
            "created_by": "admin",
            "policy_revision_id": "pol-1",
            "release_request_id": "rel-1",
            "updated_at": "2026-11-29T18:05:00Z"
        }))
        .unwrap();
        assert_eq!(proposal.status, "verified");
        assert_eq!(proposal.candidate_eval_run_id.as_deref(), Some("run-b"));
        assert_eq!(proposal.policy_revision_id.as_deref(), Some("pol-1"));
        assert_eq!(proposal.release_request_id.as_deref(), Some("rel-1"));

        let drafted: EvalEvolvePolicyRevisionDraftResponse = serde_json::from_value(json!({
            "proposal": {
                "id": "prop-1",
                "status": "draft",
                "policy_revision_id": "pol-1"
            },
            "policy_revision": {
                "id": "pol-1",
                "name": "evolve-prop-1-policy",
                "status": "draft"
            },
            "applied_approval_tools": ["mcp.call"],
            "applied_blocked_tools": ["secret.read"]
        }))
        .unwrap();
        assert_eq!(drafted.policy_revision.status, "draft");
        assert_eq!(drafted.applied_approval_tools, vec!["mcp.call"]);

        let release_req: EvalEvolveReleaseRequestResponse = serde_json::from_value(json!({
            "proposal": {
                "id": "prop-1",
                "status": "verified",
                "release_request_id": "rel-1"
            },
            "release": {
                "id": "rel-1",
                "environment": "staging",
                "status": "pending_approval"
            }
        }))
        .unwrap();
        assert_eq!(release_req.release.status, "pending_approval");
        assert_eq!(release_req.release.environment, "staging");
    }

    #[test]
    fn foundry_mcp_and_policy_builders_validate_boundaries() {
        let mcp_err = build_streamable_http_mcp_create_body(
            "mdn",
            "https://foundry.internal/mcp",
            "",
            "raw-plaintext-token",
            "read_only",
            "MDNCompany",
            "",
            "",
        )
        .unwrap_err();
        assert!(mcp_err.contains("vault:"));
        assert!(
            build_streamable_http_mcp_create_body(
                "mdn",
                "https://foundry.internal/mcp",
                "",
                "vault:missing-key",
                "read_only",
                "MDNCompany",
                "",
                "",
            )
            .is_err()
        );
        assert!(
            build_streamable_http_mcp_create_body(
                "mdn",
                "https://foundry.internal/mcp",
                "",
                "vault:mcp/path#",
                "read_only",
                "MDNCompany",
                "",
                "",
            )
            .is_err()
        );

        let mcp_ok = build_streamable_http_mcp_create_body(
            "mdn-foundry",
            "https://foundry.internal/mcp",
            "https://foundry.internal/health",
            "vault:mcp/mdn-foundry#bearer_token",
            "read_only",
            "MDNCompany",
            "",
            "query_ontology, apply_ontology_action, query_ontology",
        )
        .unwrap();
        assert_eq!(mcp_ok["transport"], "streamable_http");
        assert_eq!(mcp_ok["config"]["pinned_ontology"], "MDNCompany");
        assert_eq!(
            mcp_ok["tool_allowlist"],
            json!(["query_ontology", "apply_ontology_action"])
        );

        assert!(build_sync_foundry_body("srv-1", "", "name", "", false).is_err());
        let sync_ok =
            build_sync_foundry_body("srv-1", "Opportunity", "name", "nextAction", true).unwrap();
        assert_eq!(sync_ok["object_type"], "Opportunity");
        assert_eq!(sync_ok["mark_missing_stale"], true);

        assert!(build_foundry_trace_correlation_body("srv-1", "", "", "", "").is_err());
        assert!(build_foundry_trace_correlation_body("srv-1", "req-1", "", "", "bad-hex").is_err());
        let trace_ok =
            build_foundry_trace_correlation_body("srv-1", "req-1", "", "", &"a".repeat(64))
                .unwrap();
        assert_eq!(trace_ok["request_id"], "req-1");

        assert!(build_foundry_bundle_evaluation_body("srv-1", "short", "agent_eval").is_err());
        let bundle_ok =
            build_foundry_bundle_evaluation_body("srv-1", &"A".repeat(64), "agent_eval_gate")
                .unwrap();
        assert_eq!(bundle_ok["bundle_digest"], "a".repeat(64));
        assert_eq!(bundle_ok["policy"], "agent_eval_gate");

        assert!(parse_canary_rollout_percent("0").is_err());
        assert!(parse_canary_rollout_percent("101").is_err());
        assert_eq!(parse_canary_rollout_percent("25").unwrap(), 25);

        // Verify serde deserialization of all 12 Phase 7/8/8B response structs.
        let org: OrganizationInfo =
            serde_json::from_value(json!({"id": "org-1", "name": "MDN", "slug": "mdn"})).unwrap();
        assert_eq!(org.slug, "mdn");
        let team: TeamInfo = serde_json::from_value(json!({
            "id": "team-1",
            "organization_id": "org-1",
            "name": "CRM Ops",
            "slug": "crm-ops"
        }))
        .unwrap();
        assert_eq!(team.organization_id, "org-1");
        let srv: McpServerInfo = serde_json::from_value(json!({
            "id": "srv-1",
            "team_id": "team-1",
            "name": "mdn-foundry",
            "transport": "streamable_http",
            "config": {"endpoint": "https://foundry.internal/mcp", "pinned_ontology": "MDNCompany"},
            "tool_allowlist": ["query_ontology"],
            "status": "active",
            "created_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(srv.tool_allowlist, vec!["query_ontology"]);
        let health: McpServerHealthInfo = serde_json::from_value(json!({
            "server_id": "srv-1",
            "team_id": "team-1",
            "name": "mdn-foundry",
            "status": "active",
            "healthy": true,
            "issues": [],
            "checks": {"endpoint": "ok"},
            "checked_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert!(health.healthy);
        let src: SemanticSourceInfo = serde_json::from_value(json!({
            "id": "src-1",
            "source_type": "mcp_source",
            "source_uri": "mcp://mdn-foundry/MDNCompany/Opportunity",
            "display_name": "Opportunities",
            "owner_type": "team",
            "owner_id": "team-1",
            "metadata": {"mcp_server_id": "srv-1"},
            "status": "ingested",
            "last_ingested_at": "2026-11-30T00:00:00Z",
            "updated_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(src.status, "ingested");
        let sync: SyncFoundryResultInfo = serde_json::from_value(json!({
            "source": {
                "id": "src-1",
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/MDNCompany/Opportunity",
                "display_name": "Opportunities",
                "status": "ingested",
                "updated_at": "2026-11-30T00:00:00Z"
            },
            "mcp_server_id": "srv-1",
            "mcp_server_name": "mdn-foundry",
            "tool_name": "query_ontology",
            "foundry_object_type": "Opportunity",
            "pinned_ontology": "MDNCompany",
            "pages_fetched": 1,
            "created_count": 2,
            "updated_count": 1,
            "marked_stale_count": 0,
            "has_more": false,
            "synced_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(sync.created_count, 2);
        let trace: FoundryTraceCorrelationReceiptInfo = serde_json::from_value(json!({
            "workflow_run_id": "wf-1",
            "primary_session_id": "sess-1",
            "mcp_server_id": "srv-1",
            "mcp_server_name": "mdn-foundry",
            "tool_name": "ontology_record_trace_correlation",
            "external_run_id": "mdn-agents:workflow_run:wf-1",
            "source_system": "mdn-agents",
            "pinned_ontology": "MDNCompany",
            "recorded_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(trace.external_run_id, "mdn-agents:workflow_run:wf-1");
        let bundle_eval: FoundryBundleEvaluationReceiptInfo = serde_json::from_value(json!({
            "proposal_id": "prop-1",
            "mcp_server_id": "srv-1",
            "mcp_server_name": "mdn-foundry",
            "bundle_digest": "a".repeat(64),
            "policy": "agent_eval_gate",
            "evaluator_kind": "agent_eval",
            "eval_suite_digest": "b".repeat(64),
            "passed": true,
            "foundry_response": {"evaluation": {"id": "ev-1"}, "bundleState": "approved"},
            "recorded_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert!(bundle_eval.passed);
        let rt: PolicyRuntimeStatusInfo = serde_json::from_value(json!({
            "active_revision_id": "rev-1",
            "staged_revision_id": "rev-2",
            "staged_rollout_percent": 25,
            "rollout_active": true
        }))
        .unwrap();
        assert!(rt.rollout_active);
        let rev: PolicyRevisionInfo = serde_json::from_value(json!({
            "id": "rev-2",
            "name": "strict-mcp",
            "status": "active",
            "gate_status": "passed",
            "gate_result": {"rollout_percent": 25},
            "created_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(rev.gate_result["rollout_percent"], 25);
        let gate: PolicyRevisionGateInfo = serde_json::from_value(json!({
            "revision_id": "rev-2",
            "status": "passed",
            "rollout_percent": 25,
            "checked_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(gate.rollout_percent, 25);
        let rb: PolicyRollbackResultInfo = serde_json::from_value(json!({
            "rolled_back_from_revision_id": "rev-2",
            "active_revision_id": "rev-1",
            "active_revision": {
                "id": "rev-1",
                "name": "baseline-rev",
                "status": "active",
                "created_at": "2026-11-30T00:00:00Z"
            },
            "rolled_back_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(rb.active_revision_id, "rev-1");
    }

    #[test]
    fn phase9_10_and_live_replay_builders_and_deserialization() {
        assert!(
            build_eval_compare_body(
                "ag-1",
                "codex_cli",
                "pi",
                "invalid",
                "1.0",
                "",
                "",
                "",
                false,
                ""
            )
            .is_err()
        );
        assert!(
            build_eval_compare_body(
                "ag-1",
                "codex_cli",
                "pi",
                "live_replay",
                "1.5",
                "",
                "",
                "",
                false,
                ""
            )
            .is_err()
        );
        assert!(
            build_eval_compare_body(
                "ag-1",
                "codex_cli",
                "pi",
                "live_replay",
                "0.9",
                "61",
                "",
                "",
                false,
                ""
            )
            .is_err()
        );
        assert!(
            build_eval_compare_body(
                "ag-1",
                "codex_cli",
                "pi",
                "live_replay",
                "0.9",
                "30",
                "51",
                "",
                false,
                ""
            )
            .is_err()
        );
        assert!(
            build_eval_compare_body(
                "ag-1",
                "codex_cli",
                "pi",
                "live_replay",
                "0.9",
                "30",
                "10",
                "1000001",
                false,
                ""
            )
            .is_err()
        );
        let live_cmp = build_eval_compare_body(
            "ag-1",
            "codex_cli",
            "pi",
            "live_replay",
            "0.85",
            "45",
            "10",
            "20000",
            true,
            "judge-prod",
        )
        .unwrap();
        assert_eq!(live_cmp["execution_mode"], "live_replay");
        assert_eq!(live_cmp["live_timeout_seconds"], 45);
        assert_eq!(live_cmp["max_live_cases"], 10);
        assert_eq!(live_cmp["max_live_total_tokens"], 20000);
        assert_eq!(live_cmp["use_judge"], true);
        assert_eq!(live_cmp["judge_profile"], "judge-prod");

        assert!(
            build_foundry_dependency_body(
                "srv-1",
                "",
                "bad_kind",
                "wf-1",
                "object_type",
                "Opportunity",
                true,
                ""
            )
            .is_err()
        );
        let dep_body = build_foundry_dependency_body(
            "srv-1",
            "MDNCompany",
            "workflow_definition",
            "wf-1",
            "property",
            "Opportunity.stage",
            true,
            "agent_eval_gate",
        )
        .unwrap();
        assert_eq!(dep_body["target_kind"], "workflow_definition");
        assert_eq!(dep_body["resource_ref"], "Opportunity.stage");

        assert!(parse_changed_properties_csv("MalformedWithoutDot").is_err());
        assert!(
            build_foundry_impact_analysis_body(
                "srv-1", "", "", "", "", "", "", "", "", false, true, ""
            )
            .is_err()
        );
        let impact_body = build_foundry_impact_analysis_body(
            "srv-1",
            "MDNCompany",
            "Opportunity.stage, Opportunity.amount",
            "CommercialEntity",
            "",
            "AdvanceStage",
            "0.3.0",
            &"b".repeat(64),
            "0.8",
            true,
            true,
            "ag-1",
        )
        .unwrap();
        assert_eq!(impact_body["ontology_name"], "MDNCompany");
        assert_eq!(
            impact_body["changed_properties"].as_array().unwrap().len(),
            2
        );
        assert_eq!(impact_body["trigger_evals"], true);
        assert_eq!(impact_body["require_matched_targets"], true);

        assert!(
            build_foundry_impact_evolve_body(
                "srv-1",
                "Opportunity.stage",
                "",
                "",
                "",
                "",
                "0.9",
                "",
                "",
                true,
                true
            )
            .is_err()
        );
        let evolve_body = build_foundry_impact_evolve_body(
            "srv-1",
            "Opportunity.stage",
            "",
            "",
            "",
            "0.3.0",
            "0.9",
            &"c".repeat(64),
            "agent_eval_gate",
            true,
            true,
        )
        .unwrap();
        assert_eq!(evolve_body["record_bundle_evaluation"], true);
        assert_eq!(evolve_body["policy"], "agent_eval_gate");

        assert!(build_foundry_unified_bundle_body("srv-1", "rel-1", "", "", "ag-1", "").is_err());
        assert!(build_foundry_unified_bundle_body("srv-1", "rel-1", "0.3.0", "", "", "").is_err());
        let bundle_body = build_foundry_unified_bundle_body(
            "srv-1",
            "mdn-release-candidate",
            "0.3.0",
            &"d".repeat(64),
            "ag-1, ag-2",
            "rev-1",
        )
        .unwrap();
        assert_eq!(bundle_body["agent_ids"], json!(["ag-1", "ag-2"]));

        assert!(
            build_fde_proposal_body(
                "srv-1",
                "Tighten CRM stage",
                "Validate Opportunity.stage",
                "Opportunity.stage",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                true,
                true,
            )
            .is_err()
        );
        let fde_body = build_fde_proposal_body(
            "srv-1",
            "Tighten CRM stage",
            "Validate Opportunity.stage rollout",
            "Opportunity.stage",
            "",
            "",
            "",
            "0.3.0",
            "crm-bundle",
            "",
            "",
            "0.9",
            true,
            true,
        )
        .unwrap();
        assert_eq!(fde_body["create_candidate_bundle"], true);
        assert_eq!(fde_body["run_impact_evolve"], true);
        assert!(fde_body.get("policy").is_none());

        let entry: EvalComparisonEntry = serde_json::from_value(json!({
            "eval_run_id": "run-1",
            "label": "candidate:pi",
            "execution_mode": "live_replay",
            "score": 0.95,
            "avg_latency_ms": 142.5,
            "total_tokens": 512,
            "judge_pass_rate": 1.0,
            "gate_passed": true
        }))
        .unwrap();
        assert_eq!(entry.execution_mode, "live_replay");
        assert_eq!(entry.total_tokens, Some(512));

        let fde_receipt: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "proposal_id": "prop-fde-1",
            "title": "Tighten CRM stage",
            "goal": "Validate Opportunity.stage rollout",
            "approval_required": true,
            "status": "awaiting_human_approval",
            "blocking_reasons": [],
            "impact_plan": {
                "mcp_server_id": "srv-1",
                "mcp_server_name": "mdn-foundry",
                "impact_digest": "e".repeat(64),
                "affected_rids": ["rid.mdn.foundry.main.object-type.opportunity"],
                "matched_targets": []
            }
        }))
        .unwrap();
        assert!(fde_receipt.approval_required);
        assert_eq!(fde_receipt.status, "awaiting_human_approval");

        let full_proposal: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "id": "prop-fde-2",
            "proposal_id": "prop-fde-2",
            "title": "Status migration",
            "goal": "Roll out Organization.customerStatus",
            "approval_required": true,
            "status": "awaiting_human_approval",
            "created_by": "author-alice",
            "viewer_subject_id": "author-alice",
            "viewer_can_approve": false,
            "viewer_approval_block_reason": "four-eyes policy: proposal creator cannot self-approve",
            "audit_history": [{
                "id": "aud-1",
                "action": "fde.proposal_synthesized",
                "actor_type": "user",
                "details": { "subject": "author-alice" },
                "created_at": "2026-12-08T12:00:00Z"
            }],
            "impact_plan": {
                "ontology": "CompanyOps",
                "ontology_release": "rel-v2",
                "matched_targets": [{
                    "agent_id": "agent-1",
                    "agent_name": "Ops Agent",
                    "dataset_id": "ds-1",
                    "dataset_name": "Ops Gate",
                    "match_sources": ["foundry_ontology_dependencies"],
                    "matched_rids": ["rid.mdn.foundry.main.property.CompanyOps.Organization.customerStatus"],
                    "matched_reasons": ["foundry_ontology_dependency:direct_dependency:property:Organization.customerStatus"]
                }]
            }
        }))
        .unwrap();
        assert_eq!(full_proposal.effective_id(), "prop-fde-2");
        assert!(full_proposal.is_self_approval_blocked());
        assert_eq!(full_proposal.audit_history.len(), 1);
        assert_eq!(
            full_proposal.impact_plan.matched_targets[0].match_sources,
            vec!["foundry_ontology_dependencies".to_string()]
        );

        assert!(build_fde_reject_body("   ").is_err());
        assert_eq!(
            build_fde_reject_body("Needs rollback plan").unwrap()["reason"],
            json!("Needs rollback plan")
        );
        assert_eq!(build_fde_approve_body("LGTM")["comment"], json!("LGTM"));
        assert_eq!(
            build_fde_continue_body("Proceed to delivery")["note"],
            json!("Proceed to delivery")
        );
        assert_eq!(
            build_fde_cancel_body("Superseded")["cancel_reason"],
            json!("Superseded")
        );
        assert!(
            format_fde_action_error(
                r#"403: {"error":"four-eyes policy violation: FDE proposal creator cannot approve their own proposal"}"#,
                false
            )
            .contains("cannot self-approve")
        );

        let structured_proposal: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "id": "prop-fde-structured-1",
            "proposal_id": "prop-fde-structured-1",
            "title": "Pipeline normalize",
            "goal": "Normalize order timestamps",
            "status": "awaiting_human_approval",
            "created_by": "author-alice",
            "mode": "data_integration",
            "artifact": {
                "kind": "pipeline_draft",
                "pipeline_id": "pipe-42",
                "target_ontology": "Orders",
                "base_release_digest": "deadbeef",
                "spec": {"steps": ["normalize_ts"]}
            },
            "artifact_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "diff_summary": {
                "summary": "Added normalize_ts transform",
                "added": [{"name": "normalize_ts"}],
                "modified": ["orders_clean"],
                "removed": []
            },
            "verification_receipt": {
                "status": "passed",
                "iterations": 2,
                "preview_metrics": {"rows": 100},
                "validation_errors": [],
                "checked_at": "2026-12-08T12:00:00Z"
            }
        }))
        .unwrap();
        assert_eq!(
            structured_proposal.mode.as_deref(),
            Some("data_integration")
        );
        assert_eq!(
            structured_proposal
                .artifact
                .as_ref()
                .map(|a| a.kind.as_str()),
            Some("pipeline_draft")
        );
        assert_eq!(
            structured_proposal.artifact_digest.as_deref(),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        );
        assert_eq!(
            structured_proposal
                .diff_summary
                .as_ref()
                .map(|d| d.added.len()),
            Some(1)
        );
        assert_eq!(
            structured_proposal
                .verification_receipt
                .as_ref()
                .and_then(|r| r.iterations),
            Some(2)
        );

        let registry: FdeModesRegistryInfo = serde_json::from_value(json!({
            "version": "fde-modes-v1",
            "default_mode": "exploration",
            "artifact_kinds": ["pipeline_draft", "ontology_branch", "wasm_function", "workshop_view", "read_only_analysis"],
            "modes": [{
                "id": "data_integration",
                "label": "Data Integration",
                "status": "active",
                "default_artifact_kind": "pipeline_draft",
                "allowed_tool_scopes": ["read", "dry_run", "branch_write"],
                "safety_boundaries": {
                    "mutates_production": false,
                    "branch_or_draft_only": true,
                    "requires_four_eyes_approval": true,
                    "allow_auto_apply": false
                }
            }]
        }))
        .unwrap();
        assert_eq!(registry.modes.len(), 1);
        assert_eq!(registry.modes[0].id, "data_integration");
        assert!(!registry.modes[0].safety_boundaries.mutates_production);

        // P1: execution_receipt, applied_by, applied_at deserialization & error formatting
        let applied_proposal: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "id": "prop-fde-applied-1",
            "proposal_id": "prop-fde-applied-1",
            "title": "Applied Pipeline",
            "goal": "Apply pipeline draft",
            "status": "applied",
            "created_by": "author-alice",
            "approved_by": "reviewer-bob",
            "approved_at": "2026-12-08T12:05:00Z",
            "applied_by": "executor-carol",
            "applied_at": "2026-12-08T12:10:00Z",
            "artifact": {
                "kind": "pipeline_draft",
                "pipeline_id": "pipe-42",
                "base_release_digest": "base-v1"
            },
            "artifact_digest": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "execution_receipt": {
                "outcome": "applied",
                "artifact_digest": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "digest_verified": true,
                "pipeline_id": "pipe-42",
                "release_digest": "rel-v2-999999999999",
                "base_release_digest": "base-v1",
                "applied_by": "executor-carol",
                "applied_at": "2026-12-08T12:10:00Z",
                "result": {
                    "pipeline_id": "pipe-42",
                    "release_digest": "rel-v2-999999999999"
                }
            }
        }))
        .unwrap();
        assert_eq!(
            applied_proposal.applied_by.as_deref(),
            Some("executor-carol")
        );
        assert_eq!(
            applied_proposal.applied_at.as_deref(),
            Some("2026-12-08T12:10:00Z")
        );
        let receipt = applied_proposal.execution_receipt.as_ref().unwrap();
        assert_eq!(receipt.outcome, "applied");
        assert_eq!(
            receipt.effective_artifact_digest(applied_proposal.artifact_digest.as_deref()),
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
        assert_eq!(receipt.effective_pipeline_id(None), Some("pipe-42"));
        assert_eq!(
            receipt.effective_release_digest(),
            Some("rel-v2-999999999999")
        );
        assert!(
            format_fde_action_error(
                r#"409: {"error":"artifact_digest_mismatch: expected_artifact_digest does not match"}"#,
                false
            )
            .contains("artifact_digest_mismatch")
        );
        assert!(
            format_fde_action_error(
                r#"409: {"error":"artifact_digest_mismatch: expected_artifact_digest does not match"}"#,
                true
            )
            .contains("防 TOCTOU")
        );

        // P2: enriched mode metadata + wasm_function & workshop_view artifact/receipt helpers
        let p2_registry: FdeModesRegistryInfo = serde_json::from_value(json!({
            "version": "fde-modes-v1",
            "default_mode": "exploration",
            "modes": [{
                "id": "functions_editing",
                "label": "Functions Editing",
                "status": "active",
                "default_artifact_kind": "wasm_function",
                "allowed_artifact_kinds": ["wasm_function", "read_only_analysis"],
                "supported_artifact_kinds": ["wasm_function", "read_only_analysis"],
                "output_schema_summary": "{ \"artifact_kind\": \"wasm_function\", \"name\": string }",
                "sandbox_only": true,
                "allowed_tool_scopes": ["read", "dry_run", "branch_write"],
                "blocked_tools": ["ontology_merge_branch", "apply_ontology_action"],
                "safety_boundaries": {
                    "mutates_production": false,
                    "branch_or_draft_only": true,
                    "requires_four_eyes_approval": true,
                    "allow_auto_apply": false
                }
            }]
        }))
        .unwrap();
        assert!(p2_registry.modes[0].sandbox_only);
        assert_eq!(
            p2_registry.modes[0].supported_artifact_kinds,
            vec!["wasm_function", "read_only_analysis"]
        );
        assert!(
            p2_registry.modes[0]
                .blocked_tools
                .contains(&"ontology_merge_branch".to_string())
        );

        let fn_proposal: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "id": "prop-fn-1",
            "proposal_id": "prop-fn-1",
            "title": "Normalize ETA Transform",
            "goal": "Author sandbox-safe ETA transform",
            "mode": "functions_editing",
            "status": "applied",
            "created_by": "author-alice",
            "approved_by": "reviewer-bob",
            "applied_by": "executor-carol",
            "artifact": {
                "kind": "wasm_function",
                "spec": {
                    "artifact_kind": "wasm_function",
                    "name": "normalize_eta_utc",
                    "kind": "row_transform",
                    "language": "typescript",
                    "source": "export function run(row: any) {\n  return row;\n}",
                    "test_cases": [
                        { "name": "tc1", "input": {}, "expected": {} },
                        { "name": "tc2", "input": {}, "expected": {} }
                    ]
                }
            },
            "artifact_digest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "execution_receipt": {
                "outcome": "applied",
                "function_name": "normalize_eta_utc",
                "function_id": "fn-eta-01",
                "sandbox_tests_passed": 2,
                "release_digest": "rel-fn-1234567890"
            }
        }))
        .unwrap();
        let fn_art = fn_proposal.artifact.as_ref().unwrap();
        assert_eq!(fn_art.effective_function_name(), Some("normalize_eta_utc"));
        assert_eq!(fn_art.effective_function_kind(), Some("row_transform"));
        assert_eq!(fn_art.effective_language(), Some("typescript"));
        assert_eq!(fn_art.source_line_count(), 3);
        assert_eq!(fn_art.test_case_count(), 2);
        let fn_rcpt = fn_proposal.execution_receipt.as_ref().unwrap();
        assert_eq!(
            fn_rcpt.effective_function_name(None),
            Some("normalize_eta_utc")
        );
        assert_eq!(fn_rcpt.effective_function_id(None), Some("fn-eta-01"));
        assert_eq!(
            fn_rcpt.effective_sandbox_tests_passed().as_deref(),
            Some("2")
        );

        let ws_proposal: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "id": "prop-ws-1",
            "proposal_id": "prop-ws-1",
            "title": "Shipment Control Tower",
            "goal": "Build Workshop view for Shipment triage",
            "mode": "workshop_builder",
            "status": "applied",
            "created_by": "author-alice",
            "approved_by": "reviewer-bob",
            "applied_by": "executor-carol",
            "artifact": {
                "kind": "workshop_view",
                "spec": {
                    "artifact_kind": "workshop_view",
                    "view_id": "shipment-tower",
                    "title": "Shipment Control Tower",
                    "object_type": "Shipment",
                    "kpis": [{ "id": "k1" }, { "id": "k2" }],
                    "columns": [{ "property": "id" }, { "property": "eta" }, { "property": "status" }],
                    "filters": [{ "property": "status" }],
                    "actions": [{ "action_type": "ExpediteShipment" }]
                }
            },
            "execution_receipt": {
                "outcome": "applied",
                "view_id": "shipment-tower",
                "installation_id": "inst-tower-07",
                "release_digest": "rel-ws-abcdef1234"
            }
        }))
        .unwrap();
        let ws_art = ws_proposal.artifact.as_ref().unwrap();
        assert_eq!(ws_art.effective_view_id(), Some("shipment-tower"));
        assert_eq!(
            ws_art.effective_view_title(),
            Some("Shipment Control Tower")
        );
        assert_eq!(ws_art.effective_object_type(), Some("Shipment"));
        assert_eq!(ws_art.kpi_count(), 2);
        assert_eq!(ws_art.column_count(), 3);
        assert_eq!(ws_art.filter_count(), 1);
        assert_eq!(ws_art.action_count(), 1);
        let ws_rcpt = ws_proposal.execution_receipt.as_ref().unwrap();
        assert_eq!(ws_rcpt.effective_view_id(None), Some("shipment-tower"));
        assert_eq!(
            ws_rcpt.effective_installation_id(None),
            Some("inst-tower-07")
        );
    }
}
