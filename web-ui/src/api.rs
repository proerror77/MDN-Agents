use gloo_net::http::Request;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const ADMIN_TOKEN_KEY: &str = "mandoforge.adminToken";

pub const DEFAULT_SEMANTIC_DOMAIN_SCOPE: &str = "commerce";
pub const DEFAULT_SEMANTIC_WORKFLOW_SCOPE: &str = "operations";
pub const DEFAULT_DEPLOYMENT_TARGET: &str = "production";
pub const SEMANTIC_DOMAIN_SCOPE_KEY: &str = "mandoforge.semantic.domainScope";
pub const SEMANTIC_WORKFLOW_SCOPE_KEY: &str = "mandoforge.semantic.workflowScope";
pub const DEPLOYMENT_TARGET_KEY: &str = "mandoforge.deployment.target";

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Agent {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub agent_role: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub workflow_pack_ids: Vec<String>,
    #[serde(default)]
    pub release_state: String,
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
                    .is_some_and(|actual| actual.eq_ignore_ascii_case(expected))
            })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct Session {
    pub id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub environment_id: Option<String>,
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
pub struct EvalRunInfo {
    pub id: String,
    #[serde(default)]
    pub dataset_id: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_version_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub details: Value,
    #[serde(default)]
    pub created_at: String,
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
    pub runtime_adapter: Option<String>,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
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
    pub safety_compliance_rate: f64,
    #[serde(default)]
    pub capability_compliance_rate: f64,
    #[serde(default)]
    pub gate_passed: bool,
    #[serde(default)]
    pub gate_failure_reasons: Vec<String>,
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
    pub pinned_ontology: Option<String>,
    #[serde(default)]
    pub pinned_organization_id: Option<String>,
    #[serde(default)]
    pub foundry_response: Value,
    #[serde(default)]
    pub recorded_at: String,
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
        return Err(format!("{status}: {body}"));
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
            "external_run_id": "mandoforge:workflow_run:wf-1",
            "source_system": "mandoforge",
            "pinned_ontology": "MDNCompany",
            "recorded_at": "2026-11-30T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(trace.external_run_id, "mandoforge:workflow_run:wf-1");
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
}
