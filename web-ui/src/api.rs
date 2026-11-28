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
    pub in_flight: bool,
}

impl<T: Default> Default for ApiState<T> {
    fn default() -> Self {
        Self {
            data: T::default(),
            status: LoadStatus::Idle,
            error: None,
            updated_at_ms: 0.0,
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
}
