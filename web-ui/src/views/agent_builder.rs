use std::collections::BTreeSet;

use serde_json::{Map, Value, json};
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

use crate::agent_manager_model::{
    AGENT_VERSIONS_ROUTE, SESSION_CONTEXT_PACKET_ROUTE, SESSION_CONTEXT_PACKETS_ROUTE,
    SESSION_EVENTS_ROUTE, SESSION_MESSAGES_ROUTE, SESSION_RUN_ROUTE, SESSION_TOOL_CALLS_ROUTE,
    SESSIONS_ROUTE, SessionEventInfo, build_session_message_body, session_pending_approvals,
};
use crate::api::{
    Agent, AgentRuntimeProfileInfo, AgentVersionInfo, ContextPacket, EvalDatasetInfo, EvalRunInfo,
    McpServerInfo, OrganizationInfo, Session, TeamInfo, ToolDescriptorInfo, api_get, api_post,
    parse_tool_allowlist_csv,
};
use crate::components::{ApprovalRows, JsonPreview, KeyMetrics, Panel, StatusLogo};
use crate::state::{ConsoleData, UiLang, View};
use crate::{label_or, short_id, status_tone};

const AGENTS_ROUTE: &str = "/api/agents";
const RUNTIME_PROFILES_ROUTE: &str = "/api/agent-runtime-profiles";
const TOOLS_ROUTE: &str = "/api/tools";
const ORGANIZATIONS_ROUTE: &str = "/api/organizations";
const ORG_TEAMS_ROUTE: &str = "/api/organizations/{id}/teams";
const TEAM_MCP_SERVERS_ROUTE: &str = "/api/teams/{id}/mcp-servers";
const EVAL_DATASETS_ROUTE: &str = "/api/eval/datasets";
const EVAL_DATASET_RUNS_ROUTE: &str = "/api/eval/datasets/{id}/runs";

const NATIVE_CONNECTOR_TOOL: &str = "native.connector.call";

/// A new agent runs these built-in tools only after approval.
const DEFAULT_APPROVAL_POLICY: &str = r#"{
  "approval_required": [
    "agent_cli.exec",
    "codex.exec",
    "native.connector.call",
    "shell.exec"
  ]
}"#;

const SESSION_INTERACTION_EXAMPLE: &str = r#"{
  "states": ["waiting", "review"],
  "initial_state": "waiting",
  "context_types": { "note": { "type": "object", "properties": { "text": { "type": "string" } } } },
  "events": { "order.review": { "from": ["waiting"], "to": "review", "context_type": "note" } }
}"#;

// Settings that earlier versions of this page and of the SDKs wrote. The server never read them and
// now refuses them.
const UNUSED_RUNTIME_KEYS: [&str; 5] = [
    "context_items",
    "context_variables",
    "effects",
    "input_schema",
    "inputs_schema",
];
const UNUSED_POLICY_KEYS: [&str; 4] = [
    "max_auto_approve_risk",
    "require_approval_for_external_writes",
    "require_approval_for_high_risk",
    "require_four_eyes",
];

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BuilderDraft {
    pub(crate) name: String,
    /// Empty if the agent has no team.
    pub(crate) team_id: String,
    pub(crate) kind: String,
    pub(crate) agent_role: String,
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) release_state: String,
    pub(crate) runtime_profile_id: String,
    pub(crate) system_prompt: String,
    pub(crate) session_interaction_json: String,
    pub(crate) domain_scope: String,
    pub(crate) workflow_scope: String,
    pub(crate) lane_scope: String,
    pub(crate) share_policy: String,
    pub(crate) memory_scope: String,
    pub(crate) tools: Vec<String>,
    pub(crate) custom_tools_csv: String,
    pub(crate) mcp_server_ids_csv: String,
    pub(crate) skill_ids_csv: String,
    pub(crate) workflow_pack_ids: Vec<String>,
    pub(crate) custom_pack_ids_csv: String,
    pub(crate) approval_policy_json: String,
    pub(crate) extra_runtime_config: Map<String, Value>,
    pub(crate) remote_computer_profile: Value,
    pub(crate) extra_semantic_scopes: Map<String, Value>,
}

impl Default for BuilderDraft {
    fn default() -> Self {
        Self {
            name: String::new(),
            team_id: String::new(),
            kind: "managed".to_string(),
            agent_role: "specialist".to_string(),
            provider: "deepseek".to_string(),
            model: "deepseek-chat".to_string(),
            release_state: "draft".to_string(),
            runtime_profile_id: String::new(),
            system_prompt: "You are a governed enterprise agent. Ground every recommendation in verified Ontology/semantic context and request human approval before external writes.".to_string(),
            session_interaction_json: String::new(),
            domain_scope: "commerce".to_string(),
            workflow_scope: "operations".to_string(),
            lane_scope: String::new(),
            share_policy: "tenant_scoped".to_string(),
            memory_scope: "session_and_semantic".to_string(),
            tools: vec!["semantic_object.search".to_string(), "semantic_object.fetch".to_string()],
            custom_tools_csv: String::new(),
            mcp_server_ids_csv: String::new(),
            skill_ids_csv: String::new(),
            workflow_pack_ids: Vec::new(),
            custom_pack_ids_csv: String::new(),
            approval_policy_json: DEFAULT_APPROVAL_POLICY.to_string(),
            extra_runtime_config: Map::new(),
            remote_computer_profile: json!({}),
            extra_semantic_scopes: Map::new(),
        }
    }
}

impl BuilderDraft {
    pub(crate) fn from_agent(agent: &Agent, latest_version: Option<&AgentVersionInfo>) -> Self {
        let scopes = latest_version
            .map(|v| &v.semantic_scopes)
            .unwrap_or(&agent.semantic_scopes);
        let mut extra_runtime_config = latest_version
            .and_then(|v| v.runtime_config.as_object())
            .cloned()
            .unwrap_or_default();
        for key in UNUSED_RUNTIME_KEYS {
            extra_runtime_config.remove(key);
        }
        let session_interaction_json = extra_runtime_config
            .remove("session_interaction")
            .map(|declaration| pretty_json(&declaration))
            .unwrap_or_default();

        let mut approval_policy = latest_version
            .map(|v| &v.approval_policy)
            .unwrap_or(&agent.tool_policy)
            .as_object()
            .cloned()
            .unwrap_or_default();
        for key in UNUSED_POLICY_KEYS {
            approval_policy.remove(key);
        }
        let named_tools = approval_policy.remove("approval_required_tools");
        let approval_policy_json = pretty_json(&Value::Object(approval_policy));
        let named_tools = named_tools
            .iter()
            .filter_map(Value::as_array)
            .flatten()
            .filter_map(|tool| tool.as_str().map(ToString::to_string))
            .collect::<Vec<_>>();
        let approval_policy_json = if named_tools.is_empty() {
            approval_policy_json
        } else {
            set_requires_approval(&approval_policy_json, &named_tools, true)
                .unwrap_or(approval_policy_json)
        };

        let tools = latest_version
            .map(|v| &v.tools)
            .unwrap_or(&agent.tools)
            .iter()
            .map(|tool| {
                match tool.as_str() {
                    "semantic.object.search" => "semantic_object.search",
                    "semantic.object.fetch" => "semantic_object.fetch",
                    name => name,
                }
                .to_string()
            })
            .collect();
        let mcp_ids = latest_version
            .map(|v| v.mcp_server_ids.clone())
            .unwrap_or_else(|| agent.mcp_server_ids.clone());
        let skill_ids = latest_version
            .map(|v| v.skill_ids.clone())
            .unwrap_or_else(|| agent.skill_ids.clone());
        let pack_ids = latest_version
            .map(|v| v.workflow_pack_ids.clone())
            .unwrap_or_else(|| agent.workflow_pack_ids.clone());
        let remote_computer_profile = latest_version
            .map(|v| v.remote_computer_profile.clone())
            .filter(|v| !v.is_null())
            .or_else(|| {
                (!agent.remote_computer_profile.is_null())
                    .then(|| agent.remote_computer_profile.clone())
            })
            .unwrap_or_else(|| json!({}));
        let mut extra_semantic_scopes = scopes.as_object().cloned().unwrap_or_default();
        for key in [
            "domain_scope",
            "workflow_scope",
            "lane_scope",
            "share_policy",
            "memory_scope",
            "semantic_source_ids",
        ] {
            extra_semantic_scopes.remove(key);
        }

        Self {
            name: agent.name.clone(),
            team_id: agent.team_id.clone().unwrap_or_default(),
            kind: label_or(&agent.kind, "managed").to_string(),
            agent_role: label_or(&agent.agent_role, "specialist").to_string(),
            provider: latest_version
                .map(|v| v.provider.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| label_or(&agent.provider, "deepseek").to_string()),
            model: latest_version
                .map(|v| v.model.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| label_or(&agent.model, "deepseek-chat").to_string()),
            release_state: label_or(&agent.release_state, "draft").to_string(),
            runtime_profile_id: latest_version
                .and_then(|v| v.runtime_profile_id.clone())
                .or_else(|| agent.runtime_profile_id.clone())
                .unwrap_or_default(),
            system_prompt: latest_version
                .map(|v| v.system_prompt.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| agent.system_prompt.clone()),
            session_interaction_json,
            domain_scope: scopes["domain_scope"].as_str().unwrap_or("").to_string(),
            workflow_scope: scopes["workflow_scope"].as_str().unwrap_or("").to_string(),
            lane_scope: scopes["lane_scope"].as_str().unwrap_or("").to_string(),
            share_policy: scopes["share_policy"].as_str().unwrap_or("").to_string(),
            memory_scope: scopes["memory_scope"].as_str().unwrap_or("").to_string(),
            tools,
            custom_tools_csv: String::new(),
            mcp_server_ids_csv: mcp_ids.join(", "),
            skill_ids_csv: skill_ids.join(", "),
            workflow_pack_ids: pack_ids,
            custom_pack_ids_csv: String::new(),
            approval_policy_json,
            extra_runtime_config,
            remote_computer_profile,
            extra_semantic_scopes,
        }
    }
}

pub(crate) fn is_uuid_like(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, b) in bytes.iter().enumerate() {
        if matches!(idx, 8 | 13 | 18 | 23) {
            if *b != b'-' {
                return false;
            }
        } else if !b.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn parse_json_object(field: &str, raw: &str) -> Result<Map<String, Value>, String> {
    if raw.trim().is_empty() {
        return Ok(Map::new());
    }
    match serde_json::from_str(raw) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(_) => Err(format!("{field} must be a JSON object.")),
        Err(error) => Err(format!("Invalid {field} JSON: {error}")),
    }
}

/// Names the settings in this version that never had an effect.
pub(crate) fn never_used_notice(version: &AgentVersionInfo) -> Option<String> {
    let unused = UNUSED_RUNTIME_KEYS
        .into_iter()
        .filter(|key| version.runtime_config.get(key).is_some())
        .chain(
            UNUSED_POLICY_KEYS
                .into_iter()
                .chain(["approval_required_tools"])
                .filter(|key| version.approval_policy.get(key).is_some()),
        )
        .collect::<Vec<_>>();
    (!unused.is_empty()).then(|| {
        format!(
            "Version {} has settings that never had an effect: {}. The draft does not contain them. Check the approval rules before you publish.",
            version.version,
            unused.join(", ")
        )
    })
}

/// Built-in tools that run commands. The external-write switch covers the native connector. A rule
/// for `mcp.call` would also stop every read, so rules name the MCP tool itself.
fn high_risk_tools(catalog: &[ToolDescriptorInfo]) -> Vec<String> {
    catalog
        .iter()
        .filter(|tool| matches!(tool.risk.as_str(), "high" | "critical"))
        .map(|tool| tool.name.clone())
        .filter(|name| !matches!(name.as_str(), "mcp.call" | NATIVE_CONNECTOR_TOOL))
        .collect()
}

/// The MCP servers that the agent can use: the bound ones, or every server of its team.
fn usable_servers<'a>(
    draft: &BuilderDraft,
    servers: &'a [McpServerInfo],
) -> impl Iterator<Item = &'a McpServerInfo> {
    let bound_ids = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv);
    let team_id = draft.team_id.clone();
    servers.iter().filter(move |server| {
        if bound_ids.is_empty() {
            !team_id.is_empty() && server.team_id == team_id
        } else {
            bound_ids.contains(&server.id)
        }
    })
}

/// The native connector and every MCP tool that the agent can use to change data.
fn external_write_tools(draft: &BuilderDraft, servers: &[McpServerInfo]) -> Vec<String> {
    usable_servers(draft, servers)
        .flat_map(|server| server.write_tools.iter().cloned())
        .chain([NATIVE_CONNECTOR_TOOL.to_string()])
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// A rule is a tool name or an object with `tool` and `risk`.
fn rule_tool(rule: &Value) -> Option<&str> {
    rule.as_str().or_else(|| rule.get("tool")?.as_str())
}

pub(crate) fn requires_approval(policy_json: &str, tools: &[String]) -> bool {
    let policy = parse_json_object("approval_policy", policy_json).unwrap_or_default();
    let rules = policy.get("approval_required").and_then(Value::as_array);
    tools.iter().all(|tool| {
        rules.is_some_and(|rules| rules.iter().any(|rule| rule_tool(rule) == Some(tool)))
    })
}

/// Adds or removes the approval rule of each tool. Other rules do not change.
pub(crate) fn set_requires_approval(
    policy_json: &str,
    tools: &[String],
    required: bool,
) -> Result<String, String> {
    let mut policy = parse_json_object("approval_policy", policy_json)?;
    let mut rules = match policy.remove("approval_required") {
        Some(Value::Array(rules)) => rules,
        Some(_) => {
            return Err("approval_policy.approval_required must be a JSON array.".to_string());
        }
        None => Vec::new(),
    };
    let count = rules.len();
    if required {
        for tool in tools {
            if !rules.iter().any(|rule| rule_tool(rule) == Some(tool)) {
                rules.push(json!(tool));
            }
        }
    } else {
        rules.retain(|rule| !tools.iter().any(|tool| rule_tool(rule) == Some(tool)));
    }
    if rules.len() == count {
        return Ok(policy_json.to_string());
    }
    policy.insert("approval_required".to_string(), Value::Array(rules));
    Ok(pretty_json(&Value::Object(policy)))
}

/// Binds or unbinds an MCP server. The server refuses policy entries for tools that the agent cannot
/// use. If external writes need approval, this page writes the rules for the write tools itself.
/// The author must remove every other entry first.
pub(crate) fn toggle_mcp_server(
    draft: &BuilderDraft,
    servers: &[McpServerInfo],
    server_id: &str,
) -> Result<BuilderDraft, String> {
    let mut next = draft.clone();
    let mut ids = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv);
    match ids.iter().position(|id| id == server_id) {
        Some(position) => {
            ids.remove(position);
        }
        None => ids.push(server_id.to_string()),
    }
    next.mcp_server_ids_csv = ids.join(", ");

    let mcp_tools = |draft: &BuilderDraft| {
        usable_servers(draft, servers)
            .flat_map(|server| server.tool_allowlist.iter().cloned())
            .collect::<BTreeSet<_>>()
    };
    let gone = &mcp_tools(draft) - &mcp_tools(&next);
    let write_tools = external_write_tools(draft, servers);
    let writes_need_approval = requires_approval(&draft.approval_policy_json, &write_tools);
    let policy = parse_json_object("approval_policy", &draft.approval_policy_json)?;
    let mut entries = Vec::new();
    for key in ["allowed_tools", "approval_required", "blocked_tools"] {
        for rule in policy
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(tool) = rule_tool(rule).filter(|tool| gone.contains(*tool)) else {
                continue;
            };
            let written_by_page = key == "approval_required"
                && writes_need_approval
                && rule.is_string()
                && write_tools.iter().any(|name| name == tool);
            if !written_by_page {
                entries.push(format!("{key}: {tool}"));
            }
        }
    }
    if !entries.is_empty() {
        return Err(format!(
            "The agent would lose tools that its approval policy names. Remove these entries first: {}.",
            entries.join(", ")
        ));
    }

    next.tools.retain(|tool| !gone.contains(tool));
    next.approval_policy_json = set_requires_approval(
        &draft.approval_policy_json,
        &gone.into_iter().collect::<Vec<_>>(),
        false,
    )?;
    if writes_need_approval {
        next.approval_policy_json = set_requires_approval(
            &next.approval_policy_json,
            &external_write_tools(&next, servers),
            true,
        )?;
    }
    Ok(next)
}

struct SharedAgentComponents {
    tools: Vec<String>,
    mcp_server_ids: Vec<String>,
    skill_ids: Vec<String>,
    workflow_pack_ids: Vec<String>,
    runtime_config: Value,
    approval_policy: Value,
    semantic_scopes: Value,
}

fn build_shared_agent_components(draft: &BuilderDraft) -> Result<SharedAgentComponents, String> {
    if draft.provider.trim().is_empty() {
        return Err("Provider is required.".to_string());
    }
    if draft.model.trim().is_empty() {
        return Err("Model is required.".to_string());
    }
    if !draft.runtime_profile_id.trim().is_empty() && !is_uuid_like(draft.runtime_profile_id.trim())
    {
        return Err("runtime_profile_id must be a valid UUID.".to_string());
    }

    let approval_policy = parse_json_object("approval_policy", &draft.approval_policy_json)?;
    let mut runtime_config = draft.extra_runtime_config.clone();
    if !draft.session_interaction_json.trim().is_empty() {
        let declaration =
            parse_json_object("session_interaction", &draft.session_interaction_json)?;
        runtime_config.insert(
            "session_interaction".to_string(),
            Value::Object(declaration),
        );
    }

    let mut scopes = draft.extra_semantic_scopes.clone();
    for (key, value) in [
        ("domain_scope", &draft.domain_scope),
        ("workflow_scope", &draft.workflow_scope),
        ("lane_scope", &draft.lane_scope),
        ("share_policy", &draft.share_policy),
        ("memory_scope", &draft.memory_scope),
    ] {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            scopes.insert(key.to_string(), json!(trimmed));
        }
    }

    let mut tool_set = BTreeSet::new();
    for t in &draft.tools {
        if !t.trim().is_empty() {
            tool_set.insert(t.trim().to_string());
        }
    }
    for t in parse_tool_allowlist_csv(&draft.custom_tools_csv) {
        tool_set.insert(t);
    }
    let tools = tool_set.into_iter().collect::<Vec<_>>();

    let mcp_server_ids = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv);
    for id in &mcp_server_ids {
        if !is_uuid_like(id) {
            return Err(format!("Invalid MCP server UUID '{id}'."));
        }
    }

    let skill_ids = parse_tool_allowlist_csv(&draft.skill_ids_csv);

    let mut pack_set = BTreeSet::new();
    for p in &draft.workflow_pack_ids {
        if !p.trim().is_empty() {
            pack_set.insert(p.trim().to_string());
        }
    }
    for p in parse_tool_allowlist_csv(&draft.custom_pack_ids_csv) {
        pack_set.insert(p);
    }
    let workflow_pack_ids = pack_set.into_iter().collect::<Vec<_>>();

    Ok(SharedAgentComponents {
        tools,
        mcp_server_ids,
        skill_ids,
        workflow_pack_ids,
        runtime_config: Value::Object(runtime_config),
        approval_policy: Value::Object(approval_policy),
        semantic_scopes: Value::Object(scopes),
    })
}

pub(crate) fn build_create_agent_body(draft: &BuilderDraft) -> Result<Value, String> {
    if draft.name.trim().is_empty() {
        return Err("Agent name is required.".to_string());
    }
    let parts = build_shared_agent_components(draft)?;
    let mut body = json!({
        "name": draft.name.trim(),
        "kind": label_or(&draft.kind, "managed"),
        "agent_role": label_or(&draft.agent_role, "specialist"),
        "provider": draft.provider.trim(),
        "model": draft.model.trim(),
        "system_prompt": draft.system_prompt,
        "runtime_config": parts.runtime_config,
        "tools": parts.tools,
        "tool_policy": parts.approval_policy,
        "mcp_server_ids": parts.mcp_server_ids,
        "skill_ids": parts.skill_ids,
        "workflow_pack_ids": parts.workflow_pack_ids,
        "remote_computer_profile": if draft.remote_computer_profile.is_object() {
            draft.remote_computer_profile.clone()
        } else {
            json!({})
        },
        "semantic_scopes": parts.semantic_scopes,
        "release_state": label_or(&draft.release_state, "draft"),
    });
    if !draft.runtime_profile_id.trim().is_empty() {
        body["runtime_profile_id"] = json!(draft.runtime_profile_id.trim());
    }
    Ok(body)
}

pub(crate) fn build_create_agent_version_body(draft: &BuilderDraft) -> Result<Value, String> {
    let parts = build_shared_agent_components(draft)?;
    let mut body = json!({
        "provider": draft.provider.trim(),
        "model": draft.model.trim(),
        "system_prompt": draft.system_prompt,
        "tools": parts.tools,
        "runtime_config": parts.runtime_config,
        "approval_policy": parts.approval_policy,
        "mcp_server_ids": parts.mcp_server_ids,
        "skill_ids": parts.skill_ids,
        "workflow_pack_ids": parts.workflow_pack_ids,
        "remote_computer_profile": if draft.remote_computer_profile.is_object() {
            draft.remote_computer_profile.clone()
        } else {
            json!({})
        },
        "semantic_scopes": parts.semantic_scopes,
    });
    if !draft.runtime_profile_id.trim().is_empty() {
        body["runtime_profile_id"] = json!(draft.runtime_profile_id.trim());
    }
    Ok(body)
}

pub(crate) fn build_quick_eval_run_body(
    agent_id: &str,
    agent_version_id: Option<&str>,
    execution_mode: &str,
    trials_raw: &str,
) -> Result<Value, String> {
    let agent_id = agent_id.trim();
    if agent_id.is_empty() {
        return Err("Select or create an agent before running quick eval.".to_string());
    }
    let mode = match execution_mode.trim() {
        "" | "trajectory_replay" => "trajectory_replay",
        "live_replay" => "live_replay",
        other => {
            return Err(format!(
                "Unsupported quick-eval execution_mode '{other}' (use AIP Evals for foundry_trial with target_ref)."
            ));
        }
    };
    let trials = if trials_raw.trim().is_empty() {
        1_i32
    } else {
        let parsed = trials_raw
            .trim()
            .parse::<i32>()
            .map_err(|_| "trials_per_case must be an integer between 1 and 10.".to_string())?;
        if !(1..=10).contains(&parsed) {
            return Err("trials_per_case must be between 1 and 10.".to_string());
        }
        parsed
    };
    let mut body = json!({
        "agent_id": agent_id,
        "target_kind": "agent_version",
        "execution_mode": mode,
        "trials_per_case": trials,
        "label": format!("builder-quick:{mode}"),
    });
    if let Some(version_id) = agent_version_id.map(str::trim).filter(|s| !s.is_empty()) {
        body["agent_version_id"] = json!(version_id);
    }
    Ok(body)
}

pub(crate) fn eval_run_pass_summary(run: &EvalRunInfo) -> (usize, usize, Vec<String>) {
    let cases = run
        .details
        .get("cases")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let total = run
        .details
        .get("case_count")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(cases.len());
    let passed = run
        .details
        .get("passed_count")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or_else(|| {
            cases
                .iter()
                .filter(|c| c["passed"].as_bool() == Some(true))
                .count()
        });
    let failures = cases
        .iter()
        .filter(|c| c["passed"].as_bool() != Some(true))
        .take(5)
        .map(|c| {
            let cid = c["case_id"]
                .as_str()
                .map(short_id)
                .unwrap_or_else(|| "case".to_string());
            let msg = c["message"]
                .as_str()
                .or_else(|| c["blocked_reason"].as_str())
                .unwrap_or("failed");
            format!("{cid}: {msg}")
        })
        .collect::<Vec<_>>();
    (passed, total, failures)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RightPaneTab {
    Sandbox,
    QuickEval,
}

#[derive(Properties, Clone, PartialEq)]
pub(crate) struct AgentBuilderProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) on_approve_approval: Callback<String>,
    pub(crate) on_reject_approval: Callback<String>,
    pub(crate) on_status: Callback<String>,
}

#[component]
pub(crate) fn AgentBuilderView(props: &AgentBuilderProps) -> Html {
    let lang = props.lang;
    let data = &props.data;

    let selected_agent_id = use_state(String::new);
    let selected_version_id = use_state(String::new);
    let draft = use_state(BuilderDraft::default);
    let versions = use_state(Vec::<AgentVersionInfo>::new);
    let versions_notice = use_state(String::new);
    let save_busy = use_state(|| false);
    let save_notice = use_state(String::new);
    let right_tab = use_state(|| RightPaneTab::Sandbox);

    // Catalog resources fetched on demand
    let runtime_profiles = use_state(Vec::<AgentRuntimeProfileInfo>::new);
    let tools_catalog = use_state(Vec::<ToolDescriptorInfo>::new);
    let organizations = use_state(Vec::<OrganizationInfo>::new);
    let selected_org_id = use_state(String::new);
    let teams = use_state(Vec::<TeamInfo>::new);
    let selected_team_id = use_state(String::new);
    let mcp_servers = use_state(Vec::<McpServerInfo>::new);
    let mcp_servers_team_id = use_state(String::new);

    // Preview sandbox state
    let preview_session_id = use_state(String::new);
    let preview_environment = use_state(String::new);
    let preview_message = use_state(String::new);
    let preview_busy = use_state(|| false);
    let preview_notice = use_state(String::new);
    let preview_events = use_state(Vec::<SessionEventInfo>::new);
    let preview_packets = use_state(Vec::<Value>::new);
    let preview_tool_calls = use_state(Vec::<Value>::new);
    let preview_refresh = use_state(|| 0_u32);

    // Embedded AIP Evals sidebar state
    let eval_datasets = use_state(Vec::<EvalDatasetInfo>::new);
    let selected_dataset_id = use_state(String::new);
    let eval_mode = use_state(|| "trajectory_replay".to_string());
    let eval_trials = use_state(|| "1".to_string());
    let eval_runs = use_state(Vec::<EvalRunInfo>::new);
    let eval_busy = use_state(|| false);
    let eval_notice = use_state(String::new);
    let eval_refresh = use_state(|| 0_u32);

    let read_error = use_state(String::new);

    // Initial catalog load (cancelled on unmount, surfaces errors)
    {
        let runtime_profiles = runtime_profiles.clone();
        let tools_catalog = tools_catalog.clone();
        let organizations = organizations.clone();
        let eval_datasets = eval_datasets.clone();
        let read_error = read_error.clone();
        use_effect_with((), move |_| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            let active_task = active.clone();
            spawn_local(async move {
                let mut errs = Vec::new();
                match api_get::<Vec<AgentRuntimeProfileInfo>>(RUNTIME_PROFILES_ROUTE).await {
                    Ok(list) if active_task.get() => runtime_profiles.set(list),
                    Err(error) if active_task.get() => {
                        errs.push(format!("Runtime profiles: {error}"))
                    }
                    _ => {}
                }
                match api_get::<Vec<ToolDescriptorInfo>>(TOOLS_ROUTE).await {
                    Ok(list) if active_task.get() => tools_catalog.set(list),
                    Err(error) if active_task.get() => errs.push(format!("Tools: {error}")),
                    _ => {}
                }
                match api_get::<Vec<OrganizationInfo>>(ORGANIZATIONS_ROUTE).await {
                    Ok(list) if active_task.get() => organizations.set(list),
                    Err(error) if active_task.get() => errs.push(format!("Organizations: {error}")),
                    _ => {}
                }
                match api_get::<Vec<EvalDatasetInfo>>(EVAL_DATASETS_ROUTE).await {
                    Ok(list) if active_task.get() => eval_datasets.set(list),
                    Err(error) if active_task.get() => errs.push(format!("Eval datasets: {error}")),
                    _ => {}
                }
                if active_task.get() && !errs.is_empty() {
                    read_error.set(errs.join(" | "));
                }
            });
            move || active.set(false)
        });
    }

    // Load teams when org selected (cancelled on org change, clears stale teams on switch/error)
    {
        let org_id = (*selected_org_id).clone();
        let teams = teams.clone();
        let selected_team_id = selected_team_id.clone();
        let mcp_servers = mcp_servers.clone();
        let read_error = read_error.clone();
        use_effect_with(org_id, move |org_id| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            teams.set(Vec::new());
            selected_team_id.set(String::new());
            mcp_servers.set(Vec::new());
            if !org_id.is_empty() {
                let path = ORG_TEAMS_ROUTE.replace("{id}", org_id);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<Vec<TeamInfo>>(&path).await {
                        Ok(list) if active_task.get() => {
                            if let Some(first) = list.first() {
                                selected_team_id.set(first.id.clone());
                            }
                            read_error.set(String::new());
                            teams.set(list);
                        }
                        Err(error) if active_task.get() => {
                            teams.set(Vec::new());
                            selected_team_id.set(String::new());
                            mcp_servers.set(Vec::new());
                            read_error.set(format!("Teams readback failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    // Load MCP servers when team selected (cancelled on team change, clears stale MCP servers)
    {
        let team_id = (*selected_team_id).clone();
        let mcp_servers = mcp_servers.clone();
        let mcp_servers_team_id = mcp_servers_team_id.clone();
        let read_error = read_error.clone();
        use_effect_with(team_id, move |team_id| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            mcp_servers.set(Vec::new());
            mcp_servers_team_id.set(String::new());
            if !team_id.is_empty() {
                let path = TEAM_MCP_SERVERS_ROUTE.replace("{id}", team_id);
                let team_id = team_id.clone();
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<Vec<McpServerInfo>>(&path).await {
                        Ok(list) if active_task.get() => {
                            read_error.set(String::new());
                            mcp_servers.set(list);
                            mcp_servers_team_id.set(team_id);
                        }
                        Err(error) if active_task.get() => {
                            mcp_servers.set(Vec::new());
                            read_error.set(format!("MCP servers readback failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    // Load versions whenever selected_agent_id changes (cancel stale in-flight fetches)
    {
        let agent_id = (*selected_agent_id).clone();
        let agents_snapshot = data.agents.data.clone();
        let versions = versions.clone();
        let versions_notice = versions_notice.clone();
        let selected_version_id = selected_version_id.clone();
        let draft = draft.clone();
        let read_error = read_error.clone();
        use_effect_with(agent_id, move |agent_id| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            if agent_id.is_empty() {
                versions.set(Vec::new());
                selected_version_id.set(String::new());
                versions_notice.set(String::new());
            } else {
                let path = AGENT_VERSIONS_ROUTE.replace("{id}", agent_id);
                let agent = agents_snapshot.into_iter().find(|a| a.id == *agent_id);
                versions_notice.set("Loading versions…".to_string());
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<Vec<AgentVersionInfo>>(&path).await {
                        Ok(mut list) if active_task.get() => {
                            list.sort_by_key(|v| std::cmp::Reverse(v.version));
                            let latest = list.first().cloned();
                            if let Some(agent_ref) = agent.as_ref() {
                                draft.set(BuilderDraft::from_agent(agent_ref, latest.as_ref()));
                            }
                            selected_version_id
                                .set(latest.as_ref().map(|v| v.id.clone()).unwrap_or_default());
                            versions_notice.set(format!("{} versions loaded.", list.len()));
                            read_error.set(String::new());
                            versions.set(list);
                        }
                        Err(error) if active_task.get() => {
                            if let Some(agent_ref) = agent.as_ref() {
                                draft.set(BuilderDraft::from_agent(agent_ref, None));
                            }
                            versions_notice.set(format!("Version readback failed: {error}"));
                            read_error.set(format!("Version readback failed: {error}"));
                            versions.set(Vec::new());
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    // Load preview session artifacts/events/context packets/tool calls
    {
        let sid = (*preview_session_id).clone();
        let preview_events = preview_events.clone();
        let preview_packets = preview_packets.clone();
        let preview_tool_calls = preview_tool_calls.clone();
        let read_error = read_error.clone();
        use_effect_with((sid, *preview_refresh), move |(sid, _)| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            if sid.is_empty() {
                preview_events.set(Vec::new());
                preview_packets.set(Vec::new());
                preview_tool_calls.set(Vec::new());
            } else {
                let events_path = SESSION_EVENTS_ROUTE.replace("{id}", sid);
                let packets_path = SESSION_CONTEXT_PACKETS_ROUTE.replace("{id}", sid);
                let calls_path = SESSION_TOOL_CALLS_ROUTE.replace("{id}", sid);
                let active_task = active.clone();
                spawn_local(async move {
                    let mut errs = Vec::new();
                    match api_get::<Vec<SessionEventInfo>>(&events_path).await {
                        Ok(ev) if active_task.get() => preview_events.set(ev),
                        Err(error) if active_task.get() => {
                            preview_events.set(Vec::new());
                            errs.push(format!("Preview events failed: {error}"));
                        }
                        _ => {}
                    }
                    match api_get::<Vec<Value>>(&packets_path).await {
                        Ok(pk) if active_task.get() => preview_packets.set(pk),
                        Err(error) if active_task.get() => {
                            preview_packets.set(Vec::new());
                            errs.push(format!("Preview context packets failed: {error}"));
                        }
                        _ => {}
                    }
                    match api_get::<Vec<Value>>(&calls_path).await {
                        Ok(tc) if active_task.get() => preview_tool_calls.set(tc),
                        Err(error) if active_task.get() => {
                            preview_tool_calls.set(Vec::new());
                            errs.push(format!("Preview tool calls failed: {error}"));
                        }
                        _ => {}
                    }
                    if active_task.get() {
                        read_error.set(errs.join(" | "));
                    }
                });
            }
            move || active.set(false)
        });
    }

    // Load quick eval runs for selected dataset
    let effective_dataset_id = if !selected_dataset_id.is_empty()
        && eval_datasets.iter().any(|d| d.id == *selected_dataset_id)
    {
        (*selected_dataset_id).clone()
    } else {
        eval_datasets
            .first()
            .map(|d| d.id.clone())
            .unwrap_or_default()
    };
    {
        let ds_id = effective_dataset_id.clone();
        let eval_runs = eval_runs.clone();
        let read_error = read_error.clone();
        use_effect_with((ds_id, *eval_refresh), move |(ds_id, _)| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            eval_runs.set(Vec::new());
            if !ds_id.is_empty() {
                let path = EVAL_DATASET_RUNS_ROUTE.replace("{id}", ds_id);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<Vec<EvalRunInfo>>(&path).await {
                        Ok(list) if active_task.get() => {
                            read_error.set(String::new());
                            eval_runs.set(list);
                        }
                        Err(error) if active_task.get() => {
                            eval_runs.set(Vec::new());
                            read_error.set(format!("Quick eval runs readback failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    let on_create_agent = {
        let draft = draft.clone();
        let save_busy = save_busy.clone();
        let save_notice = save_notice.clone();
        let selected_agent_id = selected_agent_id.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *save_busy {
                return;
            }
            let body = match build_create_agent_body(&draft) {
                Ok(body) => body,
                Err(error) => {
                    save_notice.set(error);
                    return;
                }
            };
            save_busy.set(true);
            save_notice.set(
                lang.text("Creating managed agent…", "正在创建托管智能体…")
                    .to_string(),
            );
            let save_busy = save_busy.clone();
            let save_notice = save_notice.clone();
            let selected_agent_id = selected_agent_id.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Agent, _>(AGENTS_ROUTE, &body).await {
                    Ok(created) => {
                        let msg = format!(
                            "{} {} ({})",
                            lang.text("Agent created:", "已创建智能体："),
                            created.name,
                            short_id(&created.id)
                        );
                        save_notice.set(msg.clone());
                        on_status.emit(msg);
                        selected_agent_id.set(created.id);
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Create agent failed:", "创建智能体失败：")
                        );
                        save_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                save_busy.set(false);
            });
        })
    };

    let on_publish_version = {
        let selected_agent_id = selected_agent_id.clone();
        let draft = draft.clone();
        let save_busy = save_busy.clone();
        let save_notice = save_notice.clone();
        let versions = versions.clone();
        let selected_version_id = selected_version_id.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *save_busy || selected_agent_id.is_empty() {
                return;
            }
            let body = match build_create_agent_version_body(&draft) {
                Ok(body) => body,
                Err(error) => {
                    save_notice.set(error);
                    return;
                }
            };
            save_busy.set(true);
            save_notice.set(
                lang.text(
                    "Publishing new immutable AgentVersion…",
                    "正在发布新不可变智能体版本…",
                )
                .to_string(),
            );
            let path = AGENT_VERSIONS_ROUTE.replace("{id}", &selected_agent_id);
            let save_busy = save_busy.clone();
            let save_notice = save_notice.clone();
            let versions = versions.clone();
            let selected_version_id = selected_version_id.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<AgentVersionInfo, _>(&path, &body).await {
                    Ok(created) => {
                        let msg = format!(
                            "{} v{} ({})",
                            lang.text("Published version:", "已发布版本："),
                            created.version,
                            short_id(&created.id)
                        );
                        save_notice.set(msg.clone());
                        on_status.emit(msg);
                        selected_version_id.set(created.id.clone());
                        let mut next_versions = (*versions).clone();
                        next_versions.insert(0, created);
                        versions.set(next_versions);
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Publish version failed:", "发布版本失败：")
                        );
                        save_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                save_busy.set(false);
            });
        })
    };

    let preview =
        data.direct_session_options(View::AgentBuilder, &selected_agent_id, &preview_environment);
    let on_create_preview_session = {
        let request = preview.request("Builder preview sandbox session", "");
        let preview_busy = preview_busy.clone();
        let preview_notice = preview_notice.clone();
        let preview_session_id = preview_session_id.clone();
        let preview_refresh = preview_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *preview_busy {
                return;
            }
            let Some(body) = request.clone() else {
                return;
            };
            preview_busy.set(true);
            preview_notice.set(
                lang.text("Creating preview sandbox session…", "正在创建预览沙箱会话…")
                    .to_string(),
            );
            let preview_busy = preview_busy.clone();
            let preview_notice = preview_notice.clone();
            let preview_session_id = preview_session_id.clone();
            let preview_refresh = preview_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Session, _>(SESSIONS_ROUTE, &body).await {
                    Ok(session) => {
                        let msg = format!(
                            "{} {}",
                            lang.text("Preview session ready:", "预览会话就绪："),
                            short_id(&session.id)
                        );
                        preview_notice.set(msg.clone());
                        on_status.emit(msg);
                        preview_session_id.set(session.id);
                        preview_refresh.set(preview_refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Create preview session failed:", "创建预览会话失败：")
                        );
                        preview_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                preview_busy.set(false);
            });
        })
    };

    let on_send_preview_message = {
        let preview_session_id = preview_session_id.clone();
        let preview_message = preview_message.clone();
        let preview_busy = preview_busy.clone();
        let preview_notice = preview_notice.clone();
        let preview_refresh = preview_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *preview_busy || preview_session_id.is_empty() {
                return;
            }
            let body = match build_session_message_body(&preview_message) {
                Ok(body) => body,
                Err(error) => {
                    preview_notice.set(error);
                    return;
                }
            };
            preview_busy.set(true);
            let path = SESSION_MESSAGES_ROUTE.replace("{id}", &preview_session_id);
            let preview_message = preview_message.clone();
            let preview_busy = preview_busy.clone();
            let preview_notice = preview_notice.clone();
            let preview_refresh = preview_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &body).await {
                    Ok(ev) => {
                        let seq = ev["seq"].as_i64().unwrap_or_default();
                        let msg = format!(
                            "{} #{seq}",
                            lang.text("Test message sent · event", "测试消息已发送 · 事件")
                        );
                        preview_notice.set(msg.clone());
                        on_status.emit(msg);
                        preview_message.set(String::new());
                        preview_refresh.set(preview_refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        let msg = format!("{} {error}", lang.text("Message failed:", "发送失败："));
                        preview_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                preview_busy.set(false);
            });
        })
    };

    let on_preview_run = {
        let preview_session_id = preview_session_id.clone();
        let preview_busy = preview_busy.clone();
        let preview_notice = preview_notice.clone();
        let preview_refresh = preview_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *preview_busy || preview_session_id.is_empty() {
                return;
            }
            preview_busy.set(true);
            let path = SESSION_RUN_ROUTE.replace("{id}", &preview_session_id);
            let preview_busy = preview_busy.clone();
            let preview_notice = preview_notice.clone();
            let preview_refresh = preview_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Session, _>(&path, &json!({})).await {
                    Ok(s) => {
                        let msg = format!(
                            "{} ({})",
                            lang.text("Sandbox run triggered", "沙箱运行已触发"),
                            s.status
                        );
                        preview_notice.set(msg.clone());
                        on_status.emit(msg);
                        preview_refresh.set(preview_refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Sandbox run failed:", "沙箱运行失败：")
                        );
                        preview_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                preview_busy.set(false);
            });
        })
    };

    let on_preview_packet = {
        let preview_session_id = preview_session_id.clone();
        let preview_busy = preview_busy.clone();
        let preview_notice = preview_notice.clone();
        let preview_refresh = preview_refresh.clone();
        Callback::from(move |_| {
            if *preview_busy || preview_session_id.is_empty() {
                return;
            }
            preview_busy.set(true);
            let path = SESSION_CONTEXT_PACKET_ROUTE.replace("{id}", &preview_session_id);
            let preview_busy = preview_busy.clone();
            let preview_notice = preview_notice.clone();
            let preview_refresh = preview_refresh.clone();
            spawn_local(async move {
                match api_post::<ContextPacket, _>(&path, &json!({})).await {
                    Ok(packet) => {
                        preview_notice.set(format!(
                            "{} v{}",
                            lang.text("ContextPacket compiled", "上下文包已生成"),
                            packet.version
                        ));
                        preview_refresh.set(preview_refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        preview_notice.set(format!("ContextPacket failed: {error}"));
                    }
                }
                preview_busy.set(false);
            });
        })
    };

    let on_run_quick_eval = {
        let effective_dataset_id = effective_dataset_id.clone();
        let selected_agent_id = selected_agent_id.clone();
        let selected_version_id = selected_version_id.clone();
        let eval_mode = eval_mode.clone();
        let eval_trials = eval_trials.clone();
        let eval_busy = eval_busy.clone();
        let eval_notice = eval_notice.clone();
        let eval_refresh = eval_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *eval_busy || effective_dataset_id.is_empty() {
                return;
            }
            let ver_opt = (!selected_version_id.is_empty()).then(|| selected_version_id.as_str());
            let body = match build_quick_eval_run_body(
                &selected_agent_id,
                ver_opt,
                &eval_mode,
                &eval_trials,
            ) {
                Ok(body) => body,
                Err(error) => {
                    eval_notice.set(error);
                    return;
                }
            };
            eval_busy.set(true);
            eval_notice.set(
                lang.text("Running embedded AIP Eval…", "正在执行嵌入式 AIP 评测…")
                    .to_string(),
            );
            let path = EVAL_DATASET_RUNS_ROUTE.replace("{id}", &effective_dataset_id);
            let eval_busy = eval_busy.clone();
            let eval_notice = eval_notice.clone();
            let eval_refresh = eval_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvalRunInfo, _>(&path, &body).await {
                    Ok(run) => {
                        let score = run
                            .score
                            .map(|s| format!("{:.1}%", s * 100.0))
                            .unwrap_or_else(|| "—".to_string());
                        let msg = format!(
                            "{} {} ({}, {score})",
                            lang.text("Quick eval finished:", "快速评测完成："),
                            short_id(&run.id),
                            run.status
                        );
                        eval_notice.set(msg.clone());
                        on_status.emit(msg);
                        eval_refresh.set(eval_refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Quick eval failed:", "快速评测失败：")
                        );
                        eval_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                eval_busy.set(false);
            });
        })
    };

    let available_packs: Vec<String> = {
        let mut set = BTreeSet::new();
        for inst in &data.workflow_pack_installations.data {
            if !inst.pack_id.is_empty() {
                set.insert(inst.pack_id.clone());
            }
        }
        for pack in &data.workflow_pack_marketplace.data.packs {
            if !pack.id.is_empty() {
                set.insert(pack.id.clone());
            }
        }
        set.into_iter().collect()
    };

    let agent_sessions: Vec<&Session> = data
        .sessions
        .data
        .iter()
        .filter(|s| selected_agent_id.is_empty() || s.agent_id == *selected_agent_id)
        .take(20)
        .collect();
    let preview_approvals = if preview_session_id.is_empty() {
        Vec::new()
    } else {
        session_pending_approvals(&data.approvals.data, &preview_session_id)
    };
    let filtered_eval_runs: Vec<&EvalRunInfo> = eval_runs
        .iter()
        .filter(|run| selected_agent_id.is_empty() || run.agent_id == *selected_agent_id)
        .take(8)
        .collect();

    let bound_mcp_ids = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv);
    let usable_servers_loaded = if bound_mcp_ids.is_empty() {
        draft.team_id.is_empty() || *mcp_servers_team_id == draft.team_id
    } else {
        bound_mcp_ids
            .iter()
            .all(|id| mcp_servers.iter().any(|server| server.id == *id))
    };
    // The policy JSON is the only state. A switch shows and edits the rules in it.
    let approval_switch = |label: &'static str, tools: Vec<String>, enabled: bool| {
        let checked = enabled && requires_approval(&draft.approval_policy_json, &tools);
        let draft = draft.clone();
        let save_notice = save_notice.clone();
        html! {
            <label class="stack-checkbox-inline">
                <input
                    type="checkbox"
                    checked={checked}
                    disabled={!enabled}
                    onchange={move |_| {
                        match set_requires_approval(&draft.approval_policy_json, &tools, !checked) {
                            Ok(policy) => {
                                let mut next = (*draft).clone();
                                next.approval_policy_json = policy;
                                draft.set(next);
                            }
                            Err(error) => save_notice.set(error),
                        }
                    }}
                />
                <span>{ label }</span>
            </label>
        }
    };

    html! {
        <div class="page-stack agent-builder-shell">
            <section class="page-purpose">
                <p class="eyebrow">{ lang.text("Agent Builder / 智能体构建器", "智能体构建器 / Agent Builder") }</p>
                <h2>{ lang.text(
                    "Author versioned Managed Agents with semantic context, governed tools, live sandbox preview, and embedded AIP Evals.",
                    "低代码构建可版本化托管智能体：配置语义上下文、受治理工具、实时调试沙箱与嵌入式 AIP 评测。"
                ) }</h2>
                <KeyMetrics values={vec![
                    (lang.text("Agents", "智能体数").to_string(), data.agents.data.len().to_string()),
                    (lang.text("Versions", "当前版本数").to_string(), versions.len().to_string()),
                    (lang.text("Catalog tools", "工具目录").to_string(), tools_catalog.len().to_string()),
                    (lang.text("Eval datasets", "评测数据集").to_string(), eval_datasets.len().to_string()),
                ]} />
            </section>

            if !read_error.is_empty() {
                <p role="alert" class="stack-alert">{ (*read_error).clone() }</p>
            }

            <div class="builder-three-pane">
                // LEFT PANE: Agent & Version Catalog
                <aside class="panel builder-catalog-pane">
                    <header class="stack-panel-head">
                        <h2>{ lang.text("Agent Catalog", "智能体目录") }</h2>
                        <button
                            type="button"
                            class="secondary"
                            onclick={{
                                let selected_agent_id = selected_agent_id.clone();
                                let selected_version_id = selected_version_id.clone();
                                let draft = draft.clone();
                                let save_notice = save_notice.clone();
                                Callback::from(move |_| {
                                    selected_agent_id.set(String::new());
                                    selected_version_id.set(String::new());
                                    draft.set(BuilderDraft::default());
                                    save_notice.set(String::new());
                                })
                            }}
                        >
                            { lang.text("+ New Agent", "+ 新建智能体") }
                        </button>
                    </header>

                    <ul class="builder-agent-list">
                        { for data.agents.data.iter().map(|agent| {
                            let id = agent.id.clone();
                            let active = id == *selected_agent_id;
                            let selected_agent_id = selected_agent_id.clone();
                            html! {
                                <li key={agent.id.clone()}>
                                    <button
                                        type="button"
                                        class={classes!("secondary", "builder-agent-item", active.then_some("selected"))}
                                        aria-pressed={active.to_string()}
                                        onclick={move |_| selected_agent_id.set(id.clone())}
                                    >
                                        <div class="session-card-top">
                                            <StatusLogo status={agent.release_state.clone()} />
                                            <strong>{ &agent.name }</strong>
                                        </div>
                                        <small>{ format!("{} · {} / {}", label_or(&agent.agent_role, "agent"), label_or(&agent.provider, "-"), label_or(&agent.model, "-")) }</small>
                                    </button>
                                </li>
                            }
                        }) }
                    </ul>

                    if !selected_agent_id.is_empty() {
                        <div class="builder-versions-box">
                            <h3>{ lang.text("Immutable Versions", "不可变版本历史") }</h3>
                            if !versions_notice.is_empty() {
                                <small class="mono-meta">{ (*versions_notice).clone() }</small>
                            }
                            <ul class="builder-version-list">
                                { for versions.iter().map(|ver| {
                                    let ver_clone = ver.clone();
                                    let active = ver.id == *selected_version_id;
                                    let selected_version_id = selected_version_id.clone();
                                    let draft = draft.clone();
                                    let agent_match = data.agents.data.iter().find(|a| a.id == *selected_agent_id).cloned();
                                    html! {
                                        <li key={ver.id.clone()}>
                                            <button
                                                type="button"
                                                class="secondary"
                                                aria-pressed={active.to_string()}
                                                onclick={move |_| {
                                                    selected_version_id.set(ver_clone.id.clone());
                                                    if let Some(agent) = agent_match.as_ref() {
                                                        draft.set(BuilderDraft::from_agent(agent, Some(&ver_clone)));
                                                    }
                                                }}
                                            >
                                                <strong>{ format!("v{} · {}", ver.version, ver.model) }</strong>
                                                <small>{ format!("{} tools · {}", ver.tools.len(), short_id(&ver.id)) }</small>
                                            </button>
                                        </li>
                                    }
                                }) }
                            </ul>
                        </div>
                    }
                </aside>

                // CENTER PANE: Low-Code Visual Configuration Editor
                <section class="panel builder-editor-pane">
                    <header class="stack-panel-head">
                        <h2>
                            { if selected_agent_id.is_empty() {
                                lang.text("New Managed Agent Draft", "新建托管智能体草稿")
                            } else {
                                lang.text("Edit & Publish Agent Version", "编辑并发布智能体版本")
                            } }
                        </h2>
                        <div class="stack-actions-row">
                            if selected_agent_id.is_empty() {
                                <button type="button" disabled={*save_busy} onclick={on_create_agent}>
                                    { if *save_busy { lang.text("Creating…", "创建中…") } else { lang.text("Create Agent", "创建智能体") } }
                                </button>
                            } else {
                                <button type="button" disabled={*save_busy} onclick={on_publish_version}>
                                    { if *save_busy { lang.text("Publishing…", "发布中…") } else { lang.text("Publish New Version", "发布新版本") } }
                                </button>
                            }
                        </div>
                    </header>

                    if !save_notice.is_empty() {
                        <p class="stack-inline-note" role="status">{ (*save_notice).clone() }</p>
                    }
                    if let Some(notice) = versions.iter().find(|version| version.id == *selected_version_id).and_then(never_used_notice) {
                        <p class="stack-inline-note" role="status">{ notice }</p>
                    }

                    // 1. Identity, Model & Runtime Profile
                    <div class="stack-subcard">
                        <h3>{ lang.text("1. Identity, Model & Runtime Profile", "1. 身份、模型与运行配置") }</h3>
                        <div class="stack-form-grid">
                            <label>
                                <span>{ lang.text("Agent Name", "智能体名称") }</span>
                                <input
                                    value={draft.name.clone()}
                                    disabled={!selected_agent_id.is_empty()}
                                    placeholder={lang.text("e.g. Order Triage Specialist", "例如：订单分诊专家")}
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.name = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ lang.text("Role", "角色") }</span>
                                <select
                                    value={draft.agent_role.clone()}
                                    onchange={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: Event| {
                                            let mut next = (*draft).clone();
                                            next.agent_role = e.target_unchecked_into::<HtmlSelectElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                >
                                    { for ["specialist", "manager"].into_iter().map(|role| html! {
                                        <option value={role} selected={draft.agent_role == role}>{ role }</option>
                                    }) }
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Provider", "模型提供商") }</span>
                                <input
                                    value={draft.provider.clone()}
                                    placeholder="deepseek / openai / anthropic / gemini"
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.provider = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ lang.text("Model", "模型名称") }</span>
                                <input
                                    value={draft.model.clone()}
                                    placeholder="deepseek-chat / deepseek-flash / gpt-5.4-mini"
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.model = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ lang.text("Runtime Profile", "运行时配置文件") }</span>
                                <select
                                    value={draft.runtime_profile_id.clone()}
                                    onchange={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: Event| {
                                            let mut next = (*draft).clone();
                                            next.runtime_profile_id = e.target_unchecked_into::<HtmlSelectElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                >
                                    <option value="" selected={draft.runtime_profile_id.is_empty()}>{ lang.text("Managed native runtime (none)", "托管原生运行时（无外部配置）") }</option>
                                    { for runtime_profiles.iter().map(|prof| html! {
                                        <option value={prof.id.clone()} selected={draft.runtime_profile_id == prof.id}>
                                            { format!("{} ({} · {})", prof.name, prof.runtime_type, prof.status) }
                                        </option>
                                    }) }
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Release State (new agent)", "发布状态（新建时）") }</span>
                                <select
                                    value={draft.release_state.clone()}
                                    disabled={!selected_agent_id.is_empty()}
                                    onchange={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: Event| {
                                            let mut next = (*draft).clone();
                                            next.release_state = e.target_unchecked_into::<HtmlSelectElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                >
                                    { for ["draft", "staged", "active", "disabled"].into_iter().map(|st| html! {
                                        <option value={st} selected={draft.release_state == st}>{ st }</option>
                                    }) }
                                </select>
                            </label>
                        </div>
                    </div>

                    // 2. System Prompt / Instructions
                    <div class="stack-subcard">
                        <div class="stack-panel-head">
                            <h3>{ lang.text("2. System Prompt & Instructions", "2. 系统提示词与指令") }</h3>
                            <div class="stack-chip-row">
                                { for ["{{input.objective}}", "{{context.ontology}}", "{{semantic_scopes}}"].into_iter().map(|token| {
                                    let draft = draft.clone();
                                    html! {
                                        <button
                                            type="button"
                                            class="secondary stack-mini-btn"
                                            onclick={move |_| {
                                                let mut next = (*draft).clone();
                                                if !next.system_prompt.ends_with(' ') && !next.system_prompt.is_empty() {
                                                    next.system_prompt.push(' ');
                                                }
                                                next.system_prompt.push_str(token);
                                                draft.set(next);
                                            }}
                                        >
                                            { format!("+ {token}") }
                                        </button>
                                    }
                                }) }
                            </div>
                        </div>
                        <textarea
                            rows="6"
                            value={draft.system_prompt.clone()}
                            oninput={{
                                let draft = draft.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*draft).clone();
                                    next.system_prompt = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                    draft.set(next);
                                })
                            }}
                        />
                    </div>

                    // 3. Typed session interaction
                    <div class="stack-subcard">
                        <h3>{ lang.text("3. Typed Session Interaction (runtime_config.session_interaction)", "3. 类型化会话交互（runtime_config.session_interaction）") }</h3>
                        <small class="mono-meta">
                            { lang.text(
                                "Declare states, typed context and events. The server validates each event against its schema. Leave this empty for a chat-only agent.",
                                "声明状态、类型化上下文和事件。服务器按 schema 校验每个事件。仅聊天的智能体可留空。",
                            ) }
                        </small>
                        <textarea
                            rows="6"
                            class="mono-editor"
                            value={draft.session_interaction_json.clone()}
                            placeholder={SESSION_INTERACTION_EXAMPLE}
                            oninput={{
                                let draft = draft.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*draft).clone();
                                    next.session_interaction_json = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                    draft.set(next);
                                })
                            }}
                        />
                    </div>

                    // 4. Semantic / Ontology scopes
                    <div class="stack-subcard">
                        <h3>{ lang.text("4. Semantic & Ontology Scopes", "4. 语义与本体范围") }</h3>
                        <div class="stack-form-grid">
                            <label>
                                <span>{ "domain_scope" }</span>
                                <input
                                    value={draft.domain_scope.clone()}
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.domain_scope = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ "workflow_scope" }</span>
                                <input
                                    value={draft.workflow_scope.clone()}
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.workflow_scope = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ "lane_scope" }</span>
                                <input
                                    value={draft.lane_scope.clone()}
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.lane_scope = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ "share_policy" }</span>
                                <input
                                    value={draft.share_policy.clone()}
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.share_policy = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                        </div>
                    </div>

                    // 5. Tools, MCP Servers, Skills, Workflow Packs & Approval Policy
                    <div class="stack-subcard">
                        <h3>{ lang.text("5. Tools, MCP Servers, Skills, Packs & Approval Policy", "5. 工具白名单、MCP、技能、能力包与审批策略") }</h3>

                        <div class="stack-chip-select">
                            <span class="field-caption">{ lang.text("Tool Allowlist (/api/tools)", "工具白名单（/api/tools）") }</span>
                            <div class="stack-chip-row">
                                { for tools_catalog.iter().map(|tool| {
                                    let name = tool.name.clone();
                                    let active = draft.tools.contains(&name);
                                    let draft = draft.clone();
                                    html! {
                                        <button
                                            type="button"
                                            class={classes!("secondary", "stack-mini-btn", active.then_some("selected"))}
                                            aria-pressed={active.to_string()}
                                            title={tool.description.clone()}
                                            onclick={move |_| {
                                                let mut next = (*draft).clone();
                                                if let Some(pos) = next.tools.iter().position(|t| t == &name) {
                                                    next.tools.remove(pos);
                                                } else {
                                                    next.tools.push(name.clone());
                                                }
                                                draft.set(next);
                                            }}
                                        >
                                            { format!("{} [{}]", tool.name, tool.risk) }
                                        </button>
                                    }
                                }) }
                                { for draft.tools.iter().filter(|name| !tools_catalog.iter().any(|tool| tool.name == **name)).map(|name| {
                                    let draft = draft.clone();
                                    let remove = name.clone();
                                    html! {
                                        <button
                                            type="button"
                                            class="secondary stack-mini-btn selected"
                                            aria-pressed="true"
                                            title={lang.text("Not a built-in tool. Click to remove.", "不是内置工具，点击移除。")}
                                            onclick={move |_| {
                                                let mut next = (*draft).clone();
                                                next.tools.retain(|tool| tool != &remove);
                                                draft.set(next);
                                            }}
                                        >
                                            { format!("{name} [MCP]") }
                                        </button>
                                    }
                                }) }
                            </div>
                        </div>

                        <div class="stack-form-grid">
                            <label>
                                <span>{ lang.text("Extra Tool Names (CSV)", "额外工具名（逗号分隔）") }</span>
                                <input
                                    value={draft.custom_tools_csv.clone()}
                                    placeholder="query_ontology"
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.custom_tools_csv = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ lang.text("Skill IDs (CSV)", "技能 ID（逗号分隔）") }</span>
                                <input
                                    value={draft.skill_ids_csv.clone()}
                                    placeholder="aip-evolve/evolve-workflow-analysis"
                                    oninput={{
                                        let draft = draft.clone();
                                        Callback::from(move |e: InputEvent| {
                                            let mut next = (*draft).clone();
                                            next.skill_ids_csv = e.target_unchecked_into::<HtmlInputElement>().value();
                                            draft.set(next);
                                        })
                                    }}
                                />
                            </label>
                            <label>
                                <span>{ lang.text("MCP Lookup Organization", "MCP 所属组织") }</span>
                                <select
                                    value={(*selected_org_id).clone()}
                                    onchange={{
                                        let selected_org_id = selected_org_id.clone();
                                        Callback::from(move |e: Event| selected_org_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="">{ lang.text("Select organization to browse MCP servers", "选择组织浏览 MCP 服务器") }</option>
                                    { for organizations.iter().map(|org| html! {
                                        <option value={org.id.clone()} selected={*selected_org_id == org.id}>{ &org.name }</option>
                                    }) }
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("MCP Lookup Team", "MCP 所属团队") }</span>
                                <select
                                    value={(*selected_team_id).clone()}
                                    disabled={teams.is_empty()}
                                    onchange={{
                                        let selected_team_id = selected_team_id.clone();
                                        Callback::from(move |e: Event| selected_team_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="">{ lang.text("Select team", "选择团队") }</option>
                                    { for teams.iter().map(|t| html! {
                                        <option value={t.id.clone()} selected={*selected_team_id == t.id}>{ &t.name }</option>
                                    }) }
                                </select>
                            </label>
                        </div>

                        if !mcp_servers.is_empty() {
                            <div class="stack-chip-row">
                                { for mcp_servers.iter().map(|srv| {
                                    let sid = srv.id.clone();
                                    let bound = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv).contains(&sid);
                                    let draft = draft.clone();
                                    let mcp_servers = mcp_servers.clone();
                                    let save_notice = save_notice.clone();
                                    html! {
                                        <button
                                            type="button"
                                            class={classes!("secondary", "stack-mini-btn", bound.then_some("selected"))}
                                            aria-pressed={bound.to_string()}
                                            onclick={move |_| match toggle_mcp_server(&draft, &mcp_servers, &sid) {
                                                Ok(next) => draft.set(next),
                                                Err(error) => save_notice.set(error),
                                            }}
                                        >
                                            { format!("{} ({})", srv.name, srv.transport) }
                                        </button>
                                    }
                                }) }
                            </div>
                        }

                        <label>
                            <span>{ lang.text("MCP Server UUIDs (CSV)", "MCP 服务器 UUID（逗号分隔）") }</span>
                            <input
                                value={draft.mcp_server_ids_csv.clone()}
                                placeholder="uuid-1, uuid-2"
                                oninput={{
                                    let draft = draft.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*draft).clone();
                                        next.mcp_server_ids_csv = e.target_unchecked_into::<HtmlInputElement>().value();
                                        draft.set(next);
                                    })
                                }}
                            />
                        </label>

                        <div class="stack-chip-select">
                            <span class="field-caption">{ lang.text("Workflow Packs", "能力包（Workflow Packs）") }</span>
                            <div class="stack-chip-row">
                                { for available_packs.iter().map(|pack_id| {
                                    let pid = pack_id.clone();
                                    let active = draft.workflow_pack_ids.contains(&pid);
                                    let draft = draft.clone();
                                    html! {
                                        <button
                                            type="button"
                                            class={classes!("secondary", "stack-mini-btn", active.then_some("selected"))}
                                            aria-pressed={active.to_string()}
                                            onclick={move |_| {
                                                let mut next = (*draft).clone();
                                                if let Some(pos) = next.workflow_pack_ids.iter().position(|p| p == &pid) {
                                                    next.workflow_pack_ids.remove(pos);
                                                } else {
                                                    next.workflow_pack_ids.push(pid.clone());
                                                }
                                                draft.set(next);
                                            }}
                                        >
                                            { pack_id }
                                        </button>
                                    }
                                }) }
                            </div>
                        </div>

                        <div class="stack-actions-row">
                            { approval_switch(
                                lang.text("Require approval for high-risk tools", "高风险工具必须人工审批"),
                                high_risk_tools(&tools_catalog),
                                !tools_catalog.is_empty(),
                            ) }
                            { approval_switch(
                                lang.text("Require approval for external writes", "外部写操作必须人工审批"),
                                external_write_tools(&draft, &mcp_servers),
                                usable_servers_loaded,
                            ) }
                        </div>
                        if !usable_servers_loaded {
                            <small class="mono-meta">
                                { lang.text(
                                    "Approval for external writes is unknown here. Select the organization and team of the MCP servers that this agent can use.",
                                    "此处无法判断外部写操作是否需要审批。请选择该智能体可用的 MCP 服务器所属的组织和团队。",
                                ) }
                            </small>
                        }

                        <label>
                            <span>{ lang.text("Approval Policy JSON", "审批策略 JSON") }</span>
                            <textarea
                                rows="4"
                                class="mono-editor"
                                value={draft.approval_policy_json.clone()}
                                oninput={{
                                    let draft = draft.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*draft).clone();
                                        next.approval_policy_json = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                        draft.set(next);
                                    })
                                }}
                            />
                        </label>
                    </div>
                </section>

                // RIGHT PANE: Built-in Preview & Debug Sandbox + Embedded AIP Evals Sidebar
                <aside class="panel builder-right-pane">
                    <div class="stack-segmented" role="tablist">
                        <button
                            type="button"
                            class={classes!("secondary", (*right_tab == RightPaneTab::Sandbox).then_some("selected"))}
                            aria-pressed={(*right_tab == RightPaneTab::Sandbox).to_string()}
                            onclick={{
                                let right_tab = right_tab.clone();
                                Callback::from(move |_| right_tab.set(RightPaneTab::Sandbox))
                            }}
                        >
                            { lang.text("Preview & Debug Sandbox", "预览与调试沙箱") }
                        </button>
                        <button
                            type="button"
                            class={classes!("secondary", (*right_tab == RightPaneTab::QuickEval).then_some("selected"))}
                            aria-pressed={(*right_tab == RightPaneTab::QuickEval).to_string()}
                            onclick={{
                                let right_tab = right_tab.clone();
                                Callback::from(move |_| right_tab.set(RightPaneTab::QuickEval))
                            }}
                        >
                            { lang.text("Embedded AIP Evals", "嵌入式 AIP 评测") }
                        </button>
                    </div>

                    if *right_tab == RightPaneTab::Sandbox {
                        <div class="stack-vertical-gap">
                            <div class="stack-actions-row">
                                if preview.enforced {
                                    <small class="stack-inline-note">
                                        { lang.text("Preview runs the released version. Draft previews require release enforcement to be off.", "预览运行已发布的版本。仅在未强制发布时可预览草稿。") }
                                    </small>
                                }
                                if !preview.allowed {
                                    <small class="stack-inline-note">{ data.direct_session_unavailable_reason(lang) }</small>
                                } else if preview.enforced && preview.agent_id.is_empty() {
                                    <small class="stack-inline-note">{ lang.text("Select an agent with a released version.", "请选择有已发布版本的智能体。") }</small>
                                } else {
                                    if preview.enforced || !preview_environment.is_empty() {
                                        { crate::components::session_environment_select(&preview, "preview-environment", lang, crate::state_select(preview_environment.clone())) }
                                    }
                                    <button
                                        type="button"
                                        disabled={*preview_busy || !preview.can_start}
                                        onclick={on_create_preview_session}
                                    >
                                        { lang.text("+ New Preview Session", "+ 新建预览会话") }
                                    </button>
                                }
                            </div>

                            <label>
                                <span>{ lang.text("Active Preview Session", "当前预览会话") }</span>
                                <select
                                    value={(*preview_session_id).clone()}
                                    onchange={{
                                        let preview_session_id = preview_session_id.clone();
                                        Callback::from(move |e: Event| {
                                            preview_session_id.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                        })
                                    }}
                                >
                                    <option value="">{ lang.text("Select preview session…", "选择预览会话…") }</option>
                                    { for agent_sessions.iter().map(|s| html! {
                                        <option value={s.id.clone()} selected={s.id == *preview_session_id}>
                                            { format!("{} · {} ({})", short_id(&s.id), label_or(&s.title, "session"), s.status) }
                                        </option>
                                    }) }
                                </select>
                            </label>

                            if !preview_session_id.is_empty() {
                                <form class="stack-inline-composer" onsubmit={on_send_preview_message}>
                                    <input
                                        value={(*preview_message).clone()}
                                        disabled={*preview_busy}
                                        placeholder={lang.text("Send a test message…", "输入测试消息…")}
                                        oninput={{
                                            let preview_message = preview_message.clone();
                                            Callback::from(move |e: InputEvent| {
                                                preview_message.set(e.target_unchecked_into::<HtmlInputElement>().value());
                                            })
                                        }}
                                    />
                                    <button type="submit" disabled={*preview_busy || preview_message.trim().is_empty()}>
                                        { lang.text("Send", "发送") }
                                    </button>
                                </form>

                                <div class="stack-actions-row">
                                    <button type="button" class="secondary" disabled={*preview_busy} onclick={on_preview_run}>
                                        { lang.text("Trigger Run", "触发运行") }
                                    </button>
                                    <button type="button" class="secondary" disabled={*preview_busy} onclick={on_preview_packet}>
                                        { lang.text("ContextPacket", "生成上下文包") }
                                    </button>
                                    <button
                                        type="button"
                                        class="secondary"
                                        onclick={{
                                            let preview_refresh = preview_refresh.clone();
                                            Callback::from(move |_| preview_refresh.set(preview_refresh.wrapping_add(1)))
                                        }}
                                    >
                                        { lang.text("Refresh", "刷新") }
                                    </button>
                                </div>
                            }

                            if !preview_notice.is_empty() {
                                <p class="stack-inline-note" role="status">{ (*preview_notice).clone() }</p>
                            }

                            if !preview_approvals.is_empty() {
                                <div class="operator-alert-strip">
                                    <h4>{ lang.text("Pending Sandbox Approvals", "沙箱待审批项") }</h4>
                                    <ApprovalRows
                                        approvals={preview_approvals.into_iter().cloned().collect::<Vec<_>>()}
                                        lang={lang}
                                        limit={5}
                                        on_approve={props.on_approve_approval.clone()}
                                        on_reject={props.on_reject_approval.clone()}
                                    />
                                </div>
                            }

                            <details open=true class="stack-collapsible">
                                <summary>{ format!("{} ({})", lang.text("Live Timeline Events", "实时事件时间线"), preview_events.len()) }</summary>
                                if preview_events.is_empty() {
                                    <p class="empty">{ lang.text("No events yet.", "暂无事件。") }</p>
                                } else {
                                    <ol class="agent-manager-events">
                                        { for preview_events.iter().rev().take(12).map(|ev| html! {
                                            <li key={ev.seq}>
                                                <details>
                                                    <summary>
                                                        <span class="mono-tag">{ format!("#{}", ev.seq) }</span>
                                                        <strong>{ &ev.event_type }</strong>
                                                    </summary>
                                                    <JsonPreview value={ev.payload.clone()} />
                                                </details>
                                            </li>
                                        }) }
                                    </ol>
                                }
                            </details>

                            <details class="stack-collapsible">
                                <summary>{ format!("{} ({})", lang.text("ContextPackets", "上下文包"), preview_packets.len()) }</summary>
                                if preview_packets.is_empty() {
                                    <p class="empty">{ lang.text("No ContextPackets generated yet.", "尚未生成上下文包。") }</p>
                                } else {
                                    <JsonPreview value={json!(*preview_packets)} />
                                }
                            </details>

                            <details class="stack-collapsible">
                                <summary>{ format!("{} ({})", lang.text("Tool Calls", "工具调用"), preview_tool_calls.len()) }</summary>
                                if preview_tool_calls.is_empty() {
                                    <p class="empty">{ lang.text("No tool calls recorded.", "暂无工具调用。") }</p>
                                } else {
                                    <JsonPreview value={json!(*preview_tool_calls)} />
                                }
                            </details>
                        </div>
                    } else {
                        <div class="stack-vertical-gap">
                            <p class="stack-inline-note">
                                { lang.text(
                                    "Run a quick AIP Eval dataset against the selected agent/version without leaving Builder.",
                                    "无需离开构建器，直接对当前智能体/版本执行快速 AIP 评测。"
                                ) }
                            </p>
                            <label>
                                <span>{ lang.text("Eval Dataset", "评测数据集") }</span>
                                <select
                                    value={effective_dataset_id.clone()}
                                    onchange={{
                                        let selected_dataset_id = selected_dataset_id.clone();
                                        Callback::from(move |e: Event| {
                                            selected_dataset_id.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                        })
                                    }}
                                >
                                    { for eval_datasets.iter().map(|ds| html! {
                                        <option value={ds.id.clone()} selected={ds.id == effective_dataset_id}>
                                            { format!("{} ({})", ds.name, short_id(&ds.id)) }
                                        </option>
                                    }) }
                                </select>
                            </label>
                            <div class="stack-form-grid">
                                <label>
                                    <span>{ lang.text("Execution Mode", "执行模式") }</span>
                                    <select
                                        value={(*eval_mode).clone()}
                                        onchange={{
                                            let eval_mode = eval_mode.clone();
                                            Callback::from(move |e: Event| eval_mode.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="trajectory_replay" selected={*eval_mode == "trajectory_replay"}>{ "trajectory_replay" }</option>
                                        <option value="live_replay" selected={*eval_mode == "live_replay"}>{ "live_replay" }</option>
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Trials / Case", "每用例试验次数") }</span>
                                    <input
                                        value={(*eval_trials).clone()}
                                        oninput={{
                                            let eval_trials = eval_trials.clone();
                                            Callback::from(move |e: InputEvent| eval_trials.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                            </div>
                            <button
                                type="button"
                                disabled={*eval_busy || selected_agent_id.is_empty() || effective_dataset_id.is_empty()}
                                onclick={on_run_quick_eval}
                            >
                                { if *eval_busy {
                                    lang.text("Evaluating…", "评测中…")
                                } else {
                                    lang.text("Run Quick Eval", "运行快速评测")
                                } }
                            </button>
                            if !eval_notice.is_empty() {
                                <p class="stack-inline-note" role="status">{ (*eval_notice).clone() }</p>
                            }

                            <Panel title={lang.text("Recent Runs for Agent", "该智能体近期评测")}>
                                if filtered_eval_runs.is_empty() {
                                    <p class="empty">{ lang.text("No eval runs recorded yet for this dataset/agent.", "此数据集/智能体尚无评测记录。") }</p>
                                } else {
                                    <div class="stack-vertical-gap">
                                        { for filtered_eval_runs.iter().map(|run| {
                                            let (passed, total, failures) = eval_run_pass_summary(run);
                                            let score_str = run.score.map(|s| format!("{:.1}%", s * 100.0)).unwrap_or_else(|| "—".to_string());
                                            html! {
                                                <article class="stack-subcard" key={run.id.clone()}>
                                                    <div class="stack-panel-head">
                                                        <strong>{ short_id(&run.id) }</strong>
                                                        <span class={classes!("stack-pill", status_tone(&run.status))}>{ &run.status }</span>
                                                    </div>
                                                    <p class="mono-meta">
                                                        { format!("score {score_str} · {passed}/{total} passed") }
                                                        { if let Some(stats) = run.aggregate_stats.as_ref().filter(|s| s.total_trials > 0) {
                                                            format!(" · pass@k {:.0}% · σ {:.3}", stats.pass_at_k * 100.0, stats.score_stddev)
                                                        } else {
                                                            String::new()
                                                        } }
                                                    </p>
                                                    if !failures.is_empty() {
                                                        <ul class="stack-failure-list">
                                                            { for failures.iter().map(|f| html! { <li>{ f }</li> }) }
                                                        </ul>
                                                    }
                                                </article>
                                            }
                                        }) }
                                    </div>
                                }
                            </Panel>
                        </div>
                    }
                </aside>
            </div>
        </div>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_validation_and_payload_builders_enforce_schema_and_uuid_contracts() {
        let mut draft = BuilderDraft::default();
        assert!(build_create_agent_body(&draft).is_err());

        draft.name = "Order Intake Agent".to_string();
        draft.mcp_server_ids_csv = "not-a-uuid".to_string();
        assert!(build_create_agent_body(&draft).is_err());

        draft.mcp_server_ids_csv = "11111111-2222-3333-4444-555555555555".to_string();
        draft.custom_tools_csv = "mcp.call, semantic_object.search".to_string();
        let body = build_create_agent_body(&draft).unwrap();
        assert_eq!(body["name"], "Order Intake Agent");
        assert_eq!(body["provider"], "deepseek");
        assert_eq!(
            body["mcp_server_ids"],
            json!(["11111111-2222-3333-4444-555555555555"])
        );
        assert_eq!(
            body["tools"],
            json!([
                "mcp.call",
                "semantic_object.fetch",
                "semantic_object.search"
            ])
        );
    }

    #[test]
    fn a_new_draft_contains_only_settings_that_the_server_uses() {
        let draft = BuilderDraft {
            name: "Order Intake Agent".to_string(),
            ..Default::default()
        };
        let body = build_create_agent_body(&draft).unwrap();
        assert_eq!(
            body["tools"],
            json!(["semantic_object.fetch", "semantic_object.search"])
        );
        assert_eq!(body["runtime_config"], json!({}));
        assert_eq!(
            body["tool_policy"],
            json!({
                "approval_required": [
                    "agent_cli.exec",
                    "codex.exec",
                    "native.connector.call",
                    "shell.exec"
                ]
            })
        );
        let version = build_create_agent_version_body(&draft).unwrap();
        assert_eq!(version["approval_policy"], body["tool_policy"]);
    }

    /// Earlier versions of this page and of the SDKs wrote settings that the server never read.
    #[test]
    fn loading_an_older_version_drops_settings_that_the_server_never_used() {
        let agent = Agent {
            id: "agent-1".to_string(),
            name: "Order Intake Agent".to_string(),
            ..Default::default()
        };
        let handoffs = json!({"allowed_targets": []});
        let version = AgentVersionInfo {
            provider: "mock".to_string(),
            model: "mock-1".to_string(),
            tools: vec![
                "file.read".to_string(),
                "semantic.object.search".to_string(),
            ],
            runtime_config: json!({
                "input_schema": {"type": "object"},
                "inputs_schema": {"type": "object"},
                "context_variables": [],
                "context_items": [],
                "effects": [],
                "handoffs": handoffs
            }),
            approval_policy: json!({
                "require_approval_for_high_risk": true,
                "require_approval_for_external_writes": true,
                "require_four_eyes": true,
                "max_auto_approve_risk": "low",
                "approval_required_tools": ["file.write"],
                "approval_required": [{"tool": "shell.exec", "risk": "critical"}],
                "blocked_tools": []
            }),
            semantic_scopes: json!({"domain_scope": "sales", "semantic_source_ids": ["src-1"]}),
            ..Default::default()
        };

        let draft = BuilderDraft::from_agent(&agent, Some(&version));
        let body = build_create_agent_version_body(&draft).unwrap();

        assert_eq!(
            body["tools"],
            json!(["file.read", "semantic_object.search"])
        );
        assert_eq!(body["runtime_config"], json!({"handoffs": handoffs}));
        assert_eq!(
            body["approval_policy"],
            json!({
                "approval_required": [{"tool": "shell.exec", "risk": "critical"}, "file.write"],
                "blocked_tools": []
            })
        );
        assert_eq!(body["semantic_scopes"], json!({"domain_scope": "sales"}));
    }

    #[test]
    fn older_settings_without_effect_are_named_to_the_author() {
        let mut version = AgentVersionInfo {
            version: 3,
            approval_policy: json!({"approval_required": ["shell.exec"]}),
            ..Default::default()
        };
        assert_eq!(never_used_notice(&version), None);
        version.runtime_config = json!({"inputs_schema": {}, "input_schema": {}});
        version.approval_policy =
            json!({"require_approval_for_high_risk": true, "require_four_eyes": true});
        let notice = never_used_notice(&version).expect("notice");
        assert!(notice.contains("Version 3"), "{notice}");
        assert!(
            notice.contains(
                "input_schema, inputs_schema, require_approval_for_high_risk, require_four_eyes"
            ),
            "{notice}"
        );
    }

    fn tool(name: &str, risk: &str) -> ToolDescriptorInfo {
        ToolDescriptorInfo {
            name: name.to_string(),
            risk: risk.to_string(),
            ..Default::default()
        }
    }

    fn server(id: &str, reads: &[&str], writes: &[&str]) -> McpServerInfo {
        let names = |tools: &[&str]| tools.iter().map(ToString::to_string).collect::<Vec<_>>();
        McpServerInfo {
            id: id.to_string(),
            tool_allowlist: [names(reads), names(writes)].concat(),
            write_tools: names(writes),
            ..Default::default()
        }
    }

    fn rules(draft: &BuilderDraft) -> Value {
        serde_json::from_str::<Value>(&draft.approval_policy_json).unwrap()["approval_required"]
            .clone()
    }

    #[test]
    fn approval_switches_edit_the_rules_in_the_policy() {
        let high_risk = high_risk_tools(&[
            tool("file.read", "low"),
            tool("mcp.call", "high"),
            tool("native.connector.call", "high"),
            tool("shell.exec", "high"),
        ]);
        assert_eq!(high_risk, ["shell.exec"]);
        assert!(requires_approval(DEFAULT_APPROVAL_POLICY, &high_risk));

        let policy =
            r#"{"approval_required": [{"tool": "shell.exec", "risk": "critical"}, "file.write"]}"#;
        assert!(requires_approval(policy, &high_risk));
        let same = set_requires_approval(policy, &high_risk, true).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&same).unwrap(),
            serde_json::from_str::<Value>(policy).unwrap()
        );
        let off = set_requires_approval(policy, &high_risk, false).unwrap();
        assert!(!requires_approval(&off, &high_risk));
        assert!(requires_approval(&off, &["file.write".to_string()]));

        let on = set_requires_approval("", &high_risk, true).unwrap();
        assert!(requires_approval(&on, &high_risk));
        assert!(!requires_approval("not json", &high_risk));
        assert!(set_requires_approval("not json", &high_risk, true).is_err());
        assert!(
            set_requires_approval(r#"{"approval_required": "all"}"#, &high_risk, true).is_err()
        );
    }

    #[test]
    fn approval_rules_follow_the_bound_mcp_servers() {
        let servers = [
            server("crm", &["query_ontology"], &["apply_ontology_action"]),
            server("erp", &["query_ontology"], &["ontology_import_objects"]),
        ];
        let mut draft = BuilderDraft::default();
        draft.tools.push("query_ontology".to_string());

        let one = toggle_mcp_server(&draft, &servers, "crm").unwrap();
        assert_eq!(one.mcp_server_ids_csv, "crm");
        assert!(
            rules(&one)
                .as_array()
                .unwrap()
                .contains(&json!("apply_ontology_action"))
        );
        let two = toggle_mcp_server(&one, &servers, "erp").unwrap();
        assert!(requires_approval(
            &two.approval_policy_json,
            &external_write_tools(&two, &servers)
        ));

        // The other server still has `query_ontology`, so the name stays.
        let erp = toggle_mcp_server(&two, &servers, "crm").unwrap();
        assert!(
            !rules(&erp)
                .as_array()
                .unwrap()
                .contains(&json!("apply_ontology_action"))
        );
        assert!(erp.tools.contains(&"query_ontology".to_string()));
        let none = toggle_mcp_server(&erp, &servers, "erp").unwrap();
        assert_eq!(none.approval_policy_json, draft.approval_policy_json);
        assert_eq!(none.tools, BuilderDraft::default().tools);

        // An author who removed the approval for external writes does not get rules back.
        draft.approval_policy_json = "{}".to_string();
        let open = toggle_mcp_server(&draft, &servers, "crm").unwrap();
        assert_eq!(open.approval_policy_json, "{}");
    }

    /// The page writes the rules of the external-write switch again. Every other entry is a decision
    /// of the author, and the page must not drop it.
    #[test]
    fn a_change_of_servers_does_not_drop_what_the_author_wrote_about_their_tools() {
        let servers = [
            server("crm", &["query_ontology"], &["apply_ontology_action"]),
            server("erp", &["lookup_order"], &["ontology_import_objects"]),
        ];
        let draft = |ids: &str, policy: &Value| BuilderDraft {
            mcp_server_ids_csv: ids.to_string(),
            approval_policy_json: policy.to_string(),
            ..Default::default()
        };
        let switch_rules = external_write_tools(&draft("crm, erp", &json!({})), &servers);
        let with_rule = |rule: Value| {
            let mut rules = json!(switch_rules);
            rules.as_array_mut().unwrap().push(rule);
            rules
        };

        for (policy, entry) in [
            (
                json!({"approval_required": switch_rules, "blocked_tools": ["lookup_order"]}),
                "blocked_tools: lookup_order",
            ),
            (
                json!({"allowed_tools": ["mcp.call", "ontology_import_objects"]}),
                "allowed_tools: ontology_import_objects",
            ),
            (
                json!({"approval_required": with_rule(json!("lookup_order"))}),
                "approval_required: lookup_order",
            ),
            (
                json!({"approval_required": with_rule(json!({"tool": "lookup_order", "risk": "high"}))}),
                "approval_required: lookup_order",
            ),
            // The switch is off, so it does not write this rule again.
            (
                json!({"approval_required": ["ontology_import_objects"]}),
                "approval_required: ontology_import_objects",
            ),
        ] {
            let error = toggle_mcp_server(&draft("crm, erp", &policy), &servers, "erp")
                .expect_err(&format!("{policy}"));
            assert!(error.contains(entry), "{policy}: {error}");
        }

        let policy = json!({
            "approval_required": with_rule(json!("query_ontology")),
            "blocked_tools": ["shell.exec"]
        });
        let next = toggle_mcp_server(&draft("crm, erp", &policy), &servers, "erp").unwrap();
        assert_eq!(next.mcp_server_ids_csv, "crm");
        assert_eq!(
            serde_json::from_str::<Value>(&next.approval_policy_json).unwrap(),
            json!({
                "approval_required": ["apply_ontology_action", NATIVE_CONNECTOR_TOOL, "query_ontology"],
                "blocked_tools": ["shell.exec"]
            })
        );
    }

    /// Without bound servers an agent can use every server of its team.
    #[test]
    fn approval_rules_cover_the_whole_team_when_no_server_is_bound() {
        let servers = [
            server("crm", &["query_ontology"], &["apply_ontology_action"]),
            server("erp", &["query_ontology"], &["ontology_import_objects"]),
        ]
        .map(|server| McpServerInfo {
            team_id: "team-1".to_string(),
            ..server
        });
        let agent = Agent {
            team_id: Some("team-1".to_string()),
            ..Default::default()
        };
        let draft = BuilderDraft::from_agent(&agent, None);
        assert_eq!(
            external_write_tools(&draft, &servers),
            [
                "apply_ontology_action",
                NATIVE_CONNECTOR_TOOL,
                "ontology_import_objects"
            ]
        );
        let mut other_team = draft.clone();
        other_team.team_id = "team-2".to_string();
        assert_eq!(
            external_write_tools(&other_team, &servers),
            [NATIVE_CONNECTOR_TOOL]
        );

        let mut crm_only = toggle_mcp_server(&draft, &servers, "crm").unwrap();
        crm_only.approval_policy_json =
            set_requires_approval("", &external_write_tools(&crm_only, &servers), true).unwrap();
        assert_eq!(
            rules(&crm_only),
            json!(["apply_ontology_action", NATIVE_CONNECTOR_TOOL])
        );
        let whole_team = toggle_mcp_server(&crm_only, &servers, "crm").unwrap();
        assert_eq!(whole_team.mcp_server_ids_csv, "");
        assert_eq!(
            rules(&whole_team),
            json!([
                "apply_ontology_action",
                NATIVE_CONNECTOR_TOOL,
                "ontology_import_objects"
            ])
        );
        let crm_again = toggle_mcp_server(&whole_team, &servers, "crm").unwrap();
        assert_eq!(crm_again, crm_only);
    }

    #[test]
    fn the_session_interaction_declaration_is_published_and_loaded_again() {
        let mut draft = BuilderDraft {
            name: "Order Intake Agent".to_string(),
            session_interaction_json: SESSION_INTERACTION_EXAMPLE.to_string(),
            ..Default::default()
        };
        let body = build_create_agent_version_body(&draft).unwrap();
        assert_eq!(
            body["runtime_config"]["session_interaction"]["initial_state"],
            "waiting"
        );
        let version = AgentVersionInfo {
            runtime_config: body["runtime_config"].clone(),
            ..Default::default()
        };
        let loaded = BuilderDraft::from_agent(&Agent::default(), Some(&version));
        assert_eq!(
            build_create_agent_version_body(&loaded).unwrap()["runtime_config"],
            body["runtime_config"]
        );

        draft.session_interaction_json = "[]".to_string();
        assert!(build_create_agent_version_body(&draft).is_err());
    }

    #[test]
    fn quick_eval_builder_and_pass_summary_handle_bounds_and_failures() {
        assert!(build_quick_eval_run_body("", None, "live_replay", "1").is_err());
        assert!(build_quick_eval_run_body("a-1", None, "live_replay", "11").is_err());
        assert!(build_quick_eval_run_body("a-1", Some("v-2"), "foundry_trial", "3").is_err());
        let body = build_quick_eval_run_body("a-1", Some("v-2"), "live_replay", "3").unwrap();
        assert_eq!(body["execution_mode"], "live_replay");
        assert_eq!(body["trials_per_case"], 3);
        assert_eq!(body["agent_version_id"], "v-2");

        let run = EvalRunInfo {
            id: "run-1".into(),
            details: json!({
                "passed_count": 1,
                "case_count": 2,
                "cases": [
                    { "case_id": "11111111-aaaa", "passed": true },
                    { "case_id": "22222222-bbbb", "passed": false, "message": "missing tool call" }
                ]
            }),
            ..Default::default()
        };
        let (passed, total, failures) = eval_run_pass_summary(&run);
        assert_eq!((passed, total), (1, 2));
        assert_eq!(failures, vec!["22222222: missing tool call".to_string()]);
    }
}
