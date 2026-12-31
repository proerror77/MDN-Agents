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
    McpServerInfo, OrganizationInfo, SemanticSourceInfo, Session, TeamInfo, ToolDescriptorInfo,
    api_get, api_post, create_session_body, parse_tool_allowlist_csv,
};
use crate::components::{ApprovalRows, JsonPreview, KeyMetrics, Panel, StatusLogo};
use crate::state::{ConsoleData, UiLang};
use crate::{label_or, short_id, status_tone};

const AGENTS_ROUTE: &str = "/api/agents";
const RUNTIME_PROFILES_ROUTE: &str = "/api/agent-runtime-profiles";
const TOOLS_ROUTE: &str = "/api/tools";
const SEMANTIC_SOURCES_ROUTE: &str = "/api/semantic-sources";
const ORGANIZATIONS_ROUTE: &str = "/api/organizations";
const ORG_TEAMS_ROUTE: &str = "/api/organizations/{id}/teams";
const TEAM_MCP_SERVERS_ROUTE: &str = "/api/teams/{id}/mcp-servers";
const EVAL_DATASETS_ROUTE: &str = "/api/eval/datasets";
const EVAL_DATASET_RUNS_ROUTE: &str = "/api/eval/datasets/{id}/runs";

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BuilderDraft {
    pub(crate) name: String,
    pub(crate) kind: String,
    pub(crate) agent_role: String,
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) release_state: String,
    pub(crate) runtime_profile_id: String,
    pub(crate) system_prompt: String,
    pub(crate) input_schema_json: String,
    pub(crate) context_variables_json: String,
    pub(crate) domain_scope: String,
    pub(crate) workflow_scope: String,
    pub(crate) lane_scope: String,
    pub(crate) share_policy: String,
    pub(crate) memory_scope: String,
    pub(crate) semantic_source_ids: Vec<String>,
    pub(crate) tools: Vec<String>,
    pub(crate) custom_tools_csv: String,
    pub(crate) mcp_server_ids_csv: String,
    pub(crate) skill_ids_csv: String,
    pub(crate) workflow_pack_ids: Vec<String>,
    pub(crate) custom_pack_ids_csv: String,
    pub(crate) require_approval_high_risk: bool,
    pub(crate) require_approval_external_writes: bool,
    pub(crate) approval_policy_json: String,
    pub(crate) extra_runtime_config: Map<String, Value>,
    pub(crate) remote_computer_profile: Value,
    pub(crate) extra_semantic_scopes: Map<String, Value>,
}

impl Default for BuilderDraft {
    fn default() -> Self {
        Self {
            name: String::new(),
            kind: "managed".to_string(),
            agent_role: "specialist".to_string(),
            provider: "deepseek".to_string(),
            model: "deepseek-chat".to_string(),
            release_state: "draft".to_string(),
            runtime_profile_id: String::new(),
            system_prompt: "You are a governed enterprise agent. Ground every recommendation in verified Ontology/semantic context and request human approval before external writes.".to_string(),
            input_schema_json: "{\n  \"type\": \"object\",\n  \"properties\": {\n    \"objective\": { \"type\": \"string\" }\n  },\n  \"required\": [\"objective\"]\n}".to_string(),
            context_variables_json: "[]".to_string(),
            domain_scope: "commerce".to_string(),
            workflow_scope: "operations".to_string(),
            lane_scope: String::new(),
            share_policy: "tenant_scoped".to_string(),
            memory_scope: "session_and_semantic".to_string(),
            semantic_source_ids: Vec::new(),
            tools: vec!["semantic.object.search".to_string(), "semantic.object.fetch".to_string()],
            custom_tools_csv: String::new(),
            mcp_server_ids_csv: String::new(),
            skill_ids_csv: String::new(),
            workflow_pack_ids: Vec::new(),
            custom_pack_ids_csv: String::new(),
            require_approval_high_risk: true,
            require_approval_external_writes: true,
            approval_policy_json: "{\n  \"require_approval_for_high_risk\": true,\n  \"require_approval_for_external_writes\": true,\n  \"approval_required_tools\": [],\n  \"blocked_tools\": []\n}".to_string(),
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
        let runtime_cfg = latest_version
            .map(|v| &v.runtime_config)
            .cloned()
            .unwrap_or_else(|| json!({}));
        let approval_pol = latest_version
            .map(|v| &v.approval_policy)
            .unwrap_or(&agent.tool_policy);

        let input_schema = runtime_cfg
            .get("input_schema")
            .cloned()
            .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
        let context_vars = runtime_cfg
            .get("context_variables")
            .cloned()
            .unwrap_or_else(|| json!([]));
        let semantic_source_ids = scopes
            .get("semantic_source_ids")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(ToString::to_string))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let tools = latest_version
            .map(|v| v.tools.clone())
            .unwrap_or_else(|| agent.tools.clone());
        let mcp_ids = latest_version
            .map(|v| v.mcp_server_ids.clone())
            .unwrap_or_else(|| agent.mcp_server_ids.clone());
        let skill_ids = latest_version
            .map(|v| v.skill_ids.clone())
            .unwrap_or_else(|| agent.skill_ids.clone());
        let pack_ids = latest_version
            .map(|v| v.workflow_pack_ids.clone())
            .unwrap_or_else(|| agent.workflow_pack_ids.clone());
        let mut extra_runtime_config = runtime_cfg.as_object().cloned().unwrap_or_default();
        extra_runtime_config.remove("input_schema");
        extra_runtime_config.remove("context_variables");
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

        let empty_policy = json!({});
        let approval_pol_ref = if approval_pol.is_object() {
            approval_pol
        } else {
            &empty_policy
        };

        Self {
            name: agent.name.clone(),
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
            input_schema_json: serde_json::to_string_pretty(&input_schema)
                .unwrap_or_else(|_| "{}".to_string()),
            context_variables_json: serde_json::to_string_pretty(&context_vars)
                .unwrap_or_else(|_| "[]".to_string()),
            domain_scope: scopes["domain_scope"].as_str().unwrap_or("").to_string(),
            workflow_scope: scopes["workflow_scope"].as_str().unwrap_or("").to_string(),
            lane_scope: scopes["lane_scope"].as_str().unwrap_or("").to_string(),
            share_policy: scopes["share_policy"].as_str().unwrap_or("").to_string(),
            memory_scope: scopes["memory_scope"].as_str().unwrap_or("").to_string(),
            semantic_source_ids,
            tools,
            custom_tools_csv: String::new(),
            mcp_server_ids_csv: mcp_ids.join(", "),
            skill_ids_csv: skill_ids.join(", "),
            workflow_pack_ids: pack_ids,
            custom_pack_ids_csv: String::new(),
            require_approval_high_risk: approval_pol["require_approval_for_high_risk"]
                .as_bool()
                .unwrap_or(true),
            require_approval_external_writes: approval_pol["require_approval_for_external_writes"]
                .as_bool()
                .unwrap_or(true),
            approval_policy_json: serde_json::to_string_pretty(approval_pol_ref)
                .unwrap_or_else(|_| "{}".to_string()),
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

pub(crate) fn append_input_schema_field(
    schema_json: &str,
    field_name: &str,
    field_type: &str,
    required: bool,
) -> Result<String, String> {
    let field_name = field_name.trim();
    if field_name.is_empty() {
        return Err("Input field name is required.".to_string());
    }
    let mut root: Value = if schema_json.trim().is_empty() {
        json!({ "type": "object", "properties": {}, "required": [] })
    } else {
        serde_json::from_str(schema_json)
            .map_err(|error| format!("Invalid input schema JSON: {error}"))?
    };
    let Some(obj) = root.as_object_mut() else {
        return Err("Input schema must be a JSON object.".to_string());
    };
    obj.entry("type".to_string())
        .or_insert_with(|| json!("object"));
    let props = obj
        .entry("properties".to_string())
        .or_insert_with(|| json!({}));
    let Some(props_obj) = props.as_object_mut() else {
        return Err("input_schema.properties must be a JSON object.".to_string());
    };
    props_obj.insert(field_name.to_string(), json!({ "type": field_type }));
    if required {
        let req = obj
            .entry("required".to_string())
            .or_insert_with(|| json!([]));
        if let Some(arr) = req.as_array_mut()
            && !arr.iter().any(|v| v.as_str() == Some(field_name))
        {
            arr.push(json!(field_name));
        }
    }
    serde_json::to_string_pretty(&root).map_err(|error| format!("JSON encode failed: {error}"))
}

pub(crate) fn append_context_variable(
    vars_json: &str,
    name: &str,
    source_id: &str,
    query_hint: &str,
) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("Context variable name is required.".to_string());
    }
    let mut list: Vec<Value> = if vars_json.trim().is_empty() {
        Vec::new()
    } else {
        serde_json::from_str(vars_json)
            .map_err(|error| format!("Invalid context_variables JSON: {error}"))?
    };
    list.push(json!({
        "name": name,
        "kind": "semantic_source",
        "semantic_source_id": source_id.trim(),
        "query": query_hint.trim(),
    }));
    serde_json::to_string_pretty(&list).map_err(|error| format!("JSON encode failed: {error}"))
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

    let input_schema: Value = if draft.input_schema_json.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(&draft.input_schema_json)
            .map_err(|error| format!("Invalid input_schema JSON: {error}"))?
    };
    if !input_schema.is_object() {
        return Err("input_schema must be a JSON object.".to_string());
    }

    let context_variables: Value = if draft.context_variables_json.trim().is_empty() {
        json!([])
    } else {
        serde_json::from_str(&draft.context_variables_json)
            .map_err(|error| format!("Invalid context_variables JSON: {error}"))?
    };
    if !context_variables.is_array() {
        return Err("context_variables must be a JSON array.".to_string());
    }

    let mut approval_policy: Value = if draft.approval_policy_json.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(&draft.approval_policy_json)
            .map_err(|error| format!("Invalid approval_policy JSON: {error}"))?
    };
    let Some(policy_obj) = approval_policy.as_object_mut() else {
        return Err("approval_policy must be a JSON object.".to_string());
    };
    policy_obj.insert(
        "require_approval_for_high_risk".to_string(),
        json!(draft.require_approval_high_risk),
    );
    policy_obj.insert(
        "require_approval_for_external_writes".to_string(),
        json!(draft.require_approval_external_writes),
    );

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
    if !draft.semantic_source_ids.is_empty() {
        scopes.insert(
            "semantic_source_ids".to_string(),
            json!(draft.semantic_source_ids),
        );
    }

    let mut runtime_cfg_map = draft.extra_runtime_config.clone();
    runtime_cfg_map.insert("input_schema".to_string(), input_schema);
    runtime_cfg_map.insert("context_variables".to_string(), context_variables);
    let runtime_config = Value::Object(runtime_cfg_map);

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
        runtime_config,
        approval_policy,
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

    // Quick schema field & context variable adders
    let new_field_name = use_state(String::new);
    let new_field_type = use_state(|| "string".to_string());
    let new_field_required = use_state(|| true);
    let new_ctx_var_name = use_state(String::new);
    let new_ctx_var_source = use_state(String::new);
    let new_ctx_var_query = use_state(String::new);

    // Catalog resources fetched on demand
    let runtime_profiles = use_state(Vec::<AgentRuntimeProfileInfo>::new);
    let tools_catalog = use_state(Vec::<ToolDescriptorInfo>::new);
    let semantic_sources = use_state(Vec::<SemanticSourceInfo>::new);
    let organizations = use_state(Vec::<OrganizationInfo>::new);
    let selected_org_id = use_state(String::new);
    let teams = use_state(Vec::<TeamInfo>::new);
    let selected_team_id = use_state(String::new);
    let mcp_servers = use_state(Vec::<McpServerInfo>::new);

    // Preview sandbox state
    let preview_session_id = use_state(String::new);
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
        let semantic_sources = semantic_sources.clone();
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
                match api_get::<Vec<SemanticSourceInfo>>(SEMANTIC_SOURCES_ROUTE).await {
                    Ok(list) if active_task.get() => semantic_sources.set(list),
                    Err(error) if active_task.get() => {
                        errs.push(format!("Semantic sources: {error}"))
                    }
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
        let read_error = read_error.clone();
        use_effect_with(team_id, move |team_id| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            mcp_servers.set(Vec::new());
            if !team_id.is_empty() {
                let path = TEAM_MCP_SERVERS_ROUTE.replace("{id}", team_id);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<Vec<McpServerInfo>>(&path).await {
                        Ok(list) if active_task.get() => {
                            read_error.set(String::new());
                            mcp_servers.set(list);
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

    let on_create_preview_session = {
        let selected_agent_id = selected_agent_id.clone();
        let preview_busy = preview_busy.clone();
        let preview_notice = preview_notice.clone();
        let preview_session_id = preview_session_id.clone();
        let preview_refresh = preview_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *preview_busy || selected_agent_id.is_empty() {
                return;
            }
            let body = create_session_body(
                &selected_agent_id,
                None,
                "Builder preview sandbox session",
                "",
            );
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
                    (lang.text("Semantic sources", "语义源").to_string(), semantic_sources.len().to_string()),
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

                    // 3. Typed Input Schema
                    <div class="stack-subcard">
                        <h3>{ lang.text("3. Typed Input Schema (runtime_config.input_schema)", "3. 类型化输入模式（runtime_config.input_schema）") }</h3>
                        <div class="stack-inline-builder">
                            <input
                                value={(*new_field_name).clone()}
                                placeholder={lang.text("Field name (e.g. customer_id)", "字段名（例如 customer_id）")}
                                oninput={{
                                    let new_field_name = new_field_name.clone();
                                    Callback::from(move |e: InputEvent| new_field_name.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                }}
                            />
                            <select
                                value={(*new_field_type).clone()}
                                onchange={{
                                    let new_field_type = new_field_type.clone();
                                    Callback::from(move |e: Event| new_field_type.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                }}
                            >
                                { for ["string", "number", "boolean", "object", "array"].into_iter().map(|ty| html! {
                                    <option value={ty} selected={*new_field_type == ty}>{ ty }</option>
                                }) }
                            </select>
                            <label class="stack-checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*new_field_required}
                                    onchange={{
                                        let new_field_required = new_field_required.clone();
                                        Callback::from(move |_| new_field_required.set(!*new_field_required))
                                    }}
                                />
                                <span>{ lang.text("Required", "必填") }</span>
                            </label>
                            <button
                                type="button"
                                class="secondary"
                                onclick={{
                                    let draft = draft.clone();
                                    let new_field_name = new_field_name.clone();
                                    let new_field_type = new_field_type.clone();
                                    let new_field_required = new_field_required.clone();
                                    let save_notice = save_notice.clone();
                                    Callback::from(move |_| {
                                        match append_input_schema_field(
                                            &draft.input_schema_json,
                                            &new_field_name,
                                            &new_field_type,
                                            *new_field_required,
                                        ) {
                                            Ok(updated) => {
                                                let mut next = (*draft).clone();
                                                next.input_schema_json = updated;
                                                draft.set(next);
                                                new_field_name.set(String::new());
                                                save_notice.set(String::new());
                                            }
                                            Err(error) => save_notice.set(error),
                                        }
                                    })
                                }}
                            >
                                { lang.text("+ Add Field", "+ 添加字段") }
                            </button>
                        </div>
                        <textarea
                            rows="5"
                            class="mono-editor"
                            value={draft.input_schema_json.clone()}
                            oninput={{
                                let draft = draft.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*draft).clone();
                                    next.input_schema_json = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                    draft.set(next);
                                })
                            }}
                        />
                    </div>

                    // 4. Semantic / Ontology Context Variables & Scopes
                    <div class="stack-subcard">
                        <h3>{ lang.text("4. Semantic & Ontology Context Variables", "4. 语义与本体预计算上下文变量") }</h3>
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

                        <div class="stack-chip-select">
                            <span class="field-caption">{ lang.text("Bound semantic sources (/api/semantic-sources)", "绑定的语义源（/api/semantic-sources）") }</span>
                            <div class="stack-chip-row">
                                { if semantic_sources.is_empty() {
                                    html! { <small class="mono-meta">{ lang.text("No semantic sources reported yet.", "暂未发现语义源。") }</small> }
                                } else {
                                    html! {
                                        { for semantic_sources.iter().map(|src| {
                                            let sid = src.id.clone();
                                            let bound = draft.semantic_source_ids.contains(&sid);
                                            let draft = draft.clone();
                                            html! {
                                                <button
                                                    type="button"
                                                    class={classes!("secondary", "stack-mini-btn", bound.then_some("selected"))}
                                                    aria-pressed={bound.to_string()}
                                                    onclick={move |_| {
                                                        let mut next = (*draft).clone();
                                                        if let Some(pos) = next.semantic_source_ids.iter().position(|x| x == &sid) {
                                                            next.semantic_source_ids.remove(pos);
                                                        } else {
                                                            next.semantic_source_ids.push(sid.clone());
                                                        }
                                                        draft.set(next);
                                                    }}
                                                >
                                                    { format!("{} ({})", label_or(&src.display_name, &short_id(&src.id)), src.source_type) }
                                                </button>
                                            }
                                        }) }
                                    }
                                } }
                            </div>
                        </div>

                        <div class="stack-inline-builder">
                            <input
                                value={(*new_ctx_var_name).clone()}
                                placeholder={lang.text("Context var name (e.g. account_profile)", "上下文变量名")}
                                oninput={{
                                    let new_ctx_var_name = new_ctx_var_name.clone();
                                    Callback::from(move |e: InputEvent| new_ctx_var_name.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                }}
                            />
                            <select
                                value={(*new_ctx_var_source).clone()}
                                onchange={{
                                    let new_ctx_var_source = new_ctx_var_source.clone();
                                    Callback::from(move |e: Event| new_ctx_var_source.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                }}
                            >
                                <option value="">{ lang.text("Pick semantic source", "选择语义源") }</option>
                                { for semantic_sources.iter().map(|src| html! {
                                    <option value={src.id.clone()} selected={*new_ctx_var_source == src.id}>{ label_or(&src.display_name, &src.id) }</option>
                                }) }
                            </select>
                            <input
                                value={(*new_ctx_var_query).clone()}
                                placeholder={lang.text("Ontology query / object type", "本体查询 / 对象类型")}
                                oninput={{
                                    let new_ctx_var_query = new_ctx_var_query.clone();
                                    Callback::from(move |e: InputEvent| new_ctx_var_query.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                }}
                            />
                            <button
                                type="button"
                                class="secondary"
                                onclick={{
                                    let draft = draft.clone();
                                    let new_ctx_var_name = new_ctx_var_name.clone();
                                    let new_ctx_var_source = new_ctx_var_source.clone();
                                    let new_ctx_var_query = new_ctx_var_query.clone();
                                    let save_notice = save_notice.clone();
                                    Callback::from(move |_| {
                                        match append_context_variable(
                                            &draft.context_variables_json,
                                            &new_ctx_var_name,
                                            &new_ctx_var_source,
                                            &new_ctx_var_query,
                                        ) {
                                            Ok(updated) => {
                                                let mut next = (*draft).clone();
                                                next.context_variables_json = updated;
                                                if !new_ctx_var_source.trim().is_empty()
                                                    && !next.semantic_source_ids.iter().any(|s| s == new_ctx_var_source.trim())
                                                {
                                                    next.semantic_source_ids.push(new_ctx_var_source.trim().to_string());
                                                }
                                                draft.set(next);
                                                new_ctx_var_name.set(String::new());
                                                new_ctx_var_query.set(String::new());
                                                save_notice.set(String::new());
                                            }
                                            Err(error) => save_notice.set(error),
                                        }
                                    })
                                }}
                            >
                                { lang.text("+ Bind Variable", "+ 绑定变量") }
                            </button>
                        </div>
                        <textarea
                            rows="4"
                            class="mono-editor"
                            value={draft.context_variables_json.clone()}
                            oninput={{
                                let draft = draft.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*draft).clone();
                                    next.context_variables_json = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                    draft.set(next);
                                })
                            }}
                        />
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
                            </div>
                        </div>

                        <div class="stack-form-grid">
                            <label>
                                <span>{ lang.text("Extra Tool Names (CSV)", "额外工具名（逗号分隔）") }</span>
                                <input
                                    value={draft.custom_tools_csv.clone()}
                                    placeholder="mcp.call, native.connector.call"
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
                                    let current = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv);
                                    let bound = current.contains(&sid);
                                    let draft = draft.clone();
                                    html! {
                                        <button
                                            type="button"
                                            class={classes!("secondary", "stack-mini-btn", bound.then_some("selected"))}
                                            aria-pressed={bound.to_string()}
                                            onclick={move |_| {
                                                let mut ids = parse_tool_allowlist_csv(&draft.mcp_server_ids_csv);
                                                if let Some(pos) = ids.iter().position(|x| x == &sid) {
                                                    ids.remove(pos);
                                                } else {
                                                    ids.push(sid.clone());
                                                }
                                                let mut next = (*draft).clone();
                                                next.mcp_server_ids_csv = ids.join(", ");
                                                draft.set(next);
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
                            <label class="stack-checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={draft.require_approval_high_risk}
                                    onchange={{
                                        let draft = draft.clone();
                                        Callback::from(move |_| {
                                            let mut next = (*draft).clone();
                                            next.require_approval_high_risk = !next.require_approval_high_risk;
                                            draft.set(next);
                                        })
                                    }}
                                />
                                <span>{ lang.text("Require approval for high-risk tools", "高风险工具必须人工审批") }</span>
                            </label>
                            <label class="stack-checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={draft.require_approval_external_writes}
                                    onchange={{
                                        let draft = draft.clone();
                                        Callback::from(move |_| {
                                            let mut next = (*draft).clone();
                                            next.require_approval_external_writes = !next.require_approval_external_writes;
                                            draft.set(next);
                                        })
                                    }}
                                />
                                <span>{ lang.text("Keep external writes draft/approval-only", "外部写操作保持草稿/审批门控") }</span>
                            </label>
                        </div>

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
                                if data.direct_session_launch_allowed() {
                                    <button
                                        type="button"
                                        disabled={*preview_busy || selected_agent_id.is_empty()}
                                        onclick={on_create_preview_session}
                                    >
                                        { lang.text("+ New Preview Session", "+ 新建预览会话") }
                                    </button>
                                } else {
                                    <small class="stack-inline-note">
                                        { lang.text("Direct session creation disabled by release enforcement; select an existing session below.", "生产门禁下禁止直接创建会话，请在下方选择现有会话。") }
                                    </small>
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
        draft.semantic_source_ids = vec!["src-1".to_string()];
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

    /// Earlier versions of this page wrote settings and tool names that the server never read.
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
                "context_variables": [],
                "handoffs": handoffs
            }),
            approval_policy: json!({
                "require_approval_for_high_risk": true,
                "require_approval_for_external_writes": true,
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
