//! Refuses agent definitions with settings that the server does not use.
//!
//! The runtime ignores an unknown tool or key, so the agent would behave differently from its
//! definition. Only definitions from API callers are checked. Stored versions still load, and
//! versions that the server builds itself are not checked.

use axum::http::StatusCode;
use serde_json::{Value, json};

use crate::*;

/// `runtime_config` keys that the server reads.
const RUNTIME_CONFIG_KEYS: &[&str] = &[
    "branch_or_draft_only",
    "execution_lane",
    "fde_profile",
    "four_eyes_required",
    "handoffs",
    "ontology",
    "pinned_ontology",
    "readonly_wake",
    "session_interaction",
    "target_ontology",
];

/// `runtime_config` labels that the server writes for people. A new version can only repeat them.
const RUNTIME_CONFIG_LABELS: &[&str] = &[
    "aip_evolve_pack",
    "default_fde_mode",
    "specialist_role",
    "supported_fde_modes",
    "workflow_pack",
];

/// Policy keys that hold tool names.
const TOOL_RULE_KEYS: &[&str] = &["allowed_tools", "approval_required", "blocked_tools"];

/// Other policy keys that the server reads.
const POLICY_KEYS: &[&str] = &[
    "allow_ontology_write_without_prior_read",
    "allowed_scopes",
    "connector_scope",
    "execution_lane",
    "external_effects",
    "ontology_read_before_action_override",
];

/// Policy labels that the server writes for people. A new version can only repeat them.
const POLICY_LABELS: &[&str] = &[
    "approval_required_for_external_write",
    "direct_production_write",
    "fde_profile",
    "proposal_approval",
    "runtime_tool_scope",
    "source",
    "tool_scope",
];

pub(crate) struct AgentDefinition<'a> {
    pub(crate) team_id: Option<Uuid>,
    pub(crate) tools: &'a [String],
    pub(crate) mcp_server_ids: &'a [Uuid],
    pub(crate) runtime_config: &'a Value,
    /// Name of the policy field in the request: `tool_policy` or `approval_policy`.
    pub(crate) policy_field: &'static str,
    pub(crate) policy: &'a Value,
}

/// `current` is the version that the new one replaces. A new agent has none.
pub(crate) async fn refuse_unused_settings(
    state: &AppState,
    definition: AgentDefinition<'_>,
    current: Option<&AgentVersion>,
) -> Result<(), AppError> {
    let mut unused = Vec::new();
    let mut known_tools = built_in_tool_names();
    for server_id in definition.mcp_server_ids {
        match state.get_mcp_server_by_id(*server_id).await {
            Ok(server) if definition.team_id.is_none_or(|team| team == server.team_id) => {
                known_tools.extend(server.tool_allowlist);
            }
            Err(error) if error.status != StatusCode::NOT_FOUND => return Err(error),
            _ => unused.push(("mcp_server_ids".to_string(), server_id.to_string())),
        }
    }
    // Without this list the agent can use every MCP server of its team, or the static gateway if
    // it has no team. The gateway has no tool list, so any name in a rule can be a tool.
    let mut rules_can_name_any_tool = false;
    if definition.mcp_server_ids.is_empty() {
        match definition.team_id {
            Some(team_id) => {
                for server in state.list_mcp_servers(team_id).await? {
                    known_tools.extend(server.tool_allowlist);
                }
            }
            None => rules_can_name_any_tool = state.mcp_gateway_config.is_some(),
        }
    }

    for tool in definition.tools {
        if !known_tools.contains(tool) {
            unused.push(("tools".to_string(), tool.clone()));
        }
    }

    let default_policy = default_foundry_fde_tool_policy();
    unused.extend(unused_keys(
        "runtime_config",
        definition.runtime_config,
        RUNTIME_CONFIG_KEYS,
        RUNTIME_CONFIG_LABELS,
        current.map_or(&Value::Null, |version| &version.runtime_config),
    ));
    unused.extend(unused_keys(
        definition.policy_field,
        definition.policy,
        &[TOOL_RULE_KEYS, POLICY_KEYS].concat(),
        POLICY_LABELS,
        current.map_or(&default_policy, |version| &version.approval_policy),
    ));
    for key in TOOL_RULE_KEYS {
        if let Some(rules) = definition.policy.get(key) {
            let field = format!("{}.{key}", definition.policy_field);
            let is_known = |tool: &str| rules_can_name_any_tool || known_tools.contains(tool);
            unused.extend(
                unknown_tool_rules(key, rules, is_known).map(|entry| (field.clone(), entry)),
            );
        }
    }

    if unused.is_empty() {
        return Ok(());
    }
    let names = unused
        .iter()
        .map(|(field, entry)| format!("{field}: {entry}"))
        .collect::<Vec<_>>()
        .join(", ");
    Err(AppError::bad_request(format!(
        "the server does not use these entries of the agent definition: {names}"
    ))
    .with_error_code("agent_definition_unused_entries")
    .with_structured_details(json!({
        "unused": unused
            .iter()
            .map(|(field, entry)| json!({ "field": field, "entry": entry }))
            .collect::<Vec<_>>()
    })))
}

/// Keys that are neither read by the server nor labels with the value from `labels_from`.
fn unused_keys(
    field: &str,
    settings: &Value,
    read_keys: &[&str],
    label_keys: &[&str],
    labels_from: &Value,
) -> Vec<(String, String)> {
    settings
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(key, value)| {
            let key = key.as_str();
            let unchanged_label = label_keys.contains(&key) && labels_from.get(key) == Some(*value);
            !read_keys.contains(&key) && !unchanged_label
        })
        .map(|(key, _)| (field.to_string(), key.clone()))
        .collect()
}

/// Rules that name no known tool, or that have a shape which the server cannot read.
fn unknown_tool_rules(
    key: &str,
    rules: &Value,
    is_known: impl Fn(&str) -> bool,
) -> impl Iterator<Item = String> {
    let items = match rules.as_array() {
        Some(items) => items.clone(),
        None => return vec![rules.to_string()].into_iter(),
    };
    items
        .into_iter()
        .filter_map(|rule| {
            let tool = rule.as_str().or_else(|| {
                (key == "approval_required")
                    .then(|| rule.get("tool")?.as_str())
                    .flatten()
            });
            match tool {
                Some(tool) if is_known(tool) => None,
                Some(tool) => Some(tool.to_string()),
                None => Some(rule.to_string()),
            }
        })
        .collect::<Vec<_>>()
        .into_iter()
}
