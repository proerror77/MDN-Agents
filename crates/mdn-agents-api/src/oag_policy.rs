//! OAG (Ontology-Augmented Generation) Policy Enforcement & Execution Lane Isolation.
//!
//! Enforces at both admission time (Agent / AgentVersion / AgentRelease / Session / TaskGrant)
//! and all four runtime execution choke points (session_loop_runtime, context_packet_runtime,
//! runtime_bridge, execution worker) that non-sandbox agents operate exclusively through
//! governed Foundry Ontology MCP servers and OAG-allowlisted built-in tools.

use reqwest::Url;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    Agent, AgentVersion, AppError, AppState, McpCallRequest, McpServerRecord, PolicyConfig,
    StreamableHttpMcpServerConfig, TaskGrant, is_streamable_http_transport,
    mcp_gateway::{discovered_tool_annotations_from_server, is_ontology_mutating_mcp_tool},
    new_audit_log,
    ontology_read_guard::has_static_ontology_read_override,
    policy::{ExecutionLane, OagMode, OagPolicy},
};

pub(crate) const OAG_POLICY_VIOLATION_EVENT: &str = "oag.policy_violation";

#[derive(Debug, Clone)]
pub(crate) struct OagViolation {
    pub(crate) code: &'static str,
    pub(crate) reason: String,
    pub(crate) lane: ExecutionLane,
    pub(crate) details: Value,
}

fn parse_execution_lane_str(raw: &str) -> Result<ExecutionLane, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "oag" => Ok(ExecutionLane::Oag),
        "coding_sandbox" => Ok(ExecutionLane::CodingSandbox),
        other => Err(AppError::bad_request(format!(
            "invalid execution_lane '{other}'; expected 'oag' or 'coding_sandbox'"
        ))),
    }
}

fn extract_execution_lane(policy: &Value) -> Result<Option<ExecutionLane>, AppError> {
    let Some(raw) = policy.get("execution_lane") else {
        return Ok(None);
    };
    if raw.is_null() {
        return Ok(None);
    }
    let Some(text) = raw.as_str() else {
        return Err(AppError::bad_request(
            "execution_lane must be a string ('oag' or 'coding_sandbox')",
        ));
    };
    if text.trim().is_empty() {
        return Ok(None);
    }
    parse_execution_lane_str(text).map(Some)
}

pub(crate) fn execution_lane_for_create_agent(
    kind: &str,
    tool_policy: &Value,
    runtime_config: &Value,
) -> Result<ExecutionLane, AppError> {
    let runtime_lane = extract_execution_lane(runtime_config)?;
    let policy_lane = extract_execution_lane(tool_policy)?;
    if let (Some(a), Some(b)) = (runtime_lane, policy_lane)
        && a != b
    {
        return Err(AppError::bad_request(format!(
            "conflicting execution_lane declarations: runtime_config='{}' vs tool_policy='{}'",
            a.as_str(),
            b.as_str()
        )));
    }
    if let Some(lane) = runtime_lane.or(policy_lane) {
        return Ok(lane);
    }
    if kind.trim().eq_ignore_ascii_case("coding_sandbox") {
        return Ok(ExecutionLane::CodingSandbox);
    }
    Ok(ExecutionLane::Oag)
}

pub(crate) fn execution_lane_for_agent(
    agent: &Agent,
    agent_version: Option<&AgentVersion>,
) -> Result<ExecutionLane, AppError> {
    if let Some(version) = agent_version {
        let runtime_lane = extract_execution_lane(&version.runtime_config)?;
        let approval_lane = extract_execution_lane(&version.approval_policy)?;
        if let (Some(a), Some(b)) = (runtime_lane, approval_lane)
            && a != b
        {
            return Err(AppError::bad_request(format!(
                "conflicting execution_lane declarations on agent version {}: runtime_config='{}' vs approval_policy='{}'",
                version.version,
                a.as_str(),
                b.as_str()
            )));
        }
        if let Some(lane) = runtime_lane.or(approval_lane) {
            return Ok(lane);
        }
    }
    if let Some(lane) = extract_execution_lane(&agent.tool_policy)? {
        return Ok(lane);
    }
    if agent.kind.trim().eq_ignore_ascii_case("coding_sandbox") {
        return Ok(ExecutionLane::CodingSandbox);
    }
    Ok(ExecutionLane::Oag)
}

pub(crate) fn is_foundry_pinned_mcp_server(server: &McpServerRecord) -> bool {
    if !is_streamable_http_transport(&server.transport) {
        return false;
    }
    StreamableHttpMcpServerConfig::from_config(&server.config)
        .ok()
        .and_then(|cfg| cfg.pinned_ontology)
        .is_some_and(|ontology| !ontology.trim().is_empty())
}

pub(crate) fn validate_governed_foundry_mcp_server(
    server: &McpServerRecord,
    oag: &OagPolicy,
) -> Result<(), String> {
    if server.status != "active" {
        return Err(format!(
            "MCP server '{}' is not active (status={})",
            server.name, server.status
        ));
    }
    if !is_streamable_http_transport(&server.transport) {
        return Err(format!(
            "MCP server '{}' uses unsupported transport '{}' for OAG (expected streamable_http)",
            server.name, server.transport
        ));
    }
    let cfg = StreamableHttpMcpServerConfig::from_config(&server.config).map_err(|err| {
        format!(
            "MCP server '{}' has invalid streamable_http config: {}",
            server.name, err.message
        )
    })?;
    if oag.require_foundry_pinned_mcp
        && cfg
            .pinned_ontology
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
    {
        return Err(format!(
            "MCP server '{}' must declare config.pinned_ontology for OAG enforcement",
            server.name
        ));
    }
    if oag.require_foundry_agent_core_profile {
        let parsed = Url::parse(&cfg.endpoint).map_err(|err| {
            format!(
                "MCP server '{}' endpoint '{}' is not a valid URL: {err}",
                server.name, cfg.endpoint
            )
        })?;
        let trimmed_path = parsed.path().trim_end_matches('/');
        let path_ok = trimmed_path.ends_with("/mcp") || trimmed_path.ends_with("/mcp/agent-core");
        if !path_ok {
            return Err(format!(
                "MCP server '{}' endpoint '{}' must target '/mcp' or '/mcp/agent-core' when require_foundry_agent_core_profile is enabled",
                server.name, cfg.endpoint
            ));
        }
        for (key, value) in parsed.query_pairs() {
            if key.eq_ignore_ascii_case("profile")
                && !value.trim().eq_ignore_ascii_case("agent-core")
            {
                return Err(format!(
                    "MCP server '{}' endpoint '{}' requests disallowed MCP profile '{}'",
                    server.name, cfg.endpoint, value
                ));
            }
        }
    }
    Ok(())
}

/// Records a violation in the session and in the audit log. Only `strict` enforces the rule.
pub(crate) async fn record_violation(
    state: &AppState,
    mode: OagMode,
    session_id: Option<Uuid>,
    actor_type: &str,
    resource_type: &str,
    resource_id: Option<Uuid>,
    stage: &str,
    violation: &OagViolation,
) {
    let payload = json!({
        "code": violation.code,
        "reason": violation.reason,
        "mode": mode.as_str(),
        "lane": violation.lane.as_str(),
        "stage": stage,
        "enforced": mode == OagMode::Strict,
        "details": violation.details,
    });
    if let Some(sid) = session_id {
        let _ = state
            .append_event(
                "system",
                resource_id,
                sid,
                OAG_POLICY_VIOLATION_EVENT,
                payload.clone(),
            )
            .await;
    }
    let _ = state
        .append_audit_log(new_audit_log(
            session_id,
            actor_type,
            resource_id,
            OAG_POLICY_VIOLATION_EVENT,
            resource_type,
            resource_id,
            payload,
        ))
        .await;
}

async fn handle_violation(
    state: &AppState,
    oag: &OagPolicy,
    session_id: Option<Uuid>,
    actor_type: &str,
    resource_type: &str,
    resource_id: Option<Uuid>,
    stage: &str,
    violation: OagViolation,
) -> Result<(), AppError> {
    record_violation(
        state,
        oag.mode,
        session_id,
        actor_type,
        resource_type,
        resource_id,
        stage,
        &violation,
    )
    .await;
    if oag.mode == OagMode::Strict {
        return Err(AppError::forbidden(format!(
            "{OAG_POLICY_VIOLATION_EVENT} ({}): {}",
            violation.code, violation.reason
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn enforce_agent_admission(
    state: &AppState,
    policy: &PolicyConfig,
    stage: &str,
    agent_id: Option<Uuid>,
    kind: &str,
    tools: &[String],
    tool_policy: &Value,
    runtime_config: &Value,
    mcp_server_ids: &[Uuid],
    release_state: &str,
) -> Result<(), AppError> {
    let lane = execution_lane_for_create_agent(kind, tool_policy, runtime_config)?;
    let oag = policy.effective_oag_policy();
    if oag.mode == OagMode::Off {
        return Ok(());
    }

    if lane == ExecutionLane::CodingSandbox {
        if !oag.allow_coding_sandbox_lane {
            return handle_violation(
                state,
                &oag,
                None,
                "system",
                "agent",
                agent_id,
                stage,
                OagViolation {
                    code: "oag_coding_sandbox_lane_disabled",
                    reason: "coding_sandbox execution lane is disabled by OAG policy".to_string(),
                    lane,
                    details: json!({"kind": kind}),
                },
            )
            .await;
        }
        return Ok(());
    }

    if !oag.allow_policy_read_override && has_static_ontology_read_override(tool_policy) {
        return handle_violation(
            state,
            &oag,
            None,
            "system",
            "agent",
            agent_id,
            stage,
            OagViolation {
                code: "oag_static_read_override_forbidden",
                reason: "static allow_ontology_write_without_prior_read policy overrides are forbidden by OAG policy".to_string(),
                lane,
                details: json!({}),
            },
        )
        .await;
    }

    let disallowed_dot_tools: Vec<String> = tools
        .iter()
        .filter(|tool| {
            let trimmed = tool.trim();
            !trimmed.is_empty() && trimmed.contains('.') && !oag.allows_builtin_tool(trimmed)
        })
        .cloned()
        .collect();
    if !disallowed_dot_tools.is_empty() {
        return handle_violation(
            state,
            &oag,
            None,
            "system",
            "agent",
            agent_id,
            stage,
            OagViolation {
                code: "oag_disallowed_builtin_tools",
                reason: format!(
                    "OAG lane forbids non-OAG tools: {}",
                    disallowed_dot_tools.join(", ")
                ),
                lane,
                details: json!({
                    "disallowed_tools": disallowed_dot_tools,
                    "allowed_builtin_tools": oag.allowed_builtin_tools,
                }),
            },
        )
        .await;
    }

    let non_builtin_tools: Vec<String> = tools
        .iter()
        .filter(|tool| {
            let trimmed = tool.trim();
            !trimmed.is_empty() && !oag.allows_builtin_tool(trimmed)
        })
        .cloned()
        .collect();
    let has_any_tool = tools.iter().any(|tool| !tool.trim().is_empty());

    let mut bound_foundry_servers: Vec<McpServerRecord> = Vec::new();
    if oag.require_foundry_pinned_mcp {
        let requires_mcp_binding = tools.iter().any(|tool| tool.trim() == "mcp.call")
            || !non_builtin_tools.is_empty()
            || (release_state == "active" && has_any_tool);
        if requires_mcp_binding && mcp_server_ids.is_empty() {
            return handle_violation(
                state,
                &oag,
                None,
                "system",
                "agent",
                agent_id,
                stage,
                OagViolation {
                    code: "oag_missing_foundry_mcp_server",
                    reason: "OAG agent must bind at least one governed Foundry MCP server with pinned_ontology".to_string(),
                    lane,
                    details: json!({"release_state": release_state, "tools": tools}),
                },
            )
            .await;
        }
        for server_id in mcp_server_ids {
            let server = match state.get_mcp_server_by_id(*server_id).await {
                Ok(server) => server,
                Err(_) => {
                    return handle_violation(
                        state,
                        &oag,
                        None,
                        "system",
                        "agent",
                        agent_id,
                        stage,
                        OagViolation {
                            code: "oag_unknown_mcp_server",
                            reason: format!("OAG agent references unknown MCP server {server_id}"),
                            lane,
                            details: json!({"mcp_server_id": server_id}),
                        },
                    )
                    .await;
                }
            };
            if let Err(reason) = validate_governed_foundry_mcp_server(&server, &oag) {
                return handle_violation(
                    state,
                    &oag,
                    None,
                    "system",
                    "agent",
                    agent_id,
                    stage,
                    OagViolation {
                        code: "oag_unpinned_or_non_foundry_mcp_server",
                        reason,
                        lane,
                        details: json!({"mcp_server_id": server.id, "server_name": server.name}),
                    },
                )
                .await;
            }
            bound_foundry_servers.push(server);
        }
    } else {
        for server_id in mcp_server_ids {
            if let Ok(server) = state.get_mcp_server_by_id(*server_id).await
                && server.status == "active"
            {
                bound_foundry_servers.push(server);
            }
        }
    }

    if !non_builtin_tools.is_empty() {
        let unallowlisted_tools: Vec<String> = non_builtin_tools
            .into_iter()
            .filter(|tool| {
                let trimmed = tool.trim();
                !bound_foundry_servers.iter().any(|server| {
                    server
                        .tool_allowlist
                        .iter()
                        .any(|allowed| allowed.trim() == trimmed)
                })
            })
            .collect();
        if !unallowlisted_tools.is_empty() {
            return handle_violation(
                state,
                &oag,
                None,
                "system",
                "agent",
                agent_id,
                stage,
                OagViolation {
                    code: "oag_disallowed_builtin_tools",
                    reason: format!(
                        "OAG lane forbids non-OAG tools: {}",
                        unallowlisted_tools.join(", ")
                    ),
                    lane,
                    details: json!({
                        "disallowed_tools": unallowlisted_tools,
                        "allowed_builtin_tools": oag.allowed_builtin_tools,
                    }),
                },
            )
            .await;
        }
    }

    Ok(())
}

pub(crate) async fn enforce_agent_release_admission(
    state: &AppState,
    policy: &PolicyConfig,
    agent: &Agent,
    agent_version: &AgentVersion,
) -> Result<(), AppError> {
    enforce_agent_admission(
        state,
        policy,
        "agent_release_admission",
        Some(agent.id),
        &agent.kind,
        &agent_version.tools,
        &agent_version.approval_policy,
        &agent_version.runtime_config,
        &agent_version.mcp_server_ids,
        "active",
    )
    .await
}

pub(crate) async fn enforce_session_admission(
    state: &AppState,
    policy: &PolicyConfig,
    agent: &Agent,
    agent_version: &AgentVersion,
    mcp_server_id: Option<Uuid>,
    target_ontology: Option<&str>,
) -> Result<(), AppError> {
    let lane = execution_lane_for_agent(agent, Some(agent_version))?;
    let oag = policy.effective_oag_policy();
    if oag.mode == OagMode::Off {
        return Ok(());
    }

    if lane == ExecutionLane::CodingSandbox {
        if !oag.allow_coding_sandbox_lane {
            return handle_violation(
                state,
                &oag,
                None,
                "system",
                "agent",
                Some(agent.id),
                "session_admission",
                OagViolation {
                    code: "oag_coding_sandbox_lane_disabled",
                    reason: "coding_sandbox execution lane is disabled by OAG policy".to_string(),
                    lane,
                    details: json!({"agent_id": agent.id}),
                },
            )
            .await;
        }
        return Ok(());
    }

    if oag.require_foundry_pinned_mcp {
        if let Some(server_id) = mcp_server_id {
            let server = state.get_mcp_server_by_id(server_id).await?;
            if let Err(reason) = validate_governed_foundry_mcp_server(&server, &oag) {
                return handle_violation(
                    state,
                    &oag,
                    None,
                    "system",
                    "agent",
                    Some(agent.id),
                    "session_admission",
                    OagViolation {
                        code: "oag_session_mcp_server_not_governed",
                        reason,
                        lane,
                        details: json!({
                            "agent_id": agent.id,
                            "mcp_server_id": server_id,
                            "target_ontology": target_ontology,
                        }),
                    },
                )
                .await;
            }
        } else {
            let mut has_governed = false;
            for server_id in &agent_version.mcp_server_ids {
                if let Ok(server) = state.get_mcp_server_by_id(*server_id).await
                    && validate_governed_foundry_mcp_server(&server, &oag).is_ok()
                {
                    has_governed = true;
                    break;
                }
            }
            let needs_mcp = agent_version
                .tools
                .iter()
                .chain(agent_version.tool_names.iter())
                .any(|tool| tool.trim() == "mcp.call")
                || target_ontology.is_some();
            if needs_mcp && !has_governed {
                return handle_violation(
                    state,
                    &oag,
                    None,
                    "system",
                    "agent",
                    Some(agent.id),
                    "session_admission",
                    OagViolation {
                        code: "oag_session_missing_foundry_mcp",
                        reason: "OAG session requires an active governed Foundry MCP server with pinned_ontology".to_string(),
                        lane,
                        details: json!({
                            "agent_id": agent.id,
                            "agent_version_id": agent_version.id,
                            "target_ontology": target_ontology,
                        }),
                    },
                )
                .await;
            }
        }
    }

    Ok(())
}

pub(crate) async fn enforce_task_grant_admission(
    state: &AppState,
    policy: &PolicyConfig,
    agent: &Agent,
    agent_version: Option<&AgentVersion>,
    grant: &TaskGrant,
) -> Result<(), AppError> {
    let lane = execution_lane_for_agent(agent, agent_version)?;
    let oag = policy.effective_oag_policy();
    if oag.mode == OagMode::Off {
        return Ok(());
    }

    if lane == ExecutionLane::CodingSandbox {
        if !oag.allow_coding_sandbox_lane {
            return handle_violation(
                state,
                &oag,
                grant.session_id,
                "system",
                "task_grant",
                Some(grant.id),
                "task_grant_admission",
                OagViolation {
                    code: "oag_coding_sandbox_lane_disabled",
                    reason: "coding_sandbox execution lane is disabled by OAG policy".to_string(),
                    lane,
                    details: json!({"task_grant_id": grant.id}),
                },
            )
            .await;
        }
        return Ok(());
    }

    let mut disallowed_tools = Vec::new();
    if let Some(scope_obj) = grant.tool_scope.as_object() {
        for bucket in ["read", "write", "external_write"] {
            if let Some(items) = scope_obj.get(bucket).and_then(Value::as_array) {
                for item in items {
                    if let Some(tool) = item.as_str()
                        && !oag.allows_builtin_tool(tool)
                        && !disallowed_tools.iter().any(|existing| existing == tool)
                    {
                        disallowed_tools.push(tool.to_string());
                    }
                }
            }
        }
    }
    if !disallowed_tools.is_empty() {
        return handle_violation(
            state,
            &oag,
            grant.session_id,
            "system",
            "task_grant",
            Some(grant.id),
            "task_grant_admission",
            OagViolation {
                code: "oag_task_grant_disallowed_tools",
                reason: format!(
                    "OAG TaskGrant forbids non-OAG tools in tool_scope: {}",
                    disallowed_tools.join(", ")
                ),
                lane,
                details: json!({
                    "task_grant_id": grant.id,
                    "disallowed_tools": disallowed_tools,
                }),
            },
        )
        .await;
    }

    if !oag.allow_policy_read_override
        && (has_static_ontology_read_override(&grant.approval_policy)
            || has_static_ontology_read_override(&grant.connector_scope))
    {
        return handle_violation(
            state,
            &oag,
            grant.session_id,
            "system",
            "task_grant",
            Some(grant.id),
            "task_grant_admission",
            OagViolation {
                code: "oag_static_read_override_forbidden",
                reason: "static allow_ontology_write_without_prior_read override on TaskGrant is forbidden by OAG policy".to_string(),
                lane,
                details: json!({"task_grant_id": grant.id}),
            },
        )
        .await;
    }

    Ok(())
}

pub(crate) fn evaluate_runtime_tool_violation(
    policy: &PolicyConfig,
    agent: &Agent,
    agent_version: Option<&AgentVersion>,
    tool_name: &str,
    args: &Value,
    scoped_server: Option<&McpServerRecord>,
) -> Result<Option<OagViolation>, AppError> {
    let lane = execution_lane_for_agent(agent, agent_version)?;
    let oag = policy.effective_oag_policy();
    if oag.mode == OagMode::Off {
        return Ok(None);
    }

    match lane {
        ExecutionLane::CodingSandbox => {
            if !oag.allow_coding_sandbox_lane {
                return Ok(Some(OagViolation {
                    code: "oag_coding_sandbox_lane_disabled",
                    reason: "coding_sandbox execution lane is disabled by OAG policy".to_string(),
                    lane,
                    details: json!({"tool": tool_name}),
                }));
            }
            // Lane isolation: coding_sandbox agents must never mutate business Foundry Ontology state.
            if tool_name == "mcp.call"
                && let Ok(mcp_req) = serde_json::from_value::<McpCallRequest>(args.clone())
                && let Some(server) = scoped_server
                && is_foundry_pinned_mcp_server(server)
            {
                let discovered_ann = discovered_tool_annotations_from_server(server, &mcp_req.tool);
                if is_ontology_mutating_mcp_tool(
                    &mcp_req.tool,
                    discovered_ann.as_ref(),
                    oag.fail_closed_write_classification,
                ) {
                    return Ok(Some(OagViolation {
                        code: "coding_sandbox_foundry_write_forbidden",
                        reason: format!(
                            "coding_sandbox lane cannot invoke mutating Foundry Ontology tool '{}' on server '{}'",
                            mcp_req.tool, server.name
                        ),
                        lane,
                        details: json!({
                            "tool": tool_name,
                            "mcp_server": server.name,
                            "mcp_tool": mcp_req.tool,
                        }),
                    }));
                }
            }
            Ok(None)
        }
        ExecutionLane::Oag => {
            if !oag.allows_builtin_tool(tool_name) {
                return Ok(Some(OagViolation {
                    code: "oag_disallowed_tool_invocation",
                    reason: format!(
                        "tool '{tool_name}' is forbidden in OAG lane (allowed: {})",
                        oag.allowed_builtin_tools.join(", ")
                    ),
                    lane,
                    details: json!({
                        "tool": tool_name,
                        "allowed_builtin_tools": oag.allowed_builtin_tools,
                    }),
                }));
            }
            if tool_name == "mcp.call" && oag.require_foundry_pinned_mcp {
                let Some(server) = scoped_server else {
                    return Ok(Some(OagViolation {
                        code: "oag_unregistered_or_unscoped_mcp_server",
                        reason: "OAG lane requires mcp.call to target an active, scoped Foundry MCP server with pinned_ontology".to_string(),
                        lane,
                        details: json!({
                            "tool": tool_name,
                            "requested_server": args.get("server").cloned().unwrap_or(Value::Null),
                        }),
                    }));
                };
                if let Err(reason) = validate_governed_foundry_mcp_server(server, &oag) {
                    return Ok(Some(OagViolation {
                        code: "oag_unpinned_or_non_foundry_mcp_server",
                        reason,
                        lane,
                        details: json!({
                            "tool": tool_name,
                            "mcp_server_id": server.id,
                            "mcp_server": server.name,
                        }),
                    }));
                }
            }
            Ok(None)
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn enforce_runtime_tool_invocation(
    state: &AppState,
    policy: &PolicyConfig,
    session_id: Uuid,
    agent: &Agent,
    agent_version: Option<&AgentVersion>,
    tool_name: &str,
    args: &Value,
    scoped_server: Option<&McpServerRecord>,
    stage: &str,
    actor_type: &str,
    resource_id: Option<Uuid>,
) -> Result<(), AppError> {
    let oag = policy.effective_oag_policy();
    if oag.mode == OagMode::Off {
        return Ok(());
    }
    if let Some(violation) = evaluate_runtime_tool_violation(
        policy,
        agent,
        agent_version,
        tool_name,
        args,
        scoped_server,
    )? {
        return handle_violation(
            state,
            &oag,
            Some(session_id),
            actor_type,
            "tool_call",
            resource_id.or(Some(session_id)),
            stage,
            violation,
        )
        .await;
    }
    Ok(())
}

pub(crate) async fn record_oag_session_loop_grant_violation(
    state: &AppState,
    policy: &PolicyConfig,
    session_id: Uuid,
    agent: &Agent,
) -> Result<(), AppError> {
    let oag = policy.effective_oag_policy();
    if oag.mode == OagMode::Off {
        return Ok(());
    }
    let payload = json!({
        "code": "oag_missing_task_grant",
        "reason": "OAG session loop without an active TaskGrant denied all execution tools",
        "mode": oag.mode.as_str(),
        "lane": ExecutionLane::Oag.as_str(),
        "stage": "session_loop_tool_catalog",
        "enforced": oag.mode == OagMode::Strict,
        "details": {"agent_id": agent.id},
    });
    let _ = state
        .append_event(
            "system",
            Some(session_id),
            session_id,
            OAG_POLICY_VIOLATION_EVENT,
            payload.clone(),
        )
        .await;
    let _ = state
        .append_audit_log(new_audit_log(
            Some(session_id),
            "system",
            Some(session_id),
            OAG_POLICY_VIOLATION_EVENT,
            "session",
            Some(session_id),
            payload,
        ))
        .await;
    Ok(())
}
