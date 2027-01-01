use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthenticatedRuntimeBridgeContext, CreateRuntimeBridgeTokenInput,
    ExecuteTool, RenderContextPacketRequest, RuntimeBridgeToken, RuntimeDelegatedAction, TaskGrant,
    ToolInvocationOrigin,
    context_packet_runtime::{
        execute_tool_invocation_with_id, extract_bearer_token, render_execution_context_for_packet,
    },
    execution::redact_runtime_adapter_event,
    new_audit_log,
    policy::agent_version_tool_enabled,
    runtime_adapter::{EventIngestionPolicy, RuntimeAdapterLogMode},
    semantic_synthesis_runtime::generate_and_persist_context_packet_for_task_grant,
    store_runtime_bridge::is_runtime_bridge_token,
    task_grant_remaining_budgets,
    workflow_task_grants::task_grant_allows_tool,
};

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const BRIDGE_SERVER_NAME: &str = "mdn-agents-runtime-bridge";
const BRIDGE_SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Explicitly allowlisted underlying platform tools that may be mapped through the
/// Forge Governance Bridge when permitted by BOTH `AgentVersion` AND `TaskGrant`.
/// `agent_cli.exec`, `codex.exec`, and internal control-plane tools are permanently excluded.
const BRIDGE_SEMANTIC_TOOL_MAPPINGS: &[(&str, &str, &str, bool)] = &[
    (
        "forge_semantic_fetch",
        "semantic_object.fetch",
        "Fetch a scoped semantic object by object_id under the current TaskGrant",
        false,
    ),
    (
        "forge_semantic_search",
        "semantic_object.search",
        "Search scoped semantic objects under the current TaskGrant",
        false,
    ),
    (
        "forge_semantic_expand",
        "semantic_link.expand",
        "Expand semantic links from an authorized semantic object",
        false,
    ),
];

const BRIDGE_GOVERNED_TOOL_MAPPINGS: &[(&str, &str, &str, bool)] = &[
    (
        "forge_tool_file_read",
        "file.read",
        "Read a file inside the bound session workspace",
        false,
    ),
    (
        "forge_tool_file_write",
        "file.write",
        "Write a file inside the bound session workspace (approval-gated by policy)",
        true,
    ),
    (
        "forge_tool_sql_get_schema",
        "sql.get_schema",
        "Inspect allowed read-only SQL schema metadata",
        false,
    ),
    (
        "forge_tool_sql_query",
        "sql.query",
        "Execute a governed read-only SQL query",
        false,
    ),
    (
        "forge_tool_artifact_create",
        "artifact.create",
        "Create a durable artifact attached to the bound session",
        true,
    ),
    (
        "forge_tool_approval_request",
        "approval.request",
        "Request an explicit operator approval before proceeding",
        true,
    ),
    (
        "forge_tool_mcp_call",
        "mcp.call",
        "Invoke an external MCP server tool through Forge policy and approval commit binding",
        true,
    ),
    (
        "forge_tool_native_connector_call",
        "native.connector.call",
        "Invoke a governed native connector operation through Forge approval commit binding",
        true,
    ),
    (
        "forge_tool_shell_exec",
        "shell.exec",
        "Run a governed shell command inside the bound session workspace",
        true,
    ),
];

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/runtime-bridge/mcp", post(handle_mcp_rpc))
        .route(
            "/api/runtime-bridge/v1/subgrants",
            post(handle_bridge_subgrant),
        )
        .route("/api/runtime-bridge/v1/events", post(handle_bridge_events))
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    jsonrpc: Option<String>,
    #[serde(default)]
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Serialize)]
struct JsonRpcSuccess {
    jsonrpc: &'static str,
    id: Value,
    result: Value,
}

#[derive(Debug, Serialize)]
struct JsonRpcErrorBody {
    code: i32,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

#[derive(Debug, Serialize)]
struct JsonRpcFailure {
    jsonrpc: &'static str,
    id: Value,
    error: JsonRpcErrorBody,
}

fn rpc_ok(id: Value, result: Value) -> Value {
    serde_json::to_value(JsonRpcSuccess {
        jsonrpc: "2.0",
        id,
        result,
    })
    .unwrap_or_else(|_| json!({"jsonrpc": "2.0", "result": {}}))
}

fn rpc_err(id: Value, code: i32, message: impl Into<String>, data: Option<Value>) -> Value {
    serde_json::to_value(JsonRpcFailure {
        jsonrpc: "2.0",
        id,
        error: JsonRpcErrorBody {
            code,
            message: message.into(),
            data,
        },
    })
    .unwrap_or_else(
        |_| json!({"jsonrpc": "2.0", "error": {"code": -32603, "message": "internal error"}}),
    )
}

#[derive(Debug, Deserialize)]
struct BridgeSubgrantRequest {
    #[serde(default)]
    objective: Option<String>,
    #[serde(default)]
    risk_level: Option<String>,
    #[serde(default)]
    expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    max_turns: Option<i32>,
    #[serde(default)]
    max_tool_calls: Option<i32>,
    #[serde(default)]
    max_runtime_seconds: Option<i32>,
    #[serde(default)]
    max_cost_usd_micros: Option<i64>,
    #[serde(default)]
    semantic_scopes: Option<Value>,
    #[serde(default)]
    memory_scope: Option<Value>,
    #[serde(default)]
    tool_scope: Option<Value>,
    #[serde(default)]
    connector_scope: Option<Value>,
    #[serde(default)]
    approval_policy: Option<Value>,
    #[serde(default)]
    external_effects: Option<Value>,
    #[serde(default)]
    ttl_seconds: Option<i64>,
    #[serde(default)]
    idempotency_key: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BridgeEventItem {
    #[serde(default)]
    cursor: Option<String>,
    event_type: String,
    #[serde(default)]
    payload: Value,
    #[serde(default)]
    external_run_ref: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BridgeEventsRequest {
    #[serde(default)]
    external_run_ref: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    events: Vec<BridgeEventItem>,
}

fn extract_bridge_bearer_token(headers: &HeaderMap) -> Result<&str, AppError> {
    let token = extract_bearer_token(headers).ok_or_else(|| {
        AppError::unauthorized("runtime bridge requires Authorization: Bearer mf_rtb_<token>")
    })?;
    if !is_runtime_bridge_token(token) {
        return Err(AppError::unauthorized(
            "runtime bridge accepts only mf_rtb_ scoped tokens",
        ));
    }
    Ok(token)
}

fn bridge_tool_mapping(bridge_name: &str) -> Option<(&'static str, bool)> {
    for (name, underlying, _, is_write) in BRIDGE_SEMANTIC_TOOL_MAPPINGS
        .iter()
        .chain(BRIDGE_GOVERNED_TOOL_MAPPINGS.iter())
    {
        if *name == bridge_name {
            return Some((*underlying, *is_write));
        }
    }
    None
}

fn is_write_mcp_request(req: &JsonRpcRequest) -> bool {
    if req.method != "tools/call" {
        return false;
    }
    let Some(tool_name) = req.params.get("name").and_then(Value::as_str) else {
        return false;
    };
    if tool_name == "forge_context_read" {
        return false;
    }
    if tool_name == "forge_subtask_request_grant" {
        return true;
    }
    bridge_tool_mapping(tool_name)
        .map(|(_, is_write)| is_write)
        .unwrap_or(true)
}

fn strip_authoritative_override_keys(args: &Value) -> Value {
    match args {
        Value::Object(map) => {
            let mut cleaned = Map::new();
            for (key, value) in map {
                if matches!(
                    key.as_str(),
                    "session_id"
                        | "task_grant_id"
                        | "context_packet_id"
                        | "tenant_id"
                        | "workflow_run_id"
                        | "workflow_step_run_id"
                        | "idempotency_key"
                        | "_meta"
                ) {
                    continue;
                }
                let sanitized_value = if key == "args" && value.is_object() {
                    strip_authoritative_override_keys(value)
                } else {
                    value.clone()
                };
                cleaned.insert(key.clone(), sanitized_value);
            }
            Value::Object(cleaned)
        }
        other => other.clone(),
    }
}

fn caller_mcp_idempotency_key(params: &Value) -> Option<&str> {
    ["_meta", "arguments"].into_iter().find_map(|field| {
        params[field]["idempotency_key"]
            .as_str()
            .map(str::trim)
            .filter(|key| !key.is_empty())
    })
}

fn extract_mcp_idempotency_key(req: &JsonRpcRequest, token: &RuntimeBridgeToken) -> String {
    if let Some(key) = caller_mcp_idempotency_key(&req.params) {
        return key.to_string();
    }
    // Preserve the JSON type of the RPC id. Only the token record's UUID is public.
    let id = match &req.id {
        Value::String(_) | Value::Number(_) => req.id.to_string(),
        _ => Uuid::new_v4().to_string(),
    };
    let digest = crate::session_loop_runtime::canonical_json_args_sha256(&json!({
        "name": req.params["name"],
        "arguments": req.params.get("arguments").unwrap_or(&json!({})),
    }));
    format!(
        "attempt:{}:token:{}:call:{id}:{digest}",
        token.attempt_id, token.id
    )
}

fn bridge_tool_input_schema(bridge_name: &str) -> Value {
    match bridge_name {
        "forge_context_read" => json!({
            "type": "object",
            "properties": {
                "max_prompt_tokens": { "type": "integer", "minimum": 1 },
                "max_objects": { "type": "integer", "minimum": 1 },
                "allow_full_content": { "type": "boolean" }
            },
            "additionalProperties": false
        }),
        "forge_subtask_request_grant" => json!({
            "type": "object",
            "properties": {
                "objective": { "type": "string" },
                "risk_level": { "type": "string" },
                "max_turns": { "type": "integer", "minimum": 1 },
                "max_tool_calls": { "type": "integer", "minimum": 1 },
                "max_runtime_seconds": { "type": "integer", "minimum": 1 },
                "max_cost_usd_micros": { "type": "integer", "minimum": 1 },
                "semantic_scopes": { "type": "object" },
                "memory_scope": { "type": "object" },
                "tool_scope": { "type": "object" },
                "connector_scope": { "type": "object" },
                "approval_policy": { "type": "object" },
                "external_effects": { "type": "object" },
                "ttl_seconds": { "type": "integer", "minimum": 30 },
                "idempotency_key": { "type": "string" }
            }
        }),
        _ => json!({
            "type": "object",
            "properties": {
                "idempotency_key": { "type": "string" }
            },
            "additionalProperties": true
        }),
    }
}

async fn scoped_bridge_tools_for_context(
    state: &AppState,
    auth: &AuthenticatedRuntimeBridgeContext,
) -> Result<Vec<Value>, AppError> {
    scoped_bridge_tools_for_session_grant(state, auth.token.session_id, &auth.task_grant).await
}

pub(crate) async fn scoped_bridge_tools_for_session_grant(
    state: &AppState,
    session_id: Uuid,
    task_grant: &TaskGrant,
) -> Result<Vec<Value>, AppError> {
    let agent_version = state.agent_version_for_session(session_id).await?;
    let agent = state.get_agent(agent_version.agent_id).await?;
    let policy = state.policy_for_session(session_id).await?;
    let oag = policy.effective_oag_policy();
    let lane = crate::oag_policy::execution_lane_for_agent(&agent, Some(&agent_version))?;

    let mut tools = vec![json!({
        "name": "forge_context_read",
        "description": "Read the rendered semantic execution context bound to this delegated step",
        "inputSchema": bridge_tool_input_schema("forge_context_read"),
        "annotations": {
            "readOnlyHint": true,
            "destructiveHint": false
        }
    })];

    for (bridge_name, underlying_tool, description, is_write) in BRIDGE_SEMANTIC_TOOL_MAPPINGS
        .iter()
        .chain(BRIDGE_GOVERNED_TOOL_MAPPINGS.iter())
    {
        // Permanently exclude nested harness execution tools.
        if matches!(*underlying_tool, "agent_cli.exec" | "codex.exec") {
            continue;
        }
        if oag.mode == crate::policy::OagMode::Strict {
            match lane {
                crate::policy::ExecutionLane::Oag => {
                    if !oag.allows_builtin_tool(underlying_tool) {
                        continue;
                    }
                }
                crate::policy::ExecutionLane::CodingSandbox => {
                    if !oag.allow_coding_sandbox_lane {
                        continue;
                    }
                }
            }
        }
        if !agent_version_tool_enabled(&agent_version, underlying_tool) {
            continue;
        }
        if !task_grant_allows_tool(task_grant, underlying_tool) {
            continue;
        }
        let policy_eval = policy.evaluate_tool_for_agent_version_with_args(
            underlying_tool,
            &json!({}),
            &agent_version,
        );
        if policy_eval.decision == "denied" {
            continue;
        }
        tools.push(json!({
            "name": bridge_name,
            "description": description,
            "inputSchema": bridge_tool_input_schema(bridge_name),
            "annotations": {
                "readOnlyHint": !*is_write,
                "destructiveHint": *is_write,
                "underlyingTool": underlying_tool,
                "policyDecision": policy_eval.decision,
                "riskLevel": policy_eval.risk_level
            }
        }));
    }

    if task_grant.status == "active" {
        tools.push(json!({
            "name": "forge_subtask_request_grant",
            "description": "Request a narrowed child TaskGrant and derived RuntimeBridgeToken within parent grant bounds",
            "inputSchema": bridge_tool_input_schema("forge_subtask_request_grant"),
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false
            }
        }));
    }

    Ok(tools)
}

async fn execute_bridge_subgrant(
    state: &AppState,
    auth: &AuthenticatedRuntimeBridgeContext,
    req: BridgeSubgrantRequest,
) -> Result<Value, AppError> {
    let parent = &auth.task_grant;
    let now = Utc::now();
    let policy = state.policy_for_session(auth.token.session_id).await?;
    let defaults = &policy.defaults;
    let parent_lineage = state.task_grant_lineage(parent.id).await?;
    let child_depth = parent_lineage.len();
    if child_depth > defaults.max_delegation_depth {
        return Err(AppError::forbidden(format!(
            "task grant delegation depth {child_depth} exceeds maximum allowed depth {}",
            defaults.max_delegation_depth
        )));
    }
    let remaining = task_grant_remaining_budgets(parent, now, defaults)?;
    let expires_at = match (parent.expires_at, req.expires_at) {
        (Some(parent_exp), Some(req_exp)) => {
            if req_exp > parent_exp {
                return Err(AppError::bad_request(
                    "child task grant expires_at cannot exceed parent grant expires_at",
                ));
            }
            Some(req_exp)
        }
        (Some(parent_exp), None) => Some(parent_exp),
        (None, req_exp) => req_exp,
    };

    let semantic_scopes_narrowed = req.semantic_scopes.is_some();
    let child_grant = TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: parent.workflow_run_id,
        workflow_step_run_id: Some(auth.step.id),
        session_id: Some(auth.token.session_id),
        parent_grant_id: Some(parent.id),
        source_event_id: parent.source_event_id,
        source_handoff_id: parent.source_handoff_id,
        issuer_subject: format!("runtime_bridge:{}", auth.token.id),
        grantee_agent_id: parent.grantee_agent_id,
        grantee_session_id: Some(auth.token.session_id),
        agent_class: parent.agent_class.clone(),
        objective: req
            .objective
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| format!("Subtask under {}", parent.objective)),
        risk_level: req.risk_level.unwrap_or_else(|| parent.risk_level.clone()),
        status: "active".to_string(),
        expires_at,
        max_turns: req
            .max_turns
            .or(remaining.max_turns)
            .or(Some(defaults.max_turns)),
        max_tool_calls: req
            .max_tool_calls
            .or(remaining.max_tool_calls)
            .or(Some(defaults.max_tool_calls)),
        max_runtime_seconds: req
            .max_runtime_seconds
            .or(remaining.max_runtime_seconds)
            .or(Some(defaults.max_runtime_seconds)),
        max_cost_usd_micros: req
            .max_cost_usd_micros
            .or(remaining.max_cost_usd_micros)
            .or(Some(defaults.max_cost_usd_micros)),
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: req
            .semantic_scopes
            .unwrap_or_else(|| parent.semantic_scopes.clone()),
        memory_scope: req
            .memory_scope
            .unwrap_or_else(|| parent.memory_scope.clone()),
        tool_scope: req.tool_scope.unwrap_or_else(|| parent.tool_scope.clone()),
        connector_scope: req
            .connector_scope
            .unwrap_or_else(|| parent.connector_scope.clone()),
        approval_policy: req
            .approval_policy
            .unwrap_or_else(|| parent.approval_policy.clone()),
        external_effects: req
            .external_effects
            .unwrap_or_else(|| parent.external_effects.clone()),
        context_packet_id: None,
        policy_revision_id: parent.policy_revision_id,
        immutable_args_hash: None,
        audit_trace_id: parent.audit_trace_id,
        created_at: now,
        updated_at: now,
    };

    let created_grant = state
        .create_subgrant_for_bridge(parent.id, child_grant)
        .await?;
    let child_context_packet = generate_and_persist_context_packet_for_task_grant(
        state,
        auth.token.session_id,
        auth.workflow_run.clone(),
        created_grant.clone(),
        &auth.context_packet,
        semantic_scopes_narrowed,
    )
    .await?;
    let created_grant = state
        .update_task_grant_context_packet(created_grant.id, child_context_packet.id)
        .await?;

    let remaining_parent_ttl = (auth.token.expires_at - now).num_seconds().max(30);
    let child_ttl = req
        .ttl_seconds
        .map(|ttl| ttl.clamp(30, remaining_parent_ttl))
        .unwrap_or(remaining_parent_ttl);

    let (child_token, raw_child_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: auth.token.workflow_run_id,
            workflow_step_run_id: auth.token.workflow_step_run_id,
            session_id: auth.token.session_id,
            task_grant_id: created_grant.id,
            context_packet_id: child_context_packet.id,
            parent_bridge_token_id: Some(auth.token.id),
            attempt_id: auth.token.attempt_id,
            worker_id: auth.token.worker_id.clone(),
            adapter_name: auth.token.adapter_name.clone(),
            allowed_surface: auth.token.allowed_surface.clone(),
            ttl_seconds: child_ttl,
        })
        .await?;

    state
        .append_audit_log(new_audit_log(
            Some(auth.token.session_id),
            "runtime_bridge",
            Some(auth.token.id),
            "runtime_bridge.subgrant.issued",
            "task_grant",
            Some(created_grant.id),
            json!({
                "parent_task_grant_id": parent.id,
                "child_task_grant_id": created_grant.id,
                "child_context_packet_id": child_context_packet.id,
                "parent_bridge_token_id": auth.token.id,
                "child_bridge_token_id": child_token.id,
                "workflow_run_id": auth.token.workflow_run_id,
                "workflow_step_run_id": auth.token.workflow_step_run_id,
                "attempt_id": auth.token.attempt_id,
                "tool_scope": created_grant.tool_scope,
                "expires_at": child_token.expires_at,
            }),
        ))
        .await?;

    Ok(json!({
        "status": "issued",
        "context_packet_id": child_context_packet.id,
        "task_grant": created_grant,
        "bridge_token": {
            "id": child_token.id,
            "parent_bridge_token_id": child_token.parent_bridge_token_id,
            "context_packet_id": child_token.context_packet_id,
            "token": raw_child_token,
            "expires_at": child_token.expires_at,
            "attempt_id": child_token.attempt_id,
        }
    }))
}

async fn handle_mcp_rpc(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Result<Json<Value>, AppError> {
    if req.jsonrpc.as_deref() != Some("2.0") {
        return Ok(Json(rpc_err(
            req.id,
            -32600,
            "invalid JSON-RPC version: expected 2.0",
            None,
        )));
    }
    let raw_token = extract_bridge_bearer_token(&headers)?;
    let is_write = is_write_mcp_request(&req);
    let (auth, blocked_write) = match state
        .authenticate_runtime_bridge_token(raw_token, is_write)
        .await
    {
        Ok(auth) => (auth, None),
        // Only a default tool key can identify an exact retry. Keep the write
        // conflict until the read-only lookup below finds its pending approval.
        Err(error)
            if error.status == axum::http::StatusCode::CONFLICT
                && is_write
                && req.params["name"]
                    .as_str()
                    .and_then(bridge_tool_mapping)
                    .is_some()
                && caller_mcp_idempotency_key(&req.params).is_none() =>
        {
            let auth = state
                .authenticate_runtime_bridge_token(raw_token, false)
                .await?;
            if auth.step.status != "waiting_approval" {
                return Err(error);
            }
            (auth, Some(error))
        }
        Err(error) => return Err(error),
    };

    match req.method.as_str() {
        "initialize" => Ok(Json(rpc_ok(
            req.id,
            json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": {
                        "listChanged": false
                    }
                },
                "serverInfo": {
                    "name": BRIDGE_SERVER_NAME,
                    "version": BRIDGE_SERVER_VERSION
                },
                "bridgeContext": {
                    "workflow_run_id": auth.token.workflow_run_id,
                    "workflow_step_run_id": auth.token.workflow_step_run_id,
                    "session_id": auth.token.session_id,
                    "task_grant_id": auth.token.task_grant_id,
                    "context_packet_id": auth.token.context_packet_id,
                    "attempt_id": auth.token.attempt_id,
                    "adapter_name": auth.token.adapter_name
                }
            }),
        ))),
        "ping" => Ok(Json(rpc_ok(req.id, json!({})))),
        "tools/list" => {
            let tools = scoped_bridge_tools_for_context(&state, &auth).await?;
            Ok(Json(rpc_ok(req.id, json!({ "tools": tools }))))
        }
        "tools/call" => {
            let Some(bridge_tool_name) = req.params.get("name").and_then(Value::as_str) else {
                return Ok(Json(rpc_err(
                    req.id,
                    -32602,
                    "tools/call requires params.name",
                    None,
                )));
            };
            let raw_args = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            if bridge_tool_name == "forge_context_read" {
                let render_req = RenderContextPacketRequest {
                    max_prompt_tokens: raw_args
                        .get("max_prompt_tokens")
                        .and_then(Value::as_u64)
                        .map(|v| v as usize),
                    max_objects: raw_args
                        .get("max_objects")
                        .and_then(Value::as_u64)
                        .map(|v| v as usize),
                    max_summary_chars: raw_args
                        .get("max_summary_chars")
                        .and_then(Value::as_u64)
                        .map(|v| v as usize),
                    max_policy_reminders: raw_args
                        .get("max_policy_reminders")
                        .and_then(Value::as_u64)
                        .map(|v| v as usize),
                    allow_full_content: raw_args.get("allow_full_content").and_then(Value::as_bool),
                    allow_on_demand_fetch: raw_args
                        .get("allow_on_demand_fetch")
                        .and_then(Value::as_bool),
                };
                let rendered =
                    render_execution_context_for_packet(&state, &auth.context_packet, render_req)
                        .await?;
                let payload = json!({
                    "context_packet_id": auth.token.context_packet_id,
                    "session_id": auth.token.session_id,
                    "task_grant_id": auth.token.task_grant_id,
                    "rendered_context": rendered
                });
                return Ok(Json(rpc_ok(
                    req.id,
                    json!({
                        "content": [{ "type": "text", "text": payload.to_string() }],
                        "structuredContent": payload,
                        "isError": false
                    }),
                )));
            }

            let idempotency_key = extract_mcp_idempotency_key(&req, &auth.token);
            if bridge_tool_name == "forge_subtask_request_grant" {
                let now = Utc::now();
                let (action_record, claimed_new) = state
                    .claim_or_get_runtime_delegated_action(RuntimeDelegatedAction {
                        id: Uuid::new_v4(),
                        tenant_id: auth.token.tenant_id,
                        workflow_run_id: auth.token.workflow_run_id,
                        workflow_step_run_id: auth.token.workflow_step_run_id,
                        session_id: auth.token.session_id,
                        attempt_id: auth.token.attempt_id,
                        idempotency_key: idempotency_key.clone(),
                        action_kind: "subgrant".to_string(),
                        tool_name: bridge_tool_name.to_string(),
                        tool_call_id: None,
                        approval_id: None,
                        status: "pending".to_string(),
                        response_payload: json!({}),
                        created_at: now,
                        updated_at: now,
                    })
                    .await?;
                if !claimed_new {
                    if action_record.status == "pending" {
                        return Err(AppError::conflict(
                            "idempotent_action_in_progress: subgrant request with this idempotency_key is still executing",
                        ));
                    }
                    let mut cached = action_record.response_payload.clone();
                    if let Some(obj) = cached.as_object_mut() {
                        obj.insert("idempotent_replay".to_string(), json!(true));
                    }
                    return Ok(Json(rpc_ok(
                        req.id,
                        json!({
                            "content": [{ "type": "text", "text": cached.to_string() }],
                            "structuredContent": cached,
                            "isError": action_record.status == "denied" || action_record.status == "failed"
                        }),
                    )));
                }
                let subgrant_req: BridgeSubgrantRequest = serde_json::from_value(raw_args)
                    .map_err(|error| {
                        AppError::bad_request(format!("invalid subgrant request: {error}"))
                    })?;
                match execute_bridge_subgrant(&state, &auth, subgrant_req).await {
                    Ok(mut response) => {
                        let stored_payload = json!({
                            "status": "issued",
                            "context_packet_id": response["context_packet_id"],
                            "task_grant": response["task_grant"],
                            "bridge_token": {
                                "id": response["bridge_token"]["id"],
                                "parent_bridge_token_id": response["bridge_token"]["parent_bridge_token_id"],
                                "context_packet_id": response["bridge_token"]["context_packet_id"],
                                "expires_at": response["bridge_token"]["expires_at"],
                                "attempt_id": response["bridge_token"]["attempt_id"],
                            }
                        });
                        state
                            .settle_runtime_delegated_action(
                                action_record.id,
                                "completed",
                                None,
                                None,
                                stored_payload,
                            )
                            .await?;
                        if let Some(obj) = response.as_object_mut() {
                            obj.insert("idempotency_key".to_string(), json!(idempotency_key));
                        }
                        return Ok(Json(rpc_ok(
                            req.id,
                            json!({
                                "content": [{ "type": "text", "text": response.to_string() }],
                                "structuredContent": response,
                                "isError": false
                            }),
                        )));
                    }
                    Err(error) => {
                        let err_payload = json!({
                            "status": "denied",
                            "error": error.message.clone()
                        });
                        let _ = state
                            .settle_runtime_delegated_action(
                                action_record.id,
                                "denied",
                                None,
                                None,
                                err_payload.clone(),
                            )
                            .await;
                        return Ok(Json(rpc_ok(
                            req.id,
                            json!({
                                "content": [{ "type": "text", "text": err_payload.to_string() }],
                                "structuredContent": err_payload,
                                "isError": true
                            }),
                        )));
                    }
                }
            }

            let Some((underlying_tool, _is_write)) = bridge_tool_mapping(bridge_tool_name) else {
                return Ok(Json(rpc_err(
                    req.id,
                    -32601,
                    format!("bridge tool '{bridge_tool_name}' is not allowed or unknown"),
                    None,
                )));
            };

            // Enforce dynamic AgentVersion ∩ TaskGrant scoping before claiming idempotency
            let agent_version = state
                .agent_version_for_session(auth.token.session_id)
                .await?;
            let agent = state.get_agent(agent_version.agent_id).await?;
            let pre_policy = state.policy_for_session(auth.token.session_id).await?;
            let pre_scoped_server = if underlying_tool == "mcp.call" {
                serde_json::from_value::<crate::McpCallRequest>(raw_args.clone())
                    .ok()
                    .map(|req| (req.server, req.tool))
            } else {
                None
            };
            let resolved_bridge_server = if let Some((srv, tool)) = pre_scoped_server {
                state
                    .mcp_server_for_session_tool(auth.token.session_id, &srv, &tool)
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            crate::oag_policy::enforce_runtime_tool_invocation(
                &state,
                &pre_policy,
                auth.token.session_id,
                &agent,
                Some(&agent_version),
                underlying_tool,
                &raw_args,
                resolved_bridge_server.as_ref(),
                "runtime_bridge_tools_call",
                "runtime_bridge",
                Some(auth.token.id),
            )
            .await?;
            if !agent_version_tool_enabled(&agent_version, underlying_tool)
                || !task_grant_allows_tool(&auth.task_grant, underlying_tool)
            {
                return Err(AppError::forbidden(format!(
                    "bridge tool '{bridge_tool_name}' ({underlying_tool}) is outside scoped AgentVersion ∩ TaskGrant"
                )));
            }

            let (action_record, claimed_new) = if let Some(conflict) = blocked_write {
                let action = state
                    .list_runtime_delegated_actions_for_workflow_run(auth.token.workflow_run_id)
                    .await?
                    .into_iter()
                    .find(|action| {
                        action.workflow_step_run_id == auth.step.id
                            && action.session_id == auth.token.session_id
                            && action.attempt_id == auth.token.attempt_id
                            && action.idempotency_key == idempotency_key
                            && action.tool_name == underlying_tool
                            && action.status == "waiting_approval"
                            && action
                                .approval_id
                                .is_some_and(|id| auth.step.approval_ids.contains(&id))
                    })
                    .ok_or(conflict)?;
                (action, false)
            } else {
                let now = Utc::now();
                state
                    .claim_or_get_runtime_delegated_action(RuntimeDelegatedAction {
                        id: Uuid::new_v4(),
                        tenant_id: auth.token.tenant_id,
                        workflow_run_id: auth.token.workflow_run_id,
                        workflow_step_run_id: auth.token.workflow_step_run_id,
                        session_id: auth.token.session_id,
                        attempt_id: auth.token.attempt_id,
                        idempotency_key: idempotency_key.clone(),
                        action_kind: "tool".to_string(),
                        tool_name: underlying_tool.to_string(),
                        tool_call_id: None,
                        approval_id: None,
                        status: "pending".to_string(),
                        response_payload: json!({}),
                        created_at: now,
                        updated_at: now,
                    })
                    .await?
            };

            if !claimed_new {
                if action_record.status == "pending" {
                    return Err(AppError::conflict(
                        "idempotent_action_in_progress: tool call with this idempotency_key is still executing",
                    ));
                }
                let mut cached = action_record.response_payload.clone();
                if let Some(obj) = cached.as_object_mut() {
                    obj.insert("idempotent_replay".to_string(), json!(true));
                    obj.insert("idempotency_key".to_string(), json!(idempotency_key));
                }
                return Ok(Json(rpc_ok(
                    req.id,
                    json!({
                        "content": [{ "type": "text", "text": cached.to_string() }],
                        "structuredContent": cached,
                        "isError": matches!(action_record.status.as_str(), "denied" | "failed")
                    }),
                )));
            }

            // Authoritative context override: ignore any caller-supplied session/grant/tenant/step IDs,
            // and inject the token-bound context_packet_id for semantic context tools.
            let mut sanitized_args = strip_authoritative_override_keys(&raw_args);
            if matches!(
                underlying_tool,
                "semantic_object.fetch" | "semantic_object.search" | "semantic_link.expand"
            ) {
                if !sanitized_args.is_object() {
                    sanitized_args = json!({});
                }
                if let Some(obj) = sanitized_args.as_object_mut() {
                    obj.insert(
                        "context_packet_id".to_string(),
                        json!(auth.token.context_packet_id.to_string()),
                    );
                }
            }
            let args_sha256 =
                crate::session_loop_runtime::canonical_json_args_sha256(&sanitized_args);
            let policy = state.policy_for_session(auth.token.session_id).await?;
            let repeated_error_threshold = policy.defaults.repeated_error_threshold.max(1);
            let prior_actions = state
                .list_runtime_delegated_actions_for_workflow_run(auth.token.workflow_run_id)
                .await?;
            let (prior_streak, prior_err_sig) = trailing_bridge_failure_streak(
                &prior_actions,
                auth.token.session_id,
                auth.token.attempt_id,
                action_record.id,
                underlying_tool,
                &args_sha256,
            );
            if prior_streak >= repeated_error_threshold
                && let Some(last_err_sig) = prior_err_sig.as_deref()
            {
                let circuit_payload = json!({
                    "status": "circuit_broken",
                    "tool": underlying_tool,
                    "circuit_broken": true,
                    "retryable": false,
                    "reason": "repeated_identical_tool_error",
                    "args_sha256": args_sha256,
                    "error_signature": last_err_sig,
                    "consecutive_failures": prior_streak,
                    "threshold": repeated_error_threshold,
                    "error": format!(
                        "loop_stall_circuit_broken: repeated identical tool error for {underlying_tool} ({prior_streak} consecutive failures)"
                    ),
                    "idempotency_key": idempotency_key,
                });
                let _ = state
                    .settle_runtime_delegated_action(
                        action_record.id,
                        "failed",
                        None,
                        None,
                        circuit_payload.clone(),
                    )
                    .await;
                let _ = record_bridge_loop_stall_circuit_broken(
                    &state,
                    &auth,
                    underlying_tool,
                    &args_sha256,
                    last_err_sig,
                    prior_streak,
                    repeated_error_threshold,
                )
                .await;
                return Ok(Json(rpc_ok(
                    req.id,
                    json!({
                        "content": [{ "type": "text", "text": circuit_payload.to_string() }],
                        "structuredContent": circuit_payload,
                        "isError": true
                    }),
                )));
            }
            let execute_input = ExecuteTool {
                session_id: auth.token.session_id,
                task_grant_id: Some(auth.token.task_grant_id),
                args: sanitized_args,
            };

            match execute_tool_invocation_with_id(
                &state,
                underlying_tool,
                execute_input,
                ToolInvocationOrigin::DelegatedBridge,
            )
            .await
            {
                Ok((executed_tool_call_id, result)) => {
                    let result_status = result.get("status").and_then(Value::as_str);
                    if matches!(
                        result_status,
                        Some("approval_required" | "approval_requested")
                    ) {
                        let approval_id = result
                            .get("approval_id")
                            .and_then(Value::as_str)
                            .and_then(|value| Uuid::parse_str(value).ok());
                        let tool_call_id = Some(executed_tool_call_id);
                        let resume_after_event_seq = state
                            .list_events(auth.token.session_id)
                            .await
                            .ok()
                            .and_then(|events| events.last().map(|event| event.seq))
                            .unwrap_or(0);

                        if let Some(aid) = approval_id {
                            state
                                .mark_delegated_step_waiting_approval_from_bridge(
                                    auth.step.id,
                                    auth.token.attempt_id,
                                    resume_after_event_seq,
                                    aid,
                                    tool_call_id,
                                )
                                .await?;
                        }

                        let response = json!({
                            "status": "approval_required",
                            "tool_status": result_status,
                            "action_directive": "suspend_and_await_resume",
                            "approval_id": approval_id,
                            "tool_call_id": tool_call_id,
                            "resume_after_event_seq": resume_after_event_seq,
                            "reason": result.get("reason").cloned().unwrap_or(Value::Null),
                            "idempotency_key": idempotency_key,
                        });
                        state
                            .settle_runtime_delegated_action(
                                action_record.id,
                                "waiting_approval",
                                tool_call_id,
                                approval_id,
                                response.clone(),
                            )
                            .await?;

                        Ok(Json(rpc_ok(
                            req.id,
                            json!({
                                "content": [{ "type": "text", "text": response.to_string() }],
                                "structuredContent": response,
                                "isError": false
                            }),
                        )))
                    } else if let Some(err_sig) =
                        crate::session_loop_runtime::extract_tool_result_error_signature(&result)
                    {
                        let consecutive_failures =
                            if prior_err_sig.as_deref() == Some(err_sig.as_str()) {
                                prior_streak + 1
                            } else {
                                1
                            };
                        let circuit_broken = consecutive_failures >= repeated_error_threshold;
                        let mut response = json!({
                            "status": if circuit_broken { "circuit_broken" } else { "failed" },
                            "tool": underlying_tool,
                            "tool_call_id": executed_tool_call_id,
                            "result": result,
                            "args_sha256": args_sha256,
                            "error_signature": err_sig,
                            "consecutive_failures": consecutive_failures,
                            "threshold": repeated_error_threshold,
                            "circuit_broken": circuit_broken,
                            "retryable": !circuit_broken,
                            "idempotency_key": idempotency_key,
                        });
                        if circuit_broken {
                            response["reason"] = json!("repeated_identical_tool_error");
                            response["error"] = json!(format!(
                                "loop_stall_circuit_broken: repeated identical tool error for {underlying_tool} ({consecutive_failures} consecutive failures)"
                            ));
                            let _ = record_bridge_loop_stall_circuit_broken(
                                &state,
                                &auth,
                                underlying_tool,
                                &args_sha256,
                                &err_sig,
                                consecutive_failures,
                                repeated_error_threshold,
                            )
                            .await;
                        }
                        state
                            .settle_runtime_delegated_action(
                                action_record.id,
                                "failed",
                                Some(executed_tool_call_id),
                                None,
                                response.clone(),
                            )
                            .await?;
                        Ok(Json(rpc_ok(
                            req.id,
                            json!({
                                "content": [{ "type": "text", "text": response.to_string() }],
                                "structuredContent": response,
                                "isError": true
                            }),
                        )))
                    } else {
                        let response = json!({
                            "status": "completed",
                            "tool": underlying_tool,
                            "tool_call_id": executed_tool_call_id,
                            "result": result,
                            "args_sha256": args_sha256,
                            "idempotency_key": idempotency_key,
                        });
                        state
                            .settle_runtime_delegated_action(
                                action_record.id,
                                "completed",
                                Some(executed_tool_call_id),
                                None,
                                response.clone(),
                            )
                            .await?;
                        Ok(Json(rpc_ok(
                            req.id,
                            json!({
                                "content": [{ "type": "text", "text": response.to_string() }],
                                "structuredContent": response,
                                "isError": false
                            }),
                        )))
                    }
                }
                Err(error) => {
                    let err_sig =
                        crate::session_loop_runtime::normalize_tool_error_signature(&error.message);
                    let consecutive_failures = if prior_err_sig.as_deref() == Some(err_sig.as_str())
                    {
                        prior_streak + 1
                    } else {
                        1
                    };
                    let circuit_broken = consecutive_failures >= repeated_error_threshold;
                    let action_status =
                        if error.status == axum::http::StatusCode::FORBIDDEN && !circuit_broken {
                            "denied"
                        } else {
                            "failed"
                        };
                    let mut err_payload = json!({
                        "status": if circuit_broken { "circuit_broken" } else { action_status },
                        "tool": underlying_tool,
                        "error": error.message.clone(),
                        "args_sha256": args_sha256,
                        "error_signature": err_sig,
                        "consecutive_failures": consecutive_failures,
                        "threshold": repeated_error_threshold,
                        "circuit_broken": circuit_broken,
                        "retryable": !circuit_broken,
                        "idempotency_key": idempotency_key,
                    });
                    if circuit_broken {
                        err_payload["reason"] = json!("repeated_identical_tool_error");
                        let _ = record_bridge_loop_stall_circuit_broken(
                            &state,
                            &auth,
                            underlying_tool,
                            &args_sha256,
                            &err_sig,
                            consecutive_failures,
                            repeated_error_threshold,
                        )
                        .await;
                    }
                    let _ = state
                        .settle_runtime_delegated_action(
                            action_record.id,
                            action_status,
                            None,
                            None,
                            err_payload.clone(),
                        )
                        .await;
                    Ok(Json(rpc_ok(
                        req.id,
                        json!({
                            "content": [{ "type": "text", "text": err_payload.to_string() }],
                            "structuredContent": err_payload,
                            "isError": true
                        }),
                    )))
                }
            }
        }
        other => Ok(Json(rpc_err(
            req.id,
            -32601,
            format!("unsupported MCP method '{other}'"),
            None,
        ))),
    }
}

async fn handle_bridge_subgrant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BridgeSubgrantRequest>,
) -> Result<Json<Value>, AppError> {
    let raw_token = extract_bridge_bearer_token(&headers)?;
    let auth = state
        .authenticate_runtime_bridge_token(raw_token, true)
        .await?;
    let idempotency_key = req
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    if let Some(key) = idempotency_key {
        let now = Utc::now();
        let (action_record, claimed_new) = state
            .claim_or_get_runtime_delegated_action(RuntimeDelegatedAction {
                id: Uuid::new_v4(),
                tenant_id: auth.token.tenant_id,
                workflow_run_id: auth.token.workflow_run_id,
                workflow_step_run_id: auth.token.workflow_step_run_id,
                session_id: auth.token.session_id,
                attempt_id: auth.token.attempt_id,
                idempotency_key: key.clone(),
                action_kind: "subgrant".to_string(),
                tool_name: "forge_subtask_request_grant".to_string(),
                tool_call_id: None,
                approval_id: None,
                status: "pending".to_string(),
                response_payload: json!({}),
                created_at: now,
                updated_at: now,
            })
            .await?;
        if !claimed_new {
            if action_record.status == "pending" {
                return Err(AppError::conflict(
                    "idempotent_action_in_progress: subgrant request with this idempotency_key is still executing",
                ));
            }
            let mut cached = action_record.response_payload.clone();
            if let Some(obj) = cached.as_object_mut() {
                obj.insert("idempotent_replay".to_string(), json!(true));
            }
            return Ok(Json(cached));
        }
        match execute_bridge_subgrant(&state, &auth, req).await {
            Ok(response) => {
                let stored_payload = json!({
                    "status": "issued",
                    "context_packet_id": response["context_packet_id"],
                    "task_grant": response["task_grant"],
                    "bridge_token": {
                        "id": response["bridge_token"]["id"],
                        "parent_bridge_token_id": response["bridge_token"]["parent_bridge_token_id"],
                        "context_packet_id": response["bridge_token"]["context_packet_id"],
                        "expires_at": response["bridge_token"]["expires_at"],
                        "attempt_id": response["bridge_token"]["attempt_id"],
                    }
                });
                state
                    .settle_runtime_delegated_action(
                        action_record.id,
                        "completed",
                        None,
                        None,
                        stored_payload,
                    )
                    .await?;
                return Ok(Json(response));
            }
            Err(error) => {
                let _ = state
                    .settle_runtime_delegated_action(
                        action_record.id,
                        "denied",
                        None,
                        None,
                        json!({"status": "denied", "error": error.message.clone()}),
                    )
                    .await;
                return Err(error);
            }
        }
    }
    let response = execute_bridge_subgrant(&state, &auth, req).await?;
    Ok(Json(response))
}

async fn handle_bridge_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BridgeEventsRequest>,
) -> Result<Json<Value>, AppError> {
    let raw_token = extract_bridge_bearer_token(&headers)?;
    let auth = state
        .authenticate_runtime_bridge_token(raw_token, false)
        .await?;
    let policy = EventIngestionPolicy::from_runtime_envelope(&auth.workflow_run.runtime_envelope);
    let mut accepted_count = 0usize;
    let mut recorded_events = 0usize;
    let mut latest_cursor: Option<String> = None;
    let mut latest_external_ref: Option<String> = None;

    for (index, item) in req.events.into_iter().enumerate() {
        accepted_count += 1;
        if let Some(cursor) = item.cursor.filter(|value| !value.trim().is_empty()) {
            latest_cursor = Some(cursor);
        }
        if let Some(ext_ref) = item
            .external_run_ref
            .filter(|value| !value.trim().is_empty())
        {
            latest_external_ref = Some(ext_ref);
        }
        let redacted = redact_runtime_adapter_event(item.payload);
        if policy.records_raw_events() {
            state
                .append_event(
                    "runtime_adapter",
                    Some(auth.step.id),
                    auth.token.session_id,
                    "runtime_adapter.event",
                    json!({
                        "profile": auth.token.adapter_name,
                        "runtime_type": auth.token.adapter_name,
                        "log_mode": RuntimeAdapterLogMode::GenericJsonl.as_str(),
                        "adapter_event_type": item.event_type,
                        "event_index": index,
                        "source": "runtime_bridge",
                        "event": redacted,
                    }),
                )
                .await?;
            recorded_events += 1;
        }
        if policy.records_normalized_turn_metadata()
            && matches!(
                item.event_type.as_str(),
                "runtime.turn.started" | "runtime.item" | "runtime.turn.completed"
            )
        {
            state
                .append_event(
                    "runtime_adapter",
                    Some(auth.step.id),
                    auth.token.session_id,
                    &item.event_type,
                    json!({
                        "profile": auth.token.adapter_name,
                        "runtime_type": auth.token.adapter_name,
                        "source": "runtime_bridge",
                        "external_run_ref": latest_external_ref,
                        "cursor": latest_cursor,
                        "payload": redacted,
                    }),
                )
                .await?;
        }
    }

    if let Some(cursor) = req.cursor.filter(|value| !value.trim().is_empty()) {
        latest_cursor = Some(cursor);
    }
    if let Some(ext_ref) = req
        .external_run_ref
        .filter(|value| !value.trim().is_empty())
    {
        latest_external_ref = Some(ext_ref);
    }

    if latest_external_ref.is_some() || latest_cursor.is_some() {
        state
            .update_workflow_run_delegation_state(
                auth.token.workflow_run_id,
                None,
                latest_external_ref.clone(),
                latest_cursor.clone(),
            )
            .await?;
        let _ = state
            .update_workflow_step_delegation_state(
                auth.step.id,
                &auth.token.worker_id,
                Some(auth.token.attempt_id),
                latest_external_ref.clone(),
                latest_cursor.clone(),
                None,
            )
            .await;
    }

    Ok(Json(json!({
        "accepted": accepted_count,
        "recorded_events": recorded_events,
        "event_ingestion_policy": policy,
        "external_run_ref": latest_external_ref,
        "runtime_event_cursor": latest_cursor,
    })))
}

fn trailing_bridge_failure_streak(
    actions_desc: &[RuntimeDelegatedAction],
    session_id: Uuid,
    attempt_id: Uuid,
    current_action_id: Uuid,
    tool_name: &str,
    args_sha256: &str,
) -> (usize, Option<String>) {
    let mut settled = actions_desc.iter().filter(|action| {
        action.id != current_action_id
            && action.session_id == session_id
            && action.attempt_id == attempt_id
            && action.action_kind == "tool"
            && action.status != "pending"
    });
    let Some(first) = settled.next() else {
        return (0, None);
    };
    if first.tool_name != tool_name
        || first
            .response_payload
            .get("args_sha256")
            .and_then(Value::as_str)
            != Some(args_sha256)
    {
        return (0, None);
    }
    let Some(first_err_sig) = first
        .response_payload
        .get("error_signature")
        .and_then(Value::as_str)
        .filter(|sig| !sig.is_empty())
    else {
        return (0, None);
    };
    let mut count = 1usize;
    for action in settled {
        let same_tool = action.tool_name == tool_name;
        let same_args = action
            .response_payload
            .get("args_sha256")
            .and_then(Value::as_str)
            == Some(args_sha256);
        let same_err = action
            .response_payload
            .get("error_signature")
            .and_then(Value::as_str)
            == Some(first_err_sig);
        if same_tool && same_args && same_err {
            count += 1;
        } else {
            break;
        }
    }
    (count, Some(first_err_sig.to_string()))
}

async fn record_bridge_loop_stall_circuit_broken(
    state: &AppState,
    auth: &AuthenticatedRuntimeBridgeContext,
    tool_name: &str,
    args_sha256: &str,
    error_signature: &str,
    consecutive_failures: usize,
    threshold: usize,
) -> Result<(), AppError> {
    let payload = json!({
        "circuit_broken": true,
        "retryable": false,
        "reason": "repeated_identical_tool_error",
        "source": "runtime_bridge_mcp",
        "workflow_run_id": auth.token.workflow_run_id,
        "workflow_step_run_id": auth.token.workflow_step_run_id,
        "attempt_id": auth.token.attempt_id,
        "tool": tool_name,
        "args_sha256": args_sha256,
        "error_signature": error_signature,
        "consecutive_failures": consecutive_failures,
        "threshold": threshold,
    });
    state
        .append_event(
            "runtime_bridge",
            Some(auth.token.id),
            auth.token.session_id,
            "loop_stall_circuit_broken",
            payload.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(auth.token.session_id),
            "runtime_bridge",
            Some(auth.token.id),
            "loop_stall_circuit_broken",
            "workflow_step_run",
            Some(auth.token.workflow_step_run_id),
            payload,
        ))
        .await?;
    Ok(())
}
