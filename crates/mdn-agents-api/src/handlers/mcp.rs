use axum::{
    Json, Router,
    extract::{Path, State},
    http::HeaderMap,
    routing::{get, patch, post},
};
use chrono::Utc;
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthorizationRequest, CreateMcpServerRecord,
    McpServerDeploymentValidationRun, McpServerHealth, McpServerHealthRun, McpServerRecord,
    McpServerRolloutDueRun, McpServerRolloutResponse, McpServerRolloutRunSummary,
    McpServerRolloutSummary, McpServerScheduledHealthRun, Permission, RequestMcpServerRollout,
    UpdateMcpServerRecord, UpdateMcpServerStatus, apply_mcp_server_rollout_inner,
    authorize_mcp_secret_refs_for_team, authorize_request, build_mcp_server_rollout,
    build_mcp_server_rollout_run_summary, build_mcp_server_rollout_summary, enforce_resource_scope,
    execute_due_mcp_server_health_checks, execute_due_mcp_server_rollouts,
    execute_mcp_server_deployment_controller, execute_mcp_server_rollout_rollback_controller,
    mcp_config_without_rollout_metadata,
    mcp_gateway::{
        StreamableHttpMcpServerConfig, StreamableHttpMcpTraceContext,
        discover_streamable_http_mcp_tools, discovered_tool_annotations_from_server,
        is_ontology_mutating_mcp_tool, is_streamable_http_transport,
    },
    mcp_pending_rollout, mcp_server_deployment_controller_configured,
    mcp_server_deployment_controller_required, mcp_server_health,
    mcp_server_rollout_rollback_controller_configured,
    mcp_server_rollout_rollback_controller_required, new_audit_log,
    normalize_mcp_config_for_transport, normalize_mcp_name, normalize_mcp_status,
    normalize_mcp_tool_allowlist, normalize_mcp_transport, principal_from_request,
    resolve_mcp_runtime_secrets,
    secrets::SecretValue,
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/teams/{id}/mcp-servers",
            get(list_mcp_servers).post(create_mcp_server),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}",
            patch(update_mcp_server),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}/status",
            patch(update_mcp_server_status),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}/health",
            get(get_mcp_server_health),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/health/run",
            post(run_mcp_server_health_checks),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/health/run-due",
            post(run_due_mcp_server_health_checks),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/deployment/validate",
            post(validate_mcp_server_deployment),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/rollouts/run-due",
            post(run_due_mcp_server_rollouts),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/rollouts/summary",
            get(get_mcp_server_rollout_summary),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/rollouts/runs",
            get(get_mcp_server_rollout_runs),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}/rollouts",
            post(request_mcp_server_rollout),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}/rollouts/{rollout_id}/apply",
            post(apply_mcp_server_rollout),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}/rollouts/{rollout_id}/rollback",
            post(rollback_mcp_server_rollout),
        )
        .route(
            "/api/teams/{team_id}/mcp-servers/{server_id}/discover",
            post(discover_mcp_server_tools),
        )
}

#[derive(Serialize)]
struct ListedMcpServer {
    #[serde(flatten)]
    server: McpServerRecord,
    /// Tools of the allowlist that can change data. A tool that the server does not know counts.
    write_tools: Vec<String>,
}

async fn list_mcp_servers(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<ListedMcpServer>>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(id)).await?;
    let servers = state.list_mcp_servers(id).await?.into_iter().map(|server| {
        let can_change_data = |tool: &&String| {
            let annotations = discovered_tool_annotations_from_server(&server, tool);
            is_ontology_mutating_mcp_tool(tool, annotations.as_ref(), true)
        };
        ListedMcpServer {
            write_tools: server
                .tool_allowlist
                .iter()
                .filter(can_change_data)
                .cloned()
                .collect(),
            server,
        }
    });
    Ok(Json(servers.collect()))
}

async fn create_mcp_server(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(mut input): Json<CreateMcpServerRecord>,
) -> Result<Json<McpServerRecord>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(id)).await?;
    input.name = normalize_mcp_name(&input.name)?;
    input.transport = normalize_mcp_transport(&input.transport)?;
    let sanitized_config = mcp_config_without_rollout_metadata(&input.config);
    input.config = normalize_mcp_config_for_transport(&input.transport, sanitized_config)?;
    if is_streamable_http_transport(&input.transport) {
        authorize_mcp_secret_refs_for_team(&state, id, &input.config).await?;
    }
    input.tool_allowlist = normalize_mcp_tool_allowlist(input.tool_allowlist)?;
    let server = state.create_mcp_server(id, input).await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "mcp.server_saved",
            "mcp_server",
            Some(server.id),
            json!({
                "team_id": id,
                "name": server.name,
                "transport": server.transport,
                "status": server.status,
                "tool_allowlist": server.tool_allowlist,
            }),
        ))
        .await?;
    Ok(Json(server))
}

async fn update_mcp_server(
    State(state): State<AppState>,
    Path((team_id, server_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    Json(mut input): Json<UpdateMcpServerRecord>,
) -> Result<Json<McpServerRecord>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    let existing = state.get_mcp_server(team_id, server_id).await?;
    if let Some(transport) = input.transport.as_deref() {
        input.transport = Some(normalize_mcp_transport(transport)?);
    }
    let effective_transport = input
        .transport
        .as_deref()
        .unwrap_or(&existing.transport)
        .to_string();
    let preserve_managed_metadata = |normalized: Value| -> Value {
        let mut map = normalized.as_object().cloned().unwrap_or_default();
        for key in ["pending_rollout", "last_rollout"] {
            if let Some(value) = existing.config.get(key) {
                map.insert(key.to_string(), value.clone());
            }
        }
        if !map.contains_key("health_check")
            && let Some(health_check) = existing.config.get("health_check")
        {
            map.insert("health_check".to_string(), health_check.clone());
        }
        Value::Object(map)
    };
    if let Some(config) = input.config.take() {
        let stripped = mcp_config_without_rollout_metadata(&config);
        let normalized = normalize_mcp_config_for_transport(&effective_transport, stripped)?;
        if is_streamable_http_transport(&effective_transport) {
            authorize_mcp_secret_refs_for_team(&state, team_id, &normalized).await?;
        }
        input.config = Some(preserve_managed_metadata(normalized));
    } else if is_streamable_http_transport(&effective_transport) {
        let stripped = mcp_config_without_rollout_metadata(&existing.config);
        let normalized = normalize_mcp_config_for_transport(&effective_transport, stripped)?;
        authorize_mcp_secret_refs_for_team(&state, team_id, &normalized).await?;
        input.config = Some(preserve_managed_metadata(normalized));
    } else {
        crate::validate_mcp_delegation_transport(&effective_transport, &existing.config)?;
    }
    if let Some(tool_allowlist) = input.tool_allowlist.take() {
        input.tool_allowlist = Some(normalize_mcp_tool_allowlist(tool_allowlist)?);
    }
    let server = state.update_mcp_server(team_id, server_id, input).await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "mcp.server_updated",
            "mcp_server",
            Some(server.id),
            json!({
                "team_id": team_id,
                "name": server.name,
                "transport": server.transport,
                "status": server.status,
                "tool_allowlist": server.tool_allowlist,
            }),
        ))
        .await?;
    Ok(Json(server))
}

async fn update_mcp_server_status(
    State(state): State<AppState>,
    Path((team_id, server_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    Json(input): Json<UpdateMcpServerStatus>,
) -> Result<Json<McpServerRecord>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    let status = normalize_mcp_status(&input.status)?;
    let server = state
        .update_mcp_server_status(team_id, server_id, &status)
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "mcp.server_status_updated",
            "mcp_server",
            Some(server.id),
            json!({
                "team_id": team_id,
                "name": server.name,
                "status": server.status,
            }),
        ))
        .await?;
    Ok(Json(server))
}

async fn get_mcp_server_health(
    State(state): State<AppState>,
    Path((team_id, server_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<McpServerHealth>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    let server = state.get_mcp_server(team_id, server_id).await?;
    let health = mcp_server_health(&state, &server).await;
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "mcp.server_health_checked",
            "mcp_server",
            Some(server.id),
            json!({
                "team_id": team_id,
                "name": server.name,
                "healthy": health.healthy,
                "issues": health.issues,
            }),
        ))
        .await?;
    Ok(Json(health))
}

async fn run_mcp_server_health_checks(
    State(state): State<AppState>,
    Path(team_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<McpServerHealthRun>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    let checked_at = Utc::now();
    let servers = state.list_mcp_servers(team_id).await?;
    let mut results = Vec::with_capacity(servers.len());
    for server in servers {
        results.push(mcp_server_health(&state, &server).await);
    }
    let healthy_count = results.iter().filter(|health| health.healthy).count();
    let run = McpServerHealthRun {
        team_id,
        server_count: results.len(),
        healthy_count,
        unhealthy_count: results.len().saturating_sub(healthy_count),
        results,
        checked_at,
    };
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "mcp.server_health_run",
            "team",
            Some(team_id),
            json!({
                "team_id": team_id,
                "server_count": run.server_count,
                "healthy_count": run.healthy_count,
                "unhealthy_count": run.unhealthy_count,
            }),
        ))
        .await?;
    Ok(Json(run))
}

async fn run_due_mcp_server_health_checks(
    State(state): State<AppState>,
    Path(team_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<McpServerScheduledHealthRun>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    Ok(Json(
        execute_due_mcp_server_health_checks(&state, team_id).await?,
    ))
}

async fn validate_mcp_server_deployment(
    State(state): State<AppState>,
    Path(team_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<McpServerDeploymentValidationRun>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "team".to_string(),
        resource_id: Some(team_id),
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;

    let checked_at = Utc::now();
    let servers = state.list_mcp_servers(team_id).await?;
    let mut results = Vec::with_capacity(servers.len());
    for server in servers {
        results.push(mcp_server_health(&state, &server).await);
    }
    let healthy_count = results.iter().filter(|health| health.healthy).count();
    let unhealthy_count = results.len().saturating_sub(healthy_count);
    let lookup = |key: &str| std::env::var(key).ok();
    let controller_required = mcp_server_deployment_controller_required(&lookup);
    let controller_configured = mcp_server_deployment_controller_configured(&lookup);
    let mut healthy = !results.is_empty() && unhealthy_count == 0;
    let mut issues = Vec::new();
    if results.is_empty() {
        issues.push("MCP connector deployment validation covered no connectors");
    }
    if unhealthy_count > 0 {
        issues.push("MCP connector deployment validation found unhealthy connectors");
    }
    let mut controller_execution = json!({
        "attempted": false,
        "status": "skipped",
        "reason": if controller_configured {
            "mcp_health_not_ready"
        } else {
            "controller_not_configured"
        }
    });
    if healthy && controller_configured {
        match execute_mcp_server_deployment_controller(
            &lookup,
            team_id,
            &principal.subject_id,
            checked_at,
            &results,
        )
        .await
        {
            Ok(execution) => {
                let controller_status = execution
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("failed")
                    .to_string();
                controller_execution = execution;
                if controller_status != "validated" {
                    healthy = false;
                    issues.push("MCP connector deployment controller did not validate");
                }
            }
            Err(error) => {
                healthy = false;
                issues.push("MCP connector deployment controller failed");
                controller_execution = json!({
                    "attempted": true,
                    "status": "failed",
                    "error": error.message
                });
            }
        }
    }
    if healthy && controller_required && !controller_configured {
        healthy = false;
        issues.push("MCP connector deployment controller is required but not configured");
    }
    let status = if healthy { "healthy" } else { "blocked" }.to_string();
    let run = McpServerDeploymentValidationRun {
        team_id,
        server_count: results.len(),
        healthy_count,
        unhealthy_count,
        results,
        controller_required,
        controller_configured,
        controller_execution,
        checked_at,
        status,
    };
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "mcp.server_deployment_validation_run",
            "team",
            Some(team_id),
            json!({
                "team_id": team_id,
                "subject": principal.subject_id,
                "server_count": run.server_count,
                "healthy_count": run.healthy_count,
                "unhealthy_count": run.unhealthy_count,
                "status": run.status,
                "controller_required": run.controller_required,
                "controller_configured": run.controller_configured,
                "controller_execution": run.controller_execution,
                "issues": issues,
            }),
        ))
        .await?;
    Ok(Json(run))
}

async fn run_due_mcp_server_rollouts(
    State(state): State<AppState>,
    Path(team_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<McpServerRolloutDueRun>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    Ok(Json(
        execute_due_mcp_server_rollouts(&state, team_id).await?,
    ))
}

async fn get_mcp_server_rollout_summary(
    State(state): State<AppState>,
    Path(team_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<McpServerRolloutSummary>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    Ok(Json(build_mcp_server_rollout_summary(
        team_id,
        state.list_mcp_servers(team_id).await?,
        Utc::now(),
    )))
}

async fn get_mcp_server_rollout_runs(
    State(state): State<AppState>,
    Path(team_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<McpServerRolloutRunSummary>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    let audit_logs = state.list_audit_logs(None).await?;
    let rollout_summary = build_mcp_server_rollout_summary(
        team_id,
        state.list_mcp_servers(team_id).await?,
        Utc::now(),
    );
    Ok(Json(build_mcp_server_rollout_run_summary(
        team_id,
        &audit_logs,
        Utc::now(),
        &rollout_summary,
    )))
}

async fn request_mcp_server_rollout(
    State(state): State<AppState>,
    Path((team_id, server_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    Json(mut input): Json<RequestMcpServerRollout>,
) -> Result<Json<McpServerRolloutResponse>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "team".to_string(),
        resource_id: Some(team_id),
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;
    let server = state.get_mcp_server(team_id, server_id).await?;
    if mcp_pending_rollout(&server).is_some() {
        return Err(AppError::bad_request(
            "MCP server already has a pending rollout",
        ));
    }
    let rollout =
        build_mcp_server_rollout(&state, &server, &principal.subject_id, &mut input).await?;
    let mut config = server.config.as_object().cloned().unwrap_or_default();
    config.insert("pending_rollout".to_string(), rollout.rollout.clone());
    let updated = state
        .update_mcp_server(
            team_id,
            server_id,
            UpdateMcpServerRecord {
                transport: None,
                config: Some(Value::Object(config)),
                tool_allowlist: None,
            },
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "mcp.server_rollout_requested",
            "mcp_server",
            Some(server_id),
            json!({
                "subject": principal.subject_id,
                "team_id": team_id,
                "name": server.name,
                "rollout": rollout.rollout,
            }),
        ))
        .await?;
    Ok(Json(McpServerRolloutResponse {
        server: updated,
        rollout: rollout.rollout,
        preflight_health: Some(rollout.preflight_health),
    }))
}

async fn apply_mcp_server_rollout(
    State(state): State<AppState>,
    Path((team_id, server_id, rollout_id)): Path<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<McpServerRolloutResponse>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "team".to_string(),
        resource_id: Some(team_id),
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;
    Ok(Json(
        apply_mcp_server_rollout_inner(
            &state,
            team_id,
            server_id,
            rollout_id,
            &principal.subject_id,
        )
        .await?,
    ))
}

async fn rollback_mcp_server_rollout(
    State(state): State<AppState>,
    Path((team_id, server_id, rollout_id)): Path<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<McpServerRolloutResponse>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "team".to_string(),
        resource_id: Some(team_id),
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;
    let server = state.get_mcp_server(team_id, server_id).await?;
    let last_rollout =
        server.config.get("last_rollout").cloned().ok_or_else(|| {
            AppError::bad_request("MCP server has no applied rollout to rollback")
        })?;
    if last_rollout.get("id").and_then(Value::as_str) != Some(&rollout_id.to_string()) {
        return Err(AppError::bad_request(
            "MCP server last rollout does not match requested rollout id",
        ));
    }
    if last_rollout.get("status").and_then(Value::as_str) != Some("applied") {
        return Err(AppError::bad_request(
            "MCP server last rollout is not rollbackable",
        ));
    }
    let lookup = |key: &str| std::env::var(key).ok();
    let controller_required = mcp_server_rollout_rollback_controller_required(&lookup);
    let controller_configured = mcp_server_rollout_rollback_controller_configured(&lookup);
    let mut controller_execution = json!({
        "attempted": false,
        "status": "skipped",
        "reason": "controller_not_configured"
    });
    if controller_required && !controller_configured {
        return Err(AppError::bad_request(
            "MCP rollout rollback controller is required but not configured",
        ));
    }
    if controller_configured {
        controller_execution = execute_mcp_server_rollout_rollback_controller(
            &lookup,
            &principal.subject_id,
            Utc::now(),
            &server,
            &last_rollout,
        )
        .await?;
        if controller_execution.get("status").and_then(Value::as_str) != Some("rolled_back") {
            return Err(AppError::bad_request(
                "MCP rollout rollback controller did not confirm rollback",
            ));
        }
    }
    let snapshot = last_rollout
        .get("previous_snapshot")
        .cloned()
        .ok_or_else(|| AppError::bad_request("MCP server rollout missing previous snapshot"))?;
    let target_transport = normalize_mcp_transport(
        snapshot
            .get("transport")
            .and_then(Value::as_str)
            .unwrap_or(server.transport.as_str()),
    )?;
    let mut config = snapshot
        .get("config")
        .cloned()
        .ok_or_else(|| AppError::bad_request("MCP server rollout snapshot missing config"))?;
    config = mcp_config_without_rollout_metadata(&config);
    config = normalize_mcp_config_for_transport(&target_transport, config)?;
    if is_streamable_http_transport(&target_transport) {
        authorize_mcp_secret_refs_for_team(&state, team_id, &config).await?;
    }
    let target_tool_allowlist = normalize_mcp_tool_allowlist(
        snapshot
            .get("tool_allowlist")
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok())
            .unwrap_or_else(|| server.tool_allowlist.clone()),
    )?;
    let target_status = normalize_mcp_status(
        snapshot
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::bad_request("MCP server rollout snapshot missing status"))?,
    )?;
    let mut last_rollout = last_rollout;
    last_rollout["status"] = json!("rolled_back");
    last_rollout["rolled_back_by"] = json!(principal.subject_id.clone());
    last_rollout["rolled_back_at"] = json!(Utc::now());
    last_rollout["rollback_controller_required"] = json!(controller_required);
    last_rollout["rollback_controller_configured"] = json!(controller_configured);
    last_rollout["rollback_controller_execution"] = controller_execution.clone();
    let mut config_map = config.as_object().cloned().unwrap_or_default();
    config_map.insert("last_rollout".to_string(), last_rollout.clone());
    state
        .update_mcp_server(
            team_id,
            server_id,
            UpdateMcpServerRecord {
                transport: Some(target_transport),
                config: Some(Value::Object(config_map)),
                tool_allowlist: Some(target_tool_allowlist),
            },
        )
        .await?;
    let updated = state
        .update_mcp_server_status(team_id, server_id, &target_status)
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "mcp.server_rollout_rolled_back",
            "mcp_server",
            Some(server_id),
            json!({
                "subject": principal.subject_id,
                "team_id": team_id,
                "name": updated.name,
                "rollout": last_rollout,
                "controller_required": controller_required,
                "controller_configured": controller_configured,
                "controller_execution": controller_execution,
            }),
        ))
        .await?;
    let health = mcp_server_health(&state, &updated).await;
    Ok(Json(McpServerRolloutResponse {
        server: updated,
        rollout: last_rollout,
        preflight_health: Some(health),
    }))
}

async fn discover_mcp_server_tools(
    State(state): State<AppState>,
    Path((team_id, server_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<McpServerRecord>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "team", Some(team_id)).await?;
    let server = state.get_mcp_server(team_id, server_id).await?;
    let (tools, discovery_mode) = if is_streamable_http_transport(&server.transport) {
        if server.status != "active" {
            return Err(AppError::bad_request(format!(
                "MCP server status is {}; only active streamable_http servers can run discovery",
                server.status
            )));
        }
        let cfg = StreamableHttpMcpServerConfig::from_config(&server.config)?;
        let mode = cfg.discovery_mode.as_str().to_string();
        let secrets = resolve_mcp_runtime_secrets(&state, &server).await?;
        let trace = StreamableHttpMcpTraceContext {
            tenant_id: Some(state.current_tenant_id()),
            session_id: None,
            tool_call_id: None,
        };
        let discovered = discover_streamable_http_mcp_tools(
            &cfg,
            &crate::mcp_identity::McpIdentity::Service(
                secrets
                    .bearer_token
                    .as_ref()
                    .map(SecretValue::expose_for_provider_use),
            ),
            &trace,
        )
        .await?;
        (discovered, mode)
    } else {
        let config = state
            .mcp_gateway_config
            .as_ref()
            .ok_or_else(|| AppError::bad_request("MCP gateway is not configured"))?;
        let discovered = state
            .mcp_gateway_client
            .discover_tools(config, &server.name)
            .await?;
        (discovered, "gateway_proxy".to_string())
    };
    let discovered_metadata: Vec<Value> = tools
        .iter()
        .filter_map(|tool| {
            let name = tool.name.trim();
            if name.is_empty() {
                return None;
            }
            tool.annotations.as_ref().map(|annotations| {
                json!({
                    "name": name,
                    "annotations": annotations,
                })
            })
        })
        .collect();
    let tool_allowlist = normalize_mcp_tool_allowlist(
        tools
            .into_iter()
            .map(|tool| tool.name)
            .filter(|name| !name.trim().is_empty())
            .collect(),
    )?;
    let updated =
        if is_streamable_http_transport(&server.transport) && !discovered_metadata.is_empty() {
            let mut next_config = server.config.clone();
            if let Some(map) = next_config.as_object_mut() {
                map.insert(
                    "discovered_tools".to_string(),
                    Value::Array(discovered_metadata),
                );
            }
            state
                .update_mcp_server(
                    team_id,
                    server_id,
                    UpdateMcpServerRecord {
                        transport: None,
                        config: Some(next_config),
                        tool_allowlist: Some(tool_allowlist),
                    },
                )
                .await?
        } else {
            state
                .update_mcp_server_tool_allowlist(team_id, server_id, tool_allowlist)
                .await?
        };
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "mcp.server_tools_discovered",
            "mcp_server",
            Some(updated.id),
            json!({
                "team_id": team_id,
                "name": updated.name,
                "transport": updated.transport,
                "discovery_mode": discovery_mode,
                "discovered_count": updated.tool_allowlist.len(),
            }),
        ))
        .await?;
    Ok(Json(updated))
}
