use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post},
};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthorizationRequest, CancelEvolveFleetRunRequest,
    CreateEvolveFleetRunRequest, EvolveFleetAgentGraphResponse, EvolveFleetRun,
    EvolveFleetRunDetail, EvolveFleetRunFilter, ExecuteEvolveFleetRunRequest, Permission,
    PreviewEvolveFleetBriefRequest, PreviewEvolveFleetBriefResponse, Principal, ResourceScope,
    ResumeEvolveFleetRunRequest, build_evolve_fleet_agent_graph, build_evolve_fleet_run_detail,
    cancel_evolve_fleet_run, create_evolve_fleet_run, enforce_resource_scope,
    execute_evolve_fleet_run, preview_evolve_fleet_brief, principal_from_request,
    resume_evolve_fleet_run, scope_visible_to_principal,
};

async fn authorize_evolve_fleet_permission(
    state: &AppState,
    headers: &HeaderMap,
    permission: Permission,
    resource_type: &str,
    resource_id: Option<Uuid>,
) -> Result<Principal, AppError> {
    let principal = principal_from_request(state, headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission,
        resource_type: resource_type.to_string(),
        resource_id,
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(state, &principal, &request).await?;
    Ok(principal)
}

async fn ensure_run_visible_to_principal(
    state: &AppState,
    principal: &Principal,
    run: &EvolveFleetRun,
) -> Result<(), AppError> {
    let visible = scope_visible_to_principal(
        state,
        principal,
        ResourceScope::TeamProject {
            team_id: Some(run.team_id),
            project_id: None,
        },
    )
    .await?;
    if !visible {
        return Err(AppError::forbidden(format!(
            "principal {} has no membership for evolve fleet run team {}",
            principal.subject_id, run.team_id
        )));
    }
    Ok(())
}

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/evolve/process/{action}", post(process_handler))
        .route(
            "/api/evolve/workflow-improvements/diagnose",
            post(diagnose_workflow_improvement_handler),
        )
        .route(
            "/api/evolve/workflow-improvements",
            get(list_workflow_improvements_handler),
        )
        .route(
            "/api/evolve/workflow-improvements/{id}",
            get(get_workflow_improvement_handler),
        )
        .route(
            "/api/evolve/workflow-improvements/{id}/trials",
            post(run_workflow_improvement_trials_handler),
        )
        .route(
            "/api/evolve/workflow-improvements/{id}/approve-promotion",
            post(approve_workflow_improvement_promotion_handler),
        )
        .route(
            "/api/evolve/workflow-improvements/{id}/promote",
            post(promote_workflow_improvement_handler),
        )
        .route(
            "/api/evolve/workflow-improvements/{id}/verify-outcomes",
            post(verify_workflow_improvement_outcomes_handler),
        )
        .route(
            "/api/evolve/workflow-improvements/{id}/cancel",
            post(cancel_workflow_improvement_handler),
        )
        .route(
            "/api/evolve/runs/preview-brief",
            post(preview_evolve_fleet_brief_handler),
        )
        .route(
            "/api/evolve/runs",
            get(list_evolve_fleet_runs_handler).post(create_evolve_fleet_run_handler),
        )
        .route("/api/evolve/runs/{id}", get(get_evolve_fleet_run_handler))
        .route(
            "/api/evolve/runs/{id}/recommendations/{action}",
            post(recommendation_handler),
        )
        .route(
            "/api/evolve/runs/{id}/execute",
            post(execute_evolve_fleet_run_handler),
        )
        .route(
            "/api/evolve/runs/{id}/graph",
            get(get_evolve_fleet_graph_handler),
        )
        .route(
            "/api/evolve/runs/{id}/resume",
            post(resume_evolve_fleet_run_handler),
        )
        .route(
            "/api/evolve/runs/{id}/cancel",
            post(cancel_evolve_fleet_run_handler),
        )
}

async fn preview_evolve_fleet_brief_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<PreviewEvolveFleetBriefRequest>,
) -> Result<Json<PreviewEvolveFleetBriefResponse>, AppError> {
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_runs",
        None,
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(input.target.mcp_server_id),
    )
    .await?;
    let _server = state
        .get_mcp_server_by_id(input.target.mcp_server_id)
        .await?;
    Ok(Json(preview_evolve_fleet_brief(input)?))
}

async fn create_evolve_fleet_run_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateEvolveFleetRunRequest>,
) -> Result<Json<EvolveFleetRun>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_runs",
        None,
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(input.target.mcp_server_id),
    )
    .await?;
    if let Some(team_id) = input.team_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::Admin,
            "team",
            Some(team_id),
        )
        .await?;
    }
    if let Some(agent_id) = input.agent_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "agent",
            Some(agent_id),
        )
        .await?;
    }
    if let Some(environment_id) = input.environment_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::Admin,
            "environment",
            Some(environment_id),
        )
        .await?;
    }
    let server = state
        .get_mcp_server_by_id(input.target.mcp_server_id)
        .await?;
    let run = create_evolve_fleet_run(&state, &principal, &server, input).await?;
    Ok(Json(run))
}

async fn list_evolve_fleet_runs_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(filter): Query<EvolveFleetRunFilter>,
) -> Result<Json<Vec<EvolveFleetRun>>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "evolve_fleet_runs",
        None,
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::SessionsRead,
        "evolve_fleet_runs",
        None,
    )
    .await?;
    if let Some(team_id) = filter.team_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "team",
            Some(team_id),
        )
        .await?;
    }
    if let Some(mcp_server_id) = filter.mcp_server_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "mcp_server",
            Some(mcp_server_id),
        )
        .await?;
    }
    let runs = state.list_evolve_fleet_runs(&filter).await?;
    let mut visible = Vec::with_capacity(runs.len());
    for run in runs {
        if scope_visible_to_principal(
            &state,
            &principal,
            ResourceScope::TeamProject {
                team_id: Some(run.team_id),
                project_id: None,
            },
        )
        .await?
        {
            visible.push(run);
        }
    }
    Ok(Json(visible))
}

async fn get_evolve_fleet_run_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<EvolveFleetRunDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::SessionsRead,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    let run = state.get_evolve_fleet_run(id).await?;
    ensure_run_visible_to_principal(&state, &principal, &run).await?;
    let detail = build_evolve_fleet_run_detail(&state, &principal, run).await?;
    Ok(Json(detail))
}

async fn execute_evolve_fleet_run_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<ExecuteEvolveFleetRunRequest>>,
) -> Result<Json<EvolveFleetRunDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    let run = state.get_evolve_fleet_run(id).await?;
    ensure_run_visible_to_principal(&state, &principal, &run).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(run.target.mcp_server_id),
    )
    .await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let detail = execute_evolve_fleet_run(&state, &principal, id, input).await?;
    Ok(Json(detail))
}

async fn get_evolve_fleet_graph_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<EvolveFleetAgentGraphResponse>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::SessionsRead,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    let run = state.get_evolve_fleet_run(id).await?;
    ensure_run_visible_to_principal(&state, &principal, &run).await?;
    let graph = build_evolve_fleet_agent_graph(&state, run).await?;
    Ok(Json(graph))
}

async fn resume_evolve_fleet_run_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<ResumeEvolveFleetRunRequest>,
) -> Result<Json<EvolveFleetRunDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    let run = state.get_evolve_fleet_run(id).await?;
    ensure_run_visible_to_principal(&state, &principal, &run).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(run.target.mcp_server_id),
    )
    .await?;
    let detail = resume_evolve_fleet_run(&state, &principal, id, input).await?;
    Ok(Json(detail))
}

async fn cancel_evolve_fleet_run_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<CancelEvolveFleetRunRequest>>,
) -> Result<Json<EvolveFleetRun>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    let run = state.get_evolve_fleet_run(id).await?;
    ensure_run_visible_to_principal(&state, &principal, &run).await?;
    let reason = body.and_then(|Json(v)| v.reason);
    let updated = cancel_evolve_fleet_run(&state, &principal, id, reason.as_deref()).await?;
    Ok(Json(updated))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RecommendationRequest {
    session_id: Option<Uuid>,
}

async fn recommendation_handler(
    State(state): State<AppState>,
    Path((id, action)): Path<(Uuid, String)>,
    headers: HeaderMap,
    Json(input): Json<RecommendationRequest>,
) -> Result<Json<serde_json::Value>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_run",
        Some(id),
    )
    .await?;
    let run = state.get_evolve_fleet_run(id).await?;
    ensure_run_visible_to_principal(&state, &principal, &run).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(run.target.mcp_server_id),
    )
    .await?;
    if let Some(sid) = input.session_id {
        crate::authorize_request(
            &state,
            &headers,
            Permission::SessionsWrite,
            "session",
            Some(sid),
        )
        .await?;
        crate::authorize_session_run(&state, &headers, sid).await?;
    }
    let result = crate::evolve_fleet::recommendations::dispatch(
        &state,
        &principal,
        &run,
        &action,
        input.session_id,
    )
    .await?;
    Ok(Json(
        serde_json::json!({"run_id":id,"action":action,"result":result}),
    ))
}

async fn process_handler(
    State(state): State<AppState>,
    Path(action): Path<String>,
    headers: HeaderMap,
    Json(input): Json<crate::evolve_fleet::process::Request>,
) -> Result<Json<serde_json::Value>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_fleet_runs",
        None,
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(input.mcp_server_id),
    )
    .await?;
    let run = if let Some(id) = input.fleet_run_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::Admin,
            "evolve_fleet_run",
            Some(id),
        )
        .await?;
        let run = state.get_evolve_fleet_run(id).await?;
        ensure_run_visible_to_principal(&state, &principal, &run).await?;
        Some(run)
    } else {
        None
    };
    crate::evolve_fleet::process::dispatch(&state, &principal, &action, input, run.as_ref())
        .await
        .map(Json)
}

async fn ensure_workflow_improvement_visible(
    state: &AppState,
    principal: &Principal,
    improvement: &crate::store_workflow_improvements::EvolveWorkflowImprovementRecord,
) -> Result<(), AppError> {
    let visible = scope_visible_to_principal(
        state,
        principal,
        ResourceScope::TeamProject {
            team_id: Some(improvement.team_id),
            project_id: None,
        },
    )
    .await?;
    if !visible {
        return Err(AppError::forbidden(format!(
            "principal {} has no membership for workflow improvement team {}",
            principal.subject_id, improvement.team_id
        )));
    }
    Ok(())
}

async fn diagnose_workflow_improvement_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<crate::evolve_workflow_improvement::DiagnoseWorkflowImprovementRequest>,
) -> Result<Json<crate::evolve_workflow_improvement::EvolveWorkflowImprovementDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_workflow_improvements",
        None,
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(input.mcp_server_id),
    )
    .await?;
    if let Some(team_id) = input.team_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::Admin,
            "team",
            Some(team_id),
        )
        .await?;
    }
    if let Some(session_id) = input.session_id {
        crate::authorize_request(
            &state,
            &headers,
            Permission::SessionsRead,
            "session",
            Some(session_id),
        )
        .await?;
    }
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let visible = scope_visible_to_principal(
        &state,
        &principal,
        ResourceScope::TeamProject {
            team_id: Some(server.team_id),
            project_id: None,
        },
    )
    .await?;
    if !visible {
        return Err(AppError::forbidden(format!(
            "principal {} has no membership for MCP server team {}",
            principal.subject_id, server.team_id
        )));
    }
    let detail = crate::evolve_workflow_improvement::diagnose_workflow_improvement(
        &state, &principal, &server, input,
    )
    .await?;
    Ok(Json(detail))
}

async fn list_workflow_improvements_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(filter): Query<crate::store_workflow_improvements::EvolveWorkflowImprovementFilter>,
) -> Result<Json<Vec<crate::store_workflow_improvements::EvolveWorkflowImprovementRecord>>, AppError>
{
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "evolve_workflow_improvements",
        None,
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::SessionsRead,
        "evolve_workflow_improvements",
        None,
    )
    .await?;
    if let Some(team_id) = filter.team_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "team",
            Some(team_id),
        )
        .await?;
    }
    if let Some(mcp_server_id) = filter.mcp_server_id {
        authorize_evolve_fleet_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "mcp_server",
            Some(mcp_server_id),
        )
        .await?;
    }
    let items = state.list_evolve_workflow_improvements(&filter).await?;
    let mut visible = Vec::with_capacity(items.len());
    for item in items {
        if scope_visible_to_principal(
            &state,
            &principal,
            ResourceScope::TeamProject {
                team_id: Some(item.team_id),
                project_id: None,
            },
        )
        .await?
        {
            visible.push(item);
        }
    }
    Ok(Json(visible))
}

async fn get_workflow_improvement_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<crate::evolve_workflow_improvement::EvolveWorkflowImprovementDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::SessionsRead,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    let improvement = state.get_evolve_workflow_improvement(id).await?;
    ensure_workflow_improvement_visible(&state, &principal, &improvement).await?;
    let detail =
        crate::evolve_workflow_improvement::build_workflow_improvement_detail(&state, improvement)
            .await?;
    Ok(Json(detail))
}

async fn run_workflow_improvement_trials_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<crate::evolve_workflow_improvement::RunWorkflowImprovementTrialsRequest>,
) -> Result<Json<crate::evolve_workflow_improvement::EvolveWorkflowImprovementDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    let improvement = state.get_evolve_workflow_improvement(id).await?;
    ensure_workflow_improvement_visible(&state, &principal, &improvement).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(improvement.mcp_server_id),
    )
    .await?;
    let server = state
        .get_mcp_server_by_id(improvement.mcp_server_id)
        .await?;
    let detail = crate::evolve_workflow_improvement::run_workflow_improvement_trials(
        &state,
        &principal,
        &server,
        improvement,
        input,
    )
    .await?;
    Ok(Json(detail))
}

async fn approve_workflow_improvement_promotion_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<
        crate::evolve_workflow_improvement::ApproveWorkflowImprovementPromotionRequest,
    >,
) -> Result<Json<crate::evolve_workflow_improvement::EvolveWorkflowImprovementDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    let improvement = state.get_evolve_workflow_improvement(id).await?;
    ensure_workflow_improvement_visible(&state, &principal, &improvement).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(improvement.mcp_server_id),
    )
    .await?;
    let server = state
        .get_mcp_server_by_id(improvement.mcp_server_id)
        .await?;
    let detail = crate::evolve_workflow_improvement::approve_workflow_improvement_promotion(
        &state,
        &principal,
        &server,
        improvement,
        input,
    )
    .await?;
    Ok(Json(detail))
}

async fn promote_workflow_improvement_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<crate::evolve_workflow_improvement::PromoteWorkflowImprovementRequest>>,
) -> Result<Json<crate::evolve_workflow_improvement::EvolveWorkflowImprovementDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    let improvement = state.get_evolve_workflow_improvement(id).await?;
    ensure_workflow_improvement_visible(&state, &principal, &improvement).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(improvement.mcp_server_id),
    )
    .await?;
    let server = state
        .get_mcp_server_by_id(improvement.mcp_server_id)
        .await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let detail = crate::evolve_workflow_improvement::promote_workflow_improvement(
        &state,
        &principal,
        &server,
        improvement,
        input,
    )
    .await?;
    Ok(Json(detail))
}

async fn verify_workflow_improvement_outcomes_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<
        Json<crate::evolve_workflow_improvement::VerifyWorkflowImprovementOutcomesRequest>,
    >,
) -> Result<Json<crate::evolve_workflow_improvement::EvolveWorkflowImprovementDetail>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    let improvement = state.get_evolve_workflow_improvement(id).await?;
    ensure_workflow_improvement_visible(&state, &principal, &improvement).await?;
    authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "mcp_server",
        Some(improvement.mcp_server_id),
    )
    .await?;
    let server = state
        .get_mcp_server_by_id(improvement.mcp_server_id)
        .await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let detail = crate::evolve_workflow_improvement::verify_workflow_improvement_outcomes(
        &state,
        &principal,
        &server,
        improvement,
        input,
    )
    .await?;
    Ok(Json(detail))
}

async fn cancel_workflow_improvement_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<crate::evolve_workflow_improvement::CancelWorkflowImprovementRequest>>,
) -> Result<Json<crate::store_workflow_improvements::EvolveWorkflowImprovementRecord>, AppError> {
    let principal = authorize_evolve_fleet_permission(
        &state,
        &headers,
        Permission::Admin,
        "evolve_workflow_improvement",
        Some(id),
    )
    .await?;
    let improvement = state.get_evolve_workflow_improvement(id).await?;
    ensure_workflow_improvement_visible(&state, &principal, &improvement).await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let updated = crate::evolve_workflow_improvement::cancel_workflow_improvement(
        &state,
        &principal,
        improvement,
        input,
    )
    .await?;
    Ok(Json(updated))
}
