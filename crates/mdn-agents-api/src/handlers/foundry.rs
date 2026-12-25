use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post},
};
use serde_json::json;
use uuid::Uuid;

use crate::{
    AppError, AppState, ApproveFdeProposalRequest, AuthorizationRequest, CancelFdeProposalRequest,
    ContinueFdeProposalRequest, CreateFdeChangeProposalRequest,
    CreateFoundryOntologyDependencyRequest, FdeModesRegistryResponse, FdeProposalFilter,
    FdeProposalRecord, FoundryChangeImpactAnalysisRequest, FoundryCrossRepoImpactReport,
    FoundryDependencyFilter, FoundryOntologyDependency, FoundryPreActionGateReceipt, Permission,
    Principal, RecordFdeProposalApplyReceiptRequest, RejectFdeProposalRequest, ResourceScope,
    VerifyFdeProposalApplyRequest, VerifyFoundryPreActionRequest, analyze_foundry_change_impact,
    approve_fde_proposal, cancel_fde_proposal, continue_fde_proposal, enforce_resource_scope,
    fde_modes_registry_response,
    foundry_bridge::validate_foundry_ontology_name,
    foundry_impact::{validate_dependency_resource_kind, validate_dependency_target_kind},
    new_audit_log, principal_from_request, record_fde_proposal_apply_receipt,
    register_foundry_ontology_dependency, reject_fde_proposal, scope_visible_to_principal,
    synthesize_fde_change_proposal, verify_fde_proposal_apply,
    verify_foundry_pre_action_dependencies,
};

async fn authorize_foundry_permission(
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

async fn authorize_foundry_admin(
    state: &AppState,
    headers: &HeaderMap,
    resource_type: &str,
    resource_id: Option<Uuid>,
) -> Result<Principal, AppError> {
    authorize_foundry_permission(
        state,
        headers,
        Permission::Admin,
        resource_type,
        resource_id,
    )
    .await
}

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/foundry/dependencies",
            get(list_foundry_dependencies).post(create_foundry_dependency),
        )
        .route(
            "/api/foundry/dependencies/{id}",
            delete(delete_foundry_dependency),
        )
        .route(
            "/api/foundry/impact-analysis",
            post(analyze_foundry_impact_handler),
        )
        .route(
            "/api/foundry/pre-action-check",
            post(verify_foundry_pre_action_handler),
        )
        .route(
            "/api/foundry/bridge/ingest",
            post(ingest_foundry_bridge_events_handler),
        )
        .route(
            "/api/foundry/bridge/cursors",
            get(list_foundry_bridge_cursors_handler),
        )
        .route("/api/fde/modes", get(get_fde_modes_handler))
        .route(
            "/api/fde/proposals",
            get(list_fde_proposals_handler).post(create_fde_proposal_handler),
        )
        .route("/api/fde/proposals/{id}", get(get_fde_proposal_handler))
        .route(
            "/api/fde/proposals/{id}/approve",
            post(approve_fde_proposal_handler),
        )
        .route(
            "/api/fde/proposals/{id}/reject",
            post(reject_fde_proposal_handler),
        )
        .route(
            "/api/fde/proposals/{id}/continue",
            post(continue_fde_proposal_handler),
        )
        .route(
            "/api/fde/proposals/{id}/cancel",
            post(cancel_fde_proposal_handler),
        )
        .route(
            "/api/fde/proposals/{id}/apply-receipt",
            post(record_fde_proposal_apply_receipt_handler),
        )
        .route(
            "/api/fde/proposals/{id}/verify-apply",
            post(verify_fde_proposal_apply_handler),
        )
}

async fn list_foundry_dependencies(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(mut filter): Query<FoundryDependencyFilter>,
) -> Result<Json<Vec<FoundryOntologyDependency>>, AppError> {
    authorize_foundry_admin(&state, &headers, "foundry_ontology_dependencies", None).await?;
    if let Some(mcp_server_id) = filter.mcp_server_id {
        authorize_foundry_admin(&state, &headers, "mcp_server", Some(mcp_server_id)).await?;
    }
    if let Some(ref ontology_name) = filter.ontology_name {
        filter.ontology_name = Some(validate_foundry_ontology_name(
            ontology_name,
            "ontology_name",
        )?);
    }
    if let Some(ref target_kind) = filter.target_kind {
        filter.target_kind = Some(validate_dependency_target_kind(target_kind)?);
    }
    if let Some(ref resource_kind) = filter.resource_kind {
        filter.resource_kind = Some(validate_dependency_resource_kind(resource_kind)?);
    }
    let deps = state.list_foundry_ontology_dependencies(&filter).await?;
    Ok(Json(deps))
}

async fn create_foundry_dependency(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateFoundryOntologyDependencyRequest>,
) -> Result<Json<FoundryOntologyDependency>, AppError> {
    let principal =
        authorize_foundry_admin(&state, &headers, "foundry_ontology_dependencies", None).await?;
    authorize_foundry_admin(&state, &headers, "mcp_server", Some(input.mcp_server_id)).await?;
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let dependency =
        register_foundry_ontology_dependency(&state, &principal, &server, input).await?;
    Ok(Json(dependency))
}

async fn delete_foundry_dependency(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<FoundryOntologyDependency>, AppError> {
    let principal =
        authorize_foundry_admin(&state, &headers, "foundry_ontology_dependency", Some(id)).await?;
    let existing = state.get_foundry_ontology_dependency(id).await?;
    authorize_foundry_admin(&state, &headers, "mcp_server", Some(existing.mcp_server_id)).await?;
    let deleted = state.delete_foundry_ontology_dependency(id).await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "foundry.dependency_deleted",
            "foundry_ontology_dependency",
            Some(deleted.id),
            json!({
                "subject": principal.subject_id,
                "mcp_server_id": deleted.mcp_server_id,
                "ontology_name": deleted.ontology_name,
                "target_kind": deleted.target_kind,
                "target_id": deleted.target_id,
                "resource_kind": deleted.resource_kind,
                "resource_ref": deleted.resource_ref,
            }),
        ))
        .await?;
    Ok(Json(deleted))
}

async fn analyze_foundry_impact_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<FoundryChangeImpactAnalysisRequest>,
) -> Result<Json<FoundryCrossRepoImpactReport>, AppError> {
    let principal =
        authorize_foundry_admin(&state, &headers, "foundry_impact_analysis", None).await?;
    authorize_foundry_admin(&state, &headers, "mcp_server", Some(input.mcp_server_id)).await?;
    if let Some(agent_id) = input.default_agent_id {
        authorize_foundry_admin(&state, &headers, "agent", Some(agent_id)).await?;
    }
    for target in input.eval_targets.values() {
        authorize_foundry_admin(&state, &headers, "agent", Some(target.agent_id)).await?;
    }
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let report = analyze_foundry_change_impact(&state, &principal, &server, input).await?;
    Ok(Json(report))
}

async fn verify_foundry_pre_action_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<VerifyFoundryPreActionRequest>,
) -> Result<(StatusCode, Json<FoundryPreActionGateReceipt>), AppError> {
    let principal = authorize_foundry_permission(
        &state,
        &headers,
        Permission::ToolsExecute,
        "foundry_pre_action_gate",
        None,
    )
    .await?;
    let receipt = verify_foundry_pre_action_dependencies(&state, &principal, input).await?;
    let status = if receipt.passed {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    Ok((status, Json(receipt)))
}

async fn ingest_foundry_bridge_events_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<crate::foundry_event_ingestion::IngestFoundryBridgeEventsRequest>,
) -> Result<Json<crate::foundry_event_ingestion::FoundryBridgeIngestResult>, AppError> {
    let principal =
        authorize_foundry_admin(&state, &headers, "foundry_bridge_ingestion", None).await?;
    authorize_foundry_admin(&state, &headers, "mcp_server", Some(input.mcp_server_id)).await?;
    authorize_foundry_permission(
        &state,
        &headers,
        Permission::SessionsWrite,
        "session",
        Some(input.session_id),
    )
    .await?;
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let result = crate::foundry_event_ingestion::ingest_foundry_bridge_events(
        &state, &principal, &server, input,
    )
    .await?;
    Ok(Json(result))
}

async fn list_foundry_bridge_cursors_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(mut filter): Query<crate::store_foundry_bridge_cursors::FoundryBridgeCursorFilter>,
) -> Result<Json<Vec<crate::store_foundry_bridge_cursors::FoundryBridgeCursorRecord>>, AppError> {
    authorize_foundry_admin(&state, &headers, "foundry_bridge_cursors", None).await?;
    if let Some(mcp_server_id) = filter.mcp_server_id {
        authorize_foundry_admin(&state, &headers, "mcp_server", Some(mcp_server_id)).await?;
    }
    if let Some(ref stream_kind) = filter.stream_kind {
        let parsed = crate::foundry_event_ingestion::FoundryEventStreamKind::parse(stream_kind)?;
        filter.stream_kind = Some(parsed.as_str().to_string());
    }
    let cursors = state.list_foundry_bridge_cursors(&filter).await?;
    Ok(Json(cursors))
}

async fn get_fde_modes_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<FdeModesRegistryResponse>, AppError> {
    authorize_foundry_permission(&state, &headers, Permission::AgentsRead, "fde_modes", None)
        .await?;
    Ok(Json(fde_modes_registry_response()))
}

async fn list_fde_proposals_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(filter): Query<FdeProposalFilter>,
) -> Result<Json<Vec<FdeProposalRecord>>, AppError> {
    let principal = authorize_foundry_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "fde_proposals",
        None,
    )
    .await?;
    if let Some(team_id) = filter.team_id {
        authorize_foundry_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "team",
            Some(team_id),
        )
        .await?;
    }
    if let Some(server_id) = filter.mcp_server_id {
        authorize_foundry_permission(
            &state,
            &headers,
            Permission::AgentsRead,
            "mcp_server",
            Some(server_id),
        )
        .await?;
    }
    let proposals = state.list_fde_proposals(&filter).await?;
    let mut visible = Vec::with_capacity(proposals.len());
    for mut proposal in proposals {
        if scope_visible_to_principal(
            &state,
            &principal,
            ResourceScope::TeamProject {
                team_id: Some(proposal.team_id),
                project_id: proposal.project_id,
            },
        )
        .await?
        {
            proposal.attach_viewer_four_eyes_context(&principal.subject_id);
            visible.push(proposal);
        }
    }
    Ok(Json(visible))
}

async fn get_fde_proposal_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "fde_proposal",
        Some(id),
    )
    .await?;
    let mut proposal = state.get_fde_proposal(id).await?;
    proposal.attach_viewer_four_eyes_context(&principal.subject_id);
    let mut audit_history: Vec<crate::store_fde_proposals::FdeProposalAuditEntry> = state
        .list_audit_logs(None)
        .await?
        .into_iter()
        .filter(|log| log.resource_type == "fde_proposal" && log.resource_id == Some(id))
        .map(|log| crate::store_fde_proposals::FdeProposalAuditEntry {
            id: log.id,
            action: log.action,
            actor_type: log.actor_type,
            details: log.details,
            created_at: log.created_at,
        })
        .collect();
    audit_history.sort_by_key(|entry| entry.created_at);
    proposal.audit_history = audit_history;
    Ok(Json(proposal))
}

async fn create_fde_proposal_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateFdeChangeProposalRequest>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_admin(&state, &headers, "fde_proposals", None).await?;
    authorize_foundry_admin(
        &state,
        &headers,
        "mcp_server",
        Some(input.query.mcp_server_id),
    )
    .await?;
    if let Some(project_id) = input.project_id {
        authorize_foundry_admin(&state, &headers, "project", Some(project_id)).await?;
    }
    if let Some(work_item_id) = input.work_item_id {
        authorize_foundry_admin(&state, &headers, "work_item", Some(work_item_id)).await?;
    }
    if let Some(session_id) = input.session_id {
        authorize_foundry_admin(&state, &headers, "session", Some(session_id)).await?;
    }
    if let Some(ref agent_ids) = input.query.target_agent_ids {
        for &agent_id in agent_ids {
            authorize_foundry_admin(&state, &headers, "agent", Some(agent_id)).await?;
        }
    }
    let server = state
        .get_mcp_server_by_id(input.query.mcp_server_id)
        .await?;
    let mut proposal = synthesize_fde_change_proposal(&state, &principal, &server, input).await?;
    proposal.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(proposal))
}

async fn approve_fde_proposal_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<ApproveFdeProposalRequest>>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "fde_proposal",
        Some(id),
    )
    .await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let mut updated = approve_fde_proposal(&state, &principal, id, input).await?;
    updated.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(updated))
}

async fn reject_fde_proposal_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RejectFdeProposalRequest>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "fde_proposal",
        Some(id),
    )
    .await?;
    let mut updated = reject_fde_proposal(&state, &principal, id, input).await?;
    updated.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(updated))
}

async fn continue_fde_proposal_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<ContinueFdeProposalRequest>>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_admin(&state, &headers, "fde_proposal", Some(id)).await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let mut updated = continue_fde_proposal(&state, &principal, id, input).await?;
    updated.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(updated))
}

async fn cancel_fde_proposal_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<CancelFdeProposalRequest>>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_permission(
        &state,
        &headers,
        Permission::SessionsWrite,
        "fde_proposal",
        Some(id),
    )
    .await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let mut updated = cancel_fde_proposal(&state, &principal, id, input).await?;
    updated.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(updated))
}

async fn record_fde_proposal_apply_receipt_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RecordFdeProposalApplyReceiptRequest>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_admin(&state, &headers, "fde_proposal", Some(id)).await?;
    let mut updated = record_fde_proposal_apply_receipt(&state, &principal, id, input).await?;
    updated.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(updated))
}

async fn verify_fde_proposal_apply_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Option<Json<VerifyFdeProposalApplyRequest>>,
) -> Result<Json<FdeProposalRecord>, AppError> {
    let principal = authorize_foundry_admin(&state, &headers, "fde_proposal", Some(id)).await?;
    let input = body.map(|Json(v)| v).unwrap_or_default();
    let mut updated = verify_fde_proposal_apply(&state, &principal, id, input).await?;
    updated.attach_viewer_four_eyes_context(&principal.subject_id);
    Ok(Json(updated))
}
