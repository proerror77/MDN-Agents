use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{delete, get, post},
};
use serde_json::json;
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthorizationRequest, CreateFoundryOntologyDependencyRequest,
    FoundryChangeImpactAnalysisRequest, FoundryCrossRepoImpactReport, FoundryDependencyFilter,
    FoundryOntologyDependency, Permission, Principal, analyze_foundry_change_impact,
    enforce_resource_scope,
    foundry_bridge::validate_foundry_ontology_name,
    foundry_impact::{validate_dependency_resource_kind, validate_dependency_target_kind},
    new_audit_log, principal_from_request, register_foundry_ontology_dependency,
};

async fn authorize_foundry_admin(
    state: &AppState,
    headers: &HeaderMap,
    resource_type: &str,
    resource_id: Option<Uuid>,
) -> Result<Principal, AppError> {
    let principal = principal_from_request(state, headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: resource_type.to_string(),
        resource_id,
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(state, &principal, &request).await?;
    Ok(principal)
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
