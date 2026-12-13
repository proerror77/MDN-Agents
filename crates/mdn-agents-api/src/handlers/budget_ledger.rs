use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{
    AppState, Permission, Principal, Role, authorize_collection_request,
    budget_ledger_runtime::{budget_service_subject, budget_service_token_authenticated},
    new_audit_log, resolve_request_tenant_id,
    types::budget_ledger::{
        BudgetKillSwitchListQuery, BudgetKillSwitchListResponse, BudgetKillSwitchRecord,
        BudgetLedgerError, BudgetLedgerListQuery, BudgetLedgerResponse, BudgetPolicyListQuery,
        BudgetPolicyListResponse, BudgetPolicyRecord, BudgetSummaryQuery, BudgetSummaryResponse,
        DispatchBudgetReservationRequest, DispatchBudgetReservationResponse,
        ReconcileBudgetRequest, ReconcileBudgetResponse, ReserveBudgetRequest,
        UpsertBudgetKillSwitchRequest, UpsertBudgetPolicyRequest,
    },
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/budgets/reservations", post(reserve_budget))
        .route(
            "/v1/budgets/reservations/{reservation_id}/dispatch",
            post(dispatch_budget_reservation),
        )
        .route(
            "/v1/budgets/reservations/{reservation_id}/reconcile",
            post(reconcile_budget_reservation),
        )
        .route(
            "/v1/budgets/policies",
            get(list_budget_policies).put(upsert_budget_policy),
        )
        .route(
            "/v1/budgets/kill-switches",
            get(list_budget_kill_switches).put(upsert_budget_kill_switch),
        )
        .route("/v1/budgets/ledger", get(get_budget_ledger))
        .route("/v1/budgets/summary", get(get_budget_summary))
}

struct BudgetApiError(BudgetLedgerError);

impl From<BudgetLedgerError> for BudgetApiError {
    fn from(value: BudgetLedgerError) -> Self {
        Self(value)
    }
}

impl From<crate::AppError> for BudgetApiError {
    fn from(value: crate::AppError) -> Self {
        Self(BudgetLedgerError::from(value))
    }
}

impl IntoResponse for BudgetApiError {
    fn into_response(self) -> Response {
        let err = self.0;
        let mut obj = Map::new();
        obj.insert("code".to_string(), json!(err.code));
        obj.insert("reason".to_string(), json!(err.reason));
        if let Some(scope_level) = err.scope_level {
            obj.insert("scope_level".to_string(), json!(scope_level));
        }
        obj.insert("retryable".to_string(), json!(err.retryable));
        if let Some(retry_after) = err.retry_after_seconds {
            obj.insert("retry_after_seconds".to_string(), json!(retry_after));
        }
        obj.insert("message".to_string(), json!(err.message));

        let mut response =
            (err.status, Json(json!({ "error": Value::Object(obj) }))).into_response();
        if let Some(retry_after) = err.retry_after_seconds
            && let Ok(val) = HeaderValue::from_str(&retry_after.to_string())
        {
            response.headers_mut().insert(header::RETRY_AFTER, val);
        }
        response
    }
}

/// Authenticates callers for operational budget endpoints (`reserve`, `dispatch`, `reconcile`,
/// and readback endpoints). Accepts either the dedicated `MDN_AGENTS_BUDGET_SERVICE_TOKEN`
/// cross-service bearer OR a standard authenticated platform principal with the required RBAC permission.
async fn authenticate_budget_caller(
    state: &AppState,
    headers: &HeaderMap,
    permission: Permission,
    resource_type: &str,
    allow_service_token: bool,
) -> Result<Principal, BudgetApiError> {
    if allow_service_token && budget_service_token_authenticated(headers) {
        let tenant_id = resolve_request_tenant_id(state, headers)?;
        return Ok(Principal {
            tenant_id,
            subject_id: budget_service_subject(),
            roles: vec![Role::Worker],
        });
    }
    let principal = authorize_collection_request(state, headers, permission, resource_type).await?;
    Ok(principal)
}

async fn reserve_budget(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<ReserveBudgetRequest>,
) -> Result<Response, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::SessionsRun,
        "budget_reservations",
        true,
    )
    .await?;
    let (response, created) = state.reserve_budget(principal.tenant_id, &input).await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(response)).into_response())
}

async fn dispatch_budget_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(reservation_id): Path<Uuid>,
    input: Option<Json<DispatchBudgetReservationRequest>>,
) -> Result<Json<DispatchBudgetReservationResponse>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::SessionsRun,
        "budget_reservations",
        true,
    )
    .await?;
    let req_ref = input.as_ref().map(|Json(body)| body);
    let response = state
        .dispatch_budget_reservation(principal.tenant_id, reservation_id, req_ref)
        .await?;
    Ok(Json(response))
}

async fn reconcile_budget_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(reservation_id): Path<Uuid>,
    Json(input): Json<ReconcileBudgetRequest>,
) -> Result<Json<ReconcileBudgetResponse>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::SessionsRun,
        "budget_reservations",
        true,
    )
    .await?;
    let response = state
        .reconcile_budget_reservation(principal.tenant_id, reservation_id, &input)
        .await?;
    Ok(Json(response))
}

async fn upsert_budget_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<UpsertBudgetPolicyRequest>,
) -> Result<Json<BudgetPolicyRecord>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::Admin,
        "budget_policies",
        false,
    )
    .await?;
    let policy = state
        .upsert_budget_policy(principal.tenant_id, &principal.subject_id, &input)
        .await?;
    let _ = state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "budget.policy_updated",
            "budget_policy",
            None,
            json!({
                "subject": principal.subject_id,
                "bucket_key": policy.bucket_key,
                "scope_level": policy.scope_level,
                "scope_key": policy.scope_key,
                "max_tokens": policy.max_tokens,
                "max_cost_microusd": policy.max_cost_microusd,
                "max_rpm": policy.max_rpm,
                "max_tpm": policy.max_tpm,
                "enabled": policy.enabled,
            }),
        ))
        .await;
    Ok(Json(policy))
}

async fn list_budget_policies(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BudgetPolicyListQuery>,
) -> Result<Json<BudgetPolicyListResponse>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_policies",
        true,
    )
    .await?;
    let policies = state
        .list_budget_policies(principal.tenant_id, &query)
        .await?;
    Ok(Json(BudgetPolicyListResponse { policies }))
}

async fn upsert_budget_kill_switch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<UpsertBudgetKillSwitchRequest>,
) -> Result<Json<BudgetKillSwitchRecord>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::Admin,
        "budget_kill_switches",
        false,
    )
    .await?;
    let switch = state
        .upsert_budget_kill_switch(principal.tenant_id, &principal.subject_id, &input)
        .await?;
    let _ = state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "budget.kill_switch_updated",
            "budget_kill_switch",
            None,
            json!({
                "subject": principal.subject_id,
                "switch_key": switch.switch_key,
                "scope_level": switch.scope_level,
                "scope_key": switch.scope_key,
                "provider": switch.provider,
                "model": switch.model,
                "enabled": switch.enabled,
                "reason": switch.reason,
            }),
        ))
        .await;
    Ok(Json(switch))
}

async fn list_budget_kill_switches(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BudgetKillSwitchListQuery>,
) -> Result<Json<BudgetKillSwitchListResponse>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_kill_switches",
        true,
    )
    .await?;
    let kill_switches = state
        .list_budget_kill_switches(principal.tenant_id, &query)
        .await?;
    Ok(Json(BudgetKillSwitchListResponse { kill_switches }))
}

async fn get_budget_ledger(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BudgetLedgerListQuery>,
) -> Result<Json<BudgetLedgerResponse>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_ledger",
        true,
    )
    .await?;
    let ledger = state.get_budget_ledger(principal.tenant_id, &query).await?;
    Ok(Json(ledger))
}

async fn get_budget_summary(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BudgetSummaryQuery>,
) -> Result<Json<BudgetSummaryResponse>, BudgetApiError> {
    let principal = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_summary",
        true,
    )
    .await?;
    let summary = state
        .get_budget_summary(principal.tenant_id, &query)
        .await?;
    Ok(Json(summary))
}
