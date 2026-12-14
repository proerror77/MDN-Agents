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
    AppState, Permission, Role, authorize_collection_request,
    budget_ledger_runtime::{
        budget_service_subject, budget_service_token_authenticated, budget_settlement_subject,
        budget_settlement_token_authenticated, is_platform_admin_caller, platform_admin_subject,
        platform_admin_token_authenticated,
    },
    new_audit_log, resolve_budget_request_tenant_id,
    types::budget_ledger::{
        BudgetCaller, BudgetKillSwitchListQuery, BudgetKillSwitchListResponse,
        BudgetKillSwitchRecord, BudgetLedgerError, BudgetLedgerListQuery, BudgetLedgerResponse,
        BudgetPolicyListQuery, BudgetPolicyListResponse, BudgetPolicyRecord, BudgetPrincipalKind,
        BudgetReservationSnapshotQuery, BudgetReservationSnapshotResponse, BudgetSummaryQuery,
        BudgetSummaryResponse, DispatchBudgetReservationRequest, DispatchBudgetReservationResponse,
        ReconcileBudgetRequest, ReconcileBudgetResponse, ReserveBudgetRequest,
        UpsertBudgetKillSwitchRequest, UpsertBudgetPolicyRequest,
    },
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/budgets/reservations", post(reserve_budget))
        .route(
            "/v1/budgets/reservations/{reservation_id}",
            get(get_budget_reservation),
        )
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

/// Authenticates callers for budget endpoints and resolves caller kind, trusted-settlement
/// authority, and platform/global admin authority separately from tenant-scoped roles.
async fn authenticate_budget_caller(
    state: &AppState,
    headers: &HeaderMap,
    permission: Permission,
    resource_type: &str,
    allow_service_token: bool,
    allow_settlement_token: bool,
) -> Result<BudgetCaller, BudgetApiError> {
    if allow_service_token && budget_service_token_authenticated(headers) {
        let tenant_id = resolve_budget_request_tenant_id(state, headers)?;
        return Ok(BudgetCaller {
            tenant_id,
            subject_id: budget_service_subject(),
            kind: BudgetPrincipalKind::Service,
            can_trusted_settle: true,
            is_platform_admin: false,
        });
    }
    if allow_settlement_token && budget_settlement_token_authenticated(headers) {
        let tenant_id = resolve_budget_request_tenant_id(state, headers)?;
        return Ok(BudgetCaller {
            tenant_id,
            subject_id: budget_settlement_subject(),
            kind: BudgetPrincipalKind::Service,
            can_trusted_settle: true,
            is_platform_admin: false,
        });
    }
    if platform_admin_token_authenticated(headers) {
        let tenant_id = resolve_budget_request_tenant_id(state, headers)?;
        return Ok(BudgetCaller {
            tenant_id,
            subject_id: platform_admin_subject(headers),
            kind: BudgetPrincipalKind::User,
            can_trusted_settle: true,
            is_platform_admin: true,
        });
    }
    let principal = authorize_collection_request(state, headers, permission, resource_type).await?;
    let is_platform_admin = is_platform_admin_caller(state, headers, &principal);
    let can_trusted_settle = is_platform_admin
        || (state.tenant_runtime_mode == crate::TenantRuntimeMode::SingleRuntimeTenant
            && principal.roles.contains(&Role::Admin));
    Ok(BudgetCaller {
        tenant_id: principal.tenant_id,
        subject_id: principal.subject_id,
        kind: BudgetPrincipalKind::User,
        can_trusted_settle,
        is_platform_admin,
    })
}

async fn reserve_budget(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<ReserveBudgetRequest>,
) -> Result<Response, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::SessionsRun,
        "budget_reservations",
        true,
        false,
    )
    .await?;
    let (response, created) = state.reserve_budget(&caller, &input).await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(response)).into_response())
}

async fn get_budget_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(reservation_id): Path<Uuid>,
    Query(query): Query<BudgetReservationSnapshotQuery>,
) -> Result<Json<BudgetReservationSnapshotResponse>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_reservations",
        true,
        true,
    )
    .await?;
    if query.tenant_id.is_some_and(|id| id != caller.tenant_id) {
        return Err(BudgetLedgerError::forbidden(
            "TENANT_MISMATCH",
            "tenant_mismatch",
            "request tenant_id does not match authenticated tenant",
        )
        .into());
    }
    Ok(Json(
        state
            .get_budget_reservation(caller.tenant_id, reservation_id)
            .await?,
    ))
}

async fn dispatch_budget_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(reservation_id): Path<Uuid>,
    input: Option<Json<DispatchBudgetReservationRequest>>,
) -> Result<Json<DispatchBudgetReservationResponse>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::SessionsRun,
        "budget_reservations",
        true,
        false,
    )
    .await?;
    let req_ref = input.as_ref().map(|Json(body)| body);
    let response = state
        .dispatch_budget_reservation(&caller, reservation_id, req_ref)
        .await?;
    Ok(Json(response))
}

async fn reconcile_budget_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(reservation_id): Path<Uuid>,
    Json(input): Json<ReconcileBudgetRequest>,
) -> Result<Json<ReconcileBudgetResponse>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::SessionsRun,
        "budget_reservations",
        true,
        true,
    )
    .await?;
    let response = state
        .reconcile_budget_reservation(&caller, reservation_id, &input)
        .await?;
    Ok(Json(response))
}

async fn upsert_budget_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<UpsertBudgetPolicyRequest>,
) -> Result<Json<BudgetPolicyRecord>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::Admin,
        "budget_policies",
        false,
        false,
    )
    .await?;
    let policy = state.upsert_budget_policy(&caller, &input).await?;
    let _ = state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "budget.policy_updated",
            "budget_policy",
            None,
            json!({
                "subject": caller.subject_id,
                "is_platform_admin": caller.is_platform_admin,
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
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_policies",
        true,
        true,
    )
    .await?;
    let policies = state.list_budget_policies(caller.tenant_id, &query).await?;
    Ok(Json(BudgetPolicyListResponse { policies }))
}

async fn upsert_budget_kill_switch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<UpsertBudgetKillSwitchRequest>,
) -> Result<Json<BudgetKillSwitchRecord>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::Admin,
        "budget_kill_switches",
        false,
        false,
    )
    .await?;
    let switch = state.upsert_budget_kill_switch(&caller, &input).await?;
    let _ = state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "budget.kill_switch_updated",
            "budget_kill_switch",
            None,
            json!({
                "subject": caller.subject_id,
                "is_platform_admin": caller.is_platform_admin,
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
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_kill_switches",
        true,
        true,
    )
    .await?;
    let kill_switches = state
        .list_budget_kill_switches(caller.tenant_id, &query)
        .await?;
    Ok(Json(BudgetKillSwitchListResponse { kill_switches }))
}

async fn get_budget_ledger(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BudgetLedgerListQuery>,
) -> Result<Json<BudgetLedgerResponse>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_ledger",
        true,
        true,
    )
    .await?;
    let ledger = state.get_budget_ledger(caller.tenant_id, &query).await?;
    Ok(Json(ledger))
}

async fn get_budget_summary(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BudgetSummaryQuery>,
) -> Result<Json<BudgetSummaryResponse>, BudgetApiError> {
    let caller = authenticate_budget_caller(
        &state,
        &headers,
        Permission::AuditRead,
        "budget_summary",
        true,
        true,
    )
    .await?;
    let summary = state
        .get_budget_summary(caller.tenant_id, caller.is_platform_admin, &query)
        .await?;
    Ok(Json(summary))
}
