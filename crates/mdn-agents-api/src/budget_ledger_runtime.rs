use std::future::Future;
use std::pin::Pin;

use axum::http::HeaderMap;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::{
    AppError, AppState,
    types::budget_ledger::{
        BudgetActualUsage, BudgetEstimate, BudgetLedgerError, BudgetReconcileOutcome,
        BudgetReservationContext, BudgetReservationScope, DirectExternalUsageInput,
        DispatchBudgetReservationRequest, ReconcileBudgetRequest, ReserveBudgetRequest,
    },
};

/// Constant-time verification of the optional cross-service budget bearer token
/// (`MDN_AGENTS_BUDGET_SERVICE_TOKEN`, used by `MDN-Foundry` `ModelEgress` or other
/// trusted platform services). Never grants admin policy/kill-switch write authority.
pub(crate) fn budget_service_token_authenticated(headers: &HeaderMap) -> bool {
    let Some(expected) = std::env::var("MDN_AGENTS_BUDGET_SERVICE_TOKEN")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    let Some(header) = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, token)) = header.trim().split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    let token = token.trim();
    if token.is_empty() {
        return false;
    }
    let presented_hash = Sha256::digest(token.as_bytes());
    let expected_hash = Sha256::digest(expected.as_bytes());
    bool::from(presented_hash.as_slice().ct_eq(expected_hash.as_slice()))
}

pub(crate) fn budget_service_subject() -> String {
    std::env::var("MDN_AGENTS_BUDGET_SERVICE_SUBJECT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "mdn-budget-service".to_string())
}

/// Resolves `(agent_id, run_id, model_hint)` for a session when accounting internal or
/// external delegated runtime usage against all five budget levels.
pub(crate) async fn resolve_session_budget_scope(
    state: &AppState,
    session_id: Uuid,
) -> (BudgetReservationScope, Option<String>, Option<String>) {
    let session = state.get_session(session_id).await.ok();
    let agent_id = session.as_ref().map(|s| s.agent_id.to_string());
    let model_hint = match state.agent_version_for_session(session_id).await {
        Ok(version) if !version.model.trim().is_empty() => Some(version.model),
        _ => None,
    };
    let active_grant = crate::active_task_grant_for_session(state, session_id)
        .await
        .ok()
        .flatten();
    let run_id = active_grant.as_ref().map(|(run, _)| run.id.to_string());
    let workflow_id = active_grant
        .as_ref()
        .map(|(run, _)| run.workflow_definition_id.to_string());
    let scope = BudgetReservationScope {
        agent_id,
        session_id: Some(session_id.to_string()),
        run_id,
    };
    (scope, workflow_id, model_hint)
}

/// Pre-launch gate for external delegated runtimes (`codex_cli`, `claude_code`, `pi`,
/// `codex_app_server`). Enforces kill switches across all levels (`global`, `tenant`,
/// `agent`, `session`, `run`, `provider`, `model`) and fails closed if any budget or
/// rate bucket is already exhausted before spawning the external process.
pub(crate) async fn enforce_external_runtime_budget_gate(
    state: &AppState,
    session_id: Uuid,
    runtime_type: &str,
    model: Option<&str>,
) -> Result<(), AppError> {
    let tenant_id = state.current_tenant_id();
    let (scope, _workflow_id, session_model) =
        resolve_session_budget_scope(state, session_id).await;
    let effective_model = model
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
        .or(session_model)
        .unwrap_or_else(|| runtime_type.to_string());
    state
        .inspect_budget_gate_and_headroom(tenant_id, &scope, runtime_type, &effective_model)
        .await
        .map(|_| ())
        .map_err(BudgetLedgerError::into_app_error)
}

fn json_nonneg_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .filter(|v| *v >= 0)
        .or_else(|| value.as_u64().and_then(|v| i64::try_from(v).ok()))
}

fn parse_external_usage_amounts(usage: &Value) -> (i64, i64, i64, i64) {
    let input_tokens = usage
        .get("input_tokens")
        .or_else(|| usage.get("prompt_tokens"))
        .and_then(json_nonneg_i64)
        .unwrap_or(0);
    let output_tokens = usage
        .get("output_tokens")
        .or_else(|| usage.get("completion_tokens"))
        .and_then(json_nonneg_i64)
        .unwrap_or(0);
    let total_tokens = usage
        .get("total_tokens")
        .and_then(json_nonneg_i64)
        .unwrap_or_else(|| input_tokens.saturating_add(output_tokens))
        .max(input_tokens.saturating_add(output_tokens));
    let actual_cost_microusd = usage
        .get("actual_cost_microusd")
        .or_else(|| usage.get("cost_microusd"))
        .and_then(json_nonneg_i64)
        .or_else(|| {
            usage
                .get("cost_usd")
                .or_else(|| usage.get("total_cost_usd"))
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite() && *v >= 0.0)
                .map(|usd| (usd * 1_000_000.0).ceil().min(i64::MAX as f64) as i64)
        })
        .or_else(|| {
            usage
                .get("cost_cents")
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite() && *v >= 0.0)
                .map(|cents| (cents * 10_000.0).ceil().min(i64::MAX as f64) as i64)
        })
        .unwrap_or(0);
    (
        input_tokens,
        output_tokens,
        total_tokens,
        actual_cost_microusd,
    )
}

/// Persists `runtime.usage` emitted by external delegated runtimes (`codex_cli`,
/// `claude_code`, `pi`, `codex_app_server`) into the authoritative five-level budget
/// ledger idempotently, returning the immutable `ledger_entry_id`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_external_runtime_usage_in_ledger(
    state: &AppState,
    session_id: Uuid,
    profile: &str,
    runtime_type: &str,
    turn_id: Option<&str>,
    actor_id: Option<Uuid>,
    source_event_index: usize,
    usage: &Value,
) -> Result<Uuid, AppError> {
    let tenant_id = state.current_tenant_id();
    let (scope, workflow_id, session_model) = resolve_session_budget_scope(state, session_id).await;
    let (input_tokens, output_tokens, total_tokens, actual_cost_microusd) =
        parse_external_usage_amounts(usage);
    let model = usage
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
        .or(session_model)
        .unwrap_or_else(|| profile.to_string());

    let usage_digest = hex::encode(Sha256::digest(
        serde_json::to_string(&crate::canonicalize_json_value(usage))
            .unwrap_or_default()
            .as_bytes(),
    ));
    let turn_part = turn_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| actor_id.map(|id| id.to_string()))
        .unwrap_or_else(|| "turn".to_string());
    let idempotency_key = format!(
        "external-runtime:{}:{}:{}:{}:{}",
        runtime_type,
        session_id,
        turn_part,
        source_event_index,
        &usage_digest[..16]
    );

    let input = DirectExternalUsageInput {
        idempotency_key,
        tenant_id,
        scope,
        context: BudgetReservationContext {
            source_service: "external-runtime".to_string(),
            ontology_id: None,
            workflow_id,
            step_id: None,
            actor_id: actor_id
                .map(|id| id.to_string())
                .or_else(|| Some(profile.to_string())),
            provider: runtime_type.to_string(),
            model,
            route: Some(format!("runtime.usage:{profile}")),
        },
        input_tokens,
        output_tokens,
        total_tokens,
        actual_cost_microusd,
    };

    state
        .record_direct_external_runtime_usage(&input)
        .await
        .map_err(BudgetLedgerError::into_app_error)
}

#[derive(Debug, Clone)]
pub(crate) struct InternalBudgetReservation {
    pub(crate) tenant_id: Uuid,
    pub(crate) reservation_id: Uuid,
    pub(crate) dispatched: bool,
}

impl InternalBudgetReservation {
    /// Reserves budget for an internal MDN Agents model invocation (`orchestrator`,
    /// `specialist`, `eval_live_replay`, `judge`). Boxed so callers' async state machines
    /// stay compact under debug stack limits.
    #[allow(clippy::too_many_arguments)]
    #[inline(never)]
    pub(crate) fn reserve<'a>(
        state: &'a AppState,
        idempotency_key: String,
        scope: BudgetReservationScope,
        provider: String,
        model: String,
        actor_id: Option<String>,
        workflow_id: Option<String>,
        step_id: Option<String>,
        route: Option<String>,
        input_tokens: i64,
        max_output_tokens: i64,
        estimated_cost_microusd: i64,
    ) -> Pin<Box<dyn Future<Output = Result<Self, BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            let tenant_id = state.current_tenant_id();
            let request = ReserveBudgetRequest {
                idempotency_key,
                tenant_id: Some(tenant_id),
                scope,
                context: BudgetReservationContext {
                    source_service: "mdn-agents".to_string(),
                    ontology_id: None,
                    workflow_id,
                    step_id,
                    actor_id,
                    provider,
                    model,
                    route,
                },
                estimate: BudgetEstimate {
                    input_tokens: input_tokens.max(0),
                    max_output_tokens: max_output_tokens.max(0),
                    estimated_cost_microusd: estimated_cost_microusd.max(0),
                },
                lease_ttl_seconds: Some(300),
            };
            let (response, _created) = state.reserve_budget(tenant_id, &request).await?;
            Ok(Self {
                tenant_id,
                reservation_id: response.reservation_id,
                dispatched: false,
            })
        })
    }

    /// Marks the pre-send dispatch fence before transmitting the provider request.
    #[inline(never)]
    pub(crate) fn mark_dispatched<'a>(
        &'a mut self,
        state: &'a AppState,
    ) -> Pin<Box<dyn Future<Output = Result<(), BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            state
                .dispatch_budget_reservation(
                    self.tenant_id,
                    self.reservation_id,
                    Some(&DispatchBudgetReservationRequest {
                        provider_request_id: None,
                    }),
                )
                .await?;
            self.dispatched = true;
            Ok(())
        })
    }

    #[inline(never)]
    pub(crate) fn settle_succeeded<'a>(
        self,
        state: &'a AppState,
        input_tokens: i64,
        output_tokens: i64,
        actual_cost_microusd: i64,
        provider_request_id: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Uuid>, BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            let resp = state
                .reconcile_budget_reservation(
                    self.tenant_id,
                    self.reservation_id,
                    &ReconcileBudgetRequest {
                        outcome: BudgetReconcileOutcome::Succeeded.as_str().to_string(),
                        actual: BudgetActualUsage {
                            input_tokens: input_tokens.max(0),
                            output_tokens: output_tokens.max(0),
                            actual_cost_microusd: actual_cost_microusd.max(0),
                        },
                        provider_request_id,
                        error_code: None,
                    },
                )
                .await?;
            Ok(resp.ledger_entry_id)
        })
    }

    /// Reconciles an error strictly respecting the conservative hold invariant:
    /// - If never dispatched (`!self.dispatched`), releases as `unsent`.
    /// - If dispatched and `explicitly_unbilled == true` (confirmed pre-execution rejection
    ///   such as local byte-budget validation or provider HTTP 400/401/403/422), releases as
    ///   `failed_unbilled`.
    /// - Otherwise (transport error, stream abort, timeout, HTTP 5xx), transitions to
    ///   `held_unknown` via `outcome_unknown` with 100% hold retained and `retryable = false`!
    #[inline(never)]
    pub(crate) fn settle_error<'a>(
        self,
        state: &'a AppState,
        explicitly_unbilled: bool,
        error_code: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<(), BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            let outcome = if !self.dispatched {
                BudgetReconcileOutcome::Unsent
            } else if explicitly_unbilled {
                BudgetReconcileOutcome::FailedUnbilled
            } else {
                BudgetReconcileOutcome::OutcomeUnknown
            };
            let _ = state
                .reconcile_budget_reservation(
                    self.tenant_id,
                    self.reservation_id,
                    &ReconcileBudgetRequest {
                        outcome: outcome.as_str().to_string(),
                        actual: BudgetActualUsage::default(),
                        provider_request_id: None,
                        error_code,
                    },
                )
                .await?;
            Ok(())
        })
    }
}

/// Classifies whether an internal provider error is a confirmed non-billing pre-execution
/// rejection vs an unknown/post-send transport or server failure.
pub(crate) fn provider_error_is_confirmed_unbilled(error: &AppError) -> bool {
    let msg = error.message.to_ascii_lowercase();
    // Prompt byte-budget rejection happens locally inside OpenAiCompatibleProviderClient before HTTP send.
    if msg.contains("prompt context exceeded byte budget")
        || msg.contains("requires base_url, api key, and model")
    {
        return true;
    }
    // Provider pre-execution auth/validation rejections (HTTP 400/401/403/404/422).
    if msg.contains("provider returned 400")
        || msg.contains("provider returned 401")
        || msg.contains("provider returned 403")
        || msg.contains("provider returned 404")
        || msg.contains("provider returned 422")
    {
        return true;
    }
    // Transport errors, timeouts, stream aborts, 429, 5xx -> conservative outcome_unknown!
    false
}

#[inline(never)]
pub(crate) fn record_budget_denial_audit<'a>(
    state: &'a AppState,
    session_id: Option<Uuid>,
    actor_type: &'a str,
    error: &'a BudgetLedgerError,
    provider: &'a str,
    model: &'a str,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let payload = json!({
            "code": error.code,
            "reason": error.reason,
            "scope_level": error.scope_level,
            "retryable": error.retryable,
            "retry_after_seconds": error.retry_after_seconds,
            "provider": provider,
            "model": model,
            "message": error.message,
        });
        if let Some(sid) = session_id {
            let _ = state
                .append_event("system", None, sid, "budget.denied", payload.clone())
                .await;
        }
        let _ = state
            .append_audit_log(crate::new_audit_log(
                session_id,
                actor_type,
                None,
                "budget.denied",
                "budget_reservation",
                None,
                payload,
            ))
            .await;
    })
}
