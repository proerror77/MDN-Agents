use std::future::Future;
use std::pin::Pin;

use axum::http::HeaderMap;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::{
    AppError, AppState, Principal, Role, TenantRuntimeMode,
    eval_judge::{EvalJudgeRequest, EvalJudgeResponse},
    types::budget_ledger::{
        BudgetActualUsage, BudgetCaller, BudgetEstimate, BudgetLedgerError, BudgetReconcileOutcome,
        BudgetReservationContext, BudgetReservationScope, BudgetSettlementProof,
        DirectExternalUsageInput, DispatchBudgetReservationRequest, ReconcileBudgetRequest,
        ReserveBudgetRequest,
    },
};

fn constant_time_bearer_env_matches(headers: &HeaderMap, env_var: &str) -> bool {
    let Some(expected) = std::env::var(env_var)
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

/// Constant-time verification of the optional cross-service budget bearer token
/// (`MDN_AGENTS_BUDGET_SERVICE_TOKEN`, used by `MDN-Foundry` `ModelEgress` or other
/// trusted platform services). Never grants admin policy/kill-switch write authority.
pub(crate) fn budget_service_token_authenticated(headers: &HeaderMap) -> bool {
    constant_time_bearer_env_matches(headers, "MDN_AGENTS_BUDGET_SERVICE_TOKEN")
}

/// Optional dedicated trusted settlement bearer token (`MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN`)
/// for out-of-band reconciliation workers. Never grants policy/kill-switch write authority.
pub(crate) fn budget_settlement_token_authenticated(headers: &HeaderMap) -> bool {
    constant_time_bearer_env_matches(headers, "MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN")
}

/// Dedicated platform/global admin bearer token (`MDN_AGENTS_PLATFORM_ADMIN_TOKEN`),
/// strictly separate from tenant-scoped Admin memberships.
pub(crate) fn platform_admin_token_authenticated(headers: &HeaderMap) -> bool {
    constant_time_bearer_env_matches(headers, "MDN_AGENTS_PLATFORM_ADMIN_TOKEN")
}

pub(crate) fn platform_admin_subjects() -> Vec<String> {
    std::env::var("MDN_AGENTS_PLATFORM_ADMIN_SUBJECTS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

pub(crate) fn platform_admin_explicitly_configured() -> bool {
    let token_configured = std::env::var("MDN_AGENTS_PLATFORM_ADMIN_TOKEN")
        .ok()
        .is_some_and(|v| !v.trim().is_empty());
    token_configured || !platform_admin_subjects().is_empty()
}

/// Evaluates whether an authenticated principal holds explicit Platform/Global Admin
/// authority (required for `scope_level = "global"` budget policy and kill-switch writes).
/// Tenant-scoped `Role::Admin` memberships NEVER satisfy platform admin in `TenantRouted`
/// mode or whenever explicit platform-admin credentials/allowlists are configured.
pub(crate) fn is_platform_admin_caller(
    state: &AppState,
    headers: &HeaderMap,
    principal: &Principal,
) -> bool {
    if platform_admin_token_authenticated(headers) {
        return true;
    }
    if principal.roles.contains(&Role::Admin)
        && platform_admin_subjects()
            .iter()
            .any(|allowed| allowed == &principal.subject_id)
    {
        return true;
    }
    if state.tenant_runtime_mode == TenantRuntimeMode::SingleRuntimeTenant
        && !platform_admin_explicitly_configured()
        && (crate::dev_admin_token_authenticated(headers)
            || (crate::insecure_dev_auth_enabled() && principal.roles.contains(&Role::Admin)))
    {
        return true;
    }
    false
}

pub(crate) fn budget_service_subject() -> String {
    std::env::var("MDN_AGENTS_BUDGET_SERVICE_SUBJECT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "mdn-budget-service".to_string())
}

pub(crate) fn budget_settlement_subject() -> String {
    std::env::var("MDN_AGENTS_BUDGET_SETTLEMENT_SUBJECT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "mdn-budget-settler".to_string())
}

pub(crate) fn platform_admin_subject(headers: &HeaderMap) -> String {
    headers
        .get("x-mdn-agents-subject")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| "platform-admin".to_string())
}

/// Resolves `(agent_id, run_id, model_hint)` for a session when accounting internal or
/// external delegated runtime usage against all five budget levels.
/// Fails closed on database/store errors so active `agent`, `run`, and `model` policies or
/// kill switches can never be bypassed silently.
pub(crate) async fn resolve_session_budget_scope(
    state: &AppState,
    session_id: Uuid,
) -> Result<(BudgetReservationScope, Option<String>, Option<String>), AppError> {
    let session = match state.get_session(session_id).await {
        Ok(session) => Some(session),
        Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => None,
        Err(err) => return Err(err),
    };
    let agent_id = session.as_ref().map(|s| s.agent_id.to_string());
    let model_hint = match state.agent_version_for_session(session_id).await {
        Ok(version) if !version.model.trim().is_empty() => Some(version.model),
        Ok(_) => None,
        Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => None,
        Err(err) => return Err(err),
    };
    let active_grant = crate::active_task_grant_for_session(state, session_id).await?;
    let run_id = active_grant.as_ref().map(|(run, _)| run.id.to_string());
    let workflow_id = active_grant
        .as_ref()
        .and_then(|(run, _)| run.workflow_definition_id)
        .map(|id| id.to_string());
    let scope = BudgetReservationScope {
        agent_id,
        session_id: Some(session_id.to_string()),
        run_id,
    };
    Ok((scope, workflow_id, model_hint))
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
        resolve_session_budget_scope(state, session_id).await?;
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
/// ledger idempotently, returning `(ledger_entry_id, inserted_new)`.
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
) -> Result<(Uuid, bool), AppError> {
    let tenant_id = state.current_tenant_id();
    let (scope, workflow_id, session_model) =
        resolve_session_budget_scope(state, session_id).await?;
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

#[derive(Debug, Clone, Default)]
pub(crate) struct MeasuredInternalUsage {
    pub(crate) input_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) actual_cost_microusd: i64,
    pub(crate) provider_request_id: Option<String>,
    pub(crate) proof: Option<BudgetSettlementProof>,
}

pub(crate) fn estimate_eval_judge_tokens(request: &EvalJudgeRequest) -> (i64, i64) {
    let est_input =
        ((serde_json::to_string(request).map(|s| s.len()).unwrap_or(0) / 4) as i64).max(1);
    (est_input, 256)
}

fn usage_object_has_measured_fields(usage: &Value) -> bool {
    let Some(obj) = usage.as_object() else {
        return false;
    };
    [
        "input_tokens",
        "prompt_tokens",
        "output_tokens",
        "completion_tokens",
        "total_tokens",
        "actual_cost_microusd",
        "cost_microusd",
        "cost_usd",
        "total_cost_usd",
        "cost_cents",
    ]
    .iter()
    .any(|key| obj.get(*key).is_some_and(|v| !v.is_null()))
}

pub(crate) fn extract_eval_judge_usage(
    response: &EvalJudgeResponse,
) -> Option<MeasuredInternalUsage> {
    let usage = response
        .usage
        .as_ref()
        .or_else(|| response.details.get("usage"))
        .filter(|value| usage_object_has_measured_fields(value))?;
    let (mut input_tokens, output_tokens, total_tokens, actual_cost_microusd) =
        parse_external_usage_amounts(usage);
    if input_tokens == 0 && output_tokens == 0 && total_tokens > 0 {
        input_tokens = total_tokens;
    }
    let provider_request_id = response
        .provider_request_id
        .as_deref()
        .or_else(|| usage.get("provider_request_id").and_then(Value::as_str))
        .or_else(|| usage.get("request_id").and_then(Value::as_str))
        .or_else(|| {
            response
                .details
                .get("provider_request_id")
                .and_then(Value::as_str)
        })
        .or_else(|| response.details.get("request_id").and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let proof = response
        .details
        .get("settlement_proof")
        .cloned()
        .and_then(|value| serde_json::from_value::<BudgetSettlementProof>(value).ok());
    let has_measured_usage = input_tokens > 0 || output_tokens > 0 || actual_cost_microusd > 0;
    let has_explicit_zero_attestation =
        provider_request_id.is_some() && proof.as_ref().is_some_and(|p| p.attested_zero_usage);
    if !has_measured_usage && !has_explicit_zero_attestation {
        return None;
    }
    Some(MeasuredInternalUsage {
        input_tokens,
        output_tokens,
        actual_cost_microusd,
        provider_request_id,
        proof,
    })
}

#[derive(Debug, Clone)]
pub(crate) struct InternalBudgetReservation {
    pub(crate) tenant_id: Uuid,
    pub(crate) subject_id: String,
    pub(crate) reservation_id: Uuid,
    pub(crate) model: String,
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
            let subject_id = actor_id
                .clone()
                .unwrap_or_else(|| "mdn-agents-internal".to_string());
            let caller = BudgetCaller::internal(tenant_id, subject_id.clone());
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
                    model: model.clone(),
                    route,
                },
                estimate: BudgetEstimate {
                    input_tokens: input_tokens.max(0),
                    max_output_tokens: max_output_tokens.max(0),
                    estimated_cost_microusd: estimated_cost_microusd.max(0),
                },
                lease_ttl_seconds: Some(300),
            };
            let (response, _created) = state.reserve_budget(&caller, &request).await?;
            Ok(Self {
                tenant_id,
                subject_id,
                reservation_id: response.reservation_id,
                model,
                dispatched: false,
            })
        })
    }

    /// Marks the pre-send dispatch fence before transmitting the provider request.
    /// Re-checks all 7 kill switches atomically inside the ledger store; if denied,
    /// `self.dispatched` remains `false` and the caller MUST abort before invoking the provider.
    #[inline(never)]
    pub(crate) fn mark_dispatched<'a>(
        &'a mut self,
        state: &'a AppState,
    ) -> Pin<Box<dyn Future<Output = Result<(), BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            let caller = BudgetCaller::internal(self.tenant_id, self.subject_id.clone());
            state
                .dispatch_budget_reservation(
                    &caller,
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
        self.settle_succeeded_with_proof(
            state,
            input_tokens,
            output_tokens,
            actual_cost_microusd,
            provider_request_id,
            None,
        )
    }

    /// Settles a successful internal provider invocation using exact measured usage and
    /// an optional explicit attestation proof. NEVER synthesizes fake `internal-receipt`
    /// IDs or `attested_zero_usage=true` proofs for unmeasured/zero-usage calls.
    #[inline(never)]
    pub(crate) fn settle_succeeded_with_proof<'a>(
        self,
        state: &'a AppState,
        input_tokens: i64,
        output_tokens: i64,
        actual_cost_microusd: i64,
        provider_request_id: Option<String>,
        proof: Option<BudgetSettlementProof>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Uuid>, BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            let caller = BudgetCaller::internal(self.tenant_id, self.subject_id.clone());
            let in_tok = input_tokens.max(0);
            let out_tok = output_tokens.max(0);
            let cost = actual_cost_microusd.max(0);
            let resp = state
                .reconcile_budget_reservation(
                    &caller,
                    self.reservation_id,
                    &ReconcileBudgetRequest {
                        outcome: BudgetReconcileOutcome::Succeeded.as_str().to_string(),
                        actual: BudgetActualUsage {
                            input_tokens: in_tok,
                            output_tokens: out_tok,
                            actual_cost_microusd: cost,
                        },
                        provider_request_id,
                        error_code: None,
                        proof,
                    },
                )
                .await?;
            Ok(resp.ledger_entry_id)
        })
    }

    /// Settles an eval-judge invocation using real reported telemetry when present;
    /// when the judge returns no usage telemetry (or unattested zero usage), settles
    /// conservatively as `outcome_unknown` (`held_unknown`) rather than forging a
    /// zero-usage attestation.
    #[inline(never)]
    pub(crate) fn settle_eval_judge_response<'a>(
        self,
        state: &'a AppState,
        response: &'a EvalJudgeResponse,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Uuid>, BudgetLedgerError>> + Send + 'a>> {
        Box::pin(async move {
            if let Some(measured) = extract_eval_judge_usage(response) {
                let settled_cost_microusd = if measured.actual_cost_microusd == 0
                    && (measured.input_tokens > 0 || measured.output_tokens > 0)
                {
                    estimate_provider_cost_microusd(
                        None,
                        &self.model,
                        measured.input_tokens,
                        measured.output_tokens,
                    )
                } else {
                    measured.actual_cost_microusd
                };
                self.settle_succeeded_with_proof(
                    state,
                    measured.input_tokens,
                    measured.output_tokens,
                    settled_cost_microusd,
                    measured.provider_request_id,
                    measured.proof,
                )
                .await
            } else {
                self.settle_error(state, false, Some("missing_judge_usage".to_string()))
                    .await?;
                Ok(None)
            }
        })
    }

    /// Reconciles an error strictly respecting the conservative hold invariant:
    /// - If never dispatched (`!self.dispatched`), releases as `unsent`.
    /// - If dispatched and `explicitly_unbilled == true` (confirmed pre-execution rejection
    ///   such as local byte-budget validation or provider HTTP 400/401/403/422), releases as
    ///   `failed_unbilled` with structured pre-execution non-billing proof.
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
            let caller = BudgetCaller::internal(self.tenant_id, self.subject_id.clone());
            let outcome = if !self.dispatched {
                BudgetReconcileOutcome::Unsent
            } else if explicitly_unbilled {
                BudgetReconcileOutcome::FailedUnbilled
            } else {
                BudgetReconcileOutcome::OutcomeUnknown
            };
            let (structured_error_code, proof) = if outcome
                == BudgetReconcileOutcome::FailedUnbilled
            {
                let parsed_status = error_code
                    .as_deref()
                    .and_then(|s| s.trim().parse::<u16>().ok())
                    .filter(|code| matches!(code, 400 | 401 | 403 | 404 | 405 | 413 | 415 | 422));
                let code_str = match parsed_status {
                    Some(status) => format!("provider_{status}_pre_execution"),
                    None => error_code
                        .clone()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| "local_pre_send_validation".to_string()),
                };
                let proof = BudgetSettlementProof {
                    kind: Some(if parsed_status.is_some() {
                        "provider_pre_execution_rejection".to_string()
                    } else {
                        "local_pre_send_validation".to_string()
                    }),
                    http_status: parsed_status,
                    attested_zero_usage: false,
                    receipt_ref: Some(format!("internal-unbilled:{}", self.reservation_id)),
                    reason: Some(code_str.clone()),
                };
                (Some(code_str), Some(proof))
            } else {
                (error_code, None)
            };
            let _ = state
                .reconcile_budget_reservation(
                    &caller,
                    self.reservation_id,
                    &ReconcileBudgetRequest {
                        outcome: outcome.as_str().to_string(),
                        actual: BudgetActualUsage::default(),
                        provider_request_id: None,
                        error_code: structured_error_code,
                        proof,
                    },
                )
                .await?;
            Ok(())
        })
    }
}

/// Use the same model override for admission, accounting and replay display.
pub(crate) fn model_pricing_override<'a>(pricing: &'a Value, model: &str) -> Option<&'a Value> {
    let models = pricing.get("models")?.as_object()?;
    let requested = model.trim();
    models.get(requested).or_else(|| {
        models
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(requested))
            .map(|(_, rates)| rates)
    })
}

pub(crate) fn registered_mock(provider: Option<&crate::ProviderRecord>) -> bool {
    provider.is_some_and(|record| {
        matches!(
            record.provider_type.trim().to_ascii_lowercase().as_str(),
            "mock" | "mock_openai_compatible"
        )
    })
}

/// Computes conservative or stored-provider microusd cost for internal LLM calls
/// (`eval_live_replay`, `eval_judge`, `evolve_synthesizer`). Never returns 0 for
/// non-mock billed providers with non-zero tokens so `max_cost_microusd`-only policies
/// are always enforced.
pub(crate) fn estimate_provider_cost_microusd(
    provider: Option<&crate::ProviderRecord>,
    model: &str,
    prompt_tokens: i64,
    completion_tokens: i64,
) -> i64 {
    const FALLBACK_PROMPT_CENTS_PER_1K: f64 = 0.1;
    const FALLBACK_COMPLETION_CENTS_PER_1K: f64 = 0.3;

    let prompt = prompt_tokens.max(0);
    let completion = completion_tokens.max(0);
    if registered_mock(provider) {
        return 0;
    }

    let mut per_request_cents = 0.0_f64;
    let mut prompt_cents_per_1k: Option<f64> = None;
    let mut completion_cents_per_1k: Option<f64> = None;

    if let Some(pricing_val) = provider.and_then(|p| p.config.get("pricing")) {
        let extract_f64 = |obj: &Value, key: &str| {
            obj.get(key)
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite() && *v >= 0.0)
        };
        if let Some(v) = extract_f64(pricing_val, "per_request_cents") {
            per_request_cents = v;
        }
        prompt_cents_per_1k = extract_f64(pricing_val, "per_1k_prompt_tokens_cents");
        completion_cents_per_1k = extract_f64(pricing_val, "per_1k_completion_tokens_cents");
        if let Some(model_pricing) = model_pricing_override(pricing_val, model) {
            if let Some(v) = extract_f64(model_pricing, "per_request_cents") {
                per_request_cents = v;
            }
            if let Some(v) = extract_f64(model_pricing, "per_1k_prompt_tokens_cents") {
                prompt_cents_per_1k = Some(v);
            }
            if let Some(v) = extract_f64(model_pricing, "per_1k_completion_tokens_cents") {
                completion_cents_per_1k = Some(v);
            }
        }
    }

    let prompt_rate = prompt_cents_per_1k
        .filter(|r| *r > 0.0)
        .unwrap_or(FALLBACK_PROMPT_CENTS_PER_1K);
    let completion_rate = completion_cents_per_1k
        .filter(|r| *r > 0.0)
        .unwrap_or(FALLBACK_COMPLETION_CENTS_PER_1K);
    let cents = per_request_cents
        + (prompt as f64 / 1000.0) * prompt_rate
        + (completion as f64 / 1000.0) * completion_rate;
    if !cents.is_finite() || cents <= 0.0 {
        return 0;
    }
    let micros = (cents * 10_000.0).ceil();
    if !micros.is_finite() || micros >= i64::MAX as f64 {
        i64::MAX
    } else {
        micros as i64
    }
}

fn extract_structured_upstream_status(msg: &str) -> Option<u16> {
    for prefix in [
        "provider request failed with status ",
        "eval judge failed with status ",
        "evolve synthesizer failed with status ",
        "provider returned ",
    ] {
        if let Some(rest) = msg.strip_prefix(prefix) {
            let digits: String = rest
                .trim_start()
                .chars()
                .take_while(|ch| ch.is_ascii_digit())
                .collect();
            if digits.len() == 3
                && let Ok(code) = digits.parse::<u16>()
            {
                return Some(code);
            }
        }
    }
    None
}

/// Classifies whether an internal provider error is a confirmed non-billing pre-execution
/// rejection vs an unknown/post-send transport or server failure.
pub(crate) fn provider_error_is_confirmed_unbilled(error: &AppError) -> bool {
    let msg = error.message.trim().to_ascii_lowercase();
    // Prompt byte-budget rejection happens locally inside OpenAiCompatibleProviderClient before HTTP send.
    if msg.contains("prompt context exceeded byte budget")
        || msg.contains("requires base_url, api key, and model")
    {
        return true;
    }
    // Provider pre-execution auth/validation rejections (HTTP 400/401/403/404/422),
    // matched strictly against the structured error prefix (never arbitrary upstream body text).
    if matches!(
        extract_structured_upstream_status(&msg),
        Some(400 | 401 | 403 | 404 | 422)
    ) {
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
