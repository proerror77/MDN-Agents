use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::{
    AppState,
    store_backend::StoreBackend,
    types::budget_ledger::{
        BUDGET_RATE_WINDOW_SECONDS, BudgetActualUsage, BudgetBucketLimitSummary,
        BudgetBucketRecord, BudgetBucketSummary, BudgetCaller, BudgetKillSwitchListQuery,
        BudgetKillSwitchRecord, BudgetLedgerEntryRecord, BudgetLedgerError, BudgetLedgerListQuery,
        BudgetLedgerResponse, BudgetPolicyListQuery, BudgetPolicyRecord, BudgetReconcileOutcome,
        BudgetReservationContext, BudgetReservationRecord, BudgetReservationScope,
        BudgetReservationSnapshotResponse, BudgetReservationView, BudgetReservedAmounts,
        BudgetScopeLevel, BudgetSettledAmounts, BudgetSettlementProof, BudgetSummaryQuery,
        BudgetSummaryResponse, BudgetSummaryTotals, DEFAULT_BUDGET_LEASE_TTL_SECONDS,
        DirectExternalUsageInput, DispatchBudgetReservationRequest,
        DispatchBudgetReservationResponse, KillSwitchScopeLevel, MAX_BUDGET_LEASE_TTL_SECONDS,
        MIN_BUDGET_LEASE_TTL_SECONDS, ReconcileBudgetRequest, ReconcileBudgetResponse,
        ReserveBudgetRequest, ReserveBudgetResponse, UpsertBudgetKillSwitchRequest,
        UpsertBudgetPolicyRequest,
    },
};

/// Advisory lock namespace (`"MDNK"`) used to serialize kill-switch updates against
/// concurrent `/reserve` and `/dispatch` transactions, paired with policy-fold advisory
/// lock namespace (`"MDNP"`) in a strict deadlock-free DAG:
/// Layer 0: `(MDNK, 0)` global kill switches -> `(MDNK, tenant_hash >= 1)` tenant kill switches
/// Layer 1: `(MDNP, 0)` global policy fold -> `(MDNP, tenant_hash >= 1)` tenant policy fold
/// Layer 2: `hashtextextended(tenant_id || ':idemp:' || idempotency_key, 0)` per-key serialization
/// Layer 2.5: `(MDNP ^ 1, 0 -> tenant_hash)` cold `budget_buckets` lazy-insert anchor (only if missing)
/// Layer 3: `budget_buckets` (policied scopes only) & `budget_bucket_stripes` (unpolicied scopes) in `(scope_rank ASC, bucket_key ASC)` order
/// Layer 4: `budget_reservations`
/// Layer 5: `budget_ledger_entries`
const BUDGET_KS_ADVISORY_LOCK_NS: i32 = 0x4D44_4E4B;
pub(crate) const BUDGET_POLICY_ADVISORY_LOCK_NS: i32 = 0x4D44_4E50;
const BUDGET_COLD_BUCKET_ADVISORY_LOCK_NS: i32 = BUDGET_POLICY_ADVISORY_LOCK_NS ^ 1;
pub(crate) const BUDGET_STRIPE_COUNT: i16 = 16;

#[cfg(test)]
static TEST_BUDGET_CLOCK_OVERRIDE_US: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(i64::MIN);

#[cfg(test)]
pub(crate) struct ScopedTestBudgetClock;

#[cfg(test)]
impl ScopedTestBudgetClock {
    pub(crate) fn set(ts: DateTime<Utc>) -> Self {
        TEST_BUDGET_CLOCK_OVERRIDE_US
            .store(ts.timestamp_micros(), std::sync::atomic::Ordering::SeqCst);
        Self
    }

    pub(crate) fn set_to(&self, ts: DateTime<Utc>) {
        TEST_BUDGET_CLOCK_OVERRIDE_US
            .store(ts.timestamp_micros(), std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(test)]
impl Drop for ScopedTestBudgetClock {
    fn drop(&mut self) {
        TEST_BUDGET_CLOCK_OVERRIDE_US.store(i64::MIN, std::sync::atomic::Ordering::SeqCst);
    }
}

async fn pg_budget_clock_now(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<DateTime<Utc>, BudgetLedgerError> {
    #[cfg(test)]
    {
        let override_us = TEST_BUDGET_CLOCK_OVERRIDE_US.load(std::sync::atomic::Ordering::SeqCst);
        if override_us != i64::MIN
            && let Some(ts) = DateTime::from_timestamp_micros(override_us)
        {
            return Ok(ts);
        }
    }
    Ok(sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketCounterDelta {
    pub(crate) reserved_tokens: i64,
    pub(crate) settled_tokens: i64,
    pub(crate) reserved_cost_microusd: i64,
    pub(crate) settled_cost_microusd: i64,
    pub(crate) window_started_at: DateTime<Utc>,
    pub(crate) window_requests: i64,
    pub(crate) window_tokens: i64,
}

impl Default for BucketCounterDelta {
    fn default() -> Self {
        Self {
            reserved_tokens: 0,
            settled_tokens: 0,
            reserved_cost_microusd: 0,
            settled_cost_microusd: 0,
            window_started_at: DateTime::UNIX_EPOCH,
            window_requests: 0,
            window_tokens: 0,
        }
    }
}

/// Deterministically maps an arbitrary seed onto `0..BUDGET_STRIPE_COUNT` (`0..=15`) using SHA-256.
pub(crate) fn deterministic_stripe_index(seed: &str) -> i16 {
    let digest = Sha256::digest(seed.as_bytes());
    let raw = u16::from_be_bytes([digest[0], digest[1]]);
    (raw % (BUDGET_STRIPE_COUNT as u16)) as i16
}

/// Canonical stripe index for a reservation used identically by BOTH `reserve_budget_pg`
/// and `reconcile_budget_reservation_pg` so a reservation and its settlement/release always
/// target the exact same stripe while distinct tenants/reservations spread uniformly across `0..16`.
pub(crate) fn reservation_stripe_index(tenant_id: Uuid, reservation_id: Uuid) -> i16 {
    deterministic_stripe_index(&format!("{tenant_id}:{reservation_id}"))
}

/// Partitions canonical `(scope_rank ASC, bucket_key ASC)` bucket specs into
/// `(policied_specs, unpolicied_specs)`, preserving canonical rank order in both vectors.
pub(crate) fn partition_specs_by_policy<'a>(
    specs: &'a [BucketSpec],
    policies: &HashMap<String, BudgetPolicyRecord>,
) -> (Vec<&'a BucketSpec>, Vec<&'a BucketSpec>) {
    let mut policied = Vec::new();
    let mut unpolicied = Vec::new();
    for spec in specs {
        if policies.get(&spec.bucket_key).is_some_and(|p| p.enabled) {
            policied.push(spec);
        } else {
            unpolicied.push(spec);
        }
    }
    (policied, unpolicied)
}

/// Pure exact-conservation fold of `budget_bucket_stripes` fixed-size scalar delta rows into a
/// parent `budget_buckets` counter + rate-window snapshot.
/// Parent `base.window_started_at` is the single authoritative 60-second window anchor; only
/// stripe rows matching `stripe.window_started_at == base.window_started_at` contribute to the
/// active window's `window_requests` and `window_tokens`, while all stripes contribute to the
/// 4 cumulative token/cost counters.
pub(crate) fn fold_stripes_into_bucket_counters(
    base: BucketCounterDelta,
    stripes: &[BucketCounterDelta],
) -> Result<BucketCounterDelta, BudgetLedgerError> {
    let mut res_tok = i128::from(base.reserved_tokens);
    let mut set_tok = i128::from(base.settled_tokens);
    let mut res_cost = i128::from(base.reserved_cost_microusd);
    let mut set_cost = i128::from(base.settled_cost_microusd);
    let mut win_reqs = i128::from(base.window_requests);
    let mut win_toks = i128::from(base.window_tokens);

    for stripe in stripes {
        res_tok += i128::from(stripe.reserved_tokens);
        set_tok += i128::from(stripe.settled_tokens);
        res_cost += i128::from(stripe.reserved_cost_microusd);
        set_cost += i128::from(stripe.settled_cost_microusd);
        if stripe.window_started_at == base.window_started_at {
            win_reqs += i128::from(stripe.window_requests);
            win_toks += i128::from(stripe.window_tokens);
        }
    }

    let to_i64 = |val: i128, label: &str| -> Result<i64, BudgetLedgerError> {
        i64::try_from(val.max(0)).map_err(|_| {
            BudgetLedgerError::bad_request(
                "INVALID_REQUEST",
                "bucket_counter_overflow",
                format!("folded {label} counter would overflow i64"),
            )
        })
    };
    let reserved_tokens = to_i64(res_tok, "reserved token")?;
    let settled_tokens = to_i64(set_tok, "settled token")?;
    let reserved_cost_microusd = to_i64(res_cost, "reserved cost")?;
    let settled_cost_microusd = to_i64(set_cost, "settled cost")?;
    let window_requests = to_i64(win_reqs, "window request")?;
    let window_tokens = to_i64(win_toks, "window token")?;
    if reserved_tokens.checked_add(settled_tokens).is_none() {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "bucket_counter_overflow",
            "folded total token counter would overflow i64",
        ));
    }
    if reserved_cost_microusd
        .checked_add(settled_cost_microusd)
        .is_none()
    {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "bucket_counter_overflow",
            "folded total cost counter would overflow i64",
        ));
    }
    Ok(BucketCounterDelta {
        reserved_tokens,
        settled_tokens,
        reserved_cost_microusd,
        settled_cost_microusd,
        window_started_at: base.window_started_at,
        window_requests,
        window_tokens,
    })
}

fn tenant_ks_advisory_key(tenant_id: Uuid) -> i32 {
    let digest = Sha256::digest(tenant_id.as_bytes());
    let raw = i32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) & 0x7fff_ffff;
    raw.max(1)
}

async fn bind_tx_tenant_context_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    platform_admin: bool,
) -> Result<(), BudgetLedgerError> {
    sqlx::query(
        "SELECT set_config('mandoforge.tenant_id', $1, TRUE),
                set_config('mandoforge.platform_admin', $2, TRUE)",
    )
    .bind(tenant_id.to_string())
    .bind(if platform_admin { "true" } else { "false" })
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn acquire_kill_switch_read_locks_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
) -> Result<(), BudgetLedgerError> {
    let tenant_key = tenant_ks_advisory_key(tenant_id);
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared($1, 0),
                pg_advisory_xact_lock_shared($1, $2)",
    )
    .bind(BUDGET_KS_ADVISORY_LOCK_NS)
    .bind(tenant_key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn acquire_kill_switch_write_lock_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Option<Uuid>,
) -> Result<(), BudgetLedgerError> {
    let key = tenant_id.map(tenant_ks_advisory_key).unwrap_or(0);
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(BUDGET_KS_ADVISORY_LOCK_NS)
        .bind(key)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Acquires Layer 0 (shared kill-switch), Layer 1 (shared policy-fold), and Layer 2
/// (per-`(tenant_id, idempotency_key)` serialization) transaction advisory locks in a single RTT.
async fn acquire_reserve_advisory_locks_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    idempotency_key: &str,
) -> Result<(), BudgetLedgerError> {
    let tenant_key = tenant_ks_advisory_key(tenant_id);
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared($1, 0),
                pg_advisory_xact_lock_shared($1, $2),
                pg_advisory_xact_lock_shared($3, 0),
                pg_advisory_xact_lock_shared($3, $2),
                pg_advisory_xact_lock(hashtextextended($4::text || ':idemp:' || $5, 0))",
    )
    .bind(BUDGET_KS_ADVISORY_LOCK_NS)
    .bind(tenant_key)
    .bind(BUDGET_POLICY_ADVISORY_LOCK_NS)
    .bind(tenant_id.to_string())
    .bind(idempotency_key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn acquire_policy_read_locks_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
) -> Result<(), BudgetLedgerError> {
    let tenant_key = tenant_ks_advisory_key(tenant_id);
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared($1, 0),
                pg_advisory_xact_lock_shared($1, $2)",
    )
    .bind(BUDGET_POLICY_ADVISORY_LOCK_NS)
    .bind(tenant_key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn acquire_direct_usage_advisory_locks_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    idempotency_key: &str,
) -> Result<(), BudgetLedgerError> {
    let tenant_key = tenant_ks_advisory_key(tenant_id);
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared($1, 0),
                pg_advisory_xact_lock_shared($1, $2),
                pg_advisory_xact_lock(hashtextextended($3::text || ':idemp:' || $4, 0))",
    )
    .bind(BUDGET_POLICY_ADVISORY_LOCK_NS)
    .bind(tenant_key)
    .bind(tenant_id.to_string())
    .bind(idempotency_key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn acquire_policy_write_lock_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Option<Uuid>,
) -> Result<(), BudgetLedgerError> {
    let key = tenant_id.map(tenant_ks_advisory_key).unwrap_or(0);
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(BUDGET_POLICY_ADVISORY_LOCK_NS)
        .bind(key)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[derive(Default)]
pub(crate) struct MemoryBudgetLedger {
    pub(crate) policies: HashMap<String, BudgetPolicyRecord>,
    pub(crate) buckets: HashMap<String, BudgetBucketRecord>,
    pub(crate) kill_switches: HashMap<String, BudgetKillSwitchRecord>,
    pub(crate) reservations: HashMap<Uuid, BudgetReservationRecord>,
    pub(crate) reservation_by_key: HashMap<(Uuid, String), Uuid>,
    pub(crate) ledger_entries: HashMap<Uuid, BudgetLedgerEntryRecord>,
    pub(crate) ledger_by_key: HashMap<(Uuid, String), Uuid>,
}

#[derive(Debug, Clone)]
pub(crate) struct BucketSpec {
    pub(crate) level: BudgetScopeLevel,
    pub(crate) rank: i16,
    pub(crate) tenant_id: Option<Uuid>,
    pub(crate) scope_key: String,
    pub(crate) bucket_key: String,
}

#[derive(Debug, Clone)]
struct ValidatedReserveInput {
    idempotency_key: String,
    tenant_id: Uuid,
    scope: BudgetReservationScope,
    context: BudgetReservationContext,
    input_tokens: i64,
    max_output_tokens: i64,
    reserved_tokens: i64,
    reserved_cost_microusd: i64,
    lease_ttl_seconds: i32,
    request_fingerprint: String,
}

fn normalize_required_str(raw: &str, field: &str) -> Result<String, BudgetLedgerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "missing_required_field",
            format!("{field} is required and cannot be empty"),
        ));
    }
    if trimmed.len() > 256 {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "field_too_long",
            format!("{field} exceeds maximum length of 256 characters"),
        ));
    }
    Ok(trimmed.to_string())
}

fn normalize_optional_str(
    raw: &Option<String>,
    field: &str,
) -> Result<Option<String>, BudgetLedgerError> {
    let Some(value) = raw.as_deref() else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "invalid_field",
            format!("{field} cannot be empty when provided"),
        ));
    }
    if trimmed.len() > 256 {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "field_too_long",
            format!("{field} exceeds maximum length of 256 characters"),
        ));
    }
    Ok(Some(trimmed.to_string()))
}

pub(crate) fn ordered_bucket_specs(
    tenant_id: Uuid,
    scope: &BudgetReservationScope,
) -> Vec<BucketSpec> {
    let mut specs = Vec::with_capacity(5);
    specs.push(BucketSpec {
        level: BudgetScopeLevel::Global,
        rank: BudgetScopeLevel::Global.rank(),
        tenant_id: None,
        scope_key: "global".to_string(),
        bucket_key: "global".to_string(),
    });
    let tenant_key = tenant_id.to_string();
    specs.push(BucketSpec {
        level: BudgetScopeLevel::Tenant,
        rank: BudgetScopeLevel::Tenant.rank(),
        tenant_id: Some(tenant_id),
        scope_key: tenant_key.clone(),
        bucket_key: format!("tenant:{tenant_key}"),
    });
    if let Some(agent_id) = scope.agent_id.as_deref() {
        specs.push(BucketSpec {
            level: BudgetScopeLevel::Agent,
            rank: BudgetScopeLevel::Agent.rank(),
            tenant_id: Some(tenant_id),
            scope_key: agent_id.to_string(),
            bucket_key: format!("tenant:{tenant_key}:agent:{agent_id}"),
        });
    }
    if let Some(session_id) = scope.session_id.as_deref() {
        specs.push(BucketSpec {
            level: BudgetScopeLevel::Session,
            rank: BudgetScopeLevel::Session.rank(),
            tenant_id: Some(tenant_id),
            scope_key: session_id.to_string(),
            bucket_key: format!("tenant:{tenant_key}:session:{session_id}"),
        });
    }
    if let Some(run_id) = scope.run_id.as_deref() {
        specs.push(BucketSpec {
            level: BudgetScopeLevel::Run,
            rank: BudgetScopeLevel::Run.rank(),
            tenant_id: Some(tenant_id),
            scope_key: run_id.to_string(),
            bucket_key: format!("tenant:{tenant_key}:run:{run_id}"),
        });
    }
    specs
}

fn validate_reserve_request(
    auth_tenant_id: Uuid,
    req: &ReserveBudgetRequest,
) -> Result<ValidatedReserveInput, BudgetLedgerError> {
    if let Some(requested_tenant_id) = req.tenant_id
        && requested_tenant_id != auth_tenant_id
    {
        return Err(BudgetLedgerError::forbidden(
            "TENANT_MISMATCH",
            "tenant_mismatch",
            "request tenant_id does not match authenticated tenant",
        ));
    }

    let idempotency_key = normalize_required_str(&req.idempotency_key, "idempotency_key")?;
    let source_service =
        normalize_required_str(&req.context.source_service, "context.source_service")?;
    if !matches!(
        source_service.as_str(),
        "mdn-foundry" | "mdn-agents" | "external-runtime"
    ) {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "invalid_source_service",
            "context.source_service must be one of mdn-foundry, mdn-agents, external-runtime",
        ));
    }
    let provider = normalize_required_str(&req.context.provider, "context.provider")?;
    let model = normalize_required_str(&req.context.model, "context.model")?;

    let scope = BudgetReservationScope {
        agent_id: normalize_optional_str(&req.scope.agent_id, "scope.agent_id")?,
        session_id: normalize_optional_str(&req.scope.session_id, "scope.session_id")?,
        run_id: normalize_optional_str(&req.scope.run_id, "scope.run_id")?,
    };
    let context = BudgetReservationContext {
        source_service,
        ontology_id: normalize_optional_str(&req.context.ontology_id, "context.ontology_id")?,
        workflow_id: normalize_optional_str(&req.context.workflow_id, "context.workflow_id")?,
        step_id: normalize_optional_str(&req.context.step_id, "context.step_id")?,
        actor_id: normalize_optional_str(&req.context.actor_id, "context.actor_id")?,
        provider,
        model,
        route: normalize_optional_str(&req.context.route, "context.route")?,
    };

    if req.estimate.input_tokens < 0
        || req.estimate.max_output_tokens < 0
        || req.estimate.estimated_cost_microusd < 0
    {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "negative_estimate",
            "estimate token and microusd values must be non-negative integers",
        ));
    }
    let reserved_tokens = req
        .estimate
        .input_tokens
        .checked_add(req.estimate.max_output_tokens)
        .ok_or_else(|| {
            BudgetLedgerError::bad_request(
                "INVALID_REQUEST",
                "estimate_overflow",
                "estimate.input_tokens + estimate.max_output_tokens overflows i64",
            )
        })?;

    let lease_ttl_seconds = req
        .lease_ttl_seconds
        .unwrap_or(DEFAULT_BUDGET_LEASE_TTL_SECONDS);
    if !(MIN_BUDGET_LEASE_TTL_SECONDS..=MAX_BUDGET_LEASE_TTL_SECONDS).contains(&lease_ttl_seconds) {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "invalid_lease_ttl",
            format!(
                "lease_ttl_seconds must be within {}..={}",
                MIN_BUDGET_LEASE_TTL_SECONDS, MAX_BUDGET_LEASE_TTL_SECONDS
            ),
        ));
    }

    let canonical_payload = json!({
        "tenant_id": auth_tenant_id,
        "scope": {
            "agent_id": scope.agent_id,
            "session_id": scope.session_id,
            "run_id": scope.run_id,
        },
        "context": {
            "source_service": context.source_service,
            "ontology_id": context.ontology_id,
            "workflow_id": context.workflow_id,
            "step_id": context.step_id,
            "actor_id": context.actor_id,
            "provider": context.provider,
            "model": context.model,
            "route": context.route,
        },
        "estimate": {
            "input_tokens": req.estimate.input_tokens,
            "max_output_tokens": req.estimate.max_output_tokens,
            "estimated_cost_microusd": req.estimate.estimated_cost_microusd,
        },
        "lease_ttl_seconds": lease_ttl_seconds,
    });
    let canonical_json = crate::canonicalize_json_value(&canonical_payload);
    let serialized = serde_json::to_string(&canonical_json)
        .map_err(|err| BudgetLedgerError::internal(err.to_string()))?;
    let request_fingerprint = hex::encode(Sha256::digest(serialized.as_bytes()));

    Ok(ValidatedReserveInput {
        idempotency_key,
        tenant_id: auth_tenant_id,
        scope,
        context,
        input_tokens: req.estimate.input_tokens,
        max_output_tokens: req.estimate.max_output_tokens,
        reserved_tokens,
        reserved_cost_microusd: req.estimate.estimated_cost_microusd,
        lease_ttl_seconds,
        request_fingerprint,
    })
}

struct ValidatedReconcileInput {
    outcome: BudgetReconcileOutcome,
    actual: BudgetActualUsage,
    total_tokens: i64,
    provider_request_id: Option<String>,
    error_code: Option<String>,
    proof: Option<BudgetSettlementProof>,
}

fn is_explicit_unbilled_error_code(raw: &str) -> bool {
    let code = raw.trim().to_ascii_lowercase();
    if code.is_empty() {
        return false;
    }
    if [
        "timeout",
        "timed_out",
        "stream_abort",
        "stream_reset",
        "connection_reset",
        "eof",
        "network",
        "transport",
        "unknown",
        "500",
        "502",
        "503",
        "504",
        "429",
    ]
    .iter()
    .any(|bad| code.contains(bad))
    {
        return false;
    }
    let pre_exec_prefixes = [
        "provider_400",
        "provider_401",
        "provider_403",
        "provider_404",
        "provider_405",
        "provider_413",
        "provider_415",
        "provider_422",
        "provider_http_400",
        "provider_http_401",
        "provider_http_403",
        "provider_http_404",
        "provider_http_405",
        "provider_http_413",
        "provider_http_415",
        "provider_http_422",
        "http_400",
        "http_401",
        "http_403",
        "http_404",
        "http_405",
        "http_413",
        "http_415",
        "http_422",
        "provider_rejected_400",
        "provider_rejected_401",
        "provider_rejected_403",
        "provider_rejected_404",
        "provider_rejected_422",
        "pre_execution_",
        "unbilled_",
        "local_pre_send_",
        "local_validation_",
        "preflight_",
    ];
    if pre_exec_prefixes
        .iter()
        .any(|prefix| code.starts_with(prefix))
    {
        return true;
    }
    matches!(
        code.as_str(),
        "invalid_request_error"
            | "invalid_request"
            | "authentication_error"
            | "permission_denied"
            | "model_not_found"
            | "context_length_exceeded"
            | "prompt_byte_budget_exceeded"
            | "provider_pre_execution_rejection"
            | "pre_execution_rejected"
    )
}

fn proof_has_valid_unbilled_evidence(proof: Option<&BudgetSettlementProof>) -> bool {
    let Some(p) = proof else {
        return false;
    };
    if let Some(status) = p.http_status
        && matches!(status, 400 | 401 | 403 | 404 | 405 | 413 | 415 | 422)
    {
        return true;
    }
    if let Some(kind) = p.kind.as_deref().map(str::trim)
        && matches!(
            kind.to_ascii_lowercase().as_str(),
            "provider_pre_execution_rejection"
                | "local_pre_send_validation"
                | "unbilled_rejection"
                | "pre_execution_rejection"
        )
        && (p
            .receipt_ref
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || p.reason.as_deref().is_some_and(|s| !s.trim().is_empty()))
    {
        return true;
    }
    false
}

fn validate_dispatch_caller_authority(
    caller: &BudgetCaller,
    record: &BudgetReservationRecord,
) -> Result<(), BudgetLedgerError> {
    if caller.can_trusted_settle {
        return Ok(());
    }
    if record.created_by_principal_kind != "user" || record.created_by_subject != caller.subject_id
    {
        return Err(BudgetLedgerError::forbidden(
            "DISPATCH_FORBIDDEN",
            "caller_mismatch",
            "caller is not authorized to dispatch this budget reservation",
        ));
    }
    Ok(())
}

fn ensure_reconcile_caller_authority(
    caller: &BudgetCaller,
    record: &BudgetReservationRecord,
    outcome: BudgetReconcileOutcome,
    is_settled_replay: bool,
) -> Result<(), BudgetLedgerError> {
    if caller.can_trusted_settle {
        return Ok(());
    }
    let owner_user = record.created_by_principal_kind == "user"
        && record.created_by_subject == caller.subject_id;
    let allowed_unsent = outcome == BudgetReconcileOutcome::Unsent
        && record.dispatched_at.is_none()
        && (record.status == "reserved"
            || (is_settled_replay && record.settled_outcome.as_deref() == Some("unsent")));
    if !owner_user || !allowed_unsent {
        return Err(BudgetLedgerError::forbidden(
            "SETTLEMENT_FORBIDDEN",
            "trusted_settlement_required",
            "only owner-initiated unsent release of an undispatched user reservation is permitted without trusted settlement authority",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_reconcile_authority_and_evidence(
    caller: &BudgetCaller,
    record: &BudgetReservationRecord,
    outcome: BudgetReconcileOutcome,
    actual: &BudgetActualUsage,
    actual_total_tokens: i64,
    effective_provider_request_id: Option<&str>,
    effective_error_code: Option<&str>,
    proof: Option<&BudgetSettlementProof>,
) -> Result<(), BudgetLedgerError> {
    ensure_reconcile_caller_authority(caller, record, outcome, false)?;

    let post_dispatch = record.status != "reserved" || record.dispatched_at.is_some();
    if outcome == BudgetReconcileOutcome::FailedUnbilled && post_dispatch {
        let code_ok = effective_error_code.is_some_and(is_explicit_unbilled_error_code);
        let proof_ok =
            effective_provider_request_id.is_some() || proof_has_valid_unbilled_evidence(proof);
        if !code_ok || !proof_ok {
            return Err(BudgetLedgerError::unprocessable(
                "UNVERIFIED_UNBILLED_RELEASE",
                "missing_unbilled_evidence",
                "post-dispatch failed_unbilled requires an explicit pre-execution non-billing error_code AND non-empty provider_request_id or structured non-billing proof",
            ));
        }
    }

    if outcome == BudgetReconcileOutcome::Succeeded
        && actual_total_tokens == 0
        && actual.actual_cost_microusd == 0
    {
        let zero_attested = caller.can_trusted_settle
            && effective_provider_request_id.is_some()
            && proof.is_some_and(|p| p.attested_zero_usage);
        if !zero_attested {
            return Err(BudgetLedgerError::unprocessable(
                "UNVERIFIED_ZERO_USAGE_SETTLEMENT",
                "unverified_zero_usage_settlement",
                "zero-usage succeeded settlement requires trusted settlement authority, non-empty provider_request_id, and explicit attested_zero_usage receipt proof",
            ));
        }
    }

    Ok(())
}

fn validate_provider_request_id_transition(
    bound: bool,
    existing: Option<&str>,
    incoming: Option<&str>,
) -> Result<bool, BudgetLedgerError> {
    match (bound, existing, incoming) {
        // Unbound: a non-null incoming provider_request_id atomically binds it.
        (false, None, Some(_)) => Ok(true),
        // Unbound + omitted: remains unbound until first receipt or final settlement.
        (false, None, None) => Ok(false),
        // Already bound to a concrete value: exact match or omission is idempotent; swap conflicts.
        (_, Some(existing_pid), Some(incoming_pid)) => {
            if existing_pid != incoming_pid {
                return Err(BudgetLedgerError::conflict(
                    "RECONCILE_CONFLICT",
                    "provider_request_id_mismatch",
                    "provider_request_id is immutable once bound on the reservation and cannot be replaced with a different value",
                ));
            }
            Ok(false)
        }
        (_, Some(_), None) => Ok(false),
        // Bound-absent (sealed with NULL on final settlement): injecting a non-null value conflicts.
        (true, None, Some(_)) => Err(BudgetLedgerError::conflict(
            "RECONCILE_CONFLICT",
            "provider_request_id_mismatch",
            "provider_request_id was sealed absent on final settlement and cannot be bound afterward",
        )),
        (true, None, None) => Ok(false),
    }
}

fn settled_replay_matches(
    record: &BudgetReservationRecord,
    outcome: BudgetReconcileOutcome,
    actual: &BudgetActualUsage,
    provider_request_id: Option<&str>,
) -> bool {
    let provider_id_conflict = validate_provider_request_id_transition(
        record.provider_request_id_bound || record.status == "settled",
        record.provider_request_id.as_deref(),
        provider_request_id,
    )
    .is_err();
    record.settled_outcome.as_deref() == Some(outcome.as_str())
        && record.actual_input_tokens == Some(actual.input_tokens)
        && record.actual_output_tokens == Some(actual.output_tokens)
        && record.actual_cost_microusd == Some(actual.actual_cost_microusd)
        && !provider_id_conflict
}

fn validate_reconcile_request(
    req: &ReconcileBudgetRequest,
) -> Result<ValidatedReconcileInput, BudgetLedgerError> {
    let outcome = BudgetReconcileOutcome::parse(&req.outcome).ok_or_else(|| {
        BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "invalid_outcome",
            "outcome must be one of succeeded, unsent, failed_unbilled, outcome_unknown, failed, canceled",
        )
    })?;
    if req.actual.input_tokens < 0
        || req.actual.output_tokens < 0
        || req.actual.actual_cost_microusd < 0
    {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "negative_actual_usage",
            "actual token and microusd values must be non-negative integers",
        ));
    }
    let total_tokens = req
        .actual
        .input_tokens
        .checked_add(req.actual.output_tokens)
        .ok_or_else(|| {
            BudgetLedgerError::bad_request(
                "INVALID_REQUEST",
                "actual_tokens_overflow",
                "actual.input_tokens + actual.output_tokens overflows i64",
            )
        })?;

    if (outcome.is_explicit_unbilled_release() || outcome == BudgetReconcileOutcome::OutcomeUnknown)
        && (total_tokens != 0 || req.actual.actual_cost_microusd != 0)
    {
        return Err(BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            if outcome == BudgetReconcileOutcome::OutcomeUnknown {
                "outcome_unknown_requires_zero_actuals"
            } else {
                "unbilled_release_requires_zero_actuals"
            },
            format!(
                "outcome '{}' requires zero actual tokens and zero actual_cost_microusd",
                outcome.as_str()
            ),
        ));
    }

    if matches!(
        outcome,
        BudgetReconcileOutcome::Failed | BudgetReconcileOutcome::Canceled
    ) && total_tokens == 0
        && req.actual.actual_cost_microusd == 0
    {
        return Err(BudgetLedgerError::bad_request(
            "UNPROVEN_ZERO_RELEASE",
            "unproven_zero_release",
            "full release with zero actuals is only permitted with explicit outcome 'unsent' or 'failed_unbilled'; use 'outcome_unknown' to conservatively retain the hold",
        ));
    }

    let provider_request_id =
        normalize_optional_str(&req.provider_request_id, "provider_request_id")?;
    let error_code = normalize_optional_str(&req.error_code, "error_code")?;
    Ok(ValidatedReconcileInput {
        outcome,
        actual: req.actual.clone(),
        total_tokens,
        provider_request_id,
        error_code,
        proof: req.proof.clone(),
    })
}

pub(crate) fn kill_switch_matches(
    sw: &BudgetKillSwitchRecord,
    tenant_id: Uuid,
    scope: &BudgetReservationScope,
    provider: &str,
    model: &str,
) -> Option<&'static str> {
    if !sw.enabled {
        return None;
    }
    let scope_matches = match sw.scope_level.as_str() {
        "global" => sw.tenant_id.is_none(),
        "tenant" => sw.tenant_id == Some(tenant_id),
        "agent" => {
            sw.tenant_id == Some(tenant_id)
                && scope.agent_id.as_deref() == Some(sw.scope_key.as_str())
        }
        "session" => {
            sw.tenant_id == Some(tenant_id)
                && scope.session_id.as_deref() == Some(sw.scope_key.as_str())
        }
        "run" => {
            sw.tenant_id == Some(tenant_id)
                && scope.run_id.as_deref() == Some(sw.scope_key.as_str())
        }
        "provider" => sw.tenant_id == Some(tenant_id),
        "model" => sw.tenant_id == Some(tenant_id),
        _ => false,
    };
    if !scope_matches {
        return None;
    }
    if let Some(filter_provider) = sw.provider.as_deref()
        && !filter_provider.eq_ignore_ascii_case(provider)
    {
        return None;
    }
    if let Some(filter_model) = sw.model.as_deref()
        && !filter_model.eq_ignore_ascii_case(model)
    {
        return None;
    }
    let reported_level = if sw.scope_level == "model" || sw.model.is_some() {
        "model"
    } else if sw.scope_level == "provider" || sw.provider.is_some() {
        "provider"
    } else {
        match sw.scope_level.as_str() {
            "global" => "global",
            "tenant" => "tenant",
            "agent" => "agent",
            "session" => "session",
            "run" => "run",
            _ => "global",
        }
    };
    Some(reported_level)
}

fn find_active_kill_switch<'a>(
    switches: &'a [BudgetKillSwitchRecord],
    tenant_id: Uuid,
    scope: &BudgetReservationScope,
    provider: &str,
    model: &str,
) -> Option<(&'static str, &'a BudgetKillSwitchRecord)> {
    let mut matched: Vec<((u8, i16, &str), &'static str, &BudgetKillSwitchRecord)> = switches
        .iter()
        .filter_map(|sw| {
            let reported = kill_switch_matches(sw, tenant_id, scope, provider, model)?;
            let filter_tier = match reported {
                "provider" => 1u8,
                "model" => 2u8,
                _ => 0u8,
            };
            Some((
                (filter_tier, sw.scope_rank, sw.switch_key.as_str()),
                reported,
                sw,
            ))
        })
        .collect();
    matched.sort_by_key(|(key, _, _)| *key);
    matched.into_iter().next().map(|(_, level, sw)| (level, sw))
}

#[derive(Debug, Clone, Copy)]
struct RefreshedWindow {
    started_at: DateTime<Utc>,
    requests: i64,
    tokens: i64,
    retry_after_seconds: i64,
}

fn refresh_rate_window(bucket: &BudgetBucketRecord, now: DateTime<Utc>) -> RefreshedWindow {
    let elapsed = (now - bucket.rate_window_started_at).num_seconds().max(0);
    if elapsed >= BUDGET_RATE_WINDOW_SECONDS {
        RefreshedWindow {
            started_at: now,
            requests: 0,
            tokens: 0,
            retry_after_seconds: BUDGET_RATE_WINDOW_SECONDS,
        }
    } else {
        RefreshedWindow {
            started_at: bucket.rate_window_started_at,
            requests: bucket.window_requests,
            tokens: bucket.window_tokens,
            retry_after_seconds: (BUDGET_RATE_WINDOW_SECONDS - elapsed)
                .clamp(1, BUDGET_RATE_WINDOW_SECONDS),
        }
    }
}

fn check_policies_and_build_limits(
    specs: &[BucketSpec],
    buckets: &HashMap<String, BudgetBucketRecord>,
    policies: &HashMap<String, BudgetPolicyRecord>,
    reserved_tokens: i64,
    reserved_cost_microusd: i64,
    now: DateTime<Utc>,
    include_global_metrics: bool,
) -> Result<(HashMap<String, RefreshedWindow>, Value), BudgetLedgerError> {
    let mut windows = HashMap::with_capacity(specs.len());
    let mut min_tokens: Option<i64> = None;
    let mut min_cost: Option<i64> = None;
    let mut min_rpm: Option<i64> = None;
    let mut min_tpm: Option<i64> = None;
    let mut by_scope = serde_json::Map::new();

    for spec in specs {
        let bucket = buckets.get(&spec.bucket_key).ok_or_else(|| {
            BudgetLedgerError::internal(format!("missing locked budget bucket {}", spec.bucket_key))
        })?;
        let window = refresh_rate_window(bucket, now);
        windows.insert(spec.bucket_key.clone(), window);

        let policy = policies.get(&spec.bucket_key).filter(|p| p.enabled);
        let redact_global = spec.level == BudgetScopeLevel::Global && !include_global_metrics;

        // Unconditionally guard against i64 overflow across all 5 buckets (even when no policy is attached).
        let next_reserved_tokens = bucket
            .reserved_tokens
            .checked_add(reserved_tokens)
            .ok_or_else(|| {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "bucket_counter_overflow",
                    format!(
                        "{} reserved token counter would overflow",
                        spec.level.as_str()
                    ),
                )
            })?;
        let current_tokens = bucket
            .settled_tokens
            .checked_add(bucket.reserved_tokens)
            .ok_or_else(|| BudgetLedgerError::internal("bucket token total overflow"))?;
        let projected_tokens = current_tokens.checked_add(reserved_tokens).ok_or_else(|| {
            if policy.and_then(|p| p.max_tokens).is_some() {
                BudgetLedgerError::budget_exceeded(
                    spec.level.as_str(),
                    format!("{} token budget overflowed limit", spec.level.as_str()),
                )
            } else {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "bucket_counter_overflow",
                    format!("{} token total counter would overflow", spec.level.as_str()),
                )
            }
        })?;

        let next_reserved_cost = bucket
            .reserved_cost_microusd
            .checked_add(reserved_cost_microusd)
            .ok_or_else(|| {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "bucket_counter_overflow",
                    format!(
                        "{} reserved cost counter would overflow",
                        spec.level.as_str()
                    ),
                )
            })?;
        let current_cost = bucket
            .settled_cost_microusd
            .checked_add(bucket.reserved_cost_microusd)
            .ok_or_else(|| BudgetLedgerError::internal("bucket cost total overflow"))?;
        let projected_cost = current_cost
            .checked_add(reserved_cost_microusd)
            .ok_or_else(|| {
                if policy.and_then(|p| p.max_cost_microusd).is_some() {
                    BudgetLedgerError::budget_exceeded(
                        spec.level.as_str(),
                        format!("{} cost budget overflowed limit", spec.level.as_str()),
                    )
                } else {
                    BudgetLedgerError::bad_request(
                        "INVALID_REQUEST",
                        "bucket_counter_overflow",
                        format!("{} cost total counter would overflow", spec.level.as_str()),
                    )
                }
            })?;

        let next_window_requests = window.requests.checked_add(1).ok_or_else(|| {
            if policy.and_then(|p| p.max_rpm).is_some() {
                BudgetLedgerError::rate_limited(
                    "rpm_limit_exceeded",
                    spec.level.as_str(),
                    window.retry_after_seconds,
                    format!("{} RPM limit exceeded", spec.level.as_str()),
                )
            } else {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "bucket_counter_overflow",
                    format!(
                        "{} window request counter would overflow",
                        spec.level.as_str()
                    ),
                )
            }
        })?;
        let next_window_tokens = window.tokens.checked_add(reserved_tokens).ok_or_else(|| {
            if policy.and_then(|p| p.max_tpm).is_some() {
                BudgetLedgerError::rate_limited(
                    "tpm_limit_exceeded",
                    spec.level.as_str(),
                    window.retry_after_seconds,
                    format!("{} TPM limit exceeded", spec.level.as_str()),
                )
            } else {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "bucket_counter_overflow",
                    format!(
                        "{} window token counter would overflow",
                        spec.level.as_str()
                    ),
                )
            }
        })?;

        if let Some(policy) = policy {
            if let Some(max_tokens) = policy.max_tokens {
                min_tokens = Some(min_tokens.map_or(max_tokens, |cur| cur.min(max_tokens)));
                if projected_tokens > max_tokens {
                    let msg = if redact_global {
                        "global token budget exhausted".to_string()
                    } else {
                        format!(
                            "{} token budget exhausted (used+reserved={}, requested={}, limit={})",
                            spec.level.as_str(),
                            current_tokens,
                            reserved_tokens,
                            max_tokens
                        )
                    };
                    return Err(BudgetLedgerError::budget_exceeded(spec.level.as_str(), msg));
                }
            }

            if let Some(max_cost) = policy.max_cost_microusd {
                min_cost = Some(min_cost.map_or(max_cost, |cur| cur.min(max_cost)));
                if projected_cost > max_cost {
                    let msg = if redact_global {
                        "global cost budget exhausted".to_string()
                    } else {
                        format!(
                            "{} cost budget exhausted (used+reserved={} microusd, requested={} microusd, limit={} microusd)",
                            spec.level.as_str(),
                            current_cost,
                            reserved_cost_microusd,
                            max_cost
                        )
                    };
                    return Err(BudgetLedgerError::budget_exceeded(spec.level.as_str(), msg));
                }
            }

            if let Some(max_rpm) = policy.max_rpm {
                min_rpm = Some(min_rpm.map_or(max_rpm, |cur| cur.min(max_rpm)));
                if next_window_requests > max_rpm {
                    let msg = if redact_global {
                        "global RPM limit exceeded".to_string()
                    } else {
                        format!(
                            "{} RPM limit exceeded ({} + 1 > {})",
                            spec.level.as_str(),
                            window.requests,
                            max_rpm
                        )
                    };
                    return Err(BudgetLedgerError::rate_limited(
                        "rpm_limit_exceeded",
                        spec.level.as_str(),
                        window.retry_after_seconds,
                        msg,
                    ));
                }
            }

            if let Some(max_tpm) = policy.max_tpm {
                min_tpm = Some(min_tpm.map_or(max_tpm, |cur| cur.min(max_tpm)));
                if next_window_tokens > max_tpm {
                    let msg = if redact_global {
                        "global TPM limit exceeded".to_string()
                    } else {
                        format!(
                            "{} TPM limit exceeded ({} + {} > {})",
                            spec.level.as_str(),
                            window.tokens,
                            reserved_tokens,
                            max_tpm
                        )
                    };
                    return Err(BudgetLedgerError::rate_limited(
                        "tpm_limit_exceeded",
                        spec.level.as_str(),
                        window.retry_after_seconds,
                        msg,
                    ));
                }
            }

            if redact_global {
                by_scope.insert(
                    spec.level.as_str().to_string(),
                    json!({
                        "scope_key": spec.scope_key,
                        "max_tokens": policy.max_tokens,
                        "max_cost_microusd": policy.max_cost_microusd,
                        "max_rpm": policy.max_rpm,
                        "max_tpm": policy.max_tpm,
                        "redacted": true,
                    }),
                );
            } else {
                by_scope.insert(
                    spec.level.as_str().to_string(),
                    json!({
                        "scope_key": spec.scope_key,
                        "max_tokens": policy.max_tokens,
                        "max_cost_microusd": policy.max_cost_microusd,
                        "max_rpm": policy.max_rpm,
                        "max_tpm": policy.max_tpm,
                        "reserved_tokens": next_reserved_tokens,
                        "settled_tokens": bucket.settled_tokens,
                        "reserved_cost_microusd": next_reserved_cost,
                        "settled_cost_microusd": bucket.settled_cost_microusd,
                    }),
                );
            }
        }
    }

    let effective_limits = json!({
        "max_tokens": min_tokens,
        "max_cost_microusd": min_cost,
        "max_rpm": min_rpm,
        "max_tpm": min_tpm,
        "by_scope": by_scope,
    });
    Ok((windows, effective_limits))
}

fn build_policy_spec(
    auth_tenant_id: Uuid,
    req: &UpsertBudgetPolicyRequest,
) -> Result<BucketSpec, BudgetLedgerError> {
    let level = BudgetScopeLevel::parse(&req.scope_level).ok_or_else(|| {
        BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "invalid_scope_level",
            "scope_level must be one of global, tenant, agent, session, run",
        )
    })?;
    for (name, value) in [
        ("max_tokens", req.max_tokens),
        ("max_cost_microusd", req.max_cost_microusd),
        ("max_rpm", req.max_rpm),
        ("max_tpm", req.max_tpm),
    ] {
        if value.is_some_and(|v| v < 0) {
            return Err(BudgetLedgerError::bad_request(
                "INVALID_REQUEST",
                "negative_limit",
                format!("{name} must be non-negative"),
            ));
        }
    }

    match level {
        BudgetScopeLevel::Global => {
            if req.tenant_id.is_some() {
                return Err(BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "global_scope_forbids_tenant_id",
                    "global policy must not specify tenant_id",
                ));
            }
            if let Some(ref key) = req.scope_key {
                let trimmed = key.trim();
                if !trimmed.is_empty() && trimmed != "global" {
                    return Err(BudgetLedgerError::bad_request(
                        "INVALID_REQUEST",
                        "invalid_global_scope_key",
                        "global policy scope_key must be 'global' or omitted",
                    ));
                }
            }
            Ok(BucketSpec {
                level,
                rank: level.rank(),
                tenant_id: None,
                scope_key: "global".to_string(),
                bucket_key: "global".to_string(),
            })
        }
        BudgetScopeLevel::Tenant => {
            if let Some(requested_tenant) = req.tenant_id
                && requested_tenant != auth_tenant_id
            {
                return Err(BudgetLedgerError::forbidden(
                    "TENANT_MISMATCH",
                    "tenant_mismatch",
                    "policy tenant_id does not match authenticated tenant",
                ));
            }
            let tenant_key = auth_tenant_id.to_string();
            if let Some(ref key) = req.scope_key {
                let trimmed = key.trim();
                if !trimmed.is_empty() && trimmed != tenant_key {
                    return Err(BudgetLedgerError::forbidden(
                        "TENANT_MISMATCH",
                        "tenant_mismatch",
                        "tenant policy scope_key must match authenticated tenant",
                    ));
                }
            }
            Ok(BucketSpec {
                level,
                rank: level.rank(),
                tenant_id: Some(auth_tenant_id),
                scope_key: tenant_key.clone(),
                bucket_key: format!("tenant:{tenant_key}"),
            })
        }
        BudgetScopeLevel::Agent | BudgetScopeLevel::Session | BudgetScopeLevel::Run => {
            if let Some(requested_tenant) = req.tenant_id
                && requested_tenant != auth_tenant_id
            {
                return Err(BudgetLedgerError::forbidden(
                    "TENANT_MISMATCH",
                    "tenant_mismatch",
                    "policy tenant_id does not match authenticated tenant",
                ));
            }
            let raw_key = req.scope_key.as_deref().ok_or_else(|| {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "missing_scope_key",
                    format!("scope_key is required for {} policy", level.as_str()),
                )
            })?;
            let scope_key = normalize_required_str(raw_key, "scope_key")?;
            let bucket_key = level
                .bucket_key(Some(auth_tenant_id), &scope_key)
                .ok_or_else(|| BudgetLedgerError::internal("failed to compute bucket key"))?;
            Ok(BucketSpec {
                level,
                rank: level.rank(),
                tenant_id: Some(auth_tenant_id),
                scope_key,
                bucket_key,
            })
        }
    }
}

struct ValidatedKillSwitch {
    switch_key: String,
    tenant_id: Option<Uuid>,
    scope_rank: i16,
    scope_level: String,
    scope_key: String,
    provider: Option<String>,
    model: Option<String>,
    enabled: bool,
    reason: String,
}

fn validate_kill_switch_request(
    auth_tenant_id: Uuid,
    req: &UpsertBudgetKillSwitchRequest,
) -> Result<ValidatedKillSwitch, BudgetLedgerError> {
    let level = KillSwitchScopeLevel::parse(&req.scope_level).ok_or_else(|| {
        BudgetLedgerError::bad_request(
            "INVALID_REQUEST",
            "invalid_scope_level",
            "scope_level must be one of global, tenant, agent, session, run, provider, model",
        )
    })?;
    let mut provider = normalize_optional_str(&req.provider, "provider")?;
    let mut model = normalize_optional_str(&req.model, "model")?;
    let reason = match req.reason.as_deref().map(str::trim) {
        Some(r) if !r.is_empty() => r.chars().take(512).collect::<String>(),
        _ => "kill_switch_active".to_string(),
    };

    let (tenant_id, scope_key) = match level {
        KillSwitchScopeLevel::Global => {
            if req.tenant_id.is_some() {
                return Err(BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "global_scope_forbids_tenant_id",
                    "global kill switch must not specify tenant_id",
                ));
            }
            if let Some(ref key) = req.scope_key {
                let trimmed = key.trim();
                if !trimmed.is_empty() && trimmed != "global" {
                    return Err(BudgetLedgerError::bad_request(
                        "INVALID_REQUEST",
                        "invalid_global_scope_key",
                        "global kill switch scope_key must be 'global' or omitted",
                    ));
                }
            }
            (None, "global".to_string())
        }
        KillSwitchScopeLevel::Tenant => {
            if let Some(requested_tenant) = req.tenant_id
                && requested_tenant != auth_tenant_id
            {
                return Err(BudgetLedgerError::forbidden(
                    "TENANT_MISMATCH",
                    "tenant_mismatch",
                    "kill switch tenant_id does not match authenticated tenant",
                ));
            }
            let tenant_key = auth_tenant_id.to_string();
            if let Some(ref key) = req.scope_key {
                let trimmed = key.trim();
                if !trimmed.is_empty() && trimmed != tenant_key {
                    return Err(BudgetLedgerError::forbidden(
                        "TENANT_MISMATCH",
                        "tenant_mismatch",
                        "tenant kill switch scope_key must match authenticated tenant",
                    ));
                }
            }
            (Some(auth_tenant_id), tenant_key)
        }
        KillSwitchScopeLevel::Agent | KillSwitchScopeLevel::Session | KillSwitchScopeLevel::Run => {
            if let Some(requested_tenant) = req.tenant_id
                && requested_tenant != auth_tenant_id
            {
                return Err(BudgetLedgerError::forbidden(
                    "TENANT_MISMATCH",
                    "tenant_mismatch",
                    "kill switch tenant_id does not match authenticated tenant",
                ));
            }
            let raw_key = req.scope_key.as_deref().ok_or_else(|| {
                BudgetLedgerError::bad_request(
                    "INVALID_REQUEST",
                    "missing_scope_key",
                    format!("scope_key is required for {} kill switch", level.as_str()),
                )
            })?;
            (
                Some(auth_tenant_id),
                normalize_required_str(raw_key, "scope_key")?,
            )
        }
        KillSwitchScopeLevel::Provider => {
            if let Some(requested_tenant) = req.tenant_id
                && requested_tenant != auth_tenant_id
            {
                return Err(BudgetLedgerError::forbidden(
                    "TENANT_MISMATCH",
                    "tenant_mismatch",
                    "kill switch tenant_id does not match authenticated tenant",
                ));
            }
            let target = match provider.clone() {
                Some(p) => p,
                None => {
                    let raw = req.scope_key.as_deref().ok_or_else(|| {
                        BudgetLedgerError::bad_request(
                            "INVALID_REQUEST",
                            "missing_provider",
                            "provider or scope_key is required for provider kill switch",
                        )
                    })?;
                    normalize_required_str(raw, "provider")?
                }
            }
            .to_ascii_lowercase();
            provider = Some(target.clone());
            (Some(auth_tenant_id), target)
        }
        KillSwitchScopeLevel::Model => {
            if let Some(requested_tenant) = req.tenant_id
                && requested_tenant != auth_tenant_id
            {
                return Err(BudgetLedgerError::forbidden(
                    "TENANT_MISMATCH",
                    "tenant_mismatch",
                    "kill switch tenant_id does not match authenticated tenant",
                ));
            }
            let target = match model.clone() {
                Some(m) => m,
                None => {
                    let raw = req.scope_key.as_deref().ok_or_else(|| {
                        BudgetLedgerError::bad_request(
                            "INVALID_REQUEST",
                            "missing_model",
                            "model or scope_key is required for model kill switch",
                        )
                    })?;
                    normalize_required_str(raw, "model")?
                }
            }
            .to_ascii_lowercase();
            model = Some(target.clone());
            (Some(auth_tenant_id), target)
        }
    };

    let tenant_part = tenant_id
        .map(|tid| tid.to_string())
        .unwrap_or_else(|| "global".to_string());
    let switch_key = format!(
        "{tenant_part}|{}|{scope_key}|p={}|m={}",
        level.as_str(),
        provider
            .as_deref()
            .map(|p| p.to_ascii_lowercase())
            .unwrap_or_else(|| "*".to_string()),
        model
            .as_deref()
            .map(|m| m.to_ascii_lowercase())
            .unwrap_or_else(|| "*".to_string()),
    );

    Ok(ValidatedKillSwitch {
        switch_key,
        tenant_id,
        scope_rank: level.rank(),
        scope_level: level.as_str().to_string(),
        scope_key,
        provider,
        model,
        enabled: req.enabled,
        reason,
    })
}

fn bucket_row_to_record(row: &sqlx::postgres::PgRow) -> BudgetBucketRecord {
    BudgetBucketRecord {
        bucket_key: row.get("bucket_key"),
        tenant_id: row.get("tenant_id"),
        scope_rank: row.get("scope_rank"),
        scope_level: row.get("scope_level"),
        scope_key: row.get("scope_key"),
        reserved_tokens: row.get("reserved_tokens"),
        settled_tokens: row.get("settled_tokens"),
        reserved_cost_microusd: row.get("reserved_cost_microusd"),
        settled_cost_microusd: row.get("settled_cost_microusd"),
        rate_window_started_at: row.get("rate_window_started_at"),
        window_requests: row.get("window_requests"),
        window_tokens: row.get("window_tokens"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn policy_row_to_record(row: &sqlx::postgres::PgRow) -> BudgetPolicyRecord {
    BudgetPolicyRecord {
        bucket_key: row.get("bucket_key"),
        tenant_id: row.get("tenant_id"),
        scope_rank: row.get("scope_rank"),
        scope_level: row.get("scope_level"),
        scope_key: row.get("scope_key"),
        max_tokens: row.get("max_tokens"),
        max_cost_microusd: row.get("max_cost_microusd"),
        max_rpm: row.get("max_rpm"),
        max_tpm: row.get("max_tpm"),
        enabled: row.get("enabled"),
        updated_by: row.get("updated_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn kill_switch_row_to_record(row: &sqlx::postgres::PgRow) -> BudgetKillSwitchRecord {
    BudgetKillSwitchRecord {
        switch_key: row.get("switch_key"),
        tenant_id: row.get("tenant_id"),
        scope_rank: row.get("scope_rank"),
        scope_level: row.get("scope_level"),
        scope_key: row.get("scope_key"),
        provider: row.get("provider_filter"),
        model: row.get("model_filter"),
        enabled: row.get("enabled"),
        reason: row.get("reason"),
        updated_by: row.get("updated_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn reservation_row_to_record(row: &sqlx::postgres::PgRow) -> BudgetReservationRecord {
    BudgetReservationRecord {
        id: row.get("id"),
        tenant_id: row.get("tenant_id"),
        idempotency_key: row.get("idempotency_key"),
        request_fingerprint: row.get("request_fingerprint"),
        created_by_subject: row.get("created_by_subject"),
        created_by_principal_kind: row.get("created_by_principal_kind"),
        agent_id: row.get("agent_id"),
        session_id: row.get("session_id"),
        run_id: row.get("run_id"),
        source_service: row.get("source_service"),
        ontology_id: row.get("ontology_id"),
        workflow_id: row.get("workflow_id"),
        step_id: row.get("step_id"),
        actor_id: row.get("actor_id"),
        provider: row.get("provider"),
        model: row.get("model"),
        route: row.get("route"),
        estimate_input_tokens: row.get("estimate_input_tokens"),
        estimate_max_output_tokens: row.get("estimate_max_output_tokens"),
        reserved_tokens: row.get("reserved_tokens"),
        reserved_cost_microusd: row.get("reserved_cost_microusd"),
        lease_ttl_seconds: row.get("lease_ttl_seconds"),
        status: row.get("status"),
        retryable: row.get("retryable"),
        expires_at: row.get("expires_at"),
        dispatched_at: row.get("dispatched_at"),
        expired_at: row.get("expired_at"),
        settled_at: row.get("settled_at"),
        settled_outcome: row.get("settled_outcome"),
        actual_input_tokens: row.get("actual_input_tokens"),
        actual_output_tokens: row.get("actual_output_tokens"),
        actual_total_tokens: row.get("actual_total_tokens"),
        actual_cost_microusd: row.get("actual_cost_microusd"),
        released_tokens: row.get("released_tokens"),
        released_cost_microusd: row.get("released_cost_microusd"),
        provider_request_id: row.get("provider_request_id"),
        provider_request_id_bound: row.get("provider_request_id_bound"),
        error_code: row.get("error_code"),
        settlement_proof: row.get("settlement_proof"),
        ledger_entry_id: row.get("ledger_entry_id"),
        effective_limits: row.get("effective_limits"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn ledger_row_to_record(row: &sqlx::postgres::PgRow) -> BudgetLedgerEntryRecord {
    BudgetLedgerEntryRecord {
        ledger_entry_id: row.get("id"),
        reservation_id: row.get("reservation_id"),
        idempotency_key: row.get("idempotency_key"),
        tenant_id: row.get("tenant_id"),
        scope: BudgetReservationScope {
            agent_id: row.get("agent_id"),
            session_id: row.get("session_id"),
            run_id: row.get("run_id"),
        },
        context: BudgetReservationContext {
            source_service: row.get("source_service"),
            ontology_id: row.get("ontology_id"),
            workflow_id: row.get("workflow_id"),
            step_id: row.get("step_id"),
            actor_id: row.get("actor_id"),
            provider: row.get("provider"),
            model: row.get("model"),
            route: row.get("route"),
        },
        outcome: row.get("outcome"),
        reserved: BudgetReservedAmounts {
            tokens: row.get("reserved_tokens"),
            cost_microusd: row.get("reserved_cost_microusd"),
        },
        settled: BudgetSettledAmounts {
            input_tokens: row.get("input_tokens"),
            output_tokens: row.get("output_tokens"),
            total_tokens: row.get("total_tokens"),
            actual_cost_microusd: row.get("actual_cost_microusd"),
        },
        released: BudgetReservedAmounts {
            tokens: row.get("released_tokens"),
            cost_microusd: row.get("released_cost_microusd"),
        },
        provider_request_id: row.get("provider_request_id"),
        error_code: row.get("error_code"),
        created_at: row.get("created_at"),
    }
}

async fn load_enabled_policies_pg(
    tx: &mut Transaction<'_, Postgres>,
    specs: &[BucketSpec],
) -> Result<HashMap<String, BudgetPolicyRecord>, BudgetLedgerError> {
    let bucket_keys: Vec<String> = specs.iter().map(|s| s.bucket_key.clone()).collect();
    let policy_rows = sqlx::query(
        "SELECT bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                max_tokens, max_cost_microusd, max_rpm, max_tpm, enabled,
                updated_by, created_at, updated_at
         FROM budget_policies
         WHERE bucket_key = ANY($1) AND enabled = TRUE",
    )
    .bind(&bucket_keys)
    .fetch_all(&mut **tx)
    .await?;
    let mut policies = HashMap::with_capacity(policy_rows.len());
    for row in policy_rows {
        let record = policy_row_to_record(&row);
        policies.insert(record.bucket_key.clone(), record);
    }
    Ok(policies)
}

/// Policy-aware bucket preparation under a shared `BUDGET_POLICY_ADVISORY_LOCK_NS` lock:
/// - **Unpolicied specs** take ZERO `FOR UPDATE` locks on `budget_buckets` during active 60-second
///   windows (59.99s out of every 60s!). Only when an unpolicied bucket's 60-second window has
///   expired (`elapsed >= 60s`, or newly seeded at `UNIX_EPOCH`) AND `rotate_unpolicied_windows`
///   is `true` (`reserve` / `record_direct_external_runtime_usage`) is it included in the single
///   canonical `(scope_rank ASC, bucket_key ASC)` `FOR UPDATE` pass to rotate
///   `rate_window_started_at = now` and zero stale parent `window_requests` / `window_tokens`.
/// - **Policied specs** are always locked `FOR UPDATE` in strict canonical
///   `(scope_rank ASC, bucket_key ASC)` order so active `max_tokens / max_cost_microusd / max_rpm / max_tpm`
///   caps maintain strict zero-overdraft serialization.
async fn prepare_policy_aware_buckets_pg<'a>(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    specs: &'a [BucketSpec],
    policies: &HashMap<String, BudgetPolicyRecord>,
    rotate_unpolicied_windows: bool,
) -> Result<
    (
        Vec<&'a BucketSpec>,
        Vec<&'a BucketSpec>,
        HashMap<String, BudgetBucketRecord>,
        DateTime<Utc>,
    ),
    BudgetLedgerError,
> {
    let (policied_specs, unpolicied_specs) = partition_specs_by_policy(specs, policies);
    let all_keys: Vec<String> = specs.iter().map(|spec| spec.bucket_key.clone()).collect();

    // Layer 2.5: Single unlocked MVCC read of `budget_buckets` + active-window stripes.
    let unlocked_rows = sqlx::query(
        "SELECT b.bucket_key, b.tenant_id, b.scope_rank, b.scope_level, b.scope_key,
                LEAST(GREATEST(b.reserved_tokens::numeric + COALESCE(s.reserved_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_tokens,
                LEAST(GREATEST(b.settled_tokens::numeric + COALESCE(s.settled_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_tokens,
                LEAST(GREATEST(b.reserved_cost_microusd::numeric + COALESCE(s.reserved_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_cost_microusd,
                LEAST(GREATEST(b.settled_cost_microusd::numeric + COALESCE(s.settled_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_cost_microusd,
                b.rate_window_started_at,
                LEAST(GREATEST(b.window_requests::numeric + COALESCE(s.active_window_requests, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_requests,
                LEAST(GREATEST(b.window_tokens::numeric + COALESCE(s.active_window_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_tokens,
                b.created_at,
                GREATEST(b.updated_at, COALESCE(s.updated_at, b.updated_at)) AS updated_at
         FROM budget_buckets b
         LEFT JOIN LATERAL (
             SELECT SUM(s.reserved_tokens) AS reserved_tokens,
                    SUM(s.settled_tokens) AS settled_tokens,
                    SUM(s.reserved_cost_microusd) AS reserved_cost_microusd,
                    SUM(s.settled_cost_microusd) AS settled_cost_microusd,
                    SUM(s.window_requests) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_requests,
                    SUM(s.window_tokens) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_tokens,
                    MAX(s.updated_at) AS updated_at
             FROM budget_bucket_stripes s
             WHERE s.bucket_key = b.bucket_key
         ) s ON TRUE
         WHERE b.bucket_key = ANY($1)",
    )
    .bind(&all_keys)
    .fetch_all(&mut **tx)
    .await?;

    let mut map = HashMap::with_capacity(specs.len());
    for row in unlocked_rows {
        let record = bucket_row_to_record(&row);
        map.insert(record.bucket_key.clone(), record);
    }

    let mut now = pg_budget_clock_now(tx).await?;

    if map.len() < specs.len() {
        let missing: Vec<&BucketSpec> = specs
            .iter()
            .filter(|spec| !map.contains_key(&spec.bucket_key))
            .collect();
        let global_missing = missing
            .iter()
            .any(|spec| spec.level == BudgetScopeLevel::Global);
        let tenant_missing = missing
            .iter()
            .any(|spec| spec.level != BudgetScopeLevel::Global);
        if global_missing {
            sqlx::query("SELECT pg_advisory_xact_lock($1, 0)")
                .bind(BUDGET_COLD_BUCKET_ADVISORY_LOCK_NS)
                .execute(&mut **tx)
                .await?;
        }
        if tenant_missing {
            sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
                .bind(BUDGET_COLD_BUCKET_ADVISORY_LOCK_NS)
                .bind(tenant_ks_advisory_key(tenant_id))
                .execute(&mut **tx)
                .await?;
        }

        let mut m_keys = Vec::with_capacity(missing.len());
        let mut m_tenants = Vec::with_capacity(missing.len());
        let mut m_ranks = Vec::with_capacity(missing.len());
        let mut m_levels = Vec::with_capacity(missing.len());
        let mut m_scope_keys = Vec::with_capacity(missing.len());
        for spec in missing {
            m_keys.push(spec.bucket_key.clone());
            m_tenants.push(spec.tenant_id);
            m_ranks.push(spec.rank);
            m_levels.push(spec.level.as_str().to_string());
            m_scope_keys.push(spec.scope_key.clone());
            map.insert(
                spec.bucket_key.clone(),
                BudgetBucketRecord {
                    bucket_key: spec.bucket_key.clone(),
                    tenant_id: spec.tenant_id,
                    scope_rank: spec.rank,
                    scope_level: spec.level.as_str().to_string(),
                    scope_key: spec.scope_key.clone(),
                    reserved_tokens: 0,
                    settled_tokens: 0,
                    reserved_cost_microusd: 0,
                    settled_cost_microusd: 0,
                    rate_window_started_at: DateTime::UNIX_EPOCH,
                    window_requests: 0,
                    window_tokens: 0,
                    created_at: now,
                    updated_at: now,
                },
            );
        }

        sqlx::query(
            "INSERT INTO budget_buckets (
                 bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                 rate_window_started_at, created_at, updated_at
             )
             SELECT u.bucket_key, u.tenant_id, u.scope_rank, u.scope_level, u.scope_key,
                    TIMESTAMPTZ 'epoch', $6, $6
             FROM UNNEST($1::text[], $2::uuid[], $3::smallint[], $4::text[], $5::text[])
                  AS u(bucket_key, tenant_id, scope_rank, scope_level, scope_key)
             ORDER BY u.scope_rank ASC, u.bucket_key ASC
             ON CONFLICT (bucket_key) DO NOTHING",
        )
        .bind(&m_keys)
        .bind(&m_tenants)
        .bind(&m_ranks)
        .bind(&m_levels)
        .bind(&m_scope_keys)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }

    // Layer 3: Canonical `(scope_rank ASC, bucket_key ASC)` `FOR NO KEY UPDATE` pass covering:
    //   1) all policied specs, AND
    //   2) any unpolicied specs whose 60s window anchor needs rotation (`elapsed >= 60s`).
    // Why `FOR NO KEY UPDATE` instead of `FOR UPDATE`:
    //   `budget_bucket_stripes.bucket_key` has an FK `REFERENCES budget_buckets(bucket_key)`.
    //   First-time stripe inserts acquire `FOR KEY SHARE` on parent `budget_buckets`, which
    //   is 100% compatible with `FOR NO KEY UPDATE` (preventing FK deadlocks when one tx
    //   rotates `global` while another tx holds `tenant` and inserts a new `global` stripe),
    //   while `FOR NO KEY UPDATE` still mutually serializes all bucket writers!
    // Why `SAVEPOINT` re-check of skipped unpolicied buckets:
    //   If waiting on a lower-rank policied lock (e.g. `tenant`) crosses an earlier-rank
    //   unpolicied bucket's 60s window boundary (e.g. `global` from `12:00:59` to `12:01:01`),
    //   we roll back to `sp_prepare_policy_buckets` (releasing `tenant`) and re-acquire
    //   `[global, tenant]` in strict canonical `(scope_rank ASC, bucket_key ASC)` order.
    loop {
        let mut keys_to_lock = Vec::new();
        let mut skipped_unpolicied_keys = Vec::new();
        for spec in specs {
            let is_policied = policies
                .get(&spec.bucket_key)
                .is_some_and(|policy| policy.enabled);
            if is_policied {
                keys_to_lock.push(spec.bucket_key.clone());
            } else if rotate_unpolicied_windows {
                let needs_rot = map.get(&spec.bucket_key).is_none_or(|b| {
                    now < b.rate_window_started_at
                        || (now - b.rate_window_started_at).num_seconds()
                            >= BUDGET_RATE_WINDOW_SECONDS
                });
                if needs_rot {
                    keys_to_lock.push(spec.bucket_key.clone());
                } else {
                    skipped_unpolicied_keys.push(spec.bucket_key.clone());
                }
            }
        }

        if keys_to_lock.is_empty() {
            break;
        }

        sqlx::query("SAVEPOINT sp_prepare_policy_buckets")
            .execute(&mut **tx)
            .await?;

        let locked_rows = sqlx::query(
            "SELECT bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                    reserved_tokens, settled_tokens, reserved_cost_microusd, settled_cost_microusd,
                    rate_window_started_at, window_requests, window_tokens, created_at, updated_at
             FROM budget_buckets
             WHERE bucket_key = ANY($1)
             ORDER BY scope_rank ASC, bucket_key ASC
             FOR NO KEY UPDATE",
        )
        .bind(&keys_to_lock)
        .fetch_all(&mut **tx)
        .await?;
        if locked_rows.len() != keys_to_lock.len() {
            sqlx::query("RELEASE SAVEPOINT sp_prepare_policy_buckets")
                .execute(&mut **tx)
                .await?;
            return Err(BudgetLedgerError::internal(format!(
                "failed to lock required budget buckets (expected {}, locked {})",
                keys_to_lock.len(),
                locked_rows.len()
            )));
        }

        // Re-evaluate wall clock AFTER waiting for `FOR NO KEY UPDATE` locks.
        now = pg_budget_clock_now(tx).await?;

        if !skipped_unpolicied_keys.is_empty() {
            let refreshed_skipped = sqlx::query(
                "SELECT b.bucket_key, b.tenant_id, b.scope_rank, b.scope_level, b.scope_key,
                        LEAST(GREATEST(b.reserved_tokens::numeric + COALESCE(s.reserved_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_tokens,
                        LEAST(GREATEST(b.settled_tokens::numeric + COALESCE(s.settled_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_tokens,
                        LEAST(GREATEST(b.reserved_cost_microusd::numeric + COALESCE(s.reserved_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_cost_microusd,
                        LEAST(GREATEST(b.settled_cost_microusd::numeric + COALESCE(s.settled_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_cost_microusd,
                        b.rate_window_started_at,
                        LEAST(GREATEST(b.window_requests::numeric + COALESCE(s.active_window_requests, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_requests,
                        LEAST(GREATEST(b.window_tokens::numeric + COALESCE(s.active_window_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_tokens,
                        b.created_at,
                        GREATEST(b.updated_at, COALESCE(s.updated_at, b.updated_at)) AS updated_at
                 FROM budget_buckets b
                 LEFT JOIN LATERAL (
                     SELECT SUM(s.reserved_tokens) AS reserved_tokens,
                            SUM(s.settled_tokens) AS settled_tokens,
                            SUM(s.reserved_cost_microusd) AS reserved_cost_microusd,
                            SUM(s.settled_cost_microusd) AS settled_cost_microusd,
                            SUM(s.window_requests) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_requests,
                            SUM(s.window_tokens) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_tokens,
                            MAX(s.updated_at) AS updated_at
                     FROM budget_bucket_stripes s
                     WHERE s.bucket_key = b.bucket_key
                 ) s ON TRUE
                 WHERE b.bucket_key = ANY($1)",
            )
            .bind(&skipped_unpolicied_keys)
            .fetch_all(&mut **tx)
            .await?;

            let mut any_skipped_now_expired = false;
            for srow in refreshed_skipped {
                let srec = bucket_row_to_record(&srow);
                let expired = now < srec.rate_window_started_at
                    || (now - srec.rate_window_started_at).num_seconds()
                        >= BUDGET_RATE_WINDOW_SECONDS;
                if expired {
                    any_skipped_now_expired = true;
                }
                map.insert(srec.bucket_key.clone(), srec);
            }

            if any_skipped_now_expired {
                sqlx::query("ROLLBACK TO SAVEPOINT sp_prepare_policy_buckets")
                    .execute(&mut **tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT sp_prepare_policy_buckets")
                    .execute(&mut **tx)
                    .await?;
                continue;
            }
        }

        sqlx::query("RELEASE SAVEPOINT sp_prepare_policy_buckets")
            .execute(&mut **tx)
            .await?;

        let mut to_rotate_keys = Vec::new();
        for row in locked_rows {
            let locked_record = bucket_row_to_record(&row);
            let is_policied = policies
                .get(&locked_record.bucket_key)
                .is_some_and(|policy| policy.enabled);
            if is_policied {
                map.insert(locked_record.bucket_key.clone(), locked_record);
            } else {
                let expired = now < locked_record.rate_window_started_at
                    || (now - locked_record.rate_window_started_at).num_seconds()
                        >= BUDGET_RATE_WINDOW_SECONDS;
                let active_start = if expired {
                    to_rotate_keys.push(locked_record.bucket_key.clone());
                    now
                } else {
                    locked_record.rate_window_started_at
                };
                if let Some(entry) = map.get_mut(&locked_record.bucket_key) {
                    entry.rate_window_started_at = active_start;
                    if expired {
                        entry.window_requests = 0;
                        entry.window_tokens = 0;
                    }
                }
            }
        }

        if !to_rotate_keys.is_empty() {
            sqlx::query(
                "UPDATE budget_buckets
                 SET rate_window_started_at = $2,
                     window_requests = 0,
                     window_tokens = 0,
                     updated_at = $2
                 WHERE bucket_key = ANY($1)",
            )
            .bind(&to_rotate_keys)
            .bind(now)
            .execute(&mut **tx)
            .await?;
        }
        break;
    }

    Ok((policied_specs, unpolicied_specs, map, now))
}

struct PoliciedBucketUpdate {
    bucket_key: String,
    reserved_tokens: i64,
    settled_tokens: i64,
    reserved_cost_microusd: i64,
    settled_cost_microusd: i64,
    rate_window_started_at: DateTime<Utc>,
    window_requests: i64,
    window_tokens: i64,
}

async fn batch_update_policied_buckets_pg(
    tx: &mut Transaction<'_, Postgres>,
    updates: &[PoliciedBucketUpdate],
    now: DateTime<Utc>,
) -> Result<(), BudgetLedgerError> {
    if updates.is_empty() {
        return Ok(());
    }
    let mut keys = Vec::with_capacity(updates.len());
    let mut res_toks = Vec::with_capacity(updates.len());
    let mut set_toks = Vec::with_capacity(updates.len());
    let mut res_costs = Vec::with_capacity(updates.len());
    let mut set_costs = Vec::with_capacity(updates.len());
    let mut win_starts = Vec::with_capacity(updates.len());
    let mut win_reqs = Vec::with_capacity(updates.len());
    let mut win_toks = Vec::with_capacity(updates.len());
    for u in updates {
        keys.push(u.bucket_key.clone());
        res_toks.push(u.reserved_tokens);
        set_toks.push(u.settled_tokens);
        res_costs.push(u.reserved_cost_microusd);
        set_costs.push(u.settled_cost_microusd);
        win_starts.push(u.rate_window_started_at);
        win_reqs.push(u.window_requests);
        win_toks.push(u.window_tokens);
    }
    sqlx::query(
        "UPDATE budget_buckets AS b
         SET reserved_tokens = u.reserved_tokens,
             settled_tokens = u.settled_tokens,
             reserved_cost_microusd = u.reserved_cost_microusd,
             settled_cost_microusd = u.settled_cost_microusd,
             rate_window_started_at = u.rate_window_started_at,
             window_requests = u.window_requests,
             window_tokens = u.window_tokens,
             updated_at = $9
         FROM UNNEST(
             $1::text[],
             $2::bigint[],
             $3::bigint[],
             $4::bigint[],
             $5::bigint[],
             $6::timestamptz[],
             $7::bigint[],
             $8::bigint[]
         ) AS u(
             bucket_key,
             reserved_tokens,
             settled_tokens,
             reserved_cost_microusd,
             settled_cost_microusd,
             rate_window_started_at,
             window_requests,
             window_tokens
         )
         WHERE b.bucket_key = u.bucket_key",
    )
    .bind(&keys)
    .bind(&res_toks)
    .bind(&set_toks)
    .bind(&res_costs)
    .bind(&set_costs)
    .bind(&win_starts)
    .bind(&win_reqs)
    .bind(&win_toks)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

struct UnpoliciedStripeWindowDelta {
    window_started_at: DateTime<Utc>,
    window_requests: i64,
    window_tokens: i64,
}

async fn batch_upsert_unpolicied_stripes_pg(
    tx: &mut Transaction<'_, Postgres>,
    unpolicied_specs: &[&BucketSpec],
    stripe_idx: i16,
    reserved_tokens_delta: i64,
    settled_tokens_delta: i64,
    reserved_cost_delta: i64,
    settled_cost_delta: i64,
    per_bucket_windows: &[UnpoliciedStripeWindowDelta],
    now: DateTime<Utc>,
) -> Result<(), BudgetLedgerError> {
    let any_win_delta = per_bucket_windows
        .iter()
        .any(|w| w.window_requests != 0 || w.window_tokens != 0);
    if unpolicied_specs.is_empty()
        || (reserved_tokens_delta == 0
            && settled_tokens_delta == 0
            && reserved_cost_delta == 0
            && settled_cost_delta == 0
            && !any_win_delta)
    {
        return Ok(());
    }
    debug_assert_eq!(unpolicied_specs.len(), per_bucket_windows.len());
    let mut keys = Vec::with_capacity(unpolicied_specs.len());
    let mut tenants = Vec::with_capacity(unpolicied_specs.len());
    let mut ranks = Vec::with_capacity(unpolicied_specs.len());
    let mut win_starts = Vec::with_capacity(unpolicied_specs.len());
    let mut win_reqs = Vec::with_capacity(unpolicied_specs.len());
    let mut win_toks = Vec::with_capacity(unpolicied_specs.len());
    for (spec, win) in unpolicied_specs.iter().zip(per_bucket_windows.iter()) {
        keys.push(spec.bucket_key.clone());
        tenants.push(spec.tenant_id);
        ranks.push(spec.rank);
        win_starts.push(if win.window_requests == 0 && win.window_tokens == 0 {
            DateTime::UNIX_EPOCH
        } else {
            win.window_started_at
        });
        win_reqs.push(win.window_requests);
        win_toks.push(win.window_tokens);
    }
    let res = sqlx::query(
        "INSERT INTO budget_bucket_stripes (
             bucket_key, stripe_idx, tenant_id,
             reserved_tokens, settled_tokens,
             reserved_cost_microusd, settled_cost_microusd,
             window_started_at, window_requests, window_tokens,
             updated_at
         )
         SELECT u.bucket_key, $7, u.tenant_id, $8, $9, $10, $11,
                u.window_started_at, u.window_requests, u.window_tokens, $12
         FROM UNNEST($1::text[], $2::uuid[], $3::smallint[], $4::timestamptz[], $5::bigint[], $6::bigint[])
              AS u(bucket_key, tenant_id, scope_rank, window_started_at, window_requests, window_tokens)
         ORDER BY u.scope_rank ASC, u.bucket_key ASC
         ON CONFLICT (bucket_key, stripe_idx) DO UPDATE SET
             reserved_tokens = budget_bucket_stripes.reserved_tokens + EXCLUDED.reserved_tokens,
             settled_tokens = budget_bucket_stripes.settled_tokens + EXCLUDED.settled_tokens,
             reserved_cost_microusd = budget_bucket_stripes.reserved_cost_microusd + EXCLUDED.reserved_cost_microusd,
             settled_cost_microusd = budget_bucket_stripes.settled_cost_microusd + EXCLUDED.settled_cost_microusd,
             window_requests = CASE
                 WHEN EXCLUDED.window_requests = 0 AND EXCLUDED.window_tokens = 0
                     THEN budget_bucket_stripes.window_requests
                 WHEN budget_bucket_stripes.window_started_at = EXCLUDED.window_started_at
                     THEN budget_bucket_stripes.window_requests + EXCLUDED.window_requests
                 WHEN budget_bucket_stripes.window_started_at < EXCLUDED.window_started_at
                     THEN EXCLUDED.window_requests
                 ELSE budget_bucket_stripes.window_requests
             END,
             window_tokens = CASE
                 WHEN EXCLUDED.window_requests = 0 AND EXCLUDED.window_tokens = 0
                     THEN budget_bucket_stripes.window_tokens
                 WHEN budget_bucket_stripes.window_started_at = EXCLUDED.window_started_at
                     THEN budget_bucket_stripes.window_tokens + EXCLUDED.window_tokens
                 WHEN budget_bucket_stripes.window_started_at < EXCLUDED.window_started_at
                     THEN EXCLUDED.window_tokens
                 ELSE budget_bucket_stripes.window_tokens
             END,
             window_started_at = CASE
                 WHEN EXCLUDED.window_requests = 0 AND EXCLUDED.window_tokens = 0
                     THEN budget_bucket_stripes.window_started_at
                 ELSE GREATEST(budget_bucket_stripes.window_started_at, EXCLUDED.window_started_at)
             END,
             updated_at = EXCLUDED.updated_at",
    )
    .bind(&keys)
    .bind(&tenants)
    .bind(&ranks)
    .bind(&win_starts)
    .bind(&win_reqs)
    .bind(&win_toks)
    .bind(stripe_idx)
    .bind(reserved_tokens_delta)
    .bind(settled_tokens_delta)
    .bind(reserved_cost_delta)
    .bind(settled_cost_delta)
    .bind(now)
    .execute(&mut **tx)
    .await;

    match res {
        Ok(_) => Ok(()),
        Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("22003") => {
            Err(BudgetLedgerError::bad_request(
                "INVALID_REQUEST",
                "bucket_counter_overflow",
                "striped budget counter would overflow i64",
            ))
        }
        Err(err) => Err(err.into()),
    }
}

/// Atomically drains and folds all 16 stripes for `spec.bucket_key` into `budget_buckets`
/// (including cumulative counters AND active-window `window_requests` / `window_tokens`
/// matching parent `budget_buckets.rate_window_started_at`).
/// Must be called while holding exclusive `pg_advisory_xact_lock(BUDGET_POLICY_ADVISORY_LOCK_NS, key)`
/// BEFORE inserting/updating `budget_policies`.
async fn fold_bucket_stripes_into_parent_pg(
    tx: &mut Transaction<'_, Postgres>,
    spec: &BucketSpec,
    now: DateTime<Utc>,
) -> Result<(), BudgetLedgerError> {
    sqlx::query(
        "INSERT INTO budget_buckets (
             bucket_key, tenant_id, scope_rank, scope_level, scope_key,
             rate_window_started_at, created_at, updated_at
         )
         VALUES ($1, $2, $3, $4, $5, TIMESTAMPTZ 'epoch', $6, $6)
         ON CONFLICT (bucket_key) DO NOTHING",
    )
    .bind(&spec.bucket_key)
    .bind(spec.tenant_id)
    .bind(spec.rank)
    .bind(spec.level.as_str())
    .bind(&spec.scope_key)
    .bind(now)
    .execute(&mut **tx)
    .await?;

    let base_row = sqlx::query(
        "SELECT reserved_tokens, settled_tokens, reserved_cost_microusd, settled_cost_microusd,
                rate_window_started_at, window_requests, window_tokens
         FROM budget_buckets
         WHERE bucket_key = $1
         FOR NO KEY UPDATE",
    )
    .bind(&spec.bucket_key)
    .fetch_one(&mut **tx)
    .await?;
    let base = BucketCounterDelta {
        reserved_tokens: base_row.get("reserved_tokens"),
        settled_tokens: base_row.get("settled_tokens"),
        reserved_cost_microusd: base_row.get("reserved_cost_microusd"),
        settled_cost_microusd: base_row.get("settled_cost_microusd"),
        window_started_at: base_row.get("rate_window_started_at"),
        window_requests: base_row.get("window_requests"),
        window_tokens: base_row.get("window_tokens"),
    };

    let stripe_rows = sqlx::query(
        "DELETE FROM budget_bucket_stripes
         WHERE bucket_key = $1
         RETURNING reserved_tokens, settled_tokens, reserved_cost_microusd, settled_cost_microusd,
                   window_started_at, window_requests, window_tokens",
    )
    .bind(&spec.bucket_key)
    .fetch_all(&mut **tx)
    .await?;

    if !stripe_rows.is_empty() {
        let deltas: Vec<BucketCounterDelta> = stripe_rows
            .iter()
            .map(|row| BucketCounterDelta {
                reserved_tokens: row.get("reserved_tokens"),
                settled_tokens: row.get("settled_tokens"),
                reserved_cost_microusd: row.get("reserved_cost_microusd"),
                settled_cost_microusd: row.get("settled_cost_microusd"),
                window_started_at: row.get("window_started_at"),
                window_requests: row.get("window_requests"),
                window_tokens: row.get("window_tokens"),
            })
            .collect();
        let folded = fold_stripes_into_bucket_counters(base, &deltas)?;
        sqlx::query(
            "UPDATE budget_buckets
             SET reserved_tokens = $2,
                 settled_tokens = $3,
                 reserved_cost_microusd = $4,
                 settled_cost_microusd = $5,
                 rate_window_started_at = $6,
                 window_requests = $7,
                 window_tokens = $8,
                 updated_at = $9
             WHERE bucket_key = $1",
        )
        .bind(&spec.bucket_key)
        .bind(folded.reserved_tokens)
        .bind(folded.settled_tokens)
        .bind(folded.reserved_cost_microusd)
        .bind(folded.settled_cost_microusd)
        .bind(folded.window_started_at)
        .bind(folded.window_requests)
        .bind(folded.window_tokens)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Conservative lease reaper: transitions expired `reserved`/`dispatched` leases to
/// `expired_held_unknown` while retaining 100% of held tokens and microusd in all buckets.
/// Uses deterministic `ORDER BY id FOR UPDATE SKIP LOCKED` to avoid deadlocks and read stalls.
async fn reap_expired_reservations_conservative_pg(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    now: DateTime<Utc>,
) -> Result<(), BudgetLedgerError> {
    sqlx::query(
        "UPDATE budget_reservations
         SET status = 'expired_held_unknown',
             expired_at = COALESCE(expired_at, $2),
             retryable = FALSE,
             updated_at = $2
         WHERE id IN (
             SELECT id
             FROM budget_reservations
             WHERE tenant_id = $1
               AND status IN ('reserved', 'dispatched')
               AND expires_at <= $2
             ORDER BY id
             FOR UPDATE SKIP LOCKED
         )",
    )
    .bind(tenant_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Runs conservative lease reaping in an isolated short transaction outside the global bucket lock
/// so expiry transitions persist even when a subsequent reserve is denied and rolled back.
async fn reap_expired_reservations_standalone_pg(
    pool: &PgPool,
    tenant_id: Uuid,
) -> Result<(), BudgetLedgerError> {
    let mut reap_tx = pool.begin().await?;
    bind_tx_tenant_context_pg(&mut reap_tx, tenant_id, false).await?;
    let now = pg_budget_clock_now(&mut reap_tx).await?;
    reap_expired_reservations_conservative_pg(&mut reap_tx, tenant_id, now).await?;
    reap_tx.commit().await?;
    Ok(())
}

fn reap_expired_reservations_conservative_memory(
    ledger: &mut MemoryBudgetLedger,
    tenant_id: Uuid,
    now: DateTime<Utc>,
) {
    for reservation in ledger.reservations.values_mut() {
        if reservation.tenant_id == tenant_id
            && matches!(reservation.status.as_str(), "reserved" | "dispatched")
            && reservation.expires_at <= now
        {
            reservation.status = "expired_held_unknown".to_string();
            reservation.expired_at.get_or_insert(now);
            reservation.retryable = false;
            reservation.updated_at = now;
        }
    }
}

fn ensure_memory_buckets(
    ledger: &mut MemoryBudgetLedger,
    specs: &[BucketSpec],
    now: DateTime<Utc>,
) -> HashMap<String, BudgetBucketRecord> {
    let mut snapshot = HashMap::with_capacity(specs.len());
    for spec in specs {
        let bucket = ledger
            .buckets
            .entry(spec.bucket_key.clone())
            .or_insert_with(|| BudgetBucketRecord {
                bucket_key: spec.bucket_key.clone(),
                tenant_id: spec.tenant_id,
                scope_rank: spec.rank,
                scope_level: spec.level.as_str().to_string(),
                scope_key: spec.scope_key.clone(),
                reserved_tokens: 0,
                settled_tokens: 0,
                reserved_cost_microusd: 0,
                settled_cost_microusd: 0,
                rate_window_started_at: DateTime::UNIX_EPOCH,
                window_requests: 0,
                window_tokens: 0,
                created_at: now,
                updated_at: now,
            });
        snapshot.insert(spec.bucket_key.clone(), bucket.clone());
    }
    snapshot
}

fn reserve_response_from_record(
    record: &BudgetReservationRecord,
    replayed: bool,
) -> ReserveBudgetResponse {
    ReserveBudgetResponse {
        reservation_id: record.id,
        idempotency_key: record.idempotency_key.clone(),
        status: record.status.clone(),
        replayed,
        expires_at: record.expires_at,
        reserved: BudgetReservedAmounts {
            tokens: record.reserved_tokens,
            cost_microusd: record.reserved_cost_microusd,
        },
        effective_limits: record.effective_limits.clone(),
    }
}

fn reconcile_response_from_settled(
    record: &BudgetReservationRecord,
    replayed: bool,
) -> ReconcileBudgetResponse {
    ReconcileBudgetResponse {
        ledger_entry_id: record.ledger_entry_id,
        reservation_id: record.id,
        status: record.status.clone(),
        outcome: record
            .settled_outcome
            .clone()
            .unwrap_or_else(|| "succeeded".to_string()),
        replayed,
        retryable: false,
        settled: BudgetSettledAmounts {
            input_tokens: record.actual_input_tokens.unwrap_or(0),
            output_tokens: record.actual_output_tokens.unwrap_or(0),
            total_tokens: record.actual_total_tokens.unwrap_or(0),
            actual_cost_microusd: record.actual_cost_microusd.unwrap_or(0),
        },
        released: BudgetReservedAmounts {
            tokens: record.released_tokens.unwrap_or(0),
            cost_microusd: record.released_cost_microusd.unwrap_or(0),
        },
        held: BudgetReservedAmounts::default(),
    }
}

fn reconcile_response_held_unknown(
    record: &BudgetReservationRecord,
    replayed: bool,
) -> ReconcileBudgetResponse {
    ReconcileBudgetResponse {
        ledger_entry_id: None,
        reservation_id: record.id,
        status: record.status.clone(),
        outcome: "outcome_unknown".to_string(),
        replayed,
        retryable: false,
        settled: BudgetSettledAmounts::default(),
        released: BudgetReservedAmounts::default(),
        held: BudgetReservedAmounts {
            tokens: record.reserved_tokens,
            cost_microusd: record.reserved_cost_microusd,
        },
    }
}

impl AppState {
    /// Atomically reserves budget across all five levels (`global -> tenant -> agent -> session -> run`).
    /// Returns `(response, created_new)` where `created_new == true` maps to HTTP `201 Created`
    /// and `created_new == false` (`replayed == true`) maps to HTTP `200 OK`.
    pub(crate) async fn reserve_budget(
        &self,
        caller: &BudgetCaller,
        req: &ReserveBudgetRequest,
    ) -> Result<(ReserveBudgetResponse, bool), BudgetLedgerError> {
        let input = validate_reserve_request(caller.tenant_id, req)?;
        let specs = ordered_bucket_specs(input.tenant_id, &input.scope);

        match &self.store {
            StoreBackend::Postgres(pool) => {
                self.reserve_budget_pg(pool, caller, &input, &specs).await
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                let ledger = &mut guard.budget_ledger;
                reap_expired_reservations_conservative_memory(ledger, input.tenant_id, now);

                if let Some(existing_id) = ledger
                    .reservation_by_key
                    .get(&(input.tenant_id, input.idempotency_key.clone()))
                    .copied()
                    && let Some(existing) = ledger.reservations.get(&existing_id)
                {
                    if existing.request_fingerprint != input.request_fingerprint {
                        return Err(BudgetLedgerError::conflict(
                            "IDEMPOTENCY_CONFLICT",
                            "idempotency_payload_mismatch",
                            "idempotency_key already used with a different reservation payload",
                        ));
                    }
                    return Ok((reserve_response_from_record(existing, true), false));
                }

                if ledger
                    .ledger_by_key
                    .contains_key(&(input.tenant_id, input.idempotency_key.clone()))
                {
                    return Err(BudgetLedgerError::conflict(
                        "IDEMPOTENCY_CONFLICT",
                        "idempotency_key_used_by_direct_ledger_entry",
                        "idempotency_key is already used by a direct ledger entry",
                    ));
                }

                let switches: Vec<BudgetKillSwitchRecord> = ledger
                    .kill_switches
                    .values()
                    .filter(|sw| {
                        sw.enabled
                            && (sw.tenant_id.is_none() || sw.tenant_id == Some(input.tenant_id))
                    })
                    .cloned()
                    .collect();
                if let Some((scope_level, sw)) = find_active_kill_switch(
                    &switches,
                    input.tenant_id,
                    &input.scope,
                    &input.context.provider,
                    &input.context.model,
                ) {
                    return Err(BudgetLedgerError::kill_switch_active(
                        scope_level,
                        format!(
                            "kill switch active at scope {} ({})",
                            scope_level, sw.reason
                        ),
                    ));
                }

                let buckets = ensure_memory_buckets(ledger, &specs, now);
                let (windows, effective_limits) = check_policies_and_build_limits(
                    &specs,
                    &buckets,
                    &ledger.policies,
                    input.reserved_tokens,
                    input.reserved_cost_microusd,
                    now,
                    caller.is_platform_admin,
                )?;

                let reservation_id = Uuid::new_v4();
                let expires_at = now + ChronoDuration::seconds(i64::from(input.lease_ttl_seconds));
                let record = BudgetReservationRecord {
                    id: reservation_id,
                    tenant_id: input.tenant_id,
                    idempotency_key: input.idempotency_key.clone(),
                    request_fingerprint: input.request_fingerprint.clone(),
                    created_by_subject: caller.subject_id.clone(),
                    created_by_principal_kind: caller.kind.as_str().to_string(),
                    agent_id: input.scope.agent_id.clone(),
                    session_id: input.scope.session_id.clone(),
                    run_id: input.scope.run_id.clone(),
                    source_service: input.context.source_service.clone(),
                    ontology_id: input.context.ontology_id.clone(),
                    workflow_id: input.context.workflow_id.clone(),
                    step_id: input.context.step_id.clone(),
                    actor_id: input.context.actor_id.clone(),
                    provider: input.context.provider.clone(),
                    model: input.context.model.clone(),
                    route: input.context.route.clone(),
                    estimate_input_tokens: input.input_tokens,
                    estimate_max_output_tokens: input.max_output_tokens,
                    reserved_tokens: input.reserved_tokens,
                    reserved_cost_microusd: input.reserved_cost_microusd,
                    lease_ttl_seconds: input.lease_ttl_seconds,
                    status: "reserved".to_string(),
                    retryable: false,
                    expires_at,
                    dispatched_at: None,
                    expired_at: None,
                    settled_at: None,
                    settled_outcome: None,
                    actual_input_tokens: None,
                    actual_output_tokens: None,
                    actual_total_tokens: None,
                    actual_cost_microusd: None,
                    released_tokens: None,
                    released_cost_microusd: None,
                    provider_request_id: None,
                    provider_request_id_bound: false,
                    error_code: None,
                    settlement_proof: None,
                    ledger_entry_id: None,
                    effective_limits: effective_limits.clone(),
                    created_at: now,
                    updated_at: now,
                };

                for spec in &specs {
                    let window = windows[&spec.bucket_key];
                    let bucket = ledger
                        .buckets
                        .get_mut(&spec.bucket_key)
                        .expect("memory bucket ensured");
                    bucket.reserved_tokens += input.reserved_tokens;
                    bucket.reserved_cost_microusd += input.reserved_cost_microusd;
                    bucket.rate_window_started_at = window.started_at;
                    bucket.window_requests = window.requests + 1;
                    bucket.window_tokens = window.tokens + input.reserved_tokens;
                    bucket.updated_at = now;
                }

                let resp = reserve_response_from_record(&record, false);
                ledger.reservation_by_key.insert(
                    (input.tenant_id, input.idempotency_key.clone()),
                    reservation_id,
                );
                ledger.reservations.insert(reservation_id, record);
                Ok((resp, true))
            }
        }
    }

    async fn reserve_budget_pg(
        &self,
        pool: &PgPool,
        caller: &BudgetCaller,
        input: &ValidatedReserveInput,
        specs: &[BucketSpec],
    ) -> Result<(ReserveBudgetResponse, bool), BudgetLedgerError> {
        // Reap expired leases in an isolated non-blocking SKIP LOCKED tx BEFORE acquiring the
        // global bucket lock so denied requests can roll back without leaving bloated bucket rows.
        reap_expired_reservations_standalone_pg(pool, input.tenant_id).await?;

        let mut tx = pool.begin().await?;
        bind_tx_tenant_context_pg(&mut tx, input.tenant_id, false).await?;
        // Single-RTT acquisition of shared kill-switch locks, shared policy-fold locks, and
        // targeted per-`(tenant_id, idempotency_key)` serialization lock so simultaneous
        // duplicate retries serialize cleanly without locking `'global'` across unrelated callers.
        acquire_reserve_advisory_locks_pg(&mut tx, input.tenant_id, &input.idempotency_key).await?;

        if let Some(existing_row) = sqlx::query(
            "SELECT * FROM budget_reservations
             WHERE tenant_id = $1 AND idempotency_key = $2",
        )
        .bind(input.tenant_id)
        .bind(&input.idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        {
            let existing = reservation_row_to_record(&existing_row);
            if existing.request_fingerprint != input.request_fingerprint {
                return Err(BudgetLedgerError::conflict(
                    "IDEMPOTENCY_CONFLICT",
                    "idempotency_payload_mismatch",
                    "idempotency_key already used with a different reservation payload",
                ));
            }
            tx.commit().await?;
            return Ok((reserve_response_from_record(&existing, true), false));
        }

        if sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM budget_ledger_entries
             WHERE tenant_id = $1 AND idempotency_key = $2",
        )
        .bind(input.tenant_id)
        .bind(&input.idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        .is_some()
        {
            return Err(BudgetLedgerError::conflict(
                "IDEMPOTENCY_CONFLICT",
                "idempotency_key_used_by_direct_ledger_entry",
                "idempotency_key is already used by a direct ledger entry",
            ));
        }

        let switch_rows = sqlx::query(
            "SELECT switch_key, tenant_id, scope_rank, scope_level, scope_key,
                    provider_filter, model_filter, enabled, reason, updated_by,
                    created_at, updated_at
             FROM budget_kill_switches
             WHERE enabled = TRUE
               AND ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1)",
        )
        .bind(input.tenant_id)
        .fetch_all(&mut *tx)
        .await?;
        let switches: Vec<BudgetKillSwitchRecord> =
            switch_rows.iter().map(kill_switch_row_to_record).collect();
        if let Some((scope_level, sw)) = find_active_kill_switch(
            &switches,
            input.tenant_id,
            &input.scope,
            &input.context.provider,
            &input.context.model,
        ) {
            return Err(BudgetLedgerError::kill_switch_active(
                scope_level,
                format!(
                    "kill switch active at scope {} ({})",
                    scope_level, sw.reason
                ),
            ));
        }

        let policies = load_enabled_policies_pg(&mut tx, specs).await?;
        let (policied_specs, unpolicied_specs, buckets, now) =
            prepare_policy_aware_buckets_pg(&mut tx, input.tenant_id, specs, &policies, true)
                .await?;

        let (windows, effective_limits) = check_policies_and_build_limits(
            specs,
            &buckets,
            &policies,
            input.reserved_tokens,
            input.reserved_cost_microusd,
            now,
            caller.is_platform_admin,
        )?;

        let reservation_id = Uuid::new_v4();
        let expires_at = now + ChronoDuration::seconds(i64::from(input.lease_ttl_seconds));
        sqlx::query(
            "INSERT INTO budget_reservations (
                id, tenant_id, idempotency_key, request_fingerprint,
                created_by_subject, created_by_principal_kind,
                agent_id, session_id, run_id,
                source_service, ontology_id, workflow_id, step_id, actor_id,
                provider, model, route,
                estimate_input_tokens, estimate_max_output_tokens,
                reserved_tokens, reserved_cost_microusd, lease_ttl_seconds,
                status, retryable, expires_at, effective_limits, created_at, updated_at
             ) VALUES (
                $1, $2, $3, $4,
                $5, $6,
                $7, $8, $9,
                $10, $11, $12, $13, $14,
                $15, $16, $17,
                $18, $19,
                $20, $21, $22,
                'reserved', FALSE, $23, $24, $25, $25
             )",
        )
        .bind(reservation_id)
        .bind(input.tenant_id)
        .bind(&input.idempotency_key)
        .bind(&input.request_fingerprint)
        .bind(&caller.subject_id)
        .bind(caller.kind.as_str())
        .bind(&input.scope.agent_id)
        .bind(&input.scope.session_id)
        .bind(&input.scope.run_id)
        .bind(&input.context.source_service)
        .bind(&input.context.ontology_id)
        .bind(&input.context.workflow_id)
        .bind(&input.context.step_id)
        .bind(&input.context.actor_id)
        .bind(&input.context.provider)
        .bind(&input.context.model)
        .bind(&input.context.route)
        .bind(input.input_tokens)
        .bind(input.max_output_tokens)
        .bind(input.reserved_tokens)
        .bind(input.reserved_cost_microusd)
        .bind(input.lease_ttl_seconds)
        .bind(expires_at)
        .bind(&effective_limits)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let mut policied_updates = Vec::with_capacity(policied_specs.len());
        for spec in &policied_specs {
            let bucket = &buckets[&spec.bucket_key];
            let window = windows[&spec.bucket_key];
            policied_updates.push(PoliciedBucketUpdate {
                bucket_key: spec.bucket_key.clone(),
                reserved_tokens: bucket.reserved_tokens + input.reserved_tokens,
                settled_tokens: bucket.settled_tokens,
                reserved_cost_microusd: bucket.reserved_cost_microusd
                    + input.reserved_cost_microusd,
                settled_cost_microusd: bucket.settled_cost_microusd,
                rate_window_started_at: window.started_at,
                window_requests: window.requests + 1,
                window_tokens: window.tokens + input.reserved_tokens,
            });
        }
        batch_update_policied_buckets_pg(&mut tx, &policied_updates, now).await?;

        let stripe_idx = reservation_stripe_index(input.tenant_id, reservation_id);
        let stripe_windows: Vec<UnpoliciedStripeWindowDelta> = unpolicied_specs
            .iter()
            .map(|spec| UnpoliciedStripeWindowDelta {
                window_started_at: buckets[&spec.bucket_key].rate_window_started_at,
                window_requests: 1,
                window_tokens: input.reserved_tokens,
            })
            .collect();
        batch_upsert_unpolicied_stripes_pg(
            &mut tx,
            &unpolicied_specs,
            stripe_idx,
            input.reserved_tokens,
            0,
            input.reserved_cost_microusd,
            0,
            &stripe_windows,
            now,
        )
        .await?;

        tx.commit().await?;

        Ok((
            ReserveBudgetResponse {
                reservation_id,
                idempotency_key: input.idempotency_key.clone(),
                status: "reserved".to_string(),
                replayed: false,
                expires_at,
                reserved: BudgetReservedAmounts {
                    tokens: input.reserved_tokens,
                    cost_microusd: input.reserved_cost_microusd,
                },
                effective_limits,
            },
            true,
        ))
    }

    /// Read the persisted reservation without advancing leases or changing any holds.
    pub(crate) async fn get_budget_reservation(
        &self,
        auth_tenant_id: Uuid,
        reservation_id: Uuid,
    ) -> Result<BudgetReservationSnapshotResponse, BudgetLedgerError> {
        let snapshot = match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
                let row = sqlx::query(
                    "SELECT * FROM budget_reservations WHERE id = $1 AND tenant_id = $2",
                )
                .bind(reservation_id)
                .bind(auth_tenant_id)
                .fetch_optional(&mut *tx)
                .await?;
                tx.commit().await?;
                row.map(|row| {
                    BudgetReservationSnapshotResponse::from(&reservation_row_to_record(&row))
                })
            }
            StoreBackend::Memory(store) => store
                .read()
                .await
                .budget_ledger
                .reservations
                .get(&reservation_id)
                .filter(|record| record.tenant_id == auth_tenant_id)
                .map(BudgetReservationSnapshotResponse::from),
        };
        snapshot.ok_or_else(|| BudgetLedgerError::not_found("budget reservation not found"))
    }

    /// Pre-send dispatch fence (`POST /v1/budgets/reservations/{reservation_id}/dispatch`).
    /// Serializes against concurrent kill-switch updates, re-checks ALL 7 kill switches
    /// (`global`, `tenant`, `agent`, `session`, `run`, `provider`, `model`) before first
    /// dispatch, and idempotently marks `status = 'dispatched'` and `dispatched_at = now()`.
    pub(crate) async fn dispatch_budget_reservation(
        &self,
        caller: &BudgetCaller,
        reservation_id: Uuid,
        req: Option<&DispatchBudgetReservationRequest>,
    ) -> Result<DispatchBudgetReservationResponse, BudgetLedgerError> {
        let auth_tenant_id = caller.tenant_id;
        let provider_request_id = match req {
            Some(r) => normalize_optional_str(&r.provider_request_id, "provider_request_id")?,
            None => None,
        };

        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
                acquire_kill_switch_read_locks_pg(&mut tx, auth_tenant_id).await?;
                let Some(row) = sqlx::query(
                    "SELECT * FROM budget_reservations
                     WHERE id = $1 AND tenant_id = $2
                     FOR UPDATE",
                )
                .bind(reservation_id)
                .bind(auth_tenant_id)
                .fetch_optional(&mut *tx)
                .await?
                else {
                    return Err(BudgetLedgerError::not_found("budget reservation not found"));
                };
                // Evaluate real PG wall clock AFTER acquiring advisory + FOR UPDATE row locks
                // so lock waits past lease expiry can never grant dispatch using stale NOW().
                let wall_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(&mut *tx)
                    .await?;
                let record = reservation_row_to_record(&row);
                validate_dispatch_caller_authority(caller, &record)?;
                match record.status.as_str() {
                    "dispatched" => {
                        if record.expires_at <= wall_now {
                            sqlx::query(
                                "WITH wall AS MATERIALIZED (SELECT clock_timestamp() AS ts)
                                 UPDATE budget_reservations
                                 SET status = 'expired_held_unknown',
                                     expired_at = COALESCE(expired_at, wall.ts),
                                     retryable = FALSE,
                                     updated_at = wall.ts
                                 FROM wall
                                 WHERE budget_reservations.id = $1",
                            )
                            .bind(record.id)
                            .execute(&mut *tx)
                            .await?;
                            tx.commit().await?;
                            return Err(BudgetLedgerError::conflict(
                                "RESERVATION_EXPIRED",
                                "reservation_expired",
                                "dispatched budget reservation expired and is held conservatively as expired_held_unknown",
                            ));
                        }
                        let should_bind_pid = validate_provider_request_id_transition(
                            record.provider_request_id_bound,
                            record.provider_request_id.as_deref(),
                            provider_request_id.as_deref(),
                        )?;
                        let dispatched_at = if should_bind_pid {
                            let updated: Option<DateTime<Utc>> = sqlx::query_scalar(
                                "WITH wall AS MATERIALIZED (SELECT clock_timestamp() AS ts)
                                 UPDATE budget_reservations
                                 SET provider_request_id = $2,
                                     provider_request_id_bound = TRUE,
                                     updated_at = wall.ts
                                 FROM wall
                                 WHERE budget_reservations.id = $1
                                   AND budget_reservations.status = 'dispatched'
                                   AND budget_reservations.expires_at > wall.ts
                                   AND budget_reservations.provider_request_id_bound = FALSE
                                 RETURNING COALESCE(budget_reservations.dispatched_at, budget_reservations.updated_at)",
                            )
                            .bind(record.id)
                            .bind(&provider_request_id)
                            .fetch_optional(&mut *tx)
                            .await?;
                            let Some(ts) = updated else {
                                sqlx::query(
                                    "WITH wall AS MATERIALIZED (SELECT clock_timestamp() AS ts)
                                     UPDATE budget_reservations
                                     SET status = 'expired_held_unknown',
                                         expired_at = COALESCE(expired_at, wall.ts),
                                         retryable = FALSE,
                                         updated_at = wall.ts
                                     FROM wall
                                     WHERE budget_reservations.id = $1
                                       AND budget_reservations.status = 'dispatched'",
                                )
                                .bind(record.id)
                                .execute(&mut *tx)
                                .await?;
                                tx.commit().await?;
                                return Err(BudgetLedgerError::conflict(
                                    "RESERVATION_EXPIRED",
                                    "reservation_expired",
                                    "dispatched budget reservation expired and is held conservatively as expired_held_unknown",
                                ));
                            };
                            ts
                        } else {
                            record.dispatched_at.unwrap_or(record.updated_at)
                        };
                        tx.commit().await?;
                        Ok(DispatchBudgetReservationResponse {
                            reservation_id: record.id,
                            status: "dispatched".to_string(),
                            replayed: true,
                            dispatched_at,
                            expires_at: record.expires_at,
                            reserved: BudgetReservedAmounts {
                                tokens: record.reserved_tokens,
                                cost_microusd: record.reserved_cost_microusd,
                            },
                        })
                    }
                    "reserved" => {
                        if record.expires_at <= wall_now {
                            sqlx::query(
                                "WITH wall AS MATERIALIZED (SELECT clock_timestamp() AS ts)
                                 UPDATE budget_reservations
                                 SET status = 'expired_held_unknown',
                                     expired_at = COALESCE(expired_at, wall.ts),
                                     retryable = FALSE,
                                     updated_at = wall.ts
                                 FROM wall
                                 WHERE budget_reservations.id = $1",
                            )
                            .bind(record.id)
                            .execute(&mut *tx)
                            .await?;
                            tx.commit().await?;
                            return Err(BudgetLedgerError::conflict(
                                "RESERVATION_EXPIRED",
                                "reservation_expired",
                                "budget reservation expired before dispatch and is held conservatively as expired_held_unknown",
                            ));
                        }
                        let _ = validate_provider_request_id_transition(
                            record.provider_request_id_bound,
                            record.provider_request_id.as_deref(),
                            provider_request_id.as_deref(),
                        )?;

                        // Re-evaluate ALL 7 kill switches atomically before granting first dispatch!
                        let switch_rows = sqlx::query(
                            "SELECT switch_key, tenant_id, scope_rank, scope_level, scope_key,
                                    provider_filter, model_filter, enabled, reason, updated_by,
                                    created_at, updated_at
                             FROM budget_kill_switches
                             WHERE enabled = TRUE
                               AND ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1)",
                        )
                        .bind(auth_tenant_id)
                        .fetch_all(&mut *tx)
                        .await?;
                        let switches: Vec<BudgetKillSwitchRecord> =
                            switch_rows.iter().map(kill_switch_row_to_record).collect();
                        let scope = BudgetReservationScope {
                            agent_id: record.agent_id.clone(),
                            session_id: record.session_id.clone(),
                            run_id: record.run_id.clone(),
                        };
                        if let Some((scope_level, sw)) = find_active_kill_switch(
                            &switches,
                            auth_tenant_id,
                            &scope,
                            &record.provider,
                            &record.model,
                        ) {
                            return Err(BudgetLedgerError::kill_switch_active(
                                scope_level,
                                format!(
                                    "kill switch active at scope {} ({})",
                                    scope_level, sw.reason
                                ),
                            ));
                        }

                        // Guard the SQL status transition itself against live clock_timestamp()
                        // so dispatch can never commit past real database wall-clock expiry.
                        let dispatched_at_opt: Option<DateTime<Utc>> = sqlx::query_scalar(
                            "WITH wall AS MATERIALIZED (SELECT clock_timestamp() AS ts)
                             UPDATE budget_reservations
                             SET status = 'dispatched',
                                 dispatched_at = wall.ts,
                                 provider_request_id = CASE
                                     WHEN provider_request_id_bound THEN provider_request_id
                                     WHEN $2::text IS NOT NULL THEN $2::text
                                     ELSE provider_request_id
                                 END,
                                 provider_request_id_bound = CASE
                                     WHEN $2::text IS NOT NULL THEN TRUE
                                     ELSE provider_request_id_bound
                                 END,
                                 updated_at = wall.ts
                             FROM wall
                             WHERE budget_reservations.id = $1
                               AND budget_reservations.status = 'reserved'
                               AND budget_reservations.expires_at > wall.ts
                             RETURNING budget_reservations.dispatched_at",
                        )
                        .bind(record.id)
                        .bind(&provider_request_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                        let Some(dispatched_at) = dispatched_at_opt else {
                            sqlx::query(
                                "WITH wall AS MATERIALIZED (SELECT clock_timestamp() AS ts)
                                 UPDATE budget_reservations
                                 SET status = 'expired_held_unknown',
                                     expired_at = COALESCE(expired_at, wall.ts),
                                     retryable = FALSE,
                                     updated_at = wall.ts
                                 FROM wall
                                 WHERE budget_reservations.id = $1
                                   AND budget_reservations.status = 'reserved'",
                            )
                            .bind(record.id)
                            .execute(&mut *tx)
                            .await?;
                            tx.commit().await?;
                            return Err(BudgetLedgerError::conflict(
                                "RESERVATION_EXPIRED",
                                "reservation_expired",
                                "budget reservation expired before dispatch and is held conservatively as expired_held_unknown",
                            ));
                        };
                        tx.commit().await?;
                        Ok(DispatchBudgetReservationResponse {
                            reservation_id: record.id,
                            status: "dispatched".to_string(),
                            replayed: false,
                            dispatched_at,
                            expires_at: record.expires_at,
                            reserved: BudgetReservedAmounts {
                                tokens: record.reserved_tokens,
                                cost_microusd: record.reserved_cost_microusd,
                            },
                        })
                    }
                    other => {
                        tx.commit().await?;
                        Err(BudgetLedgerError::conflict(
                            "INVALID_RESERVATION_STATE",
                            "invalid_reservation_state",
                            format!("cannot dispatch reservation in status '{other}'"),
                        ))
                    }
                }
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                let switches: Vec<BudgetKillSwitchRecord> = guard
                    .budget_ledger
                    .kill_switches
                    .values()
                    .filter(|sw| {
                        sw.enabled
                            && (sw.tenant_id.is_none() || sw.tenant_id == Some(auth_tenant_id))
                    })
                    .cloned()
                    .collect();
                let Some(record) = guard.budget_ledger.reservations.get_mut(&reservation_id) else {
                    return Err(BudgetLedgerError::not_found("budget reservation not found"));
                };
                if record.tenant_id != auth_tenant_id {
                    return Err(BudgetLedgerError::not_found("budget reservation not found"));
                }
                validate_dispatch_caller_authority(caller, record)?;
                match record.status.as_str() {
                    "dispatched" => {
                        if record.expires_at <= now {
                            record.status = "expired_held_unknown".to_string();
                            record.expired_at.get_or_insert(now);
                            record.retryable = false;
                            record.updated_at = now;
                            return Err(BudgetLedgerError::conflict(
                                "RESERVATION_EXPIRED",
                                "reservation_expired",
                                "dispatched budget reservation expired and is held conservatively as expired_held_unknown",
                            ));
                        }
                        let should_bind_pid = validate_provider_request_id_transition(
                            record.provider_request_id_bound,
                            record.provider_request_id.as_deref(),
                            provider_request_id.as_deref(),
                        )?;
                        if should_bind_pid {
                            record.provider_request_id = provider_request_id;
                            record.provider_request_id_bound = true;
                            record.updated_at = now;
                        }
                        Ok(DispatchBudgetReservationResponse {
                            reservation_id: record.id,
                            status: "dispatched".to_string(),
                            replayed: true,
                            dispatched_at: record.dispatched_at.unwrap_or(record.updated_at),
                            expires_at: record.expires_at,
                            reserved: BudgetReservedAmounts {
                                tokens: record.reserved_tokens,
                                cost_microusd: record.reserved_cost_microusd,
                            },
                        })
                    }
                    "reserved" => {
                        if record.expires_at <= now {
                            record.status = "expired_held_unknown".to_string();
                            record.expired_at.get_or_insert(now);
                            record.retryable = false;
                            record.updated_at = now;
                            return Err(BudgetLedgerError::conflict(
                                "RESERVATION_EXPIRED",
                                "reservation_expired",
                                "budget reservation expired before dispatch and is held conservatively as expired_held_unknown",
                            ));
                        }
                        let should_bind_pid = validate_provider_request_id_transition(
                            record.provider_request_id_bound,
                            record.provider_request_id.as_deref(),
                            provider_request_id.as_deref(),
                        )?;
                        let scope = BudgetReservationScope {
                            agent_id: record.agent_id.clone(),
                            session_id: record.session_id.clone(),
                            run_id: record.run_id.clone(),
                        };
                        if let Some((scope_level, sw)) = find_active_kill_switch(
                            &switches,
                            auth_tenant_id,
                            &scope,
                            &record.provider,
                            &record.model,
                        ) {
                            return Err(BudgetLedgerError::kill_switch_active(
                                scope_level,
                                format!(
                                    "kill switch active at scope {} ({})",
                                    scope_level, sw.reason
                                ),
                            ));
                        }
                        record.status = "dispatched".to_string();
                        record.dispatched_at = Some(now);
                        if should_bind_pid {
                            record.provider_request_id = provider_request_id;
                            record.provider_request_id_bound = true;
                        }
                        record.updated_at = now;
                        Ok(DispatchBudgetReservationResponse {
                            reservation_id: record.id,
                            status: "dispatched".to_string(),
                            replayed: false,
                            dispatched_at: now,
                            expires_at: record.expires_at,
                            reserved: BudgetReservedAmounts {
                                tokens: record.reserved_tokens,
                                cost_microusd: record.reserved_cost_microusd,
                            },
                        })
                    }
                    other => Err(BudgetLedgerError::conflict(
                        "INVALID_RESERVATION_STATE",
                        "invalid_reservation_state",
                        format!("cannot dispatch reservation in status '{other}'"),
                    )),
                }
            }
        }
    }

    /// Reconciles a reservation (`reserved` / `dispatched` / `held_unknown` / `expired_held_unknown`)
    /// into either `held_unknown` (`outcome = "outcome_unknown"`, retaining 100% hold) or terminal
    /// `settled` (writing ONE immutable `ledger_entry_id` and atomically replacing the hold with exact actuals).
    pub(crate) async fn reconcile_budget_reservation(
        &self,
        caller: &BudgetCaller,
        reservation_id: Uuid,
        req: &ReconcileBudgetRequest,
    ) -> Result<ReconcileBudgetResponse, BudgetLedgerError> {
        let auth_tenant_id = caller.tenant_id;
        let ValidatedReconcileInput {
            outcome,
            actual,
            total_tokens: actual_total_tokens,
            provider_request_id,
            error_code,
            proof,
        } = validate_reconcile_request(req)?;

        match &self.store {
            StoreBackend::Postgres(pool) => {
                self.reconcile_budget_reservation_pg(
                    pool,
                    caller,
                    reservation_id,
                    outcome,
                    &actual,
                    actual_total_tokens,
                    provider_request_id,
                    error_code,
                    proof.as_ref(),
                )
                .await
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                let ledger = &mut guard.budget_ledger;
                reap_expired_reservations_conservative_memory(ledger, auth_tenant_id, now);

                let existing = ledger
                    .reservations
                    .get(&reservation_id)
                    .filter(|r| r.tenant_id == auth_tenant_id)
                    .cloned()
                    .ok_or_else(|| BudgetLedgerError::not_found("budget reservation not found"))?;

                if existing.status == "settled" {
                    ensure_reconcile_caller_authority(caller, &existing, outcome, true)?;
                    if settled_replay_matches(
                        &existing,
                        outcome,
                        &actual,
                        provider_request_id.as_deref(),
                    ) {
                        return Ok(reconcile_response_from_settled(&existing, true));
                    }
                    return Err(BudgetLedgerError::conflict(
                        "RECONCILE_CONFLICT",
                        "reconcile_payload_mismatch",
                        "reservation already settled with a different outcome, actual amounts, or provider_request_id",
                    ));
                }

                let effective_provider_request_id = existing
                    .provider_request_id
                    .as_deref()
                    .or(provider_request_id.as_deref());
                let effective_error_code = error_code.as_deref().or(existing.error_code.as_deref());
                validate_reconcile_authority_and_evidence(
                    caller,
                    &existing,
                    outcome,
                    &actual,
                    actual_total_tokens,
                    effective_provider_request_id,
                    effective_error_code,
                    proof.as_ref(),
                )?;
                let should_bind_pid = validate_provider_request_id_transition(
                    existing.provider_request_id_bound,
                    existing.provider_request_id.as_deref(),
                    provider_request_id.as_deref(),
                )?;

                if outcome == BudgetReconcileOutcome::OutcomeUnknown {
                    let next_status = if existing.status == "expired_held_unknown" {
                        "expired_held_unknown"
                    } else {
                        "held_unknown"
                    };
                    let replayed = existing.status == "held_unknown"
                        || (existing.status == "expired_held_unknown"
                            && existing.settled_outcome.as_deref() == Some("outcome_unknown"));
                    let rec = ledger
                        .reservations
                        .get_mut(&reservation_id)
                        .expect("reservation checked above");
                    rec.status = next_status.to_string();
                    rec.settled_outcome = Some("outcome_unknown".to_string());
                    rec.retryable = false;
                    if should_bind_pid {
                        rec.provider_request_id = provider_request_id;
                        rec.provider_request_id_bound = true;
                    }
                    if error_code.is_some() {
                        rec.error_code = error_code;
                    }
                    rec.updated_at = now;
                    return Ok(reconcile_response_held_unknown(rec, replayed));
                }

                if outcome == BudgetReconcileOutcome::Unsent && existing.status != "reserved" {
                    return Err(BudgetLedgerError::conflict(
                        "RECONCILE_CONFLICT",
                        "invalid_reconcile_transition",
                        format!(
                            "cannot reconcile reservation in status '{}' as 'unsent'",
                            existing.status
                        ),
                    ));
                }

                let scope = BudgetReservationScope {
                    agent_id: existing.agent_id.clone(),
                    session_id: existing.session_id.clone(),
                    run_id: existing.run_id.clone(),
                };
                let specs = ordered_bucket_specs(auth_tenant_id, &scope);
                let _ = ensure_memory_buckets(ledger, &specs, now);

                let released_tokens = (existing.reserved_tokens - actual_total_tokens).max(0);
                let released_cost =
                    (existing.reserved_cost_microusd - actual.actual_cost_microusd).max(0);

                // Validate arithmetic bounds across all 5 buckets before mutating any bucket.
                let mut computed_updates = Vec::with_capacity(specs.len());
                for spec in &specs {
                    let bucket = ledger
                        .buckets
                        .get(&spec.bucket_key)
                        .expect("bucket ensured");
                    let new_reserved_tokens =
                        (bucket.reserved_tokens - existing.reserved_tokens).max(0);
                    let new_reserved_cost =
                        (bucket.reserved_cost_microusd - existing.reserved_cost_microusd).max(0);
                    let new_settled_tokens = bucket
                        .settled_tokens
                        .checked_add(actual_total_tokens)
                        .filter(|v| v.checked_add(new_reserved_tokens).is_some())
                        .ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} settled token counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    let new_settled_cost = bucket
                        .settled_cost_microusd
                        .checked_add(actual.actual_cost_microusd)
                        .filter(|v| v.checked_add(new_reserved_cost).is_some())
                        .ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} settled cost counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    let (new_window_requests, new_window_tokens) = if existing.created_at
                        >= bucket.rate_window_started_at
                    {
                        if outcome.is_explicit_unbilled_release() {
                            (
                                (bucket.window_requests - 1).max(0),
                                (bucket.window_tokens - existing.reserved_tokens).max(0),
                            )
                        } else {
                            let adjusted = (i128::from(bucket.window_tokens)
                                - i128::from(existing.reserved_tokens)
                                + i128::from(actual_total_tokens))
                            .max(0);
                            let checked_window_tokens = i64::try_from(adjusted).map_err(|_| {
                                BudgetLedgerError::bad_request(
                                    "INVALID_REQUEST",
                                    "bucket_counter_overflow",
                                    format!(
                                        "{} window token counter would overflow",
                                        spec.level.as_str()
                                    ),
                                )
                            })?;
                            (bucket.window_requests, checked_window_tokens)
                        }
                    } else {
                        (bucket.window_requests, bucket.window_tokens)
                    };
                    computed_updates.push((
                        spec.bucket_key.clone(),
                        new_reserved_tokens,
                        new_reserved_cost,
                        new_settled_tokens,
                        new_settled_cost,
                        new_window_requests,
                        new_window_tokens,
                    ));
                }

                for (
                    bucket_key,
                    new_reserved_tokens,
                    new_reserved_cost,
                    new_settled_tokens,
                    new_settled_cost,
                    new_window_requests,
                    new_window_tokens,
                ) in computed_updates
                {
                    let bucket = ledger.buckets.get_mut(&bucket_key).expect("bucket ensured");
                    bucket.reserved_tokens = new_reserved_tokens;
                    bucket.reserved_cost_microusd = new_reserved_cost;
                    bucket.settled_tokens = new_settled_tokens;
                    bucket.settled_cost_microusd = new_settled_cost;
                    bucket.window_requests = new_window_requests;
                    bucket.window_tokens = new_window_tokens;
                    bucket.updated_at = now;
                }

                let ledger_entry_id = Uuid::new_v4();
                let proof_json = proof
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(|err| BudgetLedgerError::internal(err.to_string()))?;
                let entry = BudgetLedgerEntryRecord {
                    ledger_entry_id,
                    reservation_id: Some(existing.id),
                    idempotency_key: existing.idempotency_key.clone(),
                    tenant_id: existing.tenant_id,
                    scope,
                    context: BudgetReservationContext {
                        source_service: existing.source_service.clone(),
                        ontology_id: existing.ontology_id.clone(),
                        workflow_id: existing.workflow_id.clone(),
                        step_id: existing.step_id.clone(),
                        actor_id: existing.actor_id.clone(),
                        provider: existing.provider.clone(),
                        model: existing.model.clone(),
                        route: existing.route.clone(),
                    },
                    outcome: outcome.as_str().to_string(),
                    reserved: BudgetReservedAmounts {
                        tokens: existing.reserved_tokens,
                        cost_microusd: existing.reserved_cost_microusd,
                    },
                    settled: BudgetSettledAmounts {
                        input_tokens: actual.input_tokens,
                        output_tokens: actual.output_tokens,
                        total_tokens: actual_total_tokens,
                        actual_cost_microusd: actual.actual_cost_microusd,
                    },
                    released: BudgetReservedAmounts {
                        tokens: released_tokens,
                        cost_microusd: released_cost,
                    },
                    provider_request_id: existing
                        .provider_request_id
                        .clone()
                        .or_else(|| provider_request_id.clone()),
                    error_code: error_code.clone().or(existing.error_code.clone()),
                    created_at: now,
                };
                ledger.ledger_by_key.insert(
                    (existing.tenant_id, existing.idempotency_key.clone()),
                    ledger_entry_id,
                );
                ledger.ledger_entries.insert(ledger_entry_id, entry);

                let rec = ledger
                    .reservations
                    .get_mut(&reservation_id)
                    .expect("reservation exists");
                rec.status = "settled".to_string();
                rec.retryable = false;
                rec.settled_at = Some(now);
                rec.settled_outcome = Some(outcome.as_str().to_string());
                rec.actual_input_tokens = Some(actual.input_tokens);
                rec.actual_output_tokens = Some(actual.output_tokens);
                rec.actual_total_tokens = Some(actual_total_tokens);
                rec.actual_cost_microusd = Some(actual.actual_cost_microusd);
                rec.released_tokens = Some(released_tokens);
                rec.released_cost_microusd = Some(released_cost);
                if !rec.provider_request_id_bound && provider_request_id.is_some() {
                    rec.provider_request_id = provider_request_id;
                }
                rec.provider_request_id_bound = true;
                if error_code.is_some() {
                    rec.error_code = error_code;
                }
                if proof_json.is_some() {
                    rec.settlement_proof = proof_json;
                }
                rec.ledger_entry_id = Some(ledger_entry_id);
                rec.updated_at = now;
                Ok(reconcile_response_from_settled(rec, false))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn reconcile_budget_reservation_pg(
        &self,
        pool: &PgPool,
        caller: &BudgetCaller,
        reservation_id: Uuid,
        outcome: BudgetReconcileOutcome,
        actual: &BudgetActualUsage,
        actual_total_tokens: i64,
        provider_request_id: Option<String>,
        error_code: Option<String>,
        proof: Option<&BudgetSettlementProof>,
    ) -> Result<ReconcileBudgetResponse, BudgetLedgerError> {
        let auth_tenant_id = caller.tenant_id;
        let mut tx = pool.begin().await?;
        bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
        acquire_policy_read_locks_pg(&mut tx, auth_tenant_id).await?;

        // Step 1: Read immutable scope keys without locking budget_reservations so we strictly
        // obey the policied budget_buckets -> budget_reservations lock DAG.
        let Some(scope_row) = sqlx::query(
            "SELECT agent_id, session_id, run_id
             FROM budget_reservations
             WHERE id = $1 AND tenant_id = $2",
        )
        .bind(reservation_id)
        .bind(auth_tenant_id)
        .fetch_optional(&mut *tx)
        .await?
        else {
            return Err(BudgetLedgerError::not_found("budget reservation not found"));
        };
        let scope = BudgetReservationScope {
            agent_id: scope_row.get("agent_id"),
            session_id: scope_row.get("session_id"),
            run_id: scope_row.get("run_id"),
        };
        let specs = ordered_bucket_specs(auth_tenant_id, &scope);

        // Step 2: Lock ONLY policied buckets in strict canonical rank order (unpolicied buckets stay unlocked!).
        let policies = load_enabled_policies_pg(&mut tx, &specs).await?;
        let (policied_specs, unpolicied_specs, buckets, _) =
            prepare_policy_aware_buckets_pg(&mut tx, auth_tenant_id, &specs, &policies, false)
                .await?;

        // Step 3: Lock the reservation row itself.
        let Some(row) = sqlx::query(
            "SELECT * FROM budget_reservations
             WHERE id = $1 AND tenant_id = $2
             FOR UPDATE",
        )
        .bind(reservation_id)
        .bind(auth_tenant_id)
        .fetch_optional(&mut *tx)
        .await?
        else {
            return Err(BudgetLedgerError::not_found("budget reservation not found"));
        };
        // Evaluate real PG wall clock AFTER acquiring bucket + reservation locks.
        let now = pg_budget_clock_now(&mut tx).await?;
        let mut record = reservation_row_to_record(&row);

        // Step 4: Conservatively mark expired if past lease TTL without release.
        if matches!(record.status.as_str(), "reserved" | "dispatched") && record.expires_at <= now {
            sqlx::query(
                "UPDATE budget_reservations
                 SET status = 'expired_held_unknown',
                     expired_at = COALESCE(expired_at, $2),
                     retryable = FALSE,
                     updated_at = $2
                 WHERE id = $1",
            )
            .bind(record.id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            record.status = "expired_held_unknown".to_string();
            record.expired_at.get_or_insert(now);
            record.retryable = false;
            record.updated_at = now;
        }

        if record.status == "settled" {
            tx.commit().await?;
            ensure_reconcile_caller_authority(caller, &record, outcome, true)?;
            if settled_replay_matches(&record, outcome, actual, provider_request_id.as_deref()) {
                return Ok(reconcile_response_from_settled(&record, true));
            }
            return Err(BudgetLedgerError::conflict(
                "RECONCILE_CONFLICT",
                "reconcile_payload_mismatch",
                "reservation already settled with a different outcome, actual amounts, or provider_request_id",
            ));
        }

        let effective_provider_request_id = record
            .provider_request_id
            .as_deref()
            .or(provider_request_id.as_deref());
        let effective_error_code = error_code.as_deref().or(record.error_code.as_deref());
        if let Err(err) = validate_reconcile_authority_and_evidence(
            caller,
            &record,
            outcome,
            actual,
            actual_total_tokens,
            effective_provider_request_id,
            effective_error_code,
            proof,
        ) {
            // Commit any conservative expired_held_unknown transition before returning error.
            tx.commit().await?;
            return Err(err);
        }
        let _should_bind_pid = match validate_provider_request_id_transition(
            record.provider_request_id_bound,
            record.provider_request_id.as_deref(),
            provider_request_id.as_deref(),
        ) {
            Ok(bind) => bind,
            Err(err) => {
                tx.commit().await?;
                return Err(err);
            }
        };

        if outcome == BudgetReconcileOutcome::OutcomeUnknown {
            let next_status = if record.status == "expired_held_unknown" {
                "expired_held_unknown"
            } else {
                "held_unknown"
            };
            let replayed = record.status == "held_unknown"
                || (record.status == "expired_held_unknown"
                    && record.settled_outcome.as_deref() == Some("outcome_unknown"));
            sqlx::query(
                "UPDATE budget_reservations
                 SET status = $5,
                     settled_outcome = 'outcome_unknown',
                     retryable = FALSE,
                     provider_request_id = CASE
                         WHEN provider_request_id_bound THEN provider_request_id
                         WHEN $2::text IS NOT NULL THEN $2::text
                         ELSE provider_request_id
                     END,
                     provider_request_id_bound = CASE
                         WHEN $2::text IS NOT NULL THEN TRUE
                         ELSE provider_request_id_bound
                     END,
                     error_code = COALESCE($3, error_code),
                     updated_at = $4
                 WHERE id = $1",
            )
            .bind(record.id)
            .bind(&provider_request_id)
            .bind(&error_code)
            .bind(now)
            .bind(next_status)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            record.status = next_status.to_string();
            record.settled_outcome = Some("outcome_unknown".to_string());
            record.retryable = false;
            return Ok(reconcile_response_held_unknown(&record, replayed));
        }

        if outcome == BudgetReconcileOutcome::Unsent && record.status != "reserved" {
            // Commit any conservative expired_held_unknown transition so readback is accurate.
            tx.commit().await?;
            return Err(BudgetLedgerError::conflict(
                "RECONCILE_CONFLICT",
                "invalid_reconcile_transition",
                format!(
                    "cannot reconcile reservation in status '{}' as 'unsent'",
                    record.status
                ),
            ));
        }

        let released_tokens = (record.reserved_tokens - actual_total_tokens).max(0);
        let released_cost = (record.reserved_cost_microusd - actual.actual_cost_microusd).max(0);

        let mut policied_updates = Vec::with_capacity(policied_specs.len());
        for spec in &specs {
            let bucket = &buckets[&spec.bucket_key];
            let new_reserved_tokens = (bucket.reserved_tokens - record.reserved_tokens).max(0);
            let new_reserved_cost =
                (bucket.reserved_cost_microusd - record.reserved_cost_microusd).max(0);
            let new_settled_tokens = match bucket
                .settled_tokens
                .checked_add(actual_total_tokens)
                .filter(|v| v.checked_add(new_reserved_tokens).is_some())
            {
                Some(v) => v,
                None => {
                    tx.commit().await?;
                    return Err(BudgetLedgerError::bad_request(
                        "INVALID_REQUEST",
                        "bucket_counter_overflow",
                        format!(
                            "{} settled token counter would overflow",
                            spec.level.as_str()
                        ),
                    ));
                }
            };
            let new_settled_cost = match bucket
                .settled_cost_microusd
                .checked_add(actual.actual_cost_microusd)
                .filter(|v| v.checked_add(new_reserved_cost).is_some())
            {
                Some(v) => v,
                None => {
                    tx.commit().await?;
                    return Err(BudgetLedgerError::bad_request(
                        "INVALID_REQUEST",
                        "bucket_counter_overflow",
                        format!(
                            "{} settled cost counter would overflow",
                            spec.level.as_str()
                        ),
                    ));
                }
            };
            if policies
                .get(&spec.bucket_key)
                .is_some_and(|policy| policy.enabled)
            {
                let (new_window_requests, new_window_tokens) =
                    if record.created_at >= bucket.rate_window_started_at {
                        if outcome.is_explicit_unbilled_release() {
                            (
                                (bucket.window_requests - 1).max(0),
                                (bucket.window_tokens - record.reserved_tokens).max(0),
                            )
                        } else {
                            let adjusted = (i128::from(bucket.window_tokens)
                                - i128::from(record.reserved_tokens)
                                + i128::from(actual_total_tokens))
                            .max(0);
                            let checked_window_tokens = match i64::try_from(adjusted) {
                                Ok(v) => v,
                                Err(_) => {
                                    tx.commit().await?;
                                    return Err(BudgetLedgerError::bad_request(
                                        "INVALID_REQUEST",
                                        "bucket_counter_overflow",
                                        format!(
                                            "{} window token counter would overflow",
                                            spec.level.as_str()
                                        ),
                                    ));
                                }
                            };
                            (bucket.window_requests, checked_window_tokens)
                        }
                    } else {
                        (bucket.window_requests, bucket.window_tokens)
                    };
                policied_updates.push(PoliciedBucketUpdate {
                    bucket_key: spec.bucket_key.clone(),
                    reserved_tokens: new_reserved_tokens,
                    settled_tokens: new_settled_tokens,
                    reserved_cost_microusd: new_reserved_cost,
                    settled_cost_microusd: new_settled_cost,
                    rate_window_started_at: bucket.rate_window_started_at,
                    window_requests: new_window_requests,
                    window_tokens: new_window_tokens,
                });
            }
        }

        batch_update_policied_buckets_pg(&mut tx, &policied_updates, now).await?;

        let stripe_idx = reservation_stripe_index(record.tenant_id, record.id);
        let (active_req_delta, active_tok_delta) = if outcome.is_explicit_unbilled_release() {
            (-1, -record.reserved_tokens)
        } else {
            (0, actual_total_tokens - record.reserved_tokens)
        };
        let stripe_windows: Vec<UnpoliciedStripeWindowDelta> = unpolicied_specs
            .iter()
            .map(|spec| {
                let parent_win_start = buckets[&spec.bucket_key].rate_window_started_at;
                let in_active_window = now >= parent_win_start
                    && (now - parent_win_start).num_seconds() < BUDGET_RATE_WINDOW_SECONDS
                    && record.created_at >= parent_win_start;
                if in_active_window {
                    UnpoliciedStripeWindowDelta {
                        window_started_at: parent_win_start,
                        window_requests: active_req_delta,
                        window_tokens: active_tok_delta,
                    }
                } else {
                    UnpoliciedStripeWindowDelta {
                        window_started_at: DateTime::UNIX_EPOCH,
                        window_requests: 0,
                        window_tokens: 0,
                    }
                }
            })
            .collect();
        if let Err(err) = batch_upsert_unpolicied_stripes_pg(
            &mut tx,
            &unpolicied_specs,
            stripe_idx,
            -record.reserved_tokens,
            actual_total_tokens,
            -record.reserved_cost_microusd,
            actual.actual_cost_microusd,
            &stripe_windows,
            now,
        )
        .await
        {
            if err.reason == "bucket_counter_overflow" {
                tx.commit().await?;
            }
            return Err(err);
        }

        let ledger_entry_id = Uuid::new_v4();
        let final_provider_request_id = record
            .provider_request_id
            .clone()
            .or_else(|| provider_request_id.clone());
        let final_error_code = error_code.clone().or_else(|| record.error_code.clone());
        let proof_json = proof
            .map(serde_json::to_value)
            .transpose()
            .map_err(|err| BudgetLedgerError::internal(err.to_string()))?;

        sqlx::query(
            "INSERT INTO budget_ledger_entries (
                id, tenant_id, reservation_id, idempotency_key,
                agent_id, session_id, run_id,
                source_service, ontology_id, workflow_id, step_id, actor_id,
                provider, model, route, outcome,
                reserved_tokens, reserved_cost_microusd,
                input_tokens, output_tokens, total_tokens, actual_cost_microusd,
                released_tokens, released_cost_microusd,
                provider_request_id, error_code, created_at
             ) VALUES (
                $1, $2, $3, $4,
                $5, $6, $7,
                $8, $9, $10, $11, $12,
                $13, $14, $15, $16,
                $17, $18,
                $19, $20, $21, $22,
                $23, $24,
                $25, $26, $27
             )",
        )
        .bind(ledger_entry_id)
        .bind(record.tenant_id)
        .bind(record.id)
        .bind(&record.idempotency_key)
        .bind(&record.agent_id)
        .bind(&record.session_id)
        .bind(&record.run_id)
        .bind(&record.source_service)
        .bind(&record.ontology_id)
        .bind(&record.workflow_id)
        .bind(&record.step_id)
        .bind(&record.actor_id)
        .bind(&record.provider)
        .bind(&record.model)
        .bind(&record.route)
        .bind(outcome.as_str())
        .bind(record.reserved_tokens)
        .bind(record.reserved_cost_microusd)
        .bind(actual.input_tokens)
        .bind(actual.output_tokens)
        .bind(actual_total_tokens)
        .bind(actual.actual_cost_microusd)
        .bind(released_tokens)
        .bind(released_cost)
        .bind(&final_provider_request_id)
        .bind(&final_error_code)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE budget_reservations
             SET status = 'settled',
                 retryable = FALSE,
                 settled_at = $2,
                 settled_outcome = $3,
                 actual_input_tokens = $4,
                 actual_output_tokens = $5,
                 actual_total_tokens = $6,
                 actual_cost_microusd = $7,
                 released_tokens = $8,
                 released_cost_microusd = $9,
                 provider_request_id = CASE
                     WHEN provider_request_id_bound THEN provider_request_id
                     ELSE $10
                 END,
                 provider_request_id_bound = TRUE,
                 error_code = $11,
                 settlement_proof = COALESCE($12, settlement_proof),
                 ledger_entry_id = $13,
                 updated_at = $2
             WHERE id = $1",
        )
        .bind(record.id)
        .bind(now)
        .bind(outcome.as_str())
        .bind(actual.input_tokens)
        .bind(actual.output_tokens)
        .bind(actual_total_tokens)
        .bind(actual.actual_cost_microusd)
        .bind(released_tokens)
        .bind(released_cost)
        .bind(&final_provider_request_id)
        .bind(&final_error_code)
        .bind(&proof_json)
        .bind(ledger_entry_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(ReconcileBudgetResponse {
            ledger_entry_id: Some(ledger_entry_id),
            reservation_id: record.id,
            status: "settled".to_string(),
            outcome: outcome.as_str().to_string(),
            replayed: false,
            retryable: false,
            settled: BudgetSettledAmounts {
                input_tokens: actual.input_tokens,
                output_tokens: actual.output_tokens,
                total_tokens: actual_total_tokens,
                actual_cost_microusd: actual.actual_cost_microusd,
            },
            released: BudgetReservedAmounts {
                tokens: released_tokens,
                cost_microusd: released_cost,
            },
            held: BudgetReservedAmounts::default(),
        })
    }

    pub(crate) async fn upsert_budget_policy(
        &self,
        caller: &BudgetCaller,
        req: &UpsertBudgetPolicyRequest,
    ) -> Result<BudgetPolicyRecord, BudgetLedgerError> {
        let spec = build_policy_spec(caller.tenant_id, req)?;
        if spec.level == BudgetScopeLevel::Global && !caller.is_platform_admin {
            return Err(BudgetLedgerError::forbidden(
                "PLATFORM_ADMIN_REQUIRED",
                "platform_admin_required",
                "global budget policies require explicit platform admin authority",
            ));
        }
        let updated_by = caller.subject_id.as_str();
        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(
                    &mut tx,
                    caller.tenant_id,
                    spec.level == BudgetScopeLevel::Global && caller.is_platform_admin,
                )
                .await?;
                acquire_policy_write_lock_pg(&mut tx, spec.tenant_id).await?;
                let now = pg_budget_clock_now(&mut tx).await?;
                fold_bucket_stripes_into_parent_pg(&mut tx, &spec, now).await?;

                let row = sqlx::query(
                    "INSERT INTO budget_policies (
                        bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                        max_tokens, max_cost_microusd, max_rpm, max_tpm,
                        enabled, updated_by, created_at, updated_at
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12)
                     ON CONFLICT (bucket_key) DO UPDATE SET
                        max_tokens = EXCLUDED.max_tokens,
                        max_cost_microusd = EXCLUDED.max_cost_microusd,
                        max_rpm = EXCLUDED.max_rpm,
                        max_tpm = EXCLUDED.max_tpm,
                        enabled = EXCLUDED.enabled,
                        updated_by = EXCLUDED.updated_by,
                        updated_at = EXCLUDED.updated_at
                     RETURNING bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                               max_tokens, max_cost_microusd, max_rpm, max_tpm,
                               enabled, updated_by, created_at, updated_at",
                )
                .bind(&spec.bucket_key)
                .bind(spec.tenant_id)
                .bind(spec.rank)
                .bind(spec.level.as_str())
                .bind(&spec.scope_key)
                .bind(req.max_tokens)
                .bind(req.max_cost_microusd)
                .bind(req.max_rpm)
                .bind(req.max_tpm)
                .bind(req.enabled)
                .bind(updated_by)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(policy_row_to_record(&row))
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                let ledger = &mut guard.budget_ledger;
                let _ = ensure_memory_buckets(ledger, std::slice::from_ref(&spec), now);
                let created_at = ledger
                    .policies
                    .get(&spec.bucket_key)
                    .map(|p| p.created_at)
                    .unwrap_or(now);
                let record = BudgetPolicyRecord {
                    bucket_key: spec.bucket_key.clone(),
                    tenant_id: spec.tenant_id,
                    scope_rank: spec.rank,
                    scope_level: spec.level.as_str().to_string(),
                    scope_key: spec.scope_key.clone(),
                    max_tokens: req.max_tokens,
                    max_cost_microusd: req.max_cost_microusd,
                    max_rpm: req.max_rpm,
                    max_tpm: req.max_tpm,
                    enabled: req.enabled,
                    updated_by: updated_by.to_string(),
                    created_at,
                    updated_at: now,
                };
                ledger
                    .policies
                    .insert(spec.bucket_key.clone(), record.clone());
                Ok(record)
            }
        }
    }

    pub(crate) async fn list_budget_policies(
        &self,
        auth_tenant_id: Uuid,
        query: &BudgetPolicyListQuery,
    ) -> Result<Vec<BudgetPolicyRecord>, BudgetLedgerError> {
        let scope_level_filter = query
            .scope_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|raw| {
                BudgetScopeLevel::parse(raw)
                    .map(BudgetScopeLevel::as_str)
                    .ok_or_else(|| {
                        BudgetLedgerError::bad_request(
                            "INVALID_REQUEST",
                            "invalid_scope_level",
                            "scope_level filter must be one of global, tenant, agent, session, run",
                        )
                    })
            })
            .transpose()?;
        let scope_key_filter = query
            .scope_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
                let rows = sqlx::query(
                    "SELECT bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                            max_tokens, max_cost_microusd, max_rpm, max_tpm,
                            enabled, updated_by, created_at, updated_at
                     FROM budget_policies
                     WHERE ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1)
                       AND ($2::text IS NULL OR scope_level = $2)
                       AND ($3::text IS NULL OR scope_key = $3)
                     ORDER BY scope_rank ASC, bucket_key ASC",
                )
                .bind(auth_tenant_id)
                .bind(scope_level_filter)
                .bind(scope_key_filter)
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(rows.iter().map(policy_row_to_record).collect())
            }
            StoreBackend::Memory(store) => {
                let guard = store.read().await;
                let mut items: Vec<BudgetPolicyRecord> = guard
                    .budget_ledger
                    .policies
                    .values()
                    .filter(|p| {
                        (p.scope_level == "global" && p.tenant_id.is_none())
                            || p.tenant_id == Some(auth_tenant_id)
                    })
                    .filter(|p| scope_level_filter.is_none_or(|level| p.scope_level == level))
                    .filter(|p| scope_key_filter.is_none_or(|key| p.scope_key == key))
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    a.scope_rank
                        .cmp(&b.scope_rank)
                        .then_with(|| a.bucket_key.cmp(&b.bucket_key))
                });
                Ok(items)
            }
        }
    }

    pub(crate) async fn upsert_budget_kill_switch(
        &self,
        caller: &BudgetCaller,
        req: &UpsertBudgetKillSwitchRequest,
    ) -> Result<BudgetKillSwitchRecord, BudgetLedgerError> {
        let validated = validate_kill_switch_request(caller.tenant_id, req)?;
        if validated.scope_level == "global" && !caller.is_platform_admin {
            return Err(BudgetLedgerError::forbidden(
                "PLATFORM_ADMIN_REQUIRED",
                "platform_admin_required",
                "global budget kill switches require explicit platform admin authority",
            ));
        }
        let updated_by = caller.subject_id.as_str();
        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(
                    &mut tx,
                    caller.tenant_id,
                    validated.scope_level == "global" && caller.is_platform_admin,
                )
                .await?;
                acquire_kill_switch_write_lock_pg(&mut tx, validated.tenant_id).await?;
                let now: DateTime<Utc> = sqlx::query_scalar("SELECT NOW()")
                    .fetch_one(&mut *tx)
                    .await?;
                let row = sqlx::query(
                    "INSERT INTO budget_kill_switches (
                        switch_key, tenant_id, scope_rank, scope_level, scope_key,
                        provider_filter, model_filter, enabled, reason, updated_by,
                        created_at, updated_at
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)
                     ON CONFLICT (switch_key) DO UPDATE SET
                        enabled = EXCLUDED.enabled,
                        reason = EXCLUDED.reason,
                        updated_by = EXCLUDED.updated_by,
                        updated_at = EXCLUDED.updated_at
                     RETURNING switch_key, tenant_id, scope_rank, scope_level, scope_key,
                               provider_filter, model_filter, enabled, reason, updated_by,
                               created_at, updated_at",
                )
                .bind(&validated.switch_key)
                .bind(validated.tenant_id)
                .bind(validated.scope_rank)
                .bind(&validated.scope_level)
                .bind(&validated.scope_key)
                .bind(&validated.provider)
                .bind(&validated.model)
                .bind(validated.enabled)
                .bind(&validated.reason)
                .bind(updated_by)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(kill_switch_row_to_record(&row))
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                let created_at = guard
                    .budget_ledger
                    .kill_switches
                    .get(&validated.switch_key)
                    .map(|k| k.created_at)
                    .unwrap_or(now);
                let record = BudgetKillSwitchRecord {
                    switch_key: validated.switch_key.clone(),
                    tenant_id: validated.tenant_id,
                    scope_rank: validated.scope_rank,
                    scope_level: validated.scope_level,
                    scope_key: validated.scope_key,
                    provider: validated.provider,
                    model: validated.model,
                    enabled: validated.enabled,
                    reason: validated.reason,
                    updated_by: updated_by.to_string(),
                    created_at,
                    updated_at: now,
                };
                guard
                    .budget_ledger
                    .kill_switches
                    .insert(record.switch_key.clone(), record.clone());
                Ok(record)
            }
        }
    }

    pub(crate) async fn list_budget_kill_switches(
        &self,
        auth_tenant_id: Uuid,
        query: &BudgetKillSwitchListQuery,
    ) -> Result<Vec<BudgetKillSwitchRecord>, BudgetLedgerError> {
        let scope_level_filter = query
            .scope_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|raw| {
                KillSwitchScopeLevel::parse(raw)
                    .map(KillSwitchScopeLevel::as_str)
                    .ok_or_else(|| {
                        BudgetLedgerError::bad_request(
                            "INVALID_REQUEST",
                            "invalid_scope_level",
                            "scope_level filter must be one of global, tenant, agent, session, run, provider, model",
                        )
                    })
            })
            .transpose()?;

        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
                let rows = sqlx::query(
                    "SELECT switch_key, tenant_id, scope_rank, scope_level, scope_key,
                            provider_filter, model_filter, enabled, reason, updated_by,
                            created_at, updated_at
                     FROM budget_kill_switches
                     WHERE ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1)
                       AND ($2::text IS NULL OR scope_level = $2)
                       AND ($3::bool IS NULL OR enabled = $3)
                     ORDER BY scope_rank ASC, switch_key ASC",
                )
                .bind(auth_tenant_id)
                .bind(scope_level_filter)
                .bind(query.enabled)
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(rows.iter().map(kill_switch_row_to_record).collect())
            }
            StoreBackend::Memory(store) => {
                let guard = store.read().await;
                let mut items: Vec<BudgetKillSwitchRecord> = guard
                    .budget_ledger
                    .kill_switches
                    .values()
                    .filter(|sw| {
                        (sw.scope_level == "global" && sw.tenant_id.is_none())
                            || sw.tenant_id == Some(auth_tenant_id)
                    })
                    .filter(|sw| scope_level_filter.is_none_or(|level| sw.scope_level == level))
                    .filter(|sw| query.enabled.is_none_or(|enabled| sw.enabled == enabled))
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    a.scope_rank
                        .cmp(&b.scope_rank)
                        .then_with(|| a.switch_key.cmp(&b.switch_key))
                });
                Ok(items)
            }
        }
    }

    pub(crate) async fn get_budget_ledger(
        &self,
        auth_tenant_id: Uuid,
        query: &BudgetLedgerListQuery,
    ) -> Result<BudgetLedgerResponse, BudgetLedgerError> {
        let limit = query.limit.unwrap_or(100).clamp(1, 500);
        let offset = query.offset.unwrap_or(0).max(0);
        let reservation_id = query.reservation_id;
        let source_service = query
            .source_service
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let agent_id = query
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let session_id = query
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let run_id = query
            .run_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let provider = query
            .provider
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let model = query
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let outcome = query
            .outcome
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
                let now: DateTime<Utc> = sqlx::query_scalar("SELECT NOW()")
                    .fetch_one(&mut *tx)
                    .await?;
                reap_expired_reservations_conservative_pg(&mut tx, auth_tenant_id, now).await?;

                let entry_rows = sqlx::query(
                    "SELECT * FROM budget_ledger_entries
                     WHERE tenant_id = $1
                       AND ($2::text IS NULL OR source_service = $2)
                       AND ($3::text IS NULL OR agent_id = $3)
                       AND ($4::text IS NULL OR session_id = $4)
                       AND ($5::text IS NULL OR run_id = $5)
                       AND ($6::text IS NULL OR provider = $6)
                       AND ($7::text IS NULL OR model = $7)
                       AND ($8::text IS NULL OR outcome = $8)
                       AND ($9::uuid IS NULL OR reservation_id = $9)
                     ORDER BY created_at DESC, id DESC
                     LIMIT $10 OFFSET $11",
                )
                .bind(auth_tenant_id)
                .bind(source_service)
                .bind(agent_id)
                .bind(session_id)
                .bind(run_id)
                .bind(provider)
                .bind(model)
                .bind(outcome)
                .bind(reservation_id)
                .bind(limit)
                .bind(offset)
                .fetch_all(&mut *tx)
                .await?;

                let reservation_rows = sqlx::query(
                    "SELECT * FROM budget_reservations
                     WHERE tenant_id = $1
                       AND ($2::text IS NULL OR source_service = $2)
                       AND ($3::text IS NULL OR agent_id = $3)
                       AND ($4::text IS NULL OR session_id = $4)
                       AND ($5::text IS NULL OR run_id = $5)
                       AND ($6::text IS NULL OR provider = $6)
                       AND ($7::text IS NULL OR model = $7)
                       AND ($8::uuid IS NULL OR id = $8)
                     ORDER BY created_at DESC, id DESC
                     LIMIT $9 OFFSET $10",
                )
                .bind(auth_tenant_id)
                .bind(source_service)
                .bind(agent_id)
                .bind(session_id)
                .bind(run_id)
                .bind(provider)
                .bind(model)
                .bind(reservation_id)
                .bind(limit)
                .bind(offset)
                .fetch_all(&mut *tx)
                .await?;

                tx.commit().await?;

                Ok(BudgetLedgerResponse {
                    tenant_id: auth_tenant_id,
                    entries: entry_rows.iter().map(ledger_row_to_record).collect(),
                    reservations: reservation_rows
                        .iter()
                        .map(reservation_row_to_record)
                        .map(BudgetReservationView::from)
                        .collect(),
                })
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                reap_expired_reservations_conservative_memory(
                    &mut guard.budget_ledger,
                    auth_tenant_id,
                    now,
                );
                let offset_usize = usize::try_from(offset).unwrap_or(usize::MAX);
                let mut entries: Vec<BudgetLedgerEntryRecord> = guard
                    .budget_ledger
                    .ledger_entries
                    .values()
                    .filter(|e| e.tenant_id == auth_tenant_id)
                    .filter(|e| {
                        source_service.is_none_or(|s| e.context.source_service == s)
                            && agent_id.is_none_or(|a| e.scope.agent_id.as_deref() == Some(a))
                            && session_id.is_none_or(|s| e.scope.session_id.as_deref() == Some(s))
                            && run_id.is_none_or(|r| e.scope.run_id.as_deref() == Some(r))
                            && provider.is_none_or(|p| e.context.provider == p)
                            && model.is_none_or(|m| e.context.model == m)
                            && outcome.is_none_or(|o| e.outcome == o)
                            && reservation_id.is_none_or(|rid| e.reservation_id == Some(rid))
                    })
                    .cloned()
                    .collect();
                entries.sort_by_key(|entry| {
                    std::cmp::Reverse((entry.created_at, entry.ledger_entry_id))
                });
                let entries: Vec<BudgetLedgerEntryRecord> = entries
                    .into_iter()
                    .skip(offset_usize)
                    .take(limit as usize)
                    .collect();

                let mut reservations: Vec<BudgetReservationView> = guard
                    .budget_ledger
                    .reservations
                    .values()
                    .filter(|r| r.tenant_id == auth_tenant_id)
                    .filter(|r| {
                        source_service.is_none_or(|s| r.source_service == s)
                            && agent_id.is_none_or(|a| r.agent_id.as_deref() == Some(a))
                            && session_id.is_none_or(|s| r.session_id.as_deref() == Some(s))
                            && run_id.is_none_or(|r_id| r.run_id.as_deref() == Some(r_id))
                            && provider.is_none_or(|p| r.provider == p)
                            && model.is_none_or(|m| r.model == m)
                            && reservation_id.is_none_or(|rid| r.id == rid)
                    })
                    .cloned()
                    .map(BudgetReservationView::from)
                    .collect();
                reservations
                    .sort_by_key(|res| std::cmp::Reverse((res.created_at, res.reservation_id)));
                let reservations: Vec<BudgetReservationView> = reservations
                    .into_iter()
                    .skip(offset_usize)
                    .take(limit as usize)
                    .collect();

                Ok(BudgetLedgerResponse {
                    tenant_id: auth_tenant_id,
                    entries,
                    reservations,
                })
            }
        }
    }

    pub(crate) async fn get_budget_summary(
        &self,
        auth_tenant_id: Uuid,
        include_global_metrics: bool,
        query: &BudgetSummaryQuery,
    ) -> Result<BudgetSummaryResponse, BudgetLedgerError> {
        let agent_filter = query
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let session_filter = query
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let run_filter = query
            .run_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let (now, buckets, policies, active_switches, reservations, ledger_entry_count) =
            match &self.store {
                StoreBackend::Postgres(pool) => {
                    let mut tx = pool.begin().await?;
                    bind_tx_tenant_context_pg(&mut tx, auth_tenant_id, false).await?;
                    let now = pg_budget_clock_now(&mut tx).await?;
                    reap_expired_reservations_conservative_pg(&mut tx, auth_tenant_id, now).await?;

                    let bucket_rows = sqlx::query(
                        "SELECT b.bucket_key, b.tenant_id, b.scope_rank, b.scope_level, b.scope_key,
                                LEAST(GREATEST(b.reserved_tokens::numeric + COALESCE(s.reserved_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_tokens,
                                LEAST(GREATEST(b.settled_tokens::numeric + COALESCE(s.settled_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_tokens,
                                LEAST(GREATEST(b.reserved_cost_microusd::numeric + COALESCE(s.reserved_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_cost_microusd,
                                LEAST(GREATEST(b.settled_cost_microusd::numeric + COALESCE(s.settled_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_cost_microusd,
                                b.rate_window_started_at,
                                LEAST(GREATEST(b.window_requests::numeric + COALESCE(s.active_window_requests, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_requests,
                                LEAST(GREATEST(b.window_tokens::numeric + COALESCE(s.active_window_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_tokens,
                                b.created_at,
                                GREATEST(b.updated_at, COALESCE(s.updated_at, b.updated_at)) AS updated_at
                         FROM budget_buckets b
                         LEFT JOIN LATERAL (
                             SELECT SUM(s.reserved_tokens) AS reserved_tokens,
                                    SUM(s.settled_tokens) AS settled_tokens,
                                    SUM(s.reserved_cost_microusd) AS reserved_cost_microusd,
                                    SUM(s.settled_cost_microusd) AS settled_cost_microusd,
                                    SUM(s.window_requests) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_requests,
                                    SUM(s.window_tokens) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_tokens,
                                    MAX(s.updated_at) AS updated_at
                             FROM budget_bucket_stripes s
                             WHERE s.bucket_key = b.bucket_key
                         ) s ON TRUE
                         WHERE (b.scope_level = 'global' AND b.tenant_id IS NULL) OR b.tenant_id = $1
                         ORDER BY b.scope_rank ASC, b.bucket_key ASC",
                    )
                    .bind(auth_tenant_id)
                    .fetch_all(&mut *tx)
                    .await?;

                    let policy_rows = sqlx::query(
                        "SELECT bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                                max_tokens, max_cost_microusd, max_rpm, max_tpm,
                                enabled, updated_by, created_at, updated_at
                         FROM budget_policies
                         WHERE (scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1",
                    )
                    .bind(auth_tenant_id)
                    .fetch_all(&mut *tx)
                    .await?;

                    let switch_rows = sqlx::query(
                        "SELECT switch_key, tenant_id, scope_rank, scope_level, scope_key,
                                provider_filter, model_filter, enabled, reason, updated_by,
                                created_at, updated_at
                         FROM budget_kill_switches
                         WHERE enabled = TRUE
                           AND ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1)
                         ORDER BY scope_rank ASC, switch_key ASC",
                    )
                    .bind(auth_tenant_id)
                    .fetch_all(&mut *tx)
                    .await?;

                    let reservation_rows = sqlx::query(
                        "SELECT * FROM budget_reservations
                         WHERE tenant_id = $1
                           AND ($2::text IS NULL OR agent_id = $2)
                           AND ($3::text IS NULL OR session_id = $3)
                           AND ($4::text IS NULL OR run_id = $4)
                         ORDER BY created_at DESC
                         LIMIT 200",
                    )
                    .bind(auth_tenant_id)
                    .bind(agent_filter)
                    .bind(session_filter)
                    .bind(run_filter)
                    .fetch_all(&mut *tx)
                    .await?;

                    let entry_count: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM budget_ledger_entries
                         WHERE tenant_id = $1
                           AND ($2::text IS NULL OR agent_id = $2)
                           AND ($3::text IS NULL OR session_id = $3)
                           AND ($4::text IS NULL OR run_id = $4)",
                    )
                    .bind(auth_tenant_id)
                    .bind(agent_filter)
                    .bind(session_filter)
                    .bind(run_filter)
                    .fetch_one(&mut *tx)
                    .await?;

                    tx.commit().await?;

                    let buckets: Vec<BudgetBucketRecord> =
                        bucket_rows.iter().map(bucket_row_to_record).collect();
                    let policies: HashMap<String, BudgetPolicyRecord> = policy_rows
                        .iter()
                        .map(policy_row_to_record)
                        .map(|p| (p.bucket_key.clone(), p))
                        .collect();
                    let active_switches: Vec<BudgetKillSwitchRecord> =
                        switch_rows.iter().map(kill_switch_row_to_record).collect();
                    let reservations: Vec<BudgetReservationView> = reservation_rows
                        .iter()
                        .map(reservation_row_to_record)
                        .map(BudgetReservationView::from)
                        .collect();
                    (
                        now,
                        buckets,
                        policies,
                        active_switches,
                        reservations,
                        entry_count as usize,
                    )
                }
                StoreBackend::Memory(store) => {
                    let mut guard = store.write().await;
                    let now = Utc::now();
                    reap_expired_reservations_conservative_memory(
                        &mut guard.budget_ledger,
                        auth_tenant_id,
                        now,
                    );
                    let mut buckets: Vec<BudgetBucketRecord> = guard
                        .budget_ledger
                        .buckets
                        .values()
                        .filter(|b| {
                            (b.scope_level == "global" && b.tenant_id.is_none())
                                || b.tenant_id == Some(auth_tenant_id)
                        })
                        .cloned()
                        .collect();
                    buckets.sort_by(|a, b| {
                        a.scope_rank
                            .cmp(&b.scope_rank)
                            .then_with(|| a.bucket_key.cmp(&b.bucket_key))
                    });
                    let policies: HashMap<String, BudgetPolicyRecord> = guard
                        .budget_ledger
                        .policies
                        .values()
                        .filter(|p| {
                            (p.scope_level == "global" && p.tenant_id.is_none())
                                || p.tenant_id == Some(auth_tenant_id)
                        })
                        .cloned()
                        .map(|p| (p.bucket_key.clone(), p))
                        .collect();
                    let mut active_switches: Vec<BudgetKillSwitchRecord> = guard
                        .budget_ledger
                        .kill_switches
                        .values()
                        .filter(|sw| {
                            sw.enabled
                                && ((sw.scope_level == "global" && sw.tenant_id.is_none())
                                    || sw.tenant_id == Some(auth_tenant_id))
                        })
                        .cloned()
                        .collect();
                    active_switches.sort_by(|a, b| {
                        a.scope_rank
                            .cmp(&b.scope_rank)
                            .then_with(|| a.switch_key.cmp(&b.switch_key))
                    });
                    let mut reservations: Vec<BudgetReservationView> = guard
                        .budget_ledger
                        .reservations
                        .values()
                        .filter(|r| r.tenant_id == auth_tenant_id)
                        .filter(|r| {
                            agent_filter.is_none_or(|a| r.agent_id.as_deref() == Some(a))
                                && session_filter.is_none_or(|s| r.session_id.as_deref() == Some(s))
                                && run_filter.is_none_or(|id| r.run_id.as_deref() == Some(id))
                        })
                        .cloned()
                        .map(BudgetReservationView::from)
                        .collect();
                    reservations.sort_by_key(|res| std::cmp::Reverse(res.created_at));
                    reservations.truncate(200);
                    let entry_count = guard
                        .budget_ledger
                        .ledger_entries
                        .values()
                        .filter(|e| e.tenant_id == auth_tenant_id)
                        .filter(|e| {
                            agent_filter.is_none_or(|a| e.scope.agent_id.as_deref() == Some(a))
                                && session_filter
                                    .is_none_or(|s| e.scope.session_id.as_deref() == Some(s))
                                && run_filter.is_none_or(|id| e.scope.run_id.as_deref() == Some(id))
                        })
                        .count();
                    (
                        now,
                        buckets,
                        policies,
                        active_switches,
                        reservations,
                        entry_count,
                    )
                }
            };

        let mut bucket_summaries = Vec::new();
        let tenant_bucket_key = format!("tenant:{auth_tenant_id}");
        let mut tenant_reserved_held = BudgetReservedAmounts::default();
        let mut tenant_actual_settled = BudgetReservedAmounts::default();

        for bucket in buckets {
            if bucket.scope_level == "global" && !include_global_metrics {
                continue;
            }
            let matches_scope_filter = match bucket.scope_level.as_str() {
                "global" | "tenant" => true,
                "agent" => agent_filter.is_none_or(|a| bucket.scope_key == a),
                "session" => session_filter.is_none_or(|s| bucket.scope_key == s),
                "run" => run_filter.is_none_or(|r| bucket.scope_key == r),
                _ => false,
            };
            if !matches_scope_filter {
                continue;
            }
            if bucket.bucket_key == tenant_bucket_key {
                tenant_reserved_held = BudgetReservedAmounts {
                    tokens: bucket.reserved_tokens,
                    cost_microusd: bucket.reserved_cost_microusd,
                };
                tenant_actual_settled = BudgetReservedAmounts {
                    tokens: bucket.settled_tokens,
                    cost_microusd: bucket.settled_cost_microusd,
                };
            }
            let limits = policies
                .get(&bucket.bucket_key)
                .map(|p| BudgetBucketLimitSummary {
                    max_tokens: p.max_tokens,
                    max_cost_microusd: p.max_cost_microusd,
                    max_rpm: p.max_rpm,
                    max_tpm: p.max_tpm,
                    enabled: p.enabled,
                });
            let refreshed = refresh_rate_window(&bucket, now);
            bucket_summaries.push(BudgetBucketSummary {
                bucket_key: bucket.bucket_key,
                scope_level: bucket.scope_level,
                scope_key: bucket.scope_key,
                reserved_held: BudgetReservedAmounts {
                    tokens: bucket.reserved_tokens,
                    cost_microusd: bucket.reserved_cost_microusd,
                },
                actual_settled: BudgetReservedAmounts {
                    tokens: bucket.settled_tokens,
                    cost_microusd: bucket.settled_cost_microusd,
                },
                total_consumed: BudgetReservedAmounts {
                    tokens: bucket.reserved_tokens.saturating_add(bucket.settled_tokens),
                    cost_microusd: bucket
                        .reserved_cost_microusd
                        .saturating_add(bucket.settled_cost_microusd),
                },
                window_requests: refreshed.requests,
                window_tokens: refreshed.tokens,
                rate_window_started_at: refreshed.started_at,
                limits,
            });
        }

        let open_reservation_count = reservations
            .iter()
            .filter(|r| r.status != "settled")
            .count();
        let held_unknown_count = reservations
            .iter()
            .filter(|r| r.status == "held_unknown")
            .count();
        let expired_held_unknown_count = reservations
            .iter()
            .filter(|r| r.status == "expired_held_unknown")
            .count();

        Ok(BudgetSummaryResponse {
            tenant_id: auth_tenant_id,
            generated_at: now,
            totals: BudgetSummaryTotals {
                reserved_held: tenant_reserved_held,
                actual_settled: tenant_actual_settled,
                ledger_entry_count,
                open_reservation_count,
                held_unknown_count,
                expired_held_unknown_count,
            },
            buckets: bucket_summaries,
            active_kill_switches: active_switches,
            reservations,
        })
    }

    /// Evaluates active kill switches and remaining budget headroom (without reserving)
    /// for pre-launch checks (e.g., before spawning external delegated runtimes) or
    /// computing tightest remaining token headroom for internal provider calls.
    pub(crate) async fn inspect_budget_gate_and_headroom(
        &self,
        tenant_id: Uuid,
        scope: &BudgetReservationScope,
        provider: &str,
        model: &str,
    ) -> Result<BTreeMap<String, Option<i64>>, BudgetLedgerError> {
        let specs = ordered_bucket_specs(tenant_id, scope);
        let keys: Vec<String> = specs.iter().map(|s| s.bucket_key.clone()).collect();

        let (now, buckets, policies, switches) = match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, tenant_id, false).await?;
                let now = pg_budget_clock_now(&mut tx).await?;
                reap_expired_reservations_conservative_pg(&mut tx, tenant_id, now).await?;

                let switch_rows = sqlx::query(
                    "SELECT switch_key, tenant_id, scope_rank, scope_level, scope_key,
                            provider_filter, model_filter, enabled, reason, updated_by,
                            created_at, updated_at
                     FROM budget_kill_switches
                     WHERE enabled = TRUE
                       AND ((scope_level = 'global' AND tenant_id IS NULL) OR tenant_id = $1)",
                )
                .bind(tenant_id)
                .fetch_all(&mut *tx)
                .await?;
                let bucket_rows = sqlx::query(
                    "SELECT b.bucket_key, b.tenant_id, b.scope_rank, b.scope_level, b.scope_key,
                            LEAST(GREATEST(b.reserved_tokens::numeric + COALESCE(s.reserved_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_tokens,
                            LEAST(GREATEST(b.settled_tokens::numeric + COALESCE(s.settled_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_tokens,
                            LEAST(GREATEST(b.reserved_cost_microusd::numeric + COALESCE(s.reserved_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS reserved_cost_microusd,
                            LEAST(GREATEST(b.settled_cost_microusd::numeric + COALESCE(s.settled_cost_microusd, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS settled_cost_microusd,
                            b.rate_window_started_at,
                            LEAST(GREATEST(b.window_requests::numeric + COALESCE(s.active_window_requests, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_requests,
                            LEAST(GREATEST(b.window_tokens::numeric + COALESCE(s.active_window_tokens, 0), 0::numeric), 9223372036854775807::numeric)::bigint AS window_tokens,
                            b.created_at,
                            GREATEST(b.updated_at, COALESCE(s.updated_at, b.updated_at)) AS updated_at
                     FROM budget_buckets b
                     LEFT JOIN LATERAL (
                         SELECT SUM(s.reserved_tokens) AS reserved_tokens,
                                SUM(s.settled_tokens) AS settled_tokens,
                                SUM(s.reserved_cost_microusd) AS reserved_cost_microusd,
                                SUM(s.settled_cost_microusd) AS settled_cost_microusd,
                                SUM(s.window_requests) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_requests,
                                SUM(s.window_tokens) FILTER (WHERE s.window_started_at = b.rate_window_started_at) AS active_window_tokens,
                                MAX(s.updated_at) AS updated_at
                         FROM budget_bucket_stripes s
                         WHERE s.bucket_key = b.bucket_key
                     ) s ON TRUE
                     WHERE b.bucket_key = ANY($1)",
                )
                .bind(&keys)
                .fetch_all(&mut *tx)
                .await?;
                let policy_rows = sqlx::query(
                    "SELECT bucket_key, tenant_id, scope_rank, scope_level, scope_key,
                            max_tokens, max_cost_microusd, max_rpm, max_tpm, enabled,
                            updated_by, created_at, updated_at
                     FROM budget_policies
                     WHERE bucket_key = ANY($1) AND enabled = TRUE",
                )
                .bind(&keys)
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;

                let switches: Vec<BudgetKillSwitchRecord> =
                    switch_rows.iter().map(kill_switch_row_to_record).collect();
                let buckets: HashMap<String, BudgetBucketRecord> = bucket_rows
                    .iter()
                    .map(bucket_row_to_record)
                    .map(|b| (b.bucket_key.clone(), b))
                    .collect();
                let policies: HashMap<String, BudgetPolicyRecord> = policy_rows
                    .iter()
                    .map(policy_row_to_record)
                    .map(|p| (p.bucket_key.clone(), p))
                    .collect();
                (now, buckets, policies, switches)
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                reap_expired_reservations_conservative_memory(
                    &mut guard.budget_ledger,
                    tenant_id,
                    now,
                );
                let switches: Vec<BudgetKillSwitchRecord> = guard
                    .budget_ledger
                    .kill_switches
                    .values()
                    .filter(|sw| {
                        sw.enabled
                            && ((sw.scope_level == "global" && sw.tenant_id.is_none())
                                || sw.tenant_id == Some(tenant_id))
                    })
                    .cloned()
                    .collect();
                let buckets: HashMap<String, BudgetBucketRecord> = keys
                    .iter()
                    .filter_map(|k| {
                        guard
                            .budget_ledger
                            .buckets
                            .get(k)
                            .map(|b| (k.clone(), b.clone()))
                    })
                    .collect();
                let policies: HashMap<String, BudgetPolicyRecord> = keys
                    .iter()
                    .filter_map(|k| {
                        guard
                            .budget_ledger
                            .policies
                            .get(k)
                            .filter(|p| p.enabled)
                            .map(|p| (k.clone(), p.clone()))
                    })
                    .collect();
                (now, buckets, policies, switches)
            }
        };

        if let Some((scope_level, sw)) =
            find_active_kill_switch(&switches, tenant_id, scope, provider, model)
        {
            return Err(BudgetLedgerError::kill_switch_active(
                scope_level,
                format!(
                    "kill switch active at scope {} ({})",
                    scope_level, sw.reason
                ),
            ));
        }

        let mut remaining_tokens: Option<i64> = None;
        let mut remaining_cost: Option<i64> = None;
        for spec in &specs {
            let Some(policy) = policies.get(&spec.bucket_key) else {
                continue;
            };
            let (used_tokens, used_cost, window) = match buckets.get(&spec.bucket_key) {
                Some(b) => (
                    b.settled_tokens.saturating_add(b.reserved_tokens),
                    b.settled_cost_microusd
                        .saturating_add(b.reserved_cost_microusd),
                    Some(refresh_rate_window(b, now)),
                ),
                None => (0, 0, None),
            };
            if let Some(limit) = policy.max_tokens {
                if used_tokens >= limit {
                    let message = if spec.level == BudgetScopeLevel::Global {
                        "global token budget exhausted".to_string()
                    } else {
                        format!(
                            "{} token budget exhausted ({}/{})",
                            spec.level.as_str(),
                            used_tokens,
                            limit
                        )
                    };
                    return Err(BudgetLedgerError::budget_exceeded(
                        spec.level.as_str(),
                        message,
                    ));
                }
                let rem = limit - used_tokens;
                remaining_tokens = Some(remaining_tokens.map_or(rem, |cur| cur.min(rem)));
            }
            if let Some(limit) = policy.max_cost_microusd {
                if used_cost >= limit {
                    let message = if spec.level == BudgetScopeLevel::Global {
                        "global cost budget exhausted".to_string()
                    } else {
                        format!(
                            "{} cost budget exhausted ({}/{} microusd)",
                            spec.level.as_str(),
                            used_cost,
                            limit
                        )
                    };
                    return Err(BudgetLedgerError::budget_exceeded(
                        spec.level.as_str(),
                        message,
                    ));
                }
                let rem = limit - used_cost;
                remaining_cost = Some(remaining_cost.map_or(rem, |cur| cur.min(rem)));
            }
            if let (Some(max_rpm), Some(win)) = (policy.max_rpm, window)
                && win.requests >= max_rpm
            {
                let message = if spec.level == BudgetScopeLevel::Global {
                    "global RPM limit exceeded".to_string()
                } else {
                    format!(
                        "{} RPM limit exceeded ({}/{})",
                        spec.level.as_str(),
                        win.requests,
                        max_rpm
                    )
                };
                return Err(BudgetLedgerError::rate_limited(
                    "rpm_limit_exceeded",
                    spec.level.as_str(),
                    win.retry_after_seconds,
                    message,
                ));
            }
            if let (Some(max_tpm), Some(win)) = (policy.max_tpm, window) {
                if win.tokens >= max_tpm {
                    let message = if spec.level == BudgetScopeLevel::Global {
                        "global TPM limit exceeded".to_string()
                    } else {
                        format!(
                            "{} TPM limit exceeded ({}/{})",
                            spec.level.as_str(),
                            win.tokens,
                            max_tpm
                        )
                    };
                    return Err(BudgetLedgerError::rate_limited(
                        "tpm_limit_exceeded",
                        spec.level.as_str(),
                        win.retry_after_seconds,
                        message,
                    ));
                }
                let rem = max_tpm - win.tokens;
                remaining_tokens = Some(remaining_tokens.map_or(rem, |cur| cur.min(rem)));
            }
        }

        let mut out = BTreeMap::new();
        out.insert("remaining_tokens".to_string(), remaining_tokens);
        out.insert("remaining_cost_microusd".to_string(), remaining_cost);
        Ok(out)
    }

    /// Atomically persists external delegated runtime usage (`runtime.usage` from
    /// `codex_cli`, `claude_code`, `pi`, `codex_app_server`) into the unified five-level
    /// budget buckets and immutable `budget_ledger_entries` table (idempotent by
    /// `(tenant_id, idempotency_key)`), returning `(ledger_entry_id, inserted_new)`.
    pub(crate) async fn record_direct_external_runtime_usage(
        &self,
        input: &DirectExternalUsageInput,
    ) -> Result<(Uuid, bool), BudgetLedgerError> {
        let specs = ordered_bucket_specs(input.tenant_id, &input.scope);
        let input_tokens = input.input_tokens.max(0);
        let output_tokens = input.output_tokens.max(0);
        let total_tokens = input
            .total_tokens
            .max(input_tokens.saturating_add(output_tokens));
        let actual_cost = input.actual_cost_microusd.max(0);

        match &self.store {
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                bind_tx_tenant_context_pg(&mut tx, input.tenant_id, false).await?;
                acquire_direct_usage_advisory_locks_pg(
                    &mut tx,
                    input.tenant_id,
                    &input.idempotency_key,
                )
                .await?;

                if let Some(existing_id) = sqlx::query_scalar::<_, Uuid>(
                    "SELECT id FROM budget_ledger_entries
                     WHERE tenant_id = $1 AND idempotency_key = $2",
                )
                .bind(input.tenant_id)
                .bind(&input.idempotency_key)
                .fetch_optional(&mut *tx)
                .await?
                {
                    tx.commit().await?;
                    return Ok((existing_id, false));
                }

                let policies = load_enabled_policies_pg(&mut tx, &specs).await?;
                let (policied_specs, unpolicied_specs, buckets, now) =
                    prepare_policy_aware_buckets_pg(
                        &mut tx,
                        input.tenant_id,
                        &specs,
                        &policies,
                        true,
                    )
                    .await?;

                let mut policied_updates = Vec::with_capacity(policied_specs.len());
                for spec in &specs {
                    let bucket = &buckets[&spec.bucket_key];
                    let window = refresh_rate_window(bucket, now);
                    let new_settled_tokens = bucket
                        .settled_tokens
                        .checked_add(total_tokens)
                        .filter(|v| v.checked_add(bucket.reserved_tokens).is_some())
                        .ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} settled token counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    let new_settled_cost = bucket
                        .settled_cost_microusd
                        .checked_add(actual_cost)
                        .filter(|v| v.checked_add(bucket.reserved_cost_microusd).is_some())
                        .ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} settled cost counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    if policies
                        .get(&spec.bucket_key)
                        .is_some_and(|policy| policy.enabled)
                    {
                        let new_window_requests =
                            window.requests.checked_add(1).ok_or_else(|| {
                                BudgetLedgerError::bad_request(
                                    "INVALID_REQUEST",
                                    "bucket_counter_overflow",
                                    format!(
                                        "{} window request counter would overflow",
                                        spec.level.as_str()
                                    ),
                                )
                            })?;
                        let new_window_tokens =
                            window.tokens.checked_add(total_tokens).ok_or_else(|| {
                                BudgetLedgerError::bad_request(
                                    "INVALID_REQUEST",
                                    "bucket_counter_overflow",
                                    format!(
                                        "{} window token counter would overflow",
                                        spec.level.as_str()
                                    ),
                                )
                            })?;
                        policied_updates.push(PoliciedBucketUpdate {
                            bucket_key: spec.bucket_key.clone(),
                            reserved_tokens: bucket.reserved_tokens,
                            settled_tokens: new_settled_tokens,
                            reserved_cost_microusd: bucket.reserved_cost_microusd,
                            settled_cost_microusd: new_settled_cost,
                            rate_window_started_at: window.started_at,
                            window_requests: new_window_requests,
                            window_tokens: new_window_tokens,
                        });
                    }
                }

                batch_update_policied_buckets_pg(&mut tx, &policied_updates, now).await?;

                let stripe_idx = deterministic_stripe_index(&format!(
                    "{}:{}",
                    input.tenant_id, input.idempotency_key
                ));
                let stripe_windows: Vec<UnpoliciedStripeWindowDelta> = unpolicied_specs
                    .iter()
                    .map(|spec| UnpoliciedStripeWindowDelta {
                        window_started_at: buckets[&spec.bucket_key].rate_window_started_at,
                        window_requests: 1,
                        window_tokens: total_tokens,
                    })
                    .collect();
                batch_upsert_unpolicied_stripes_pg(
                    &mut tx,
                    &unpolicied_specs,
                    stripe_idx,
                    0,
                    total_tokens,
                    0,
                    actual_cost,
                    &stripe_windows,
                    now,
                )
                .await?;

                let ledger_entry_id = Uuid::new_v4();
                sqlx::query(
                    "INSERT INTO budget_ledger_entries (
                        id, tenant_id, reservation_id, idempotency_key,
                        agent_id, session_id, run_id,
                        source_service, ontology_id, workflow_id, step_id, actor_id,
                        provider, model, route, outcome,
                        reserved_tokens, reserved_cost_microusd,
                        input_tokens, output_tokens, total_tokens, actual_cost_microusd,
                        released_tokens, released_cost_microusd,
                        provider_request_id, error_code, created_at
                     ) VALUES (
                        $1, $2, NULL, $3,
                        $4, $5, $6,
                        $7, $8, $9, $10, $11,
                        $12, $13, $14, 'succeeded',
                        0, 0,
                        $15, $16, $17, $18,
                        0, 0,
                        NULL, NULL, $19
                     )",
                )
                .bind(ledger_entry_id)
                .bind(input.tenant_id)
                .bind(&input.idempotency_key)
                .bind(&input.scope.agent_id)
                .bind(&input.scope.session_id)
                .bind(&input.scope.run_id)
                .bind(&input.context.source_service)
                .bind(&input.context.ontology_id)
                .bind(&input.context.workflow_id)
                .bind(&input.context.step_id)
                .bind(&input.context.actor_id)
                .bind(&input.context.provider)
                .bind(&input.context.model)
                .bind(&input.context.route)
                .bind(input_tokens)
                .bind(output_tokens)
                .bind(total_tokens)
                .bind(actual_cost)
                .bind(now)
                .execute(&mut *tx)
                .await?;

                tx.commit().await?;
                Ok((ledger_entry_id, true))
            }
            StoreBackend::Memory(store) => {
                let mut guard = store.write().await;
                let now = Utc::now();
                let ledger = &mut guard.budget_ledger;
                if let Some(existing_id) = ledger
                    .ledger_by_key
                    .get(&(input.tenant_id, input.idempotency_key.clone()))
                    .copied()
                {
                    return Ok((existing_id, false));
                }
                let snapshots = ensure_memory_buckets(ledger, &specs, now);
                let mut mem_updates = Vec::with_capacity(specs.len());
                for spec in &specs {
                    let snapshot = &snapshots[&spec.bucket_key];
                    let window = refresh_rate_window(snapshot, now);
                    let new_settled_tokens = snapshot
                        .settled_tokens
                        .checked_add(total_tokens)
                        .filter(|v| v.checked_add(snapshot.reserved_tokens).is_some())
                        .ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} settled token counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    let new_settled_cost = snapshot
                        .settled_cost_microusd
                        .checked_add(actual_cost)
                        .filter(|v| v.checked_add(snapshot.reserved_cost_microusd).is_some())
                        .ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} settled cost counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    let new_window_requests = window.requests.checked_add(1).ok_or_else(|| {
                        BudgetLedgerError::bad_request(
                            "INVALID_REQUEST",
                            "bucket_counter_overflow",
                            format!(
                                "{} window request counter would overflow",
                                spec.level.as_str()
                            ),
                        )
                    })?;
                    let new_window_tokens =
                        window.tokens.checked_add(total_tokens).ok_or_else(|| {
                            BudgetLedgerError::bad_request(
                                "INVALID_REQUEST",
                                "bucket_counter_overflow",
                                format!(
                                    "{} window token counter would overflow",
                                    spec.level.as_str()
                                ),
                            )
                        })?;
                    mem_updates.push((
                        spec.bucket_key.clone(),
                        new_settled_tokens,
                        new_settled_cost,
                        window.started_at,
                        new_window_requests,
                        new_window_tokens,
                    ));
                }
                for (
                    bucket_key,
                    new_settled_tokens,
                    new_settled_cost,
                    window_started_at,
                    new_window_requests,
                    new_window_tokens,
                ) in mem_updates
                {
                    let bucket = ledger
                        .buckets
                        .get_mut(&bucket_key)
                        .expect("memory bucket ensured");
                    bucket.settled_tokens = new_settled_tokens;
                    bucket.settled_cost_microusd = new_settled_cost;
                    bucket.rate_window_started_at = window_started_at;
                    bucket.window_requests = new_window_requests;
                    bucket.window_tokens = new_window_tokens;
                    bucket.updated_at = now;
                }
                let ledger_entry_id = Uuid::new_v4();
                let entry = BudgetLedgerEntryRecord {
                    ledger_entry_id,
                    reservation_id: None,
                    idempotency_key: input.idempotency_key.clone(),
                    tenant_id: input.tenant_id,
                    scope: input.scope.clone(),
                    context: input.context.clone(),
                    outcome: "succeeded".to_string(),
                    reserved: BudgetReservedAmounts::default(),
                    settled: BudgetSettledAmounts {
                        input_tokens,
                        output_tokens,
                        total_tokens,
                        actual_cost_microusd: actual_cost,
                    },
                    released: BudgetReservedAmounts::default(),
                    provider_request_id: None,
                    error_code: None,
                    created_at: now,
                };
                ledger.ledger_by_key.insert(
                    (input.tenant_id, input.idempotency_key.clone()),
                    ledger_entry_id,
                );
                ledger.ledger_entries.insert(ledger_entry_id, entry);
                Ok((ledger_entry_id, true))
            }
        }
    }
}
