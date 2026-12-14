use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub(crate) const DEFAULT_BUDGET_LEASE_TTL_SECONDS: i32 = 300;
pub(crate) const MIN_BUDGET_LEASE_TTL_SECONDS: i32 = 10;
pub(crate) const MAX_BUDGET_LEASE_TTL_SECONDS: i32 = 3600;
pub(crate) const BUDGET_RATE_WINDOW_SECONDS: i64 = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BudgetScopeLevel {
    Global,
    Tenant,
    Agent,
    Session,
    Run,
}

impl BudgetScopeLevel {
    pub(crate) const fn rank(self) -> i16 {
        match self {
            Self::Global => 0,
            Self::Tenant => 1,
            Self::Agent => 2,
            Self::Session => 3,
            Self::Run => 4,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Tenant => "tenant",
            Self::Agent => "agent",
            Self::Session => "session",
            Self::Run => "run",
        }
    }

    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "global" => Some(Self::Global),
            "tenant" => Some(Self::Tenant),
            "agent" => Some(Self::Agent),
            "session" => Some(Self::Session),
            "run" => Some(Self::Run),
            _ => None,
        }
    }

    pub(crate) fn bucket_key(self, tenant_id: Option<Uuid>, scope_key: &str) -> Option<String> {
        match self {
            Self::Global => Some("global".to_string()),
            Self::Tenant => tenant_id.map(|tid| format!("tenant:{tid}")),
            Self::Agent => tenant_id.map(|tid| format!("tenant:{tid}:agent:{scope_key}")),
            Self::Session => tenant_id.map(|tid| format!("tenant:{tid}:session:{scope_key}")),
            Self::Run => tenant_id.map(|tid| format!("tenant:{tid}:run:{scope_key}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum KillSwitchScopeLevel {
    Global,
    Tenant,
    Agent,
    Session,
    Run,
    Provider,
    Model,
}

impl KillSwitchScopeLevel {
    pub(crate) const fn rank(self) -> i16 {
        match self {
            Self::Global => 0,
            Self::Tenant => 1,
            Self::Agent => 2,
            Self::Session => 3,
            Self::Run => 4,
            Self::Provider => 5,
            Self::Model => 6,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Tenant => "tenant",
            Self::Agent => "agent",
            Self::Session => "session",
            Self::Run => "run",
            Self::Provider => "provider",
            Self::Model => "model",
        }
    }

    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "global" => Some(Self::Global),
            "tenant" => Some(Self::Tenant),
            "agent" => Some(Self::Agent),
            "session" => Some(Self::Session),
            "run" => Some(Self::Run),
            "provider" => Some(Self::Provider),
            "model" => Some(Self::Model),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BudgetReconcileOutcome {
    Succeeded,
    Unsent,
    FailedUnbilled,
    OutcomeUnknown,
    Failed,
    Canceled,
}

impl BudgetReconcileOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Unsent => "unsent",
            Self::FailedUnbilled => "failed_unbilled",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
        }
    }

    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "succeeded" => Some(Self::Succeeded),
            "unsent" => Some(Self::Unsent),
            "failed_unbilled" => Some(Self::FailedUnbilled),
            "outcome_unknown" => Some(Self::OutcomeUnknown),
            "failed" => Some(Self::Failed),
            "canceled" => Some(Self::Canceled),
            _ => None,
        }
    }

    pub(crate) const fn is_explicit_unbilled_release(self) -> bool {
        matches!(self, Self::Unsent | Self::FailedUnbilled)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetReservationScope {
    #[serde(default)]
    pub(crate) agent_id: Option<String>,
    #[serde(default)]
    pub(crate) session_id: Option<String>,
    #[serde(default)]
    pub(crate) run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetReservationContext {
    pub(crate) source_service: String,
    #[serde(default)]
    pub(crate) ontology_id: Option<String>,
    #[serde(default)]
    pub(crate) workflow_id: Option<String>,
    #[serde(default)]
    pub(crate) step_id: Option<String>,
    #[serde(default)]
    pub(crate) actor_id: Option<String>,
    pub(crate) provider: String,
    pub(crate) model: String,
    #[serde(default)]
    pub(crate) route: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetEstimate {
    pub(crate) input_tokens: i64,
    pub(crate) max_output_tokens: i64,
    pub(crate) estimated_cost_microusd: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReserveBudgetRequest {
    pub(crate) idempotency_key: String,
    #[serde(default)]
    pub(crate) tenant_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) scope: BudgetReservationScope,
    pub(crate) context: BudgetReservationContext,
    pub(crate) estimate: BudgetEstimate,
    #[serde(default)]
    pub(crate) lease_ttl_seconds: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetReservedAmounts {
    pub(crate) tokens: i64,
    pub(crate) cost_microusd: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReserveBudgetResponse {
    pub(crate) reservation_id: Uuid,
    pub(crate) idempotency_key: String,
    pub(crate) status: String,
    pub(crate) replayed: bool,
    pub(crate) expires_at: DateTime<Utc>,
    pub(crate) reserved: BudgetReservedAmounts,
    pub(crate) effective_limits: Value,
}

#[derive(Deserialize)]
pub(crate) struct BudgetReservationSnapshotQuery {
    // An optional assertion only. The caller always determines the lookup tenant.
    pub(crate) tenant_id: Option<Uuid>,
}

#[derive(Serialize)]
pub(crate) struct BudgetReservationSnapshotResponse {
    reservation_id: Uuid,
    tenant_id: Uuid,
    idempotency_key: String,
    status: String,
    retryable: bool,
    reserved: BudgetReservedAmounts,
    settled_outcome: Option<String>,
    actual_input_tokens: Option<i64>,
    actual_output_tokens: Option<i64>,
    actual_total_tokens: Option<i64>,
    actual_cost_microusd: Option<i64>,
    released: Option<BudgetReservedAmounts>,
    provider_request_id: Option<String>,
    provider_request_id_bound: bool,
    error_code: Option<String>,
    ledger_entry_id: Option<Uuid>,
    expires_at: DateTime<Utc>,
    dispatched_at: Option<DateTime<Utc>>,
    expired_at: Option<DateTime<Utc>>,
    settled_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<&BudgetReservationRecord> for BudgetReservationSnapshotResponse {
    fn from(record: &BudgetReservationRecord) -> Self {
        Self {
            reservation_id: record.id,
            tenant_id: record.tenant_id,
            idempotency_key: record.idempotency_key.clone(),
            status: record.status.clone(),
            retryable: record.retryable,
            reserved: BudgetReservedAmounts {
                tokens: record.reserved_tokens,
                cost_microusd: record.reserved_cost_microusd,
            },
            settled_outcome: record.settled_outcome.clone(),
            actual_input_tokens: record.actual_input_tokens,
            actual_output_tokens: record.actual_output_tokens,
            actual_total_tokens: record.actual_total_tokens,
            actual_cost_microusd: record.actual_cost_microusd,
            released: record
                .released_tokens
                .zip(record.released_cost_microusd)
                .map(|(tokens, cost_microusd)| BudgetReservedAmounts {
                    tokens,
                    cost_microusd,
                }),
            provider_request_id: record.provider_request_id.clone(),
            provider_request_id_bound: record.provider_request_id_bound,
            error_code: record.error_code.clone(),
            ledger_entry_id: record.ledger_entry_id,
            expires_at: record.expires_at,
            dispatched_at: record.dispatched_at,
            expired_at: record.expired_at,
            settled_at: record.settled_at,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct DispatchBudgetReservationRequest {
    #[serde(default)]
    pub(crate) provider_request_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DispatchBudgetReservationResponse {
    pub(crate) reservation_id: Uuid,
    pub(crate) status: String,
    pub(crate) replayed: bool,
    pub(crate) dispatched_at: DateTime<Utc>,
    pub(crate) expires_at: DateTime<Utc>,
    pub(crate) reserved: BudgetReservedAmounts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BudgetPrincipalKind {
    Service,
    Internal,
    User,
}

impl BudgetPrincipalKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Service => "service",
            Self::Internal => "internal",
            Self::User => "user",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BudgetCaller {
    pub(crate) tenant_id: Uuid,
    pub(crate) subject_id: String,
    pub(crate) kind: BudgetPrincipalKind,
    pub(crate) can_trusted_settle: bool,
    pub(crate) is_platform_admin: bool,
}

impl BudgetCaller {
    pub(crate) fn internal(tenant_id: Uuid, subject_id: impl Into<String>) -> Self {
        Self {
            tenant_id,
            subject_id: subject_id.into(),
            kind: BudgetPrincipalKind::Internal,
            can_trusted_settle: true,
            is_platform_admin: false,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetSettlementProof {
    #[serde(default)]
    pub(crate) kind: Option<String>,
    #[serde(default)]
    pub(crate) http_status: Option<u16>,
    #[serde(default)]
    pub(crate) attested_zero_usage: bool,
    #[serde(default)]
    pub(crate) receipt_ref: Option<String>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetActualUsage {
    #[serde(default)]
    pub(crate) input_tokens: i64,
    #[serde(default)]
    pub(crate) output_tokens: i64,
    #[serde(default)]
    pub(crate) actual_cost_microusd: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReconcileBudgetRequest {
    pub(crate) outcome: String,
    #[serde(default)]
    pub(crate) actual: BudgetActualUsage,
    #[serde(default)]
    pub(crate) provider_request_id: Option<String>,
    #[serde(default)]
    pub(crate) error_code: Option<String>,
    #[serde(default, alias = "unbilled_proof", alias = "receipt_proof")]
    pub(crate) proof: Option<BudgetSettlementProof>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct BudgetSettledAmounts {
    pub(crate) input_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) actual_cost_microusd: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReconcileBudgetResponse {
    pub(crate) ledger_entry_id: Option<Uuid>,
    pub(crate) reservation_id: Uuid,
    pub(crate) status: String,
    pub(crate) outcome: String,
    pub(crate) replayed: bool,
    pub(crate) retryable: bool,
    pub(crate) settled: BudgetSettledAmounts,
    pub(crate) released: BudgetReservedAmounts,
    pub(crate) held: BudgetReservedAmounts,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct UpsertBudgetPolicyRequest {
    pub(crate) scope_level: String,
    #[serde(default)]
    pub(crate) scope_key: Option<String>,
    #[serde(default)]
    pub(crate) tenant_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) max_tokens: Option<i64>,
    #[serde(default)]
    pub(crate) max_cost_microusd: Option<i64>,
    #[serde(default)]
    pub(crate) max_rpm: Option<i64>,
    #[serde(default)]
    pub(crate) max_tpm: Option<i64>,
    #[serde(default = "default_true")]
    pub(crate) enabled: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetPolicyRecord {
    pub(crate) bucket_key: String,
    pub(crate) tenant_id: Option<Uuid>,
    pub(crate) scope_rank: i16,
    pub(crate) scope_level: String,
    pub(crate) scope_key: String,
    pub(crate) max_tokens: Option<i64>,
    pub(crate) max_cost_microusd: Option<i64>,
    pub(crate) max_rpm: Option<i64>,
    pub(crate) max_tpm: Option<i64>,
    pub(crate) enabled: bool,
    pub(crate) updated_by: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetPolicyListResponse {
    pub(crate) policies: Vec<BudgetPolicyRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct UpsertBudgetKillSwitchRequest {
    pub(crate) scope_level: String,
    #[serde(default)]
    pub(crate) scope_key: Option<String>,
    #[serde(default)]
    pub(crate) tenant_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) provider: Option<String>,
    #[serde(default)]
    pub(crate) model: Option<String>,
    pub(crate) enabled: bool,
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetKillSwitchRecord {
    pub(crate) switch_key: String,
    pub(crate) tenant_id: Option<Uuid>,
    pub(crate) scope_rank: i16,
    pub(crate) scope_level: String,
    pub(crate) scope_key: String,
    pub(crate) provider: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) enabled: bool,
    pub(crate) reason: String,
    pub(crate) updated_by: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetKillSwitchListResponse {
    pub(crate) kill_switches: Vec<BudgetKillSwitchRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetBucketRecord {
    pub(crate) bucket_key: String,
    pub(crate) tenant_id: Option<Uuid>,
    pub(crate) scope_rank: i16,
    pub(crate) scope_level: String,
    pub(crate) scope_key: String,
    pub(crate) reserved_tokens: i64,
    pub(crate) settled_tokens: i64,
    pub(crate) reserved_cost_microusd: i64,
    pub(crate) settled_cost_microusd: i64,
    pub(crate) rate_window_started_at: DateTime<Utc>,
    pub(crate) window_requests: i64,
    pub(crate) window_tokens: i64,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetReservationRecord {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) idempotency_key: String,
    pub(crate) request_fingerprint: String,
    pub(crate) created_by_subject: String,
    pub(crate) created_by_principal_kind: String,
    pub(crate) agent_id: Option<String>,
    pub(crate) session_id: Option<String>,
    pub(crate) run_id: Option<String>,
    pub(crate) source_service: String,
    pub(crate) ontology_id: Option<String>,
    pub(crate) workflow_id: Option<String>,
    pub(crate) step_id: Option<String>,
    pub(crate) actor_id: Option<String>,
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) route: Option<String>,
    pub(crate) estimate_input_tokens: i64,
    pub(crate) estimate_max_output_tokens: i64,
    pub(crate) reserved_tokens: i64,
    pub(crate) reserved_cost_microusd: i64,
    pub(crate) lease_ttl_seconds: i32,
    pub(crate) status: String,
    pub(crate) retryable: bool,
    pub(crate) expires_at: DateTime<Utc>,
    pub(crate) dispatched_at: Option<DateTime<Utc>>,
    pub(crate) expired_at: Option<DateTime<Utc>>,
    pub(crate) settled_at: Option<DateTime<Utc>>,
    pub(crate) settled_outcome: Option<String>,
    pub(crate) actual_input_tokens: Option<i64>,
    pub(crate) actual_output_tokens: Option<i64>,
    pub(crate) actual_total_tokens: Option<i64>,
    pub(crate) actual_cost_microusd: Option<i64>,
    pub(crate) released_tokens: Option<i64>,
    pub(crate) released_cost_microusd: Option<i64>,
    pub(crate) provider_request_id: Option<String>,
    pub(crate) provider_request_id_bound: bool,
    pub(crate) error_code: Option<String>,
    pub(crate) settlement_proof: Option<Value>,
    pub(crate) ledger_entry_id: Option<Uuid>,
    pub(crate) effective_limits: Value,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetLedgerEntryRecord {
    pub(crate) ledger_entry_id: Uuid,
    pub(crate) reservation_id: Option<Uuid>,
    pub(crate) idempotency_key: String,
    pub(crate) tenant_id: Uuid,
    pub(crate) scope: BudgetReservationScope,
    pub(crate) context: BudgetReservationContext,
    pub(crate) outcome: String,
    pub(crate) reserved: BudgetReservedAmounts,
    pub(crate) settled: BudgetSettledAmounts,
    pub(crate) released: BudgetReservedAmounts,
    pub(crate) provider_request_id: Option<String>,
    pub(crate) error_code: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetReservationView {
    pub(crate) reservation_id: Uuid,
    pub(crate) idempotency_key: String,
    pub(crate) tenant_id: Uuid,
    pub(crate) scope: BudgetReservationScope,
    pub(crate) context: BudgetReservationContext,
    pub(crate) status: String,
    pub(crate) retryable: bool,
    pub(crate) reserved_held: BudgetReservedAmounts,
    pub(crate) reserved_original: BudgetReservedAmounts,
    pub(crate) actual_settled: BudgetSettledAmounts,
    pub(crate) released: BudgetReservedAmounts,
    pub(crate) ledger_entry_id: Option<Uuid>,
    pub(crate) settled_outcome: Option<String>,
    pub(crate) provider_request_id: Option<String>,
    pub(crate) error_code: Option<String>,
    pub(crate) expires_at: DateTime<Utc>,
    pub(crate) dispatched_at: Option<DateTime<Utc>>,
    pub(crate) expired_at: Option<DateTime<Utc>>,
    pub(crate) settled_at: Option<DateTime<Utc>>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

impl From<BudgetReservationRecord> for BudgetReservationView {
    fn from(record: BudgetReservationRecord) -> Self {
        let is_open = record.status != "settled";
        let reserved_held = if is_open {
            BudgetReservedAmounts {
                tokens: record.reserved_tokens,
                cost_microusd: record.reserved_cost_microusd,
            }
        } else {
            BudgetReservedAmounts::default()
        };
        Self {
            reservation_id: record.id,
            idempotency_key: record.idempotency_key,
            tenant_id: record.tenant_id,
            scope: BudgetReservationScope {
                agent_id: record.agent_id,
                session_id: record.session_id,
                run_id: record.run_id,
            },
            context: BudgetReservationContext {
                source_service: record.source_service,
                ontology_id: record.ontology_id,
                workflow_id: record.workflow_id,
                step_id: record.step_id,
                actor_id: record.actor_id,
                provider: record.provider,
                model: record.model,
                route: record.route,
            },
            status: record.status,
            retryable: record.retryable,
            reserved_held,
            reserved_original: BudgetReservedAmounts {
                tokens: record.reserved_tokens,
                cost_microusd: record.reserved_cost_microusd,
            },
            actual_settled: BudgetSettledAmounts {
                input_tokens: record.actual_input_tokens.unwrap_or(0),
                output_tokens: record.actual_output_tokens.unwrap_or(0),
                total_tokens: record.actual_total_tokens.unwrap_or(0),
                actual_cost_microusd: record.actual_cost_microusd.unwrap_or(0),
            },
            released: BudgetReservedAmounts {
                tokens: record.released_tokens.unwrap_or(0),
                cost_microusd: record.released_cost_microusd.unwrap_or(0),
            },
            ledger_entry_id: record.ledger_entry_id,
            settled_outcome: record.settled_outcome,
            provider_request_id: record.provider_request_id,
            error_code: record.error_code,
            expires_at: record.expires_at,
            dispatched_at: record.dispatched_at,
            expired_at: record.expired_at,
            settled_at: record.settled_at,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct BudgetPolicyListQuery {
    #[serde(default)]
    pub(crate) scope_level: Option<String>,
    #[serde(default)]
    pub(crate) scope_key: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct BudgetKillSwitchListQuery {
    #[serde(default)]
    pub(crate) scope_level: Option<String>,
    #[serde(default)]
    pub(crate) enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct BudgetLedgerListQuery {
    #[serde(default)]
    pub(crate) limit: Option<i64>,
    #[serde(default)]
    pub(crate) offset: Option<i64>,
    #[serde(default)]
    pub(crate) reservation_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) source_service: Option<String>,
    #[serde(default)]
    pub(crate) agent_id: Option<String>,
    #[serde(default)]
    pub(crate) session_id: Option<String>,
    #[serde(default)]
    pub(crate) run_id: Option<String>,
    #[serde(default)]
    pub(crate) provider: Option<String>,
    #[serde(default)]
    pub(crate) model: Option<String>,
    #[serde(default)]
    pub(crate) outcome: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct BudgetSummaryQuery {
    #[serde(default)]
    pub(crate) agent_id: Option<String>,
    #[serde(default)]
    pub(crate) session_id: Option<String>,
    #[serde(default)]
    pub(crate) run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetLedgerResponse {
    pub(crate) tenant_id: Uuid,
    pub(crate) entries: Vec<BudgetLedgerEntryRecord>,
    pub(crate) reservations: Vec<BudgetReservationView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetBucketLimitSummary {
    pub(crate) max_tokens: Option<i64>,
    pub(crate) max_cost_microusd: Option<i64>,
    pub(crate) max_rpm: Option<i64>,
    pub(crate) max_tpm: Option<i64>,
    pub(crate) enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetBucketSummary {
    pub(crate) bucket_key: String,
    pub(crate) scope_level: String,
    pub(crate) scope_key: String,
    pub(crate) reserved_held: BudgetReservedAmounts,
    pub(crate) actual_settled: BudgetReservedAmounts,
    pub(crate) total_consumed: BudgetReservedAmounts,
    pub(crate) window_requests: i64,
    pub(crate) window_tokens: i64,
    pub(crate) rate_window_started_at: DateTime<Utc>,
    pub(crate) limits: Option<BudgetBucketLimitSummary>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct BudgetSummaryTotals {
    pub(crate) reserved_held: BudgetReservedAmounts,
    pub(crate) actual_settled: BudgetReservedAmounts,
    pub(crate) ledger_entry_count: usize,
    pub(crate) open_reservation_count: usize,
    pub(crate) held_unknown_count: usize,
    pub(crate) expired_held_unknown_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BudgetSummaryResponse {
    pub(crate) tenant_id: Uuid,
    pub(crate) generated_at: DateTime<Utc>,
    pub(crate) totals: BudgetSummaryTotals,
    pub(crate) buckets: Vec<BudgetBucketSummary>,
    pub(crate) active_kill_switches: Vec<BudgetKillSwitchRecord>,
    pub(crate) reservations: Vec<BudgetReservationView>,
}

#[derive(Debug, Clone)]
pub(crate) struct DirectExternalUsageInput {
    pub(crate) idempotency_key: String,
    pub(crate) tenant_id: Uuid,
    pub(crate) scope: BudgetReservationScope,
    pub(crate) context: BudgetReservationContext,
    pub(crate) input_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) actual_cost_microusd: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct BudgetLedgerError {
    pub(crate) status: StatusCode,
    pub(crate) code: &'static str,
    pub(crate) reason: &'static str,
    pub(crate) scope_level: Option<String>,
    pub(crate) retryable: bool,
    pub(crate) retry_after_seconds: Option<i64>,
    pub(crate) message: String,
}

impl BudgetLedgerError {
    pub(crate) fn bad_request(
        code: &'static str,
        reason: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code,
            reason,
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn unprocessable(
        code: &'static str,
        reason: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code,
            reason,
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: "UNAUTHORIZED",
            reason: "authentication_required",
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn forbidden(
        code: &'static str,
        reason: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code,
            reason,
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn kill_switch_active(
        scope_level: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "KILL_SWITCH_ACTIVE",
            reason: "kill_switch_active",
            scope_level: Some(scope_level.into()),
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "RESERVATION_NOT_FOUND",
            reason: "reservation_not_found",
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn conflict(
        code: &'static str,
        reason: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code,
            reason,
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn budget_exceeded(
        scope_level: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "BUDGET_EXCEEDED",
            reason: "budget_exhausted",
            scope_level: Some(scope_level.into()),
            retryable: false,
            retry_after_seconds: None,
            message: message.into(),
        }
    }

    pub(crate) fn rate_limited(
        reason: &'static str,
        scope_level: impl Into<String>,
        retry_after_seconds: i64,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "RATE_LIMITED",
            reason,
            scope_level: Some(scope_level.into()),
            retryable: true,
            retry_after_seconds: Some(retry_after_seconds.max(1)),
            message: message.into(),
        }
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        let detail: String = message.into();
        tracing::error!(detail, "budget ledger internal error");
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "INTERNAL_ERROR",
            reason: "internal_error",
            scope_level: None,
            retryable: false,
            retry_after_seconds: None,
            message: "internal server error".to_string(),
        }
    }

    pub(crate) fn into_app_error(self) -> crate::AppError {
        crate::AppError {
            status: self.status,
            message: format!("{}: {}", self.code, self.message),
            execution_outcome_known: false,
            execution_retry_safe: false,
        }
    }
}

impl From<sqlx::Error> for BudgetLedgerError {
    fn from(error: sqlx::Error) -> Self {
        Self::internal(error.to_string())
    }
}

impl From<crate::AppError> for BudgetLedgerError {
    fn from(error: crate::AppError) -> Self {
        match error.status {
            StatusCode::UNAUTHORIZED => Self::unauthorized(error.message),
            StatusCode::FORBIDDEN => Self::forbidden("FORBIDDEN", "forbidden", error.message),
            StatusCode::BAD_REQUEST => {
                Self::bad_request("INVALID_REQUEST", "invalid_request", error.message)
            }
            StatusCode::NOT_FOUND => Self::not_found(error.message),
            StatusCode::CONFLICT => Self::conflict("CONFLICT", "conflict", error.message),
            StatusCode::TOO_MANY_REQUESTS => Self::budget_exceeded("tenant", error.message),
            _ => Self::internal(error.message),
        }
    }
}
