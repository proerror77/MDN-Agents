//! V1 query budget wire types and pure validation for the future Agents/Foundry
//! transaction boundary. These functions do not authenticate, admit or dispatch work.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub struct QueryBudgetVersion(u8);

impl QueryBudgetVersion {
    pub const V1: Self = Self(1);
}

impl TryFrom<u8> for QueryBudgetVersion {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        if value == 1 {
            Ok(Self::V1)
        } else {
            Err("unsupported query budget version")
        }
    }
}

impl From<QueryBudgetVersion> for u8 {
    fn from(value: QueryBudgetVersion) -> Self {
        value.0
    }
}

/// Nonnegative integer representable exactly by both Rust and JavaScript JSON clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct QueryBudgetInt(u64);

impl TryFrom<u64> for QueryBudgetInt {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value < (1 << 53) {
            Ok(Self(value))
        } else {
            Err("query budget integer exceeds JSON safe range")
        }
    }
}

impl From<QueryBudgetInt> for u64 {
    fn from(value: QueryBudgetInt) -> Self {
        value.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct QueryIntentFingerprint(String);

impl TryFrom<String> for QueryIntentFingerprint {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() == 64
            && value
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            Ok(Self(value))
        } else {
            Err("expected a lowercase hex SHA-256 query intent fingerprint")
        }
    }
}

impl From<QueryIntentFingerprint> for String {
    fn from(value: QueryIntentFingerprint) -> Self {
        value.0
    }
}

/// Compare every field against the trusted persisted reference. Decoding
/// this value gives no caller authority to select any of its fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryBudgetRef {
    pub version: QueryBudgetVersion,
    pub tenant_id: Uuid,
    pub actor_id: String,
    pub installation_id: String,
    pub ontology_id: String,
    pub original_run_id: Uuid,
    pub root_grant_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_grant_id: Option<Uuid>,
    pub operation_id: Uuid,
    pub attempt_id: Uuid,
    pub reservation_generation: QueryBudgetInt,
    pub lease_id: Uuid,
    pub lease_expires_at_unix_ms: QueryBudgetInt,
    pub deadline_unix_ms: QueryBudgetInt,
    pub intent_fingerprint: QueryIntentFingerprint,
}

impl QueryBudgetRef {
    /// Validate reference invariants after decoding or server-side construction.
    /// Authentication, stored binding, and the live dispatch window are separate checks.
    pub fn validate(&self) -> Result<(), QueryBudgetError> {
        let ids = [
            self.tenant_id,
            self.original_run_id,
            self.root_grant_id,
            self.operation_id,
            self.attempt_id,
            self.lease_id,
        ];
        if ids.iter().any(Uuid::is_nil)
            || self
                .child_grant_id
                .is_some_and(|id| id.is_nil() || id == self.root_grant_id)
            || self.reservation_generation.0 == 0
            || self.lease_expires_at_unix_ms.0 == 0
            || self.deadline_unix_ms.0 == 0
            || [&self.actor_id, &self.installation_id, &self.ontology_id]
                .into_iter()
                .any(|id| {
                    id.is_empty()
                        || id.len() > 200
                        || id.contains('\0')
                        || id.trim_matches(|ch: char| ch.is_whitespace() || ch == '\u{feff}') != id
                })
        {
            return Err(QueryBudgetError::InvalidReference);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryResourceUsage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_ms: Option<QueryBudgetInt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scanned_bytes: Option<QueryBudgetInt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shuffle_bytes: Option<QueryBudgetInt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spill_bytes: Option<QueryBudgetInt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<QueryBudgetInt>,
}

impl QueryResourceUsage {
    fn dimensions(self) -> [Option<QueryBudgetInt>; 5] {
        [
            self.cpu_ms,
            self.scanned_bytes,
            self.shuffle_bytes,
            self.spill_bytes,
            self.output_bytes,
        ]
    }

    fn has_positive_dimension(self) -> bool {
        self.dimensions()
            .into_iter()
            .flatten()
            .any(|value| value.0 > 0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryUsageOutcome {
    Succeeded,
    Failed,
    Cancelled,
}

/// Authenticated terminal evidence. Missing measurements stay unknown even
/// when the query itself has a known terminal outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryUsageReceipt {
    pub budget_ref: QueryBudgetRef,
    pub receipt_id: Uuid,
    pub outcome: QueryUsageOutcome,
    pub usage: QueryResourceUsage,
}

/// Immutable input to a reservation. The store must key by tenant, operation,
/// and attempt and compare the entire input on replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryReservation {
    pub budget_ref: QueryBudgetRef,
    pub held: QueryResourceUsage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryAttemptState<'a> {
    Reserved,
    ClosedBeforeDispatch,
    MayHaveDispatched,
    Reconciled(&'a QueryUsageReceipt),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveDecision {
    Reserve,
    Replay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileDecision {
    Replay,
    Record {
        measured: QueryResourceUsage,
        unresolved_hold: QueryResourceUsage,
        exceeds_reservation: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryBudgetError {
    InvalidReference,
    InvalidReceipt,
    ReservationConflict,
    ReceiptConflict,
    InsufficientCapacity,
    DispatchWindowClosed,
    NotReserved,
    DispatchNotRecorded,
    RetryBlocked,
}

impl QueryReservation {
    /// Validate admission against the minimum remaining capacity across the
    /// locked lineage. A configured dimension requires an explicit bound.
    pub fn reserve(
        &self,
        previous: Option<&Self>,
        now_unix_ms: QueryBudgetInt,
        remaining: QueryResourceUsage,
    ) -> Result<ReserveDecision, QueryBudgetError> {
        if let Some(previous) = previous {
            return if self == previous {
                Ok(ReserveDecision::Replay)
            } else {
                Err(QueryBudgetError::ReservationConflict)
            };
        }
        self.budget_ref.validate()?;
        self.check_window(now_unix_ms)?;

        let covered = self
            .held
            .dimensions()
            .into_iter()
            .zip(remaining.dimensions())
            .all(|(hold, capacity)| match (hold, capacity) {
                (None, None) => true,
                (Some(hold), Some(capacity)) => hold <= capacity,
                _ => false,
            });
        if !covered || !self.held.has_positive_dimension() {
            return Err(QueryBudgetError::InsufficientCapacity);
        }
        Ok(ReserveDecision::Reserve)
    }

    fn check_window(&self, now_unix_ms: QueryBudgetInt) -> Result<(), QueryBudgetError> {
        if now_unix_ms >= self.budget_ref.lease_expires_at_unix_ms
            || now_unix_ms >= self.budget_ref.deadline_unix_ms
        {
            return Err(QueryBudgetError::DispatchWindowClosed);
        }
        Ok(())
    }

    /// Check eligibility to atomically record MayHaveDispatched. Only the
    /// fresh committed transition can issue a send right.
    pub fn check_dispatch(
        &self,
        state: QueryAttemptState<'_>,
        now_unix_ms: QueryBudgetInt,
    ) -> Result<(), QueryBudgetError> {
        if state != QueryAttemptState::Reserved {
            return Err(QueryBudgetError::NotReserved);
        }
        self.check_window(now_unix_ms)
    }

    /// Check a new attempt against the latest durable reservation for the
    /// operation. The store must still check authorization and reserve fresh
    /// capacity with every prior charge and unresolved hold included.
    pub fn check_retry(
        &self,
        previous: &Self,
        state: QueryAttemptState<'_>,
    ) -> Result<(), QueryBudgetError> {
        match state {
            QueryAttemptState::ClosedBeforeDispatch => {}
            QueryAttemptState::Reconciled(receipt)
                if receipt.budget_ref == previous.budget_ref
                    && matches!(
                        receipt.outcome,
                        QueryUsageOutcome::Failed | QueryUsageOutcome::Cancelled
                    ) => {}
            _ => return Err(QueryBudgetError::RetryBlocked),
        }
        let next = &self.budget_ref;
        let prior = &previous.budget_ref;
        if next.tenant_id != prior.tenant_id
            || next.actor_id != prior.actor_id
            || next.installation_id != prior.installation_id
            || next.ontology_id != prior.ontology_id
            || next.original_run_id != prior.original_run_id
            || next.root_grant_id != prior.root_grant_id
            || next.child_grant_id != prior.child_grant_id
            || next.operation_id != prior.operation_id
            || next.intent_fingerprint != prior.intent_fingerprint
            || self.held != previous.held
            || next.deadline_unix_ms > prior.deadline_unix_ms
            || next.attempt_id == prior.attempt_id
            || next.lease_id == prior.lease_id
            || next.reservation_generation.0 != prior.reservation_generation.0 + 1
        {
            return Err(QueryBudgetError::ReservationConflict);
        }
        Ok(())
    }

    /// Reconcile authenticated terminal evidence against a persisted attempt.
    /// A failure, cancellation, late arrival or overrun preserves measured work.
    pub fn reconcile(
        &self,
        state: QueryAttemptState<'_>,
        receipt: &QueryUsageReceipt,
    ) -> Result<ReconcileDecision, QueryBudgetError> {
        if receipt.budget_ref != self.budget_ref {
            return Err(QueryBudgetError::ReceiptConflict);
        }
        if receipt.receipt_id.is_nil() {
            return Err(QueryBudgetError::InvalidReceipt);
        }
        match state {
            QueryAttemptState::Reconciled(previous) if previous == receipt => {
                return Ok(ReconcileDecision::Replay);
            }
            QueryAttemptState::Reconciled(_) => return Err(QueryBudgetError::ReceiptConflict),
            QueryAttemptState::MayHaveDispatched => {}
            QueryAttemptState::Reserved | QueryAttemptState::ClosedBeforeDispatch => {
                return Err(QueryBudgetError::DispatchNotRecorded);
            }
        }
        let measured = receipt.usage;
        let held = self.held;
        let unresolved_hold = QueryResourceUsage {
            cpu_ms: held.cpu_ms.filter(|_| measured.cpu_ms.is_none()),
            scanned_bytes: held
                .scanned_bytes
                .filter(|_| measured.scanned_bytes.is_none()),
            shuffle_bytes: held
                .shuffle_bytes
                .filter(|_| measured.shuffle_bytes.is_none()),
            spill_bytes: held.spill_bytes.filter(|_| measured.spill_bytes.is_none()),
            output_bytes: held
                .output_bytes
                .filter(|_| measured.output_bytes.is_none()),
        };
        let exceeds_reservation = measured
            .dimensions()
            .into_iter()
            .zip(held.dimensions())
            .any(|(usage, hold)| usage.is_some_and(|usage| hold.is_some_and(|hold| usage > hold)));
        Ok(ReconcileDecision::Record {
            measured,
            unresolved_hold,
            exceeds_reservation,
        })
    }
}

#[cfg(test)]
mod tests;
