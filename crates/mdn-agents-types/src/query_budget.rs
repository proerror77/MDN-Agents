//! V1 query budget wire types and pure validation for the future Agents/Foundry
//! transaction boundary. These functions do not authenticate, admit or dispatch work.

use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod canonical_uuid {
    use std::fmt;

    use serde::de::{Error, Visitor};
    use serde::{Deserializer, Serializer};
    use uuid::Uuid;

    pub(super) fn parse_canonical_nonnil_uuid(value: &str) -> Result<Uuid, &'static str> {
        let bytes = value.as_bytes();
        if bytes.len() != 36 {
            return Err("expected a canonical 36-byte lowercase hyphenated UUID string");
        }
        for (index, &byte) in bytes.iter().enumerate() {
            let valid = match index {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
            };
            if !valid {
                return Err("expected a canonical 36-byte lowercase hyphenated UUID string");
            }
        }
        let parsed = Uuid::parse_str(value)
            .map_err(|_| "expected a canonical 36-byte lowercase hyphenated UUID string")?;
        if parsed.is_nil() {
            return Err("expected a non-nil UUID");
        }
        Ok(parsed)
    }

    pub fn serialize<S>(value: &Uuid, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut buffer = Uuid::encode_buffer();
        serializer.serialize_str(value.hyphenated().encode_lower(&mut buffer))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Uuid, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct CanonicalUuidVisitor;

        impl Visitor<'_> for CanonicalUuidVisitor {
            type Value = Uuid;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a canonical lowercase hyphenated non-nil UUID string")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: Error,
            {
                parse_canonical_nonnil_uuid(value).map_err(E::custom)
            }
        }

        deserializer.deserialize_str(CanonicalUuidVisitor)
    }
}

mod option_canonical_uuid {
    use std::fmt;

    use serde::de::{Error, Visitor};
    use serde::{Deserializer, Serializer};
    use uuid::Uuid;

    use super::canonical_uuid::parse_canonical_nonnil_uuid;

    pub fn serialize<S>(value: &Option<Uuid>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(uuid) => super::canonical_uuid::serialize(uuid, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Uuid>, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct OptionCanonicalUuidVisitor;

        impl<'de> Visitor<'de> for OptionCanonicalUuidVisitor {
            type Value = Option<Uuid>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("null or a canonical lowercase hyphenated non-nil UUID string")
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: Error,
            {
                Ok(None)
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: Error,
            {
                Ok(None)
            }

            fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
            where
                D2: Deserializer<'de>,
            {
                super::canonical_uuid::deserialize(deserializer).map(Some)
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: Error,
            {
                parse_canonical_nonnil_uuid(value)
                    .map(Some)
                    .map_err(E::custom)
            }
        }

        deserializer.deserialize_option(OptionCanonicalUuidVisitor)
    }
}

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

impl QueryBudgetInt {
    pub const MAX: u64 = (1 << 53) - 1;

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl TryFrom<u64> for QueryBudgetInt {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value <= Self::MAX {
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

impl QueryIntentFingerprint {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for QueryIntentFingerprint {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<QueryIntentFingerprint> for String {
    fn from(value: QueryIntentFingerprint) -> Self {
        value.0
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawQueryBudgetRef {
    version: QueryBudgetVersion,
    #[serde(with = "canonical_uuid")]
    tenant_id: Uuid,
    actor_id: String,
    installation_id: String,
    ontology_id: String,
    #[serde(with = "canonical_uuid")]
    original_run_id: Uuid,
    #[serde(with = "canonical_uuid")]
    root_grant_id: Uuid,
    #[serde(default, with = "option_canonical_uuid")]
    child_grant_id: Option<Uuid>,
    #[serde(with = "canonical_uuid")]
    operation_id: Uuid,
    #[serde(with = "canonical_uuid")]
    attempt_id: Uuid,
    reservation_generation: QueryBudgetInt,
    #[serde(with = "canonical_uuid")]
    lease_id: Uuid,
    lease_expires_at_unix_ms: QueryBudgetInt,
    deadline_unix_ms: QueryBudgetInt,
    intent_fingerprint: QueryIntentFingerprint,
}

/// Compare every field against the trusted persisted reference. Decoding
/// this value gives no caller authority to select any of its fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawQueryBudgetRef")]
pub struct QueryBudgetRef {
    pub version: QueryBudgetVersion,
    #[serde(with = "canonical_uuid")]
    pub tenant_id: Uuid,
    pub actor_id: String,
    pub installation_id: String,
    pub ontology_id: String,
    #[serde(with = "canonical_uuid")]
    pub original_run_id: Uuid,
    #[serde(with = "canonical_uuid")]
    pub root_grant_id: Uuid,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "option_canonical_uuid"
    )]
    pub child_grant_id: Option<Uuid>,
    #[serde(with = "canonical_uuid")]
    pub operation_id: Uuid,
    #[serde(with = "canonical_uuid")]
    pub attempt_id: Uuid,
    pub reservation_generation: QueryBudgetInt,
    #[serde(with = "canonical_uuid")]
    pub lease_id: Uuid,
    pub lease_expires_at_unix_ms: QueryBudgetInt,
    pub deadline_unix_ms: QueryBudgetInt,
    pub intent_fingerprint: QueryIntentFingerprint,
}

impl TryFrom<RawQueryBudgetRef> for QueryBudgetRef {
    type Error = QueryBudgetError;

    fn try_from(raw: RawQueryBudgetRef) -> Result<Self, Self::Error> {
        let budget_ref = Self {
            version: raw.version,
            tenant_id: raw.tenant_id,
            actor_id: raw.actor_id,
            installation_id: raw.installation_id,
            ontology_id: raw.ontology_id,
            original_run_id: raw.original_run_id,
            root_grant_id: raw.root_grant_id,
            child_grant_id: raw.child_grant_id,
            operation_id: raw.operation_id,
            attempt_id: raw.attempt_id,
            reservation_generation: raw.reservation_generation,
            lease_id: raw.lease_id,
            lease_expires_at_unix_ms: raw.lease_expires_at_unix_ms,
            deadline_unix_ms: raw.deadline_unix_ms,
            intent_fingerprint: raw.intent_fingerprint,
        };
        budget_ref.validate()?;
        Ok(budget_ref)
    }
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawQueryUsageReceipt {
    budget_ref: QueryBudgetRef,
    #[serde(with = "canonical_uuid")]
    receipt_id: Uuid,
    outcome: QueryUsageOutcome,
    usage: QueryResourceUsage,
}

/// Authenticated terminal evidence. Missing measurements stay unknown even
/// when the query itself has a known terminal outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawQueryUsageReceipt")]
pub struct QueryUsageReceipt {
    pub budget_ref: QueryBudgetRef,
    #[serde(with = "canonical_uuid")]
    pub receipt_id: Uuid,
    pub outcome: QueryUsageOutcome,
    pub usage: QueryResourceUsage,
}

impl QueryUsageReceipt {
    /// Validate receipt and embedded reference invariants after decoding or
    /// server-side construction.
    pub fn validate(&self) -> Result<(), QueryBudgetError> {
        self.budget_ref.validate()?;
        if self.receipt_id.is_nil() {
            return Err(QueryBudgetError::InvalidReceipt);
        }
        Ok(())
    }
}

impl TryFrom<RawQueryUsageReceipt> for QueryUsageReceipt {
    type Error = QueryBudgetError;

    fn try_from(raw: RawQueryUsageReceipt) -> Result<Self, Self::Error> {
        let receipt = Self {
            budget_ref: raw.budget_ref,
            receipt_id: raw.receipt_id,
            outcome: raw.outcome,
            usage: raw.usage,
        };
        receipt.validate()?;
        Ok(receipt)
    }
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
    InvalidBounds,
    ReservationConflict,
    ReceiptConflict,
    InsufficientCapacity,
    DispatchWindowClosed,
    NotReserved,
    DispatchNotRecorded,
    RetryBlocked,
}

impl fmt::Display for QueryBudgetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidReference => "invalid query budget reference",
            Self::InvalidReceipt => "invalid query usage receipt",
            Self::InvalidBounds => "invalid query budget resource bounds",
            Self::ReservationConflict => "query budget reservation conflict",
            Self::ReceiptConflict => "query usage receipt conflict",
            Self::InsufficientCapacity => "insufficient query budget capacity",
            Self::DispatchWindowClosed => "query budget dispatch window closed",
            Self::NotReserved => "query budget attempt is not in reserved state",
            Self::DispatchNotRecorded => "query dispatch was not recorded for this attempt",
            Self::RetryBlocked => "query budget retry is blocked",
        };
        f.write_str(message)
    }
}

impl std::error::Error for QueryBudgetError {}

impl QueryReservation {
    /// Validate admission against the minimum remaining capacity across the
    /// locked lineage. A configured dimension requires an explicit bound.
    pub fn reserve(
        &self,
        previous: Option<&Self>,
        now_unix_ms: QueryBudgetInt,
        remaining: QueryResourceUsage,
    ) -> Result<ReserveDecision, QueryBudgetError> {
        self.budget_ref.validate()?;
        if let Some(previous) = previous {
            return if self == previous {
                Ok(ReserveDecision::Replay)
            } else {
                Err(QueryBudgetError::ReservationConflict)
            };
        }
        self.check_window(now_unix_ms)?;

        if !self.held.has_positive_dimension() {
            return Err(QueryBudgetError::InvalidBounds);
        }

        let mut insufficient = false;
        for (hold, capacity) in self
            .held
            .dimensions()
            .into_iter()
            .zip(remaining.dimensions())
        {
            match (hold, capacity) {
                (None, None) => {}
                (Some(hold), Some(capacity)) => {
                    if hold > capacity {
                        insufficient = true;
                    }
                }
                (Some(_), None) | (None, Some(_)) => {
                    return Err(QueryBudgetError::InvalidBounds);
                }
            }
        }
        if insufficient {
            return Err(QueryBudgetError::InsufficientCapacity);
        }
        Ok(ReserveDecision::Reserve)
    }

    fn check_window(&self, now_unix_ms: QueryBudgetInt) -> Result<(), QueryBudgetError> {
        if now_unix_ms.0 == 0
            || now_unix_ms >= self.budget_ref.lease_expires_at_unix_ms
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
        self.budget_ref.validate()?;
        if !self.held.has_positive_dimension() {
            return Err(QueryBudgetError::InvalidBounds);
        }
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
        previous.budget_ref.validate()?;
        self.budget_ref.validate()?;
        if !self.held.has_positive_dimension() || !previous.held.has_positive_dimension() {
            return Err(QueryBudgetError::InvalidBounds);
        }
        match state {
            QueryAttemptState::ClosedBeforeDispatch => {}
            QueryAttemptState::Reconciled(receipt) => {
                if receipt.receipt_id.is_nil() {
                    return Err(QueryBudgetError::InvalidReceipt);
                }
                if receipt.budget_ref != previous.budget_ref
                    || !matches!(
                        receipt.outcome,
                        QueryUsageOutcome::Failed | QueryUsageOutcome::Cancelled
                    )
                {
                    return Err(QueryBudgetError::RetryBlocked);
                }
            }
            _ => return Err(QueryBudgetError::RetryBlocked),
        }
        let next = &self.budget_ref;
        let prior = &previous.budget_ref;
        if next.version != prior.version
            || next.tenant_id != prior.tenant_id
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
            || prior.reservation_generation.0.checked_add(1) != Some(next.reservation_generation.0)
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
        self.budget_ref.validate()?;
        if receipt.budget_ref != self.budget_ref {
            return Err(QueryBudgetError::ReceiptConflict);
        }
        receipt.validate()?;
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
