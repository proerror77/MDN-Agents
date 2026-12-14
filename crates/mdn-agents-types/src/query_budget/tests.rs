use super::*;
use serde_json::{Value, json};

const WIRE: &str = include_str!("receipt-v1.json");

fn int(value: u64) -> QueryBudgetInt {
    value.try_into().unwrap()
}

fn fixture() -> (QueryReservation, QueryUsageReceipt) {
    let receipt: QueryUsageReceipt = serde_json::from_str(WIRE).unwrap();
    let reservation = QueryReservation {
        budget_ref: receipt.budget_ref.clone(),
        held: QueryResourceUsage {
            cpu_ms: Some(int(500)),
            scanned_bytes: Some(int(8192)),
            shuffle_bytes: Some(int(2048)),
            spill_bytes: Some(int(0)),
            output_bytes: Some(int(1024)),
        },
    };
    (reservation, receipt)
}

#[test]
fn receipt_wire_preserves_independent_values_and_absence() {
    let (_, receipt) = fixture();
    assert_eq!(receipt.usage.cpu_ms, Some(int(0)));
    assert_eq!(receipt.usage.shuffle_bytes, None);
    assert_eq!(receipt.usage.output_bytes, None);
    assert_eq!(
        serde_json::to_value(receipt).unwrap(),
        serde_json::from_str::<Value>(WIRE).unwrap(),
    );

    let mut root_only: Value = serde_json::from_str(WIRE).unwrap();
    root_only["budget_ref"]
        .as_object_mut()
        .unwrap()
        .remove("child_grant_id");
    let receipt: QueryUsageReceipt = serde_json::from_value(root_only.clone()).unwrap();
    assert_eq!(serde_json::to_value(receipt).unwrap(), root_only);
}

#[test]
fn rejects_invalid_wire_values() {
    for value in [
        json!(-1),
        json!(1.25),
        json!("4096"),
        json!(9_007_199_254_740_992_u64),
    ] {
        let mut wire: Value = serde_json::from_str(WIRE).unwrap();
        wire["usage"]["scanned_bytes"] = value;
        assert!(serde_json::from_value::<QueryUsageReceipt>(wire).is_err());
    }
    let mut wire: Value = serde_json::from_str(WIRE).unwrap();
    wire["usage"]["scanned_bytes"] = json!(9_007_199_254_740_991_u64);
    assert!(serde_json::from_value::<QueryUsageReceipt>(wire.clone()).is_ok());
    for (field, value) in [
        ("version", json!(2)),
        ("intent_fingerprint", json!("not-a-digest")),
    ] {
        let mut mutated = wire.clone();
        mutated["budget_ref"][field] = value;
        assert!(serde_json::from_value::<QueryUsageReceipt>(mutated).is_err());
    }
    wire["usage"]["database_round_trip_ms"] = json!(40);
    assert!(serde_json::from_value::<QueryUsageReceipt>(wire).is_err());
}

#[test]
fn reserve_is_idempotent_and_each_dimension_is_bounded() {
    let (reservation, _) = fixture();
    let before_expiry = int(1_800_000_000_000);
    let lease_expiry = reservation.budget_ref.lease_expires_at_unix_ms;
    let empty = QueryResourceUsage::default();
    assert_eq!(
        reservation.reserve(None, before_expiry, reservation.held),
        Ok(ReserveDecision::Reserve)
    );
    // Replay cannot mint a fresh send right even when the window has closed.
    assert_eq!(
        reservation.reserve(Some(&reservation), lease_expiry, empty),
        Ok(ReserveDecision::Replay)
    );

    let mut changed = reservation.clone();
    changed.held.cpu_ms = Some(int(501));
    assert_eq!(
        changed.reserve(Some(&reservation), before_expiry, reservation.held),
        Err(QueryBudgetError::ReservationConflict)
    );

    let mut changed = reservation.clone();
    changed.budget_ref.intent_fingerprint = "b".repeat(64).try_into().unwrap();
    assert_eq!(
        changed.reserve(Some(&reservation), before_expiry, reservation.held),
        Err(QueryBudgetError::ReservationConflict)
    );

    let remaining = QueryResourceUsage {
        cpu_ms: None,
        ..reservation.held
    };
    assert_eq!(
        reservation.reserve(None, before_expiry, remaining),
        Err(QueryBudgetError::InvalidBounds)
    );

    // Missing hold bound on a configured dimension also fails with InvalidBounds.
    let mut missing_hold = reservation.clone();
    missing_hold.held.cpu_ms = None;
    assert_eq!(
        missing_hold.reserve(None, before_expiry, reservation.held),
        Err(QueryBudgetError::InvalidBounds)
    );

    // All-zero and empty holds are rejected as invalid bounds.
    let all_zero_hold = QueryReservation {
        budget_ref: reservation.budget_ref.clone(),
        held: QueryResourceUsage {
            cpu_ms: Some(int(0)),
            ..QueryResourceUsage::default()
        },
    };
    assert_eq!(
        all_zero_hold.reserve(
            None,
            before_expiry,
            QueryResourceUsage {
                cpu_ms: Some(int(100)),
                ..QueryResourceUsage::default()
            }
        ),
        Err(QueryBudgetError::InvalidBounds)
    );
    let empty_hold = QueryReservation {
        budget_ref: reservation.budget_ref.clone(),
        held: QueryResourceUsage::default(),
    };
    assert_eq!(
        empty_hold.reserve(None, before_expiry, QueryResourceUsage::default()),
        Err(QueryBudgetError::InvalidBounds)
    );

    let remaining = QueryResourceUsage {
        cpu_ms: Some(int(499)),
        scanned_bytes: Some(int(16384)),
        ..reservation.held
    };
    assert_eq!(
        reservation.reserve(None, before_expiry, remaining),
        Err(QueryBudgetError::InsufficientCapacity)
    );
    for (lease, deadline) in [
        (lease_expiry, int(1_800_000_003_000)),
        (int(1_800_000_003_000), lease_expiry),
    ] {
        let mut fenced = reservation.clone();
        fenced.budget_ref.lease_expires_at_unix_ms = lease;
        fenced.budget_ref.deadline_unix_ms = deadline;
        assert_eq!(
            fenced.reserve(None, lease_expiry, fenced.held),
            Err(QueryBudgetError::DispatchWindowClosed)
        );
        assert_eq!(
            fenced.check_dispatch(QueryAttemptState::Reserved, lease_expiry),
            Err(QueryBudgetError::DispatchWindowClosed)
        );
    }

    // Zero / uninitialized clock always fails closed.
    assert_eq!(
        reservation.reserve(None, int(0), reservation.held),
        Err(QueryBudgetError::DispatchWindowClosed)
    );
    assert_eq!(
        reservation.check_dispatch(QueryAttemptState::Reserved, int(0)),
        Err(QueryBudgetError::DispatchWindowClosed)
    );
}

#[test]
fn uncertain_dispatch_is_fenced_and_failed_or_cancelled_work_is_preserved() {
    let (reservation, failed) = fixture();
    let before_expiry = int(1_800_000_000_000);
    assert_eq!(
        reservation.check_dispatch(QueryAttemptState::Reserved, before_expiry),
        Ok(())
    );
    assert_eq!(
        reservation.check_dispatch(QueryAttemptState::MayHaveDispatched, before_expiry),
        Err(QueryBudgetError::NotReserved)
    );
    assert_eq!(
        reservation.check_dispatch(QueryAttemptState::ClosedBeforeDispatch, before_expiry),
        Err(QueryBudgetError::NotReserved)
    );
    for state in [
        QueryAttemptState::Reserved,
        QueryAttemptState::ClosedBeforeDispatch,
    ] {
        assert_eq!(
            reservation.reconcile(state, &failed),
            Err(QueryBudgetError::DispatchNotRecorded)
        );
    }

    let expected = ReconcileDecision::Record {
        measured: failed.usage,
        unresolved_hold: QueryResourceUsage {
            shuffle_bytes: reservation.held.shuffle_bytes,
            output_bytes: reservation.held.output_bytes,
            ..QueryResourceUsage::default()
        },
        exceeds_reservation: true,
    };
    let cancelled = QueryUsageReceipt {
        outcome: QueryUsageOutcome::Cancelled,
        ..failed.clone()
    };
    assert_eq!(
        reservation.reconcile(QueryAttemptState::MayHaveDispatched, &failed),
        Ok(expected)
    );
    assert_eq!(
        reservation.reconcile(QueryAttemptState::MayHaveDispatched, &cancelled),
        Ok(expected)
    );
    assert_eq!(
        reservation.reconcile(QueryAttemptState::Reconciled(&failed), &failed),
        Ok(ReconcileDecision::Replay)
    );
    assert_eq!(
        reservation.reconcile(QueryAttemptState::Reconciled(&failed), &cancelled),
        Err(QueryBudgetError::ReceiptConflict)
    );

    let unmeasured = QueryUsageReceipt {
        usage: QueryResourceUsage::default(),
        ..failed
    };
    assert_eq!(
        reservation.reconcile(QueryAttemptState::MayHaveDispatched, &unmeasured),
        Ok(ReconcileDecision::Record {
            measured: QueryResourceUsage::default(),
            unresolved_hold: reservation.held,
            exceeds_reservation: false,
        })
    );
}

#[test]
fn rejects_substitution_of_any_trusted_field_and_receipt_mutation() {
    let (reservation, receipt) = fixture();
    let wire: Value = serde_json::from_str(WIRE).unwrap();
    for (field, value) in wire["budget_ref"].as_object().unwrap() {
        if field == "version" {
            continue;
        }
        let replacement = match value {
            Value::Number(_) => json!(42),
            Value::String(text) if text.len() == 64 => json!("b".repeat(64)),
            Value::String(text) if Uuid::parse_str(text).is_ok() => json!(Uuid::from_u128(42)),
            Value::String(_) => json!("another-scope"),
            _ => unreachable!(),
        };
        let mut mutated = wire.clone();
        mutated["budget_ref"][field] = replacement;
        let wrong = serde_json::from_value(mutated).unwrap();
        assert_eq!(
            reservation.reconcile(QueryAttemptState::MayHaveDispatched, &wrong),
            Err(QueryBudgetError::ReceiptConflict),
            "{field}"
        );
    }
    let mut changed = receipt.clone();
    changed.usage.scanned_bytes = Some(int(8));
    assert_eq!(
        reservation.reconcile(QueryAttemptState::Reconciled(&receipt), &changed),
        Err(QueryBudgetError::ReceiptConflict)
    );
    changed = receipt.clone();
    changed.receipt_id = Uuid::from_u128(42);
    assert_eq!(
        reservation.reconcile(QueryAttemptState::Reconciled(&receipt), &changed),
        Err(QueryBudgetError::ReceiptConflict)
    );
}

#[test]
fn retry_requires_terminal_evidence_and_reserves_again_under_the_original_scope() {
    let (previous, receipt) = fixture();
    let mut retry = previous.clone();
    retry.budget_ref.attempt_id = Uuid::from_u128(9);
    retry.budget_ref.lease_id = Uuid::from_u128(10);
    retry.budget_ref.reservation_generation = int(2);

    assert_eq!(
        retry.check_retry(&previous, QueryAttemptState::MayHaveDispatched),
        Err(QueryBudgetError::RetryBlocked)
    );
    assert_eq!(
        retry.check_retry(&previous, QueryAttemptState::ClosedBeforeDispatch),
        Ok(())
    );
    let reconciled = QueryAttemptState::Reconciled(&receipt);
    assert_eq!(retry.check_retry(&previous, reconciled), Ok(()));
    assert_eq!(
        retry.reconcile(QueryAttemptState::MayHaveDispatched, &receipt),
        Err(QueryBudgetError::ReceiptConflict)
    );

    let successful = QueryUsageReceipt {
        outcome: QueryUsageOutcome::Succeeded,
        ..receipt.clone()
    };
    assert_eq!(
        retry.check_retry(&previous, QueryAttemptState::Reconciled(&successful)),
        Err(QueryBudgetError::RetryBlocked)
    );

    let mut changed = retry.clone();
    changed.budget_ref.child_grant_id = None;
    assert_eq!(
        changed.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );
    changed = retry.clone();
    changed.budget_ref.reservation_generation = int(1);
    assert_eq!(
        changed.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );

    // The remaining capacity includes the unresolved shuffle hold from attempt one.
    let remaining = QueryResourceUsage {
        shuffle_bytes: Some(int(0)),
        ..retry.held
    };
    assert_eq!(
        retry.reserve(None, int(1_800_000_000_000), remaining),
        Err(QueryBudgetError::InsufficientCapacity)
    );
}

#[test]
fn reference_conforms_to_shared_identity_and_fence_vectors() {
    #[derive(Deserialize)]
    struct Vector {
        name: String,
        field: String,
        value: Value,
        valid: bool,
    }

    let vectors: Vec<Vector> =
        serde_json::from_str(include_str!("budget-ref-v1-vectors.json")).unwrap();
    let wire: Value = serde_json::from_str(WIRE).unwrap();
    let (reservation, _) = fixture();
    for vector in vectors {
        let mut reference = wire["budget_ref"].clone();
        reference[&vector.field] = vector.value;
        match serde_json::from_value::<QueryBudgetRef>(reference) {
            Ok(budget_ref) => {
                let candidate = QueryReservation {
                    budget_ref,
                    held: reservation.held,
                };
                let (expected_validation, expected_reserve) = if vector.valid {
                    (Ok(()), Ok(ReserveDecision::Reserve))
                } else {
                    (
                        Err(QueryBudgetError::InvalidReference),
                        Err(QueryBudgetError::InvalidReference),
                    )
                };
                assert_eq!(
                    candidate.budget_ref.validate(),
                    expected_validation,
                    "{}",
                    vector.name
                );
                assert_eq!(
                    candidate.reserve(None, int(1_800_000_000_000), candidate.held),
                    expected_reserve,
                    "{}",
                    vector.name
                );
            }
            Err(error) => assert!(!vector.valid, "{}: {error}", vector.name),
        }
    }
}

#[test]
fn rejects_non_canonical_wire_uuids_numeric_tokens_and_unknown_fields() {
    for bad_uuid in [
        json!("00000000-0000-4000-8000-00000000000A"),
        json!("00000000000040008000000000000008"),
        json!("{00000000-0000-4000-8000-000000000008}"),
        json!("urn:uuid:00000000-0000-4000-8000-000000000008"),
        json!([0, 0, 0, 0, 0, 0, 64, 0, 128, 0, 0, 0, 0, 0, 0, 8]),
        json!("00000000-0000-0000-0000-000000000000"),
    ] {
        let mut wire: Value = serde_json::from_str(WIRE).unwrap();
        wire["receipt_id"] = bad_uuid.clone();
        assert!(
            serde_json::from_value::<QueryUsageReceipt>(wire).is_err(),
            "receipt_id accepted {bad_uuid}"
        );

        let mut child_wire: Value = serde_json::from_str(WIRE).unwrap();
        child_wire["budget_ref"]["child_grant_id"] = bad_uuid.clone();
        assert!(
            serde_json::from_value::<QueryUsageReceipt>(child_wire).is_err(),
            "child_grant_id accepted {bad_uuid}"
        );
    }

    // Explicit null on optional fields decodes to None and round-trips as omitted.
    let mut nullable: Value = serde_json::from_str(WIRE).unwrap();
    nullable["budget_ref"]["child_grant_id"] = Value::Null;
    nullable["usage"]["shuffle_bytes"] = Value::Null;
    let decoded: QueryUsageReceipt = serde_json::from_value(nullable).unwrap();
    assert_eq!(decoded.budget_ref.child_grant_id, None);
    assert_eq!(decoded.usage.shuffle_bytes, None);
    let round_tripped = serde_json::to_value(&decoded).unwrap();
    assert!(round_tripped["budget_ref"].get("child_grant_id").is_none());
    assert!(round_tripped["usage"].get("shuffle_bytes").is_none());

    // Integral float, exponent, and negative-zero tokens are rejected on version and QueryBudgetInt.
    for token in ["1.0", "1e0", "-0"] {
        let raw = WIRE.replace("\"version\": 1", &format!("\"version\": {token}"));
        assert!(
            serde_json::from_str::<QueryUsageReceipt>(&raw).is_err(),
            "version accepted {token}"
        );
    }
    for token in ["1.0", "1e3", "-0"] {
        let raw = WIRE.replace(
            "\"scanned_bytes\": 4096",
            &format!("\"scanned_bytes\": {token}"),
        );
        assert!(
            serde_json::from_str::<QueryUsageReceipt>(&raw).is_err(),
            "QueryBudgetInt accepted {token}"
        );
    }

    // Unknown fields are rejected on budget_ref and top-level QueryUsageReceipt.
    let mut extra_ref: Value = serde_json::from_str(WIRE).unwrap();
    extra_ref["budget_ref"]["unexpected"] = json!(true);
    assert!(serde_json::from_value::<QueryUsageReceipt>(extra_ref).is_err());

    let mut extra_top: Value = serde_json::from_str(WIRE).unwrap();
    extra_top["unexpected"] = json!(true);
    assert!(serde_json::from_value::<QueryUsageReceipt>(extra_top).is_err());
}

#[test]
fn in_memory_validation_and_retry_and_reconcile_edge_cases() {
    let (previous, receipt) = fixture();
    let before_expiry = int(1_800_000_000_000);
    let mut retry = previous.clone();
    retry.budget_ref.attempt_id = Uuid::from_u128(9);
    retry.budget_ref.lease_id = Uuid::from_u128(10);
    retry.budget_ref.reservation_generation = int(2);
    let reconciled = QueryAttemptState::Reconciled(&receipt);

    // Invalid in-memory retry fields fail closed with InvalidReference.
    let mut nil_attempt = retry.clone();
    nil_attempt.budget_ref.attempt_id = Uuid::nil();
    assert_eq!(
        nil_attempt.check_retry(&previous, reconciled),
        Err(QueryBudgetError::InvalidReference)
    );
    let mut nil_lease = retry.clone();
    nil_lease.budget_ref.lease_id = Uuid::nil();
    assert_eq!(
        nil_lease.check_retry(&previous, reconciled),
        Err(QueryBudgetError::InvalidReference)
    );
    let mut zero_lease = retry.clone();
    zero_lease.budget_ref.lease_expires_at_unix_ms = int(0);
    assert_eq!(
        zero_lease.check_retry(&previous, reconciled),
        Err(QueryBudgetError::InvalidReference)
    );
    let mut zero_deadline = retry.clone();
    zero_deadline.budget_ref.deadline_unix_ms = int(0);
    assert_eq!(
        zero_deadline.check_retry(&previous, reconciled),
        Err(QueryBudgetError::InvalidReference)
    );
    assert_eq!(
        zero_deadline.check_dispatch(QueryAttemptState::Reserved, before_expiry),
        Err(QueryBudgetError::InvalidReference)
    );
    assert_eq!(
        zero_deadline.reconcile(QueryAttemptState::MayHaveDispatched, &receipt),
        Err(QueryBudgetError::InvalidReference)
    );

    // Nil receipt_id fails closed in validate(), reconcile(), and check_retry().
    let mut nil_receipt = receipt.clone();
    nil_receipt.receipt_id = Uuid::nil();
    assert_eq!(
        nil_receipt.validate(),
        Err(QueryBudgetError::InvalidReceipt)
    );
    assert_eq!(
        previous.reconcile(QueryAttemptState::MayHaveDispatched, &nil_receipt),
        Err(QueryBudgetError::InvalidReceipt)
    );
    assert_eq!(
        retry.check_retry(&previous, QueryAttemptState::Reconciled(&nil_receipt)),
        Err(QueryBudgetError::InvalidReceipt)
    );

    // Retry rejects Reserved state and mismatched receipt budget_ref.
    assert_eq!(
        retry.check_retry(&previous, QueryAttemptState::Reserved),
        Err(QueryBudgetError::RetryBlocked)
    );
    let mut wrong_ref_receipt = receipt.clone();
    wrong_ref_receipt.budget_ref.attempt_id = Uuid::from_u128(99);
    assert_eq!(
        retry.check_retry(&previous, QueryAttemptState::Reconciled(&wrong_ref_receipt)),
        Err(QueryBudgetError::RetryBlocked)
    );

    // Retry rejects extending deadline, reusing attempt/lease, mutating held, or skipping generation.
    let mut extended = retry.clone();
    extended.budget_ref.deadline_unix_ms = int(previous.budget_ref.deadline_unix_ms.get() + 1);
    assert_eq!(
        extended.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );
    let mut reused_attempt = retry.clone();
    reused_attempt.budget_ref.attempt_id = previous.budget_ref.attempt_id;
    assert_eq!(
        reused_attempt.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );
    let mut reused_lease = retry.clone();
    reused_lease.budget_ref.lease_id = previous.budget_ref.lease_id;
    assert_eq!(
        reused_lease.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );
    let mut mutated_held = retry.clone();
    mutated_held.held.cpu_ms = Some(int(600));
    assert_eq!(
        mutated_held.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );
    let mut skipped_gen = retry.clone();
    skipped_gen.budget_ref.reservation_generation = int(3);
    assert_eq!(
        skipped_gen.check_retry(&previous, reconciled),
        Err(QueryBudgetError::ReservationConflict)
    );

    // Retry at max-safe generation cannot advance past QueryBudgetInt::MAX.
    let mut max_prev = previous.clone();
    max_prev.budget_ref.reservation_generation = int(QueryBudgetInt::MAX);
    let mut max_retry = retry.clone();
    max_retry.budget_ref.reservation_generation = int(QueryBudgetInt::MAX);
    assert_eq!(
        max_retry.check_retry(&max_prev, QueryAttemptState::ClosedBeforeDispatch),
        Err(QueryBudgetError::ReservationConflict)
    );

    // Unconfigured dimension with positive measured usage neither creates unresolved_hold nor triggers overrun.
    let mut unconfigured = previous.clone();
    unconfigured.held.output_bytes = None;
    let mut measured_unconfigured = receipt.clone();
    measured_unconfigured.usage = QueryResourceUsage {
        cpu_ms: Some(int(100)),
        scanned_bytes: Some(int(100)),
        shuffle_bytes: Some(int(100)),
        spill_bytes: Some(int(0)),
        output_bytes: Some(int(1024)),
    };
    assert_eq!(
        unconfigured.reconcile(QueryAttemptState::MayHaveDispatched, &measured_unconfigured),
        Ok(ReconcileDecision::Record {
            measured: measured_unconfigured.usage,
            unresolved_hold: QueryResourceUsage::default(),
            exceeds_reservation: false,
        })
    );

    // Ergonomic helpers and Display / Error impls.
    assert_eq!(QueryBudgetInt::MAX, 9_007_199_254_740_991);
    assert_eq!(
        previous.budget_ref.intent_fingerprint.as_str(),
        previous.budget_ref.intent_fingerprint.as_ref()
    );
    let err: &dyn std::error::Error = &QueryBudgetError::InvalidBounds;
    assert!(!err.to_string().is_empty());
}
