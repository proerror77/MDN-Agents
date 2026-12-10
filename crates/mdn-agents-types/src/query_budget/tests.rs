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
        Err(QueryBudgetError::InsufficientCapacity)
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
