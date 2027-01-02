//! Outstanding remote work is independent of the local workflow status.
//! The run lock orders cancellation and turn creation. A short-lived claim,
//! never a transaction, spans the remote interrupt.
use crate::{
    AdapterExecutionContext, AppError, AppState, WorkflowRun, new_audit_log,
    store_backend::{MemoryStore, StoreBackend},
};
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::Row;
use uuid::Uuid;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static FAIL_INTERRUPT_WRITE: ();
}

#[derive(Clone)]
struct TurnTarget {
    run: Uuid,
    // Ambiguous legacy references may be stopped but are never session-visible.
    step: Option<Uuid>,
    session: Option<Uuid>,
    attempt: Option<Uuid>,
    reference: String,
}

#[derive(Default)]
pub(crate) struct Interrupts {
    pub(crate) total: usize,
    pub(crate) confirmed: usize,
}

impl Interrupts {
    pub(crate) fn acknowledged(&self) -> bool {
        self.total > 0 && self.total == self.confirmed
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TurnPhase {
    Creating,
    Published,
    Pending,
}

pub(crate) struct InterruptRecord {
    target: TurnTarget,
    phase: TurnPhase,
    claim: Option<(Uuid, DateTime<Utc>)>,
    confirmed: bool,
}

type Key = (Uuid, Uuid, String);

impl TurnTarget {
    fn key(&self, tenant: Uuid) -> Key {
        (tenant, self.run, self.reference.clone())
    }

    fn register(
        self,
        tenant: Uuid,
        store: &mut MemoryStore,
        phase: TurnPhase,
    ) -> &mut InterruptRecord {
        let record = store
            .turn_interrupts
            .entry(self.key(tenant))
            .or_insert(InterruptRecord {
                target: self,
                phase,
                claim: None,
                confirmed: false,
            });
        if phase == TurnPhase::Pending {
            record.phase = phase;
        }
        record
    }
}

// A duplicate without trusted registration still needs one transport call.
// Do not assign either worker the other session's audit record.
fn register_snapshot(tenant: Uuid, store: &mut MemoryStore, targets: Vec<(TurnTarget, bool)>) {
    let mut unique = std::collections::HashMap::new();
    for (target, confirmed) in targets {
        unique
            .entry(target.key(tenant))
            .and_modify(|(t, done): &mut (TurnTarget, bool)| {
                t.step = None;
                t.session = None;
                t.attempt = None;
                *done |= confirmed;
            })
            .or_insert((target, confirmed));
    }
    for (target, confirmed) in unique.into_values() {
        target.register(tenant, store, TurnPhase::Pending).confirmed |= confirmed;
    }
}

fn step_target(run: &WorkflowRun, step: &crate::WorkflowStepRun) -> Option<TurnTarget> {
    if step.workflow_run_id != run.id
        || (run.execution_strategy != "delegated_runtime" && step.step_type != "delegated_runtime")
    {
        return None;
    }
    Some(TurnTarget {
        run: run.id,
        step: Some(step.id),
        session: Some(step.session_id.unwrap_or(run.primary_session_id)),
        attempt: step.active_attempt_id,
        reference: step
            .external_run_ref
            .clone()
            .filter(|s| !s.trim().is_empty())?,
    })
}

// Mirrors capture_workflow_turn_interrupts in 0117. Caller holds the memory
// write lock and has not yet cancelled or released any step.
pub(crate) fn capture(tenant: Uuid, store: &mut MemoryStore, run: &WorkflowRun) {
    if run.runtime_adapter.as_deref() != Some("codex_app_server") {
        return;
    }
    for ((t, id, _), record) in &mut store.turn_interrupts {
        if *t == tenant && *id == run.id && record.phase == TurnPhase::Creating {
            record.phase = TurnPhase::Pending;
        }
    }
    let mut missing = Vec::new();
    for step in store
        .workflow_step_runs
        .values()
        .filter(|s| !crate::workflow_step_status_terminal(&s.status))
    {
        let Some(target) = step_target(run, step) else {
            continue;
        };
        if let Some(record) = store.turn_interrupts.get_mut(&target.key(tenant)) {
            // Publication retains the creator, even after another poll attempt.
            // A copied reference cannot reactivate a superseded turn.
            if record.target.step == target.step {
                record.phase = TurnPhase::Pending;
            }
        } else {
            missing.push((target, false));
        }
    }
    register_snapshot(tenant, store, missing);
}

// Restore only verifiable legacy work, before retrying a previous stop.
// A locally cancelled step can still have a nonterminal remote poll.
fn restore_stopped(tenant: Uuid, store: &mut MemoryStore, run: &WorkflowRun) {
    if !run.stops_steps()
        || run.runtime_adapter.as_deref() != Some("codex_app_server")
        || store
            .turn_interrupts
            .keys()
            .any(|(t, r, _)| *t == tenant && *r == run.id)
    {
        return;
    }
    let targets = store
        .workflow_step_runs
        .values()
        .filter_map(|step| {
            let target = step_target(run, step)?;
            let attempt = target.attempt?;
            let (thread, turn) = target.reference.split_once(':')?;
            if !matches!(
                step.status.as_str(),
                "running"
                    | "waiting_approval"
                    | "queued"
                    | "cancelled"
                    | "canceled"
                    | "requires_action"
            ) {
                return None;
            }
            let exact = |c: &crate::CodexAppServerRun| {
                c.thread_id.as_deref() == Some(thread) && c.turn_id.as_deref() == Some(turn)
            };
            let create = store.codex_app_server_runs.values().find(|c| {
                let metadata = &c.request["metadata"];
                exact(c)
                    && c.operation == "delegated_runtime.turn.create"
                    && metadata["workflow_run_id"] == json!(run.id)
                    && metadata["workflow_step_run_id"] == json!(step.id)
                    && metadata["attempt_id"] == json!(attempt)
            })?;
            let out = &step.output_payload["delegated_runtime"];
            let confirms = |kind: &str, data: &serde_json::Value| {
                matches!(
                    kind,
                    "workflow.run.cancelled" | "workflow.run.cancel_requested"
                ) && data["external_run_ref"] == target.reference
                    && terminal_status(data["remote_interrupt_state"].as_str())
            };
            let settled = terminal_status(create.response["status"].as_str())
                || (out["external_run_ref"] == target.reference
                    && (out["cancel_acknowledged"] == true
                        || terminal_status(out["poll"]["status"].as_str())))
                || store.codex_app_server_runs.values().any(|c| {
                    exact(c)
                        && c.operation == "delegated_runtime.turn.poll"
                        && c.created_at >= create.created_at
                        && terminal_status(c.response["status"].as_str())
                })
                || store
                    .audit_logs
                    .values()
                    .any(|l| l.resource_id == Some(run.id) && confirms(&l.action, &l.details))
                || store
                    .events
                    .get(&run.primary_session_id)
                    .into_iter()
                    .flatten()
                    .any(|e| e.actor_id == Some(run.id) && confirms(&e.event_type, &e.payload));
            let pending = matches!(step.status.as_str(), "running" | "waiting_approval")
                || step.runtime_event_cursor.as_deref().is_some_and(|c| {
                    matches!(
                        c,
                        "turn.created"
                            | "turn.resumed"
                            | "turn.poll:running"
                            | "turn.resume_poll:running"
                    )
                })
                || create.response["status"].as_str().is_some_and(
                    crate::workflow_step_execution::delegated_runtime_status_is_nonterminal,
                );
            (pending || settled).then_some((target, settled))
        })
        .collect();
    register_snapshot(tenant, store, targets);
}

fn terminal_status(status: Option<&str>) -> bool {
    matches!(
        status,
        Some("interrupted" | "cancelled" | "canceled" | "completed" | "failed")
    )
}

pub(crate) fn confirmed(
    turn: &str,
    response: Result<crate::codex_app_server::CodexInterruptResponse, AppError>,
) -> bool {
    response.is_ok_and(|response| {
        response.turn_id == turn && terminal_status(response.status.as_deref())
    })
}

impl AppState {
    // Register before recording the create response or writing ordinary
    // progress. Cancellation can race on either side of this commit.
    pub(crate) async fn register_created_turn(
        &self,
        ctx: &AdapterExecutionContext,
        reference: &str,
    ) -> Result<(), AppError> {
        let tenant = self.current_tenant_id();
        let target = TurnTarget {
            run: ctx.workflow_run_id,
            step: Some(ctx.workflow_step_run_id),
            session: Some(ctx.session_id),
            attempt: Some(ctx.attempt_id),
            reference: reference.into(),
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if let Some(r) = store.turn_interrupts.get(&target.key(tenant))
                    && (r.target.step != target.step || r.target.attempt != target.attempt)
                {
                    return Err(AppError::conflict("turn registration conflict"));
                }
                let creating = store
                    .workflow_runs
                    .get(&target.run)
                    .is_some_and(|run| !run.stops_steps());
                target.register(
                    tenant,
                    &mut store,
                    if creating {
                        TurnPhase::Creating
                    } else {
                        TurnPhase::Pending
                    },
                );
            }
            StoreBackend::Postgres(pool) => {
                let result = sqlx::query(
                    "INSERT INTO workflow_turn_interrupts
                     (tenant_id,workflow_run_id,workflow_step_run_id,session_id,attempt_id,external_run_ref,phase)
                     SELECT $1,$2,$3,$4,$5,$6,
                         CASE WHEN status IN ('queued','running','requires_action') AND
                         COALESCE(delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')
                         THEN 'creating' ELSE 'pending' END
                     FROM workflow_runs WHERE tenant_id=$1 AND id=$2 FOR SHARE
                     ON CONFLICT (tenant_id,workflow_run_id,external_run_ref)
                     DO UPDATE SET phase=CASE WHEN EXCLUDED.phase='pending' THEN 'pending'
                                              ELSE workflow_turn_interrupts.phase END
                     WHERE workflow_turn_interrupts.workflow_step_run_id=EXCLUDED.workflow_step_run_id
                       AND workflow_turn_interrupts.attempt_id=EXCLUDED.attempt_id",
                )
                .bind(tenant)
                .bind(target.run)
                .bind(target.step)
                .bind(target.session)
                .bind(target.attempt)
                .bind(reference)
                .execute(pool).await?;
                if result.rows_affected() == 0 {
                    return Err(AppError::conflict("turn registration conflict"));
                }
            }
        }
        Ok(())
    }

    // Retain the trusted creator for as long as a step might reference the
    // turn. Failed publication and concurrent stops always win over success.
    pub(crate) async fn finish_turn_publication(
        &self,
        ctx: &AdapterExecutionContext,
        reference: &str,
        published: bool,
    ) -> Result<(), AppError> {
        let tenant = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let key = (tenant, ctx.workflow_run_id, reference.to_owned());
                if let Some(record) = store.turn_interrupts.get_mut(&key)
                    && record.phase == TurnPhase::Creating
                    && record.target.attempt == Some(ctx.attempt_id)
                {
                    record.phase = if published {
                        TurnPhase::Published
                    } else {
                        TurnPhase::Pending
                    };
                }
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query("UPDATE workflow_turn_interrupts
                     SET phase=CASE WHEN $5 THEN 'published' ELSE 'pending' END
                     WHERE tenant_id=$1 AND workflow_run_id=$2 AND external_run_ref=$3 AND attempt_id=$4 AND phase='creating'")
                    .bind(tenant)
                    .bind(ctx.workflow_run_id)
                    .bind(reference)
                    .bind(ctx.attempt_id)
                    .bind(published)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(())
    }

    async fn turn_targets(
        &self,
        run: Uuid,
        step: Option<Uuid>,
    ) -> Result<Vec<(TurnTarget, bool)>, AppError> {
        let tenant = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if let Some(stopped) = store.workflow_runs.get(&run).cloned() {
                    restore_stopped(tenant, &mut store, &stopped);
                }
                let mut targets: Vec<_> = store
                    .turn_interrupts
                    .iter()
                    .filter(|((t, id, _), r)| {
                        *t == tenant
                            && *id == run
                            && r.phase == TurnPhase::Pending
                            && step.is_none_or(|s| Some(s) == r.target.step)
                    })
                    .map(|(_, r)| (r.target.clone(), r.confirmed))
                    .collect();
                targets.sort_by(|a, b| a.0.reference.cmp(&b.0.reference));
                Ok(targets)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT workflow_step_run_id,session_id,attempt_id,external_run_ref,confirmed
                     FROM workflow_turn_interrupts WHERE tenant_id=$1 AND workflow_run_id=$2
                       AND phase='pending' AND ($3::uuid IS NULL OR workflow_step_run_id=$3)
                     ORDER BY external_run_ref",
                )
                .bind(tenant)
                .bind(run)
                .bind(step)
                .fetch_all(pool)
                .await?;
                rows.into_iter()
                    .map(|r| {
                        Ok((
                            TurnTarget {
                                run,
                                step: r.try_get("workflow_step_run_id")?,
                                session: r.try_get("session_id")?,
                                attempt: r.try_get("attempt_id")?,
                                reference: r.try_get("external_run_ref")?,
                            },
                            r.try_get("confirmed")?,
                        ))
                    })
                    .collect()
            }
        }
    }

    async fn claim_turn_interrupt(
        &self,
        target: &TurnTarget,
        claim: Uuid,
        seconds: u64,
    ) -> Result<bool, AppError> {
        let tenant = self.current_tenant_id();
        let now = Utc::now();
        let until = now + chrono::Duration::seconds(seconds.clamp(1, 86400) as i64 + 10);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let Some(r) = store.turn_interrupts.get_mut(&target.key(tenant)) else {
                    return Ok(false);
                };
                if r.confirmed
                    || r.phase != TurnPhase::Pending
                    || r.claim.is_some_and(|(_, expiry)| expiry > now)
                {
                    return Ok(false);
                }
                r.claim = Some((claim, until));
                Ok(true)
            }
            StoreBackend::Postgres(pool) => Ok(sqlx::query(
                "UPDATE workflow_turn_interrupts SET claim_id=$4,claim_expires_at=$5
                 WHERE tenant_id=$1 AND workflow_run_id=$2 AND external_run_ref=$3 AND NOT confirmed
                   AND phase='pending' AND (claim_id IS NULL OR claim_expires_at<=now())",
            )
            .bind(tenant)
            .bind(target.run)
            .bind(&target.reference)
            .bind(claim)
            .bind(until)
            .execute(pool)
            .await?
            .rows_affected()
                == 1),
        }
    }

    async fn save_interrupt_result(
        &self,
        target: &TurnTarget,
        claim: Uuid,
        confirmed: bool,
    ) -> Result<(), AppError> {
        let tenant = self.current_tenant_id();
        #[cfg(test)]
        if FAIL_INTERRUPT_WRITE.try_with(|_| ()).is_ok() {
            return Err(AppError::internal(
                "injected failure saving an interrupt result",
            ));
        }
        let audit = target.session.map(|session| new_audit_log(
            Some(session),
            "system",
            target.step,
            "workflow.delegated_runtime.interrupt",
            "workflow_step_run",
            target.step,
            json!({
                "workflow_run_id":target.run,"workflow_step_run_id":target.step,"attempt_id":target.attempt,
                "external_run_ref":target.reference,"confirmed":confirmed,
            }),
        ));
        let stale = || AppError::conflict("turn interrupt claim no longer owned");
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let record = store
                    .turn_interrupts
                    .get_mut(&target.key(tenant))
                    .filter(|r| r.claim.is_some_and(|(id, _)| id == claim))
                    .ok_or_else(stale)?;
                record.confirmed = confirmed;
                record.claim = None;
                if let Some(audit) = audit {
                    store.audit_logs.insert(audit.id, audit);
                }
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let updated = sqlx::query(
                    "UPDATE workflow_turn_interrupts SET confirmed=$5,claim_id=NULL,claim_expires_at=NULL
                     WHERE tenant_id=$1 AND workflow_run_id=$2 AND external_run_ref=$3 AND claim_id=$4",
                )
                .bind(tenant)
                .bind(target.run)
                .bind(&target.reference)
                .bind(claim)
                .bind(confirmed)
                .execute(&mut *tx)
                .await?;
                if updated.rows_affected() != 1 {
                    return Err(stale());
                }
                if let Some(audit) = audit {
                    crate::store_workflow_pack_lifecycle::insert_audit_log_tx(
                        &mut tx, tenant, &audit,
                    )
                    .await?;
                }
                tx.commit().await?;
            }
        }
        Ok(())
    }

    // An automatic stop may leave no worker or operator to retry a transient
    // failure. Make one bounded retry, taking fresh claims only on pending work.
    pub(crate) async fn reconcile_stopped_turns(&self, run: &WorkflowRun) -> Result<(), AppError> {
        if run.runtime_adapter.as_deref() == Some("codex_app_server") {
            let first = self.reconcile_turn_interrupts(run.id, None).await?;
            if first.confirmed < first.total {
                self.reconcile_turn_interrupts(run.id, None).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn reconcile_turn_interrupts(
        &self,
        run: Uuid,
        step: Option<Uuid>,
    ) -> Result<Interrupts, AppError> {
        let mut result = Interrupts::default();
        for (target, done) in self.turn_targets(run, step).await? {
            result.total += 1;
            if done {
                result.confirmed += 1;
                continue;
            }
            let Some(config) = self.codex_app_server_config.as_ref() else {
                continue;
            };
            let claim = Uuid::new_v4();
            if !self
                .claim_turn_interrupt(&target, claim, config.timeout_seconds)
                .await?
            {
                continue;
            }
            let turn = target
                .reference
                .split_once(':')
                .map_or(target.reference.as_str(), |(_, id)| id);
            let confirmed = confirmed(
                turn,
                self.codex_app_server_client
                    .interrupt_turn(config, turn)
                    .await,
            );
            self.save_interrupt_result(&target, claim, confirmed)
                .await?;
            result.confirmed += usize::from(confirmed);
        }
        Ok(result)
    }
}
