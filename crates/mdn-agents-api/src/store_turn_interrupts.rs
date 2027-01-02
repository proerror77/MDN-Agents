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
    step: Uuid,
    session: Uuid,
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

pub(crate) struct InterruptRecord {
    target: TurnTarget,
    creating: bool,
    claim: Option<(Uuid, DateTime<Utc>)>,
    confirmed: bool,
}

type Key = (Uuid, Uuid, String);

impl TurnTarget {
    fn key(&self, tenant: Uuid) -> Key {
        (tenant, self.run, self.reference.clone())
    }

    fn register(&self, tenant: Uuid, store: &mut MemoryStore, creating: bool) {
        let record = store
            .turn_interrupts
            .entry(self.key(tenant))
            .or_insert_with(|| InterruptRecord {
                target: self.clone(),
                creating,
                claim: None,
                confirmed: false,
            });
        if !creating {
            record.creating = false;
        }
    }
}

// Mirrors capture_workflow_turn_interrupts in 0117. Caller holds the memory
// write lock and has not yet cancelled or released any step.
pub(crate) fn capture(tenant: Uuid, store: &mut MemoryStore, run: &WorkflowRun) {
    if run.runtime_adapter.as_deref() != Some("codex_app_server") {
        return;
    }
    for ((t, id, _), record) in &mut store.turn_interrupts {
        if *t == tenant && *id == run.id {
            record.creating = false;
        }
    }
    let mut targets: Vec<_> = store
        .workflow_step_runs
        .values()
        .filter(|s| {
            s.workflow_run_id == run.id
                && (run.execution_strategy == "delegated_runtime"
                    || s.step_type == "delegated_runtime")
                && !crate::workflow_step_status_terminal(&s.status)
        })
        .filter_map(|step| {
            Some(TurnTarget {
                run: run.id,
                step: step.id,
                session: step.session_id.unwrap_or(run.primary_session_id),
                attempt: step.active_attempt_id,
                reference: step
                    .external_run_ref
                    .clone()
                    .filter(|s| !s.trim().is_empty())?,
            })
        })
        .collect();
    targets.sort_by_key(|t| t.step);
    for target in targets {
        target.register(tenant, store, false);
    }
}

pub(crate) fn confirmed(
    turn: &str,
    response: Result<crate::codex_app_server::CodexInterruptResponse, AppError>,
) -> bool {
    response.is_ok_and(|response| {
        response.turn_id == turn
            && matches!(
                response.status.as_deref(),
                Some("interrupted" | "cancelled" | "canceled" | "completed" | "failed")
            )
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
            step: ctx.workflow_step_run_id,
            session: ctx.session_id,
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
                target.register(tenant, &mut store, creating);
            }
            StoreBackend::Postgres(pool) => {
                let result = sqlx::query(
                    "INSERT INTO workflow_turn_interrupts
                     (tenant_id,workflow_run_id,workflow_step_run_id,session_id,attempt_id,external_run_ref,creating)
                     SELECT $1,$2,$3,$4,$5,$6,
                         status IN ('queued','running','requires_action') AND
                         COALESCE(delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')
                     FROM workflow_runs WHERE tenant_id=$1 AND id=$2 FOR SHARE
                     ON CONFLICT (tenant_id,workflow_run_id,external_run_ref)
                     DO UPDATE SET creating=workflow_turn_interrupts.creating AND EXCLUDED.creating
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

    // Once progress is durable, the locked cancellation snapshot can find
    // the turn on its own. Never delete a target already requested for stop.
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
                    && record.creating
                    && record.target.attempt == Some(ctx.attempt_id)
                {
                    if published {
                        store.turn_interrupts.remove(&key);
                    } else {
                        record.creating = false;
                    }
                }
            }
            StoreBackend::Postgres(pool) => {
                let sql = if published {
                    "DELETE FROM workflow_turn_interrupts WHERE tenant_id=$1 AND workflow_run_id=$2 AND external_run_ref=$3 AND attempt_id=$4 AND creating"
                } else {
                    "UPDATE workflow_turn_interrupts SET creating=false WHERE tenant_id=$1 AND workflow_run_id=$2 AND external_run_ref=$3 AND attempt_id=$4 AND creating"
                };
                sqlx::query(sql)
                    .bind(tenant)
                    .bind(ctx.workflow_run_id)
                    .bind(reference)
                    .bind(ctx.attempt_id)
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
                let store = inner.read().await;
                let mut targets: Vec<_> = store
                    .turn_interrupts
                    .iter()
                    .filter(|((t, id, _), r)| {
                        *t == tenant
                            && *id == run
                            && !r.creating
                            && step.is_none_or(|s| s == r.target.step)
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
                       AND NOT creating AND ($3::uuid IS NULL OR workflow_step_run_id=$3)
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
                if r.confirmed || r.creating || r.claim.is_some_and(|(_, expiry)| expiry > now) {
                    return Ok(false);
                }
                r.claim = Some((claim, until));
                Ok(true)
            }
            StoreBackend::Postgres(pool) => Ok(sqlx::query(
                "UPDATE workflow_turn_interrupts SET claim_id=$4,claim_expires_at=$5
                 WHERE tenant_id=$1 AND workflow_run_id=$2 AND external_run_ref=$3 AND NOT confirmed
                   AND NOT creating AND (claim_id IS NULL OR claim_expires_at<=now())",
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
        let audit = new_audit_log(
            Some(target.session),
            "system",
            Some(target.step),
            "workflow.delegated_runtime.interrupt",
            "workflow_step_run",
            Some(target.step),
            json!({
                "workflow_run_id":target.run,"workflow_step_run_id":target.step,"attempt_id":target.attempt,
                "external_run_ref":target.reference,"confirmed":confirmed,
            }),
        );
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
                store.audit_logs.insert(audit.id, audit);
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
                    .execute(&mut *tx).await?;
                if updated.rows_affected() != 1 {
                    return Err(stale());
                }
                sqlx::query(
                    "INSERT INTO audit_logs
                    (id,tenant_id,session_id,actor_type,actor_id,action,resource_type,resource_id,details,created_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
                )
                    .bind(audit.id)
                .bind(tenant)
                .bind(audit.session_id)
                .bind(audit.actor_type)
                .bind(audit.actor_id)
                    .bind(audit.action)
                .bind(audit.resource_type)
                .bind(audit.resource_id)
                .bind(audit.details)
                    .bind(audit.created_at)
                .execute(&mut *tx).await?;
                tx.commit().await?;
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
