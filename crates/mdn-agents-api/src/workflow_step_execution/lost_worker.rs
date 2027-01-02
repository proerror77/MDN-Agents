use super::*;
use crate::store_backend::StoreBackend;
use crate::store_rows::{event_from_row, session_loop_job_from_row, workflow_step_run_from_row};
use crate::worker_scheduler::DELEGATED_JOB_REASON;

const LOST: &str = "delegated_worker_lost";
const LOST_EVENT: &str = "workflow.delegated_runtime.worker_lost";

struct Dispatch {
    run: Uuid,
    step: Uuid,
    attempt: Uuid,
    worker: String,
}

enum Recovery {
    Saved(WorkflowStepRun),
    Lost(Option<WorkflowStepRun>),
}

impl Dispatch {
    // A poll leaves the step running. Its result belongs to this exact
    // job, not a later poll that inherited the same step's output.
    fn saved(&self, step: &WorkflowStepRun, job: &SessionLoopJob) -> bool {
        step.workflow_run_id == self.run
            && step.id == self.step
            && step.active_attempt_id == Some(self.attempt)
            && step.output_payload["session_loop_job_id"] == json!(job.id)
            && step.output_payload.get("delegated_runtime").is_some()
            // The step write records "canceled" if the operator won the race.
            && (matches!(step.status.as_str(), "completed" | "canceled")
                || (step.status == "running" && step.output_payload.get("poll_status").is_some()))
    }
}

fn uuid_field(event: &SessionEvent, key: &str) -> Option<Uuid> {
    event.payload[key].as_str()?.parse().ok()
}

// Bind recovery to the dispatch that created this job, never to whichever
// step happens to be running in the session when a worker discovers it.
async fn dispatch(state: &AppState, job: &SessionLoopJob) -> Result<Option<Dispatch>, AppError> {
    let Some(trigger) = job.trigger_event_id else {
        return Ok(None);
    };
    let event = match &state.store {
        StoreBackend::Memory(inner) => inner
            .read()
            .await
            .events
            .get(&job.session_id)
            .and_then(|events| events.iter().find(|event| event.id == trigger).cloned()),
        StoreBackend::Postgres(pool) => sqlx::query(
            "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
             FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND id = $3",
        )
        .bind(state.current_tenant_id())
        .bind(job.session_id)
        .bind(trigger)
        .fetch_optional(pool)
        .await?
        .map(event_from_row)
        .transpose()?,
    };
    let Some(event) = event.filter(|e| {
        e.actor_type == "worker" && e.event_type == "workflow.delegated_runtime.dispatch_requested"
    }) else {
        return Ok(None);
    };
    let (Some(run), Some(step), Some(worker)) = (
        uuid_field(&event, "workflow_run_id"),
        uuid_field(&event, "workflow_step_run_id"),
        event.payload["worker_id"].as_str(),
    ) else {
        return Ok(None);
    };
    if event.actor_id != Some(step) {
        return Ok(None);
    }
    let attempt = if let Some(attempt) = uuid_field(&event, "attempt_id") {
        attempt
    } else {
        // Older dispatches did not carry the attempt. Each claim created its
        // own context packet immediately before dispatch and bound it to the
        // root token. Never infer an attempt from a reusable worker name.
        let events = state.list_events(job.session_id).await?;
        let Some(packet) = events
            .iter()
            .rev()
            .find(|e| {
                e.seq < event.seq
                    && e.actor_type == "worker"
                    && e.actor_id == Some(step)
                    && e.event_type == "workflow.step.worker_started"
            })
            .and_then(|e| uuid_field(e, "context_packet_id"))
        else {
            return Ok(None);
        };
        let tokens = state
            .list_runtime_bridge_tokens_for_workflow_run(run)
            .await?;
        let mut matching = tokens.iter().filter(|token| {
            token.workflow_step_run_id == step
                && token.session_id == job.session_id
                && token.context_packet_id == packet
                && token.parent_bridge_token_id.is_none()
                && token.worker_id == worker
        });
        let Some(token) = matching.next() else {
            return Ok(None);
        };
        if matching.next().is_some() {
            return Ok(None);
        }
        token.attempt_id
    };
    Ok(Some(Dispatch {
        run,
        step,
        attempt,
        worker: worker.to_owned(),
    }))
}

// Keep the job running until the existing completion path has persisted the
// step. A crash during recovery leaves another discoverable lease. Transfer
// both claims together, without spending a retry or allowing a native runner.
async fn claim_expired(
    state: &AppState,
    job: &SessionLoopJob,
    dispatch: Option<&Dispatch>,
    owner: &str,
) -> Result<(SessionLoopJob, Recovery), AppError> {
    let conflict = || AppError::conflict("delegated job is not available for recovery");
    match &state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            let now = Utc::now();
            let saved = dispatch.and_then(|d| {
                let run = store.workflow_runs.get(&d.run)?;
                let step = store.workflow_step_runs.get(&d.step)?;
                (step.session_id.unwrap_or(run.primary_session_id) == job.session_id
                    && d.saved(step, job))
                .then(|| step.clone())
            });
            let current = store
                .session_loop_jobs
                .get_mut(&job.id)
                .filter(|j| {
                    j.reason == DELEGATED_JOB_REASON
                        && j.status == SessionLoopJobStatus::Running
                        && j.lease_expires_at.is_none_or(|lease| lease <= now)
                        && j.worker_id == job.worker_id
                        && j.attempt_count == job.attempt_count
                        && j.trigger_event_id == job.trigger_event_id
                })
                .ok_or_else(conflict)?;
            current.worker_id = Some(owner.to_owned());
            current.lease_expires_at =
                Some(now + ChronoDuration::seconds(WORKER_JOB_LEASE_SECONDS));
            current.last_error = saved.is_none().then(|| LOST.to_owned());
            let claimed = current.clone();
            store.session_loop_active_runners.remove(&job.id);
            if let Some(step) = saved {
                return Ok((claimed, Recovery::Saved(step)));
            }
            let step = dispatch.and_then(|d| {
                let run = store.workflow_runs.get(&d.run)?;
                let session = run.primary_session_id;
                let delegated_run = run.execution_strategy == "delegated_runtime";
                if matches!(run.status.as_str(), "completed" | "failed" | "skipped") {
                    return None;
                }
                let step = store.workflow_step_runs.get_mut(&d.step)?;
                if (!delegated_run && step.step_type != "delegated_runtime")
                    || step.workflow_run_id != d.run
                    || step.session_id.unwrap_or(session) != job.session_id
                    || !matches!(step.status.as_str(), "running" | "waiting_approval")
                    || step.active_attempt_id != Some(d.attempt)
                    || step.claimed_by_worker != job.worker_id
                    || step.claim_owner_version != WORKFLOW_STEP_CLAIM_OWNER_VERSION
                {
                    return None;
                }
                step.claimed_by_worker = claimed.worker_id.clone();
                step.lease_expires_at = claimed.lease_expires_at;
                step.updated_at = now;
                Some(step.clone())
            });
            Ok((claimed, Recovery::Lost(step)))
        }
        StoreBackend::Postgres(pool) => {
            let mut tx = pool.begin().await?;
            let tenant = state.current_tenant_id();
            // Serialize with the original worker's step write. A committed
            // poll must retain its expired step lease so it can be polled again.
            let saved = if let Some(d) = dispatch {
                sqlx::query(
                    "SELECT s.* FROM workflow_step_runs AS s JOIN workflow_runs AS r
                       ON r.tenant_id = s.tenant_id AND r.id = s.workflow_run_id
                     WHERE s.tenant_id = $1 AND s.id = $2
                       AND COALESCE(s.session_id, r.primary_session_id) = $3
                     FOR UPDATE OF s",
                )
                .bind(tenant)
                .bind(d.step)
                .bind(job.session_id)
                .fetch_optional(&mut *tx)
                .await?
                .map(workflow_step_run_from_row)
                .transpose()?
                .filter(|step| d.saved(step, job))
            } else {
                None
            };
            let row = sqlx::query(
                "UPDATE session_loop_jobs
                 SET worker_id = $6, lease_expires_at = now() + $7 * interval '1 second',
                     active_runner_token = NULL, last_error = $8
                 WHERE tenant_id = $1 AND id = $2 AND reason = $9 AND status = 'running'
                   AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                   AND worker_id IS NOT DISTINCT FROM $3 AND attempt_count = $4
                   AND trigger_event_id IS NOT DISTINCT FROM $5
                 RETURNING *",
            )
            .bind(tenant)
            .bind(job.id)
            .bind(&job.worker_id)
            .bind(job.attempt_count)
            .bind(job.trigger_event_id)
            .bind(owner)
            .bind(WORKER_JOB_LEASE_SECONDS)
            .bind(saved.is_none().then_some(LOST))
            .bind(DELEGATED_JOB_REASON)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(conflict)?;
            let claimed = session_loop_job_from_row(row)?;
            if let Some(step) = saved {
                tx.commit().await?;
                return Ok((claimed, Recovery::Saved(step)));
            }
            let step = if let Some(d) = dispatch {
                sqlx::query(
                    "UPDATE workflow_step_runs AS s
                     SET claimed_by_worker = $7, lease_expires_at = $8, updated_at = now()
                     FROM workflow_runs AS r
                     WHERE s.tenant_id = $1 AND s.id = $2 AND s.workflow_run_id = $3
                       AND s.active_attempt_id = $4 AND s.claimed_by_worker = $5
                       AND s.claim_owner_version = $9 AND s.status IN ('running', 'waiting_approval')
                       AND r.tenant_id = s.tenant_id AND r.id = s.workflow_run_id
                       AND COALESCE(s.session_id, r.primary_session_id) = $6
                       AND (r.execution_strategy = 'delegated_runtime' OR s.step_type = 'delegated_runtime')
                       AND r.status NOT IN ('completed', 'failed', 'skipped')
                     RETURNING s.*",
                )
                .bind(tenant)
                .bind(d.step)
                .bind(d.run)
                .bind(d.attempt)
                .bind(&job.worker_id)
                .bind(job.session_id)
                .bind(owner)
                .bind(claimed.lease_expires_at)
                .bind(WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                .fetch_optional(&mut *tx)
                .await?
                .map(workflow_step_run_from_row)
                .transpose()?
            } else {
                None
            };
            tx.commit().await?;
            Ok((claimed, Recovery::Lost(step)))
        }
    }
}

pub(crate) async fn recover_lost_delegated_worker(
    state: &AppState,
    job: &SessionLoopJob,
) -> Result<SessionLoopJob, AppError> {
    if job.status != SessionLoopJobStatus::Running
        || job.lease_expires_at.is_some_and(|lease| lease > Utc::now())
    {
        return Err(AppError::conflict(
            "delegated job does not have an expired lease",
        ));
    }
    let dispatch = dispatch(state, job).await?;
    let owner = format!("recovery:{}", Uuid::new_v4());
    let (claimed, recovery) = claim_expired(state, job, dispatch.as_ref(), &owner).await?;
    let step = match recovery {
        Recovery::Saved(step) => {
            let run = state.get_workflow_run(step.workflow_run_id).await?;
            return finish_saved_delegated_step(state, &run, &step, &claimed, &owner).await;
        }
        Recovery::Lost(step) => step,
    };
    if let Some(d) = &dispatch {
        state
            .revoke_runtime_bridge_tokens_for_attempt(d.step, Some(d.attempt), LOST)
            .await?;
    }
    let session = job.session_id;
    let payload = json!({
        "session_loop_job_id": job.id,
        "workflow_run_id": dispatch.as_ref().map(|d| d.run),
        "workflow_step_run_id": dispatch.as_ref().map(|d| d.step),
        "attempt_id": dispatch.as_ref().map(|d| d.attempt),
        "worker_id": dispatch.as_ref().map(|d| &d.worker),
        "reason": LOST,
    });
    let id = deterministic_record_id(job.id, LOST_EVENT, &[]);
    state
        .append_event_once(
            id,
            "worker",
            Some(job.id),
            session,
            LOST_EVENT,
            payload.clone(),
        )
        .await?;
    let mut audit = new_audit_log(
        Some(session),
        "worker",
        Some(job.id),
        LOST_EVENT,
        "session_loop_job",
        Some(job.id),
        payload,
    );
    audit.id = id;
    state.append_audit_log(audit).await?;

    let Some(step) = step else {
        if let Some(d) = &dispatch {
            state.reconcile_turn_interrupts(d.run, Some(d.step)).await?;
        }
        // A previous recovery may have stopped between parking and rearming.
        if let Some(d) = dispatch
            && let Some((_, parked)) = state.delegated_runtime_step_for_session(session).await?
            && parked.id == d.step
            && parked.active_attempt_id == Some(d.attempt)
            && parked.status == "waiting_approval"
            && parked.claimed_by_worker.is_none()
        {
            state.rearm_delegated_step_after_resolution(session).await?;
        }
        return state
            .complete_session_loop_job(job.id, &owner, job.attempt_count)
            .await;
    };
    let attempt = step
        .active_attempt_id
        .ok_or_else(|| AppError::conflict("delegated attempt missing"))?;
    let mut run = state.get_workflow_run(step.workflow_run_id).await?;
    let grant = state
        .get_task_grant(
            step.task_grant_id
                .ok_or_else(|| AppError::not_found("delegated task grant missing"))?,
        )
        .await?;
    let packet = state
        .get_context_packet(
            step.context_packet_id
                .ok_or_else(|| AppError::not_found("delegated context packet missing"))?,
        )
        .await?;
    if step.status == "running" {
        run = state
            .update_workflow_run_delegation_state(
                run.id,
                Some(DelegationStatus::OutcomeUnknown.as_str().to_owned()),
                None,
                None,
            )
            .await?;
    }
    let adapter = run.runtime_adapter.as_deref().unwrap_or("unconfigured");
    let Json(result) = if matches!(run.status.as_str(), "cancelled" | "canceled")
        || matches!(
            run.delegation_status.as_deref(),
            Some("cancel_requested" | "cancelled")
        ) {
        complete_delegated_runtime_cancelled(
            state,
            &run,
            &step,
            grant,
            packet,
            claimed,
            &owner,
            session,
            adapter,
            attempt,
            step.external_run_ref.clone(),
            step.runtime_event_cursor.clone(),
            LOST.into(),
            None,
        )
        .await?
    } else if step.status == "waiting_approval" {
        complete_delegated_runtime_waiting_approval(
            state,
            &run,
            &step,
            grant,
            packet,
            claimed,
            &owner,
            session,
            adapter,
            attempt,
            step.resume_after_event_seq.unwrap_or(0),
            step.external_run_ref.clone(),
            step.runtime_event_cursor.clone(),
            LOST.into(),
        )
        .await?
    } else {
        complete_delegated_runtime_requires_action(
            state,
            &run,
            &step,
            grant,
            packet,
            claimed,
            &owner,
            session,
            adapter,
            LOST.into(),
            None,
        )
        .await?
    };
    Ok(result.session_loop_job)
}
