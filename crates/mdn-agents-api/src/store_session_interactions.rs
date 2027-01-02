use std::collections::HashMap;

use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::session_interaction::InteractionContract;
use crate::store_backend::{MemoryStore, StoreBackend};
use crate::store_events::{POSTGRES_SESSION_EVENT_CHANNEL, session_event_notify_payload};
use crate::store_rows::event_from_row;
use crate::store_session_loop_jobs::{
    enqueue_memory_loop_job, memory_loop_high_watermark, notify_memory_work_available,
    queued_loop_job,
};
use crate::{AppError, AppState, SessionEvent};

const APPLIED: &str = "session.interaction.applied";
const COLUMNS: &str =
    "id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at";

#[derive(Default)]
pub(crate) struct MemoryInteractionIndex {
    // Offsets refer to the original session event ledger.
    ordered: Vec<usize>,
    requests: HashMap<Uuid, usize>,
}

impl MemoryInteractionIndex {
    pub(crate) fn revision(&self) -> i64 {
        self.ordered.len() as i64
    }
}

struct Submission<'a> {
    session_id: Uuid,
    version_id: Uuid,
    request_id: Uuid,
    expected_revision: i64,
    actor_subject: &'a str,
    event_name: &'a str,
    input: &'a Value,
}

impl Submission<'_> {
    fn replay(&self, event: &SessionEvent) -> Result<SessionEvent, AppError> {
        let payload = &event.payload;
        if payload["actor_subject"] != self.actor_subject
            || payload["agent_version_id"] != json!(self.version_id)
            || payload["event_name"] != self.event_name
            || payload.get("input") != Some(self.input)
            || payload["revision"].as_i64().and_then(|n| n.checked_sub(1))
                != Some(self.expected_revision)
        {
            return Err(AppError::conflict(
                "interaction request ID was already used for a different submission",
            ));
        }
        Ok(event.clone())
    }

    fn next_event(
        &self,
        version_id: Option<Uuid>,
        status: &str,
        previous: Option<&Value>,
        contract: &InteractionContract,
    ) -> Result<SessionEvent, AppError> {
        if version_id != Some(self.version_id) {
            return Err(AppError::conflict(
                "interaction agent version does not match the session",
            ));
        }
        if matches!(status, "terminated" | "failed") {
            return Err(AppError::conflict(
                "session is terminal and cannot accept interactions",
            ));
        }
        let (revision, state) = match previous {
            Some(event) => {
                let revision = event["revision"]
                    .as_i64()
                    .filter(|v| *v > 0)
                    .ok_or_else(|| AppError::internal("invalid stored interaction revision"))?;
                let state = event["state"]
                    .as_str()
                    .ok_or_else(|| AppError::internal("invalid stored interaction state"))?;
                if event["agent_version_id"] != json!(self.version_id) {
                    return Err(AppError::conflict(
                        "interaction history belongs to a different agent version",
                    ));
                }
                (revision, Some(state))
            }
            None => (0, None),
        };
        if self.expected_revision != revision {
            return Err(AppError::conflict(
                "interaction revision changed; refresh the session",
            ));
        }
        let (state, context_type) = contract.apply(state, self.event_name, self.input)?;
        let revision = revision
            .checked_add(1)
            .ok_or_else(|| AppError::internal("interaction revision overflow"))?;
        Ok(SessionEvent {
            id: Uuid::new_v4(),
            session_id: self.session_id,
            seq: 0,
            parent_event_id: None,
            actor_type: "user".into(),
            actor_id: Uuid::parse_str(self.actor_subject).ok(),
            event_type: APPLIED.into(),
            created_at: Utc::now(),
            payload: json!({
                "request_id": self.request_id, "agent_version_id": self.version_id,
                "revision": revision, "event_name": self.event_name, "actor_subject": self.actor_subject,
                "input": self.input, "state": state, "context_type": context_type,
            }),
        })
    }
}

impl AppState {
    pub(crate) async fn interaction_events(
        &self,
        session_id: Uuid,
        through_seq: Option<i64>,
        limit: i64,
    ) -> Result<Vec<SessionEvent>, AppError> {
        let through_seq = through_seq.unwrap_or(i64::MAX);
        if limit < 0 {
            return Err(AppError::bad_request(
                "interaction history limit must not be negative",
            ));
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                if self.current_tenant_id() != self.configured_tenant_id() {
                    return Err(AppError::not_found("session not found"));
                }
                let Some(index) = store.interactions.get(&session_id) else {
                    return Ok(Vec::new());
                };
                let events = &store.events[&session_id];
                let end = index
                    .ordered
                    .partition_point(|i| events[*i].seq <= through_seq);
                let start = end.saturating_sub(limit as usize);
                Ok(index.ordered[start..end]
                    .iter()
                    .map(|i| events[*i].clone())
                    .collect())
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(&format!(
                    "SELECT {COLUMNS} FROM (
                        SELECT {COLUMNS} FROM session_events
                        WHERE tenant_id = $1 AND session_id = $2 AND event_type = 'session.interaction.applied' AND seq <= $3
                        ORDER BY seq DESC LIMIT $4
                     ) latest ORDER BY seq ASC"
                )).bind(self.current_tenant_id()).bind(session_id).bind(through_seq).bind(limit).fetch_all(pool).await?;
                rows.into_iter().map(event_from_row).collect()
            }
        }
    }

    pub(crate) async fn interaction_submission_open(
        &self,
        session_id: Uuid,
    ) -> Result<bool, AppError> {
        Ok(self.available_interaction_owner(session_id).await? != InteractionOwner::Busy)
    }

    async fn available_interaction_owner(
        &self,
        session_id: Uuid,
    ) -> Result<InteractionOwner, AppError> {
        let tenant = self.current_tenant_id();
        let owner = match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                if tenant != self.configured_tenant_id()
                    || !store.sessions.get(&session_id).is_some_and(|session| {
                        !matches!(
                            session.status,
                            crate::SessionStatus::Terminated | crate::SessionStatus::Failed
                        )
                    })
                {
                    return Ok(InteractionOwner::Busy);
                }
                memory_interaction_owner(&store, session_id)
            }
            StoreBackend::Postgres(pool) => {
                let name = sqlx::query_scalar::<_, String>(
                    "SELECT session_interaction_owner($1,$2) FROM sessions WHERE tenant_id=$1 AND id=$2 AND status NOT IN ('terminated','failed')"
                ).bind(tenant).bind(session_id).fetch_optional(pool).await?;
                InteractionOwner::from_database(name.as_deref().unwrap_or("busy"))
            }
        };
        let InteractionOwner::Delegated(adapter, _) = &owner else {
            return Ok(owner);
        };
        if adapter == "codex_app_server" {
            return Ok(owner);
        }
        if !crate::RuntimeAdapterRegistry::descriptor(adapter).is_some_and(|descriptor| {
            descriptor.workflow_delegation_allowed && descriptor.cli_executable
        }) {
            return Ok(InteractionOwner::Busy);
        }
        // Match the profile the worker will actually resolve for this session and adapter.
        match crate::execution::agent_cli_profile_config_for_session(
            self,
            session_id,
            None,
            Some(adapter),
        )
        .await
        {
            Ok(config) if adapter == "pi" => {
                if config.runtime_type == "pi"
                    && crate::pi_rpc_adapter::pi_rpc_profile_args(&config, adapter, &[]).is_ok()
                {
                    Ok(owner)
                } else {
                    Ok(InteractionOwner::Busy)
                }
            }
            Ok(config) if crate::execution::agent_cli_interaction_input_supported(&config) => {
                Ok(owner)
            }
            Ok(_) => Ok(InteractionOwner::Busy),
            Err(error) if error.status.is_client_error() => Ok(InteractionOwner::Busy),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn prior_interaction_dispatch(
        &self,
        session_id: Uuid,
        step_id: Uuid,
        through_seq: i64,
    ) -> Result<Option<i64>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(store.events.get(&session_id).and_then(|events| events.iter().rev().find(|event|
                    event.seq <= through_seq && event.actor_type == "worker" && event.actor_id == Some(step_id)
                    && event.event_type == "workflow.delegated_runtime.dispatch_requested").map(|event| event.seq)))
            }
            StoreBackend::Postgres(pool) => Ok(sqlx::query_scalar(
                "SELECT MAX(seq) FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND actor_type = 'worker'
                 AND actor_id = $3 AND event_type = 'workflow.delegated_runtime.dispatch_requested' AND seq <= $4"
            ).bind(self.current_tenant_id()).bind(session_id).bind(step_id).bind(through_seq).fetch_one(pool).await?),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_interaction(
        &self,
        session_id: Uuid,
        version_id: Uuid,
        request_id: Uuid,
        expected_revision: i64,
        actor_subject: &str,
        event_name: &str,
        input: &Value,
        contract: &InteractionContract,
    ) -> Result<SessionEvent, AppError> {
        let command = Submission {
            session_id,
            version_id,
            request_id,
            expected_revision,
            actor_subject,
            event_name,
            input,
        };
        let tenant = self.current_tenant_id();
        // Profile resolution can read the store. Check its result only after the original
        // receipt lookup and recheck the adapter identity under the session/claim lock.
        let available = self.available_interaction_owner(session_id).await;
        let event = match &self.store {
            StoreBackend::Memory(inner) => {
                if tenant != self.configured_tenant_id() {
                    return Err(AppError::not_found("session not found"));
                }
                // Execution claims take the queue lock before the store lock. Read the queue
                // in that order, retrying if the session timeline moved during the read.
                loop {
                    let offset = inner
                        .read()
                        .await
                        .events
                        .get(&session_id)
                        .map_or(0, Vec::len);
                    let jobs = self.execution_queue.list_for_session(session_id).await?;
                    let mut store = inner.write().await;
                    let session = store
                        .sessions
                        .get(&session_id)
                        .ok_or_else(|| AppError::not_found("session not found"))?;
                    let events = store
                        .events
                        .get(&session_id)
                        .map(Vec::as_slice)
                        .unwrap_or_default();
                    if offset != events.len() {
                        continue;
                    }
                    let index = store.interactions.get(&session_id);
                    if let Some(i) = index.and_then(|index| index.requests.get(&request_id)) {
                        return command.replay(&events[*i]);
                    }
                    let owner = memory_interaction_owner(&store, session_id);
                    owner.ensure_available(available)?;
                    let latest = index
                        .and_then(|index| index.ordered.last())
                        .map(|i| &events[*i].payload);
                    let mut event = command.next_event(
                        session.agent_version_id,
                        session.status.as_str(),
                        latest,
                        contract,
                    )?;
                    event.seq = offset as i64 + 1;
                    owner.bind(&mut event);
                    let blocked = matches!(owner, InteractionOwner::Delegated(..))
                        || jobs.iter().any(|job| {
                            events.iter().any(|e| {
                                e.event_type == "tool.result"
                                    && e.actor_id == Some(job.tool_call_id)
                            }) && !events.iter().any(|e| {
                                crate::session_loop_runtime::execution_completion_event_matches_job(
                                    e, job,
                                )
                            })
                        });
                    let environment = session.environment_id;
                    if !blocked {
                        enqueue_interaction(&mut store, environment, &event);
                    }
                    store
                        .events
                        .entry(session_id)
                        .or_default()
                        .push(event.clone());
                    let index = store.interactions.entry(session_id).or_default();
                    index.ordered.push(offset);
                    index.requests.insert(request_id, offset);
                    drop(store);
                    if !blocked {
                        notify_memory_work_available(tenant);
                    }
                    break event;
                }
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
                    .bind(tenant).bind(session_id).execute(&mut *tx).await?;
                let (pinned, status) = sqlx::query_as::<_, (Option<Uuid>, String)>(
                    "SELECT agent_version_id, status FROM sessions WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
                ).bind(tenant).bind(session_id).fetch_optional(&mut *tx).await?
                    .ok_or_else(|| AppError::not_found("session not found"))?;
                let duplicate = sqlx::query(&format!("SELECT {COLUMNS} FROM session_events
                    WHERE tenant_id = $1 AND session_id = $2 AND event_type = 'session.interaction.applied' AND payload->>'request_id' = $3"))
                    .bind(tenant).bind(session_id).bind(request_id.to_string()).fetch_optional(&mut *tx).await?;
                if let Some(row) = duplicate {
                    let original = command.replay(&event_from_row(row)?)?;
                    tx.commit().await?;
                    return Ok(original);
                }
                // Serialize the final owner check and projection with cancellation.
                // Match rearm order: session first, then runs in stable order.
                sqlx::query(
                    "SELECT id FROM workflow_runs r WHERE r.tenant_id=$1 AND
                    (r.primary_session_id=$2 OR EXISTS (SELECT FROM workflow_step_runs s
                        WHERE s.tenant_id=$1 AND s.workflow_run_id=r.id AND s.session_id=$2))
                    ORDER BY r.id FOR SHARE",
                )
                .bind(tenant)
                .bind(session_id)
                .execute(&mut *tx)
                .await?;
                let name: String = sqlx::query_scalar("SELECT session_interaction_owner($1,$2)")
                    .bind(tenant)
                    .bind(session_id)
                    .fetch_one(&mut *tx)
                    .await?;
                let owner = InteractionOwner::from_database(&name);
                owner.ensure_available(available)?;
                let previous: Option<Value> = sqlx::query_scalar(
                    "SELECT payload FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND event_type = 'session.interaction.applied'
                     ORDER BY seq DESC LIMIT 1"
                ).bind(tenant).bind(session_id).fetch_optional(&mut *tx).await?;
                let mut event = command.next_event(pinned, &status, previous.as_ref(), contract)?;
                owner.bind(&mut event);
                let row = sqlx::query(&format!(
                    "INSERT INTO session_events (id, tenant_id, session_id, seq, actor_type, actor_id, event_type, payload, created_at)
                     SELECT $3, $1, $2, COALESCE(MAX(seq),0)+1, 'user', $4, 'session.interaction.applied', $5, $6
                     FROM session_events WHERE tenant_id = $1 AND session_id = $2 RETURNING {COLUMNS}"
                )).bind(tenant).bind(session_id).bind(event.id).bind(event.actor_id).bind(event.payload)
                    .bind(event.created_at).fetch_one(&mut *tx).await?;
                // The session_events INSERT trigger creates the durable job inside this transaction.
                let event = event_from_row(row)?;
                sqlx::query("SELECT pg_notify($1,$2)")
                    .bind(POSTGRES_SESSION_EVENT_CHANNEL)
                    .bind(session_event_notify_payload(tenant, &event))
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                event
            }
        };
        self.emit_committed_session_events(std::slice::from_ref(&event))
            .await;
        Ok(event)
    }
}

#[derive(PartialEq, Eq)]
enum InteractionOwner {
    Native,
    Delegated(String, Uuid),
    Busy,
}

impl InteractionOwner {
    fn from_database(name: &str) -> Self {
        match name {
            "native" => Self::Native,
            _ => name
                .strip_prefix("delegated:")
                .and_then(|value| value.rsplit_once(':'))
                .filter(|(adapter, _)| !adapter.is_empty())
                .and_then(|(adapter, id)| {
                    Some(Self::Delegated(
                        adapter.to_owned(),
                        Uuid::parse_str(id).ok()?,
                    ))
                })
                .unwrap_or(Self::Busy),
        }
    }

    fn bind(&self, event: &mut SessionEvent) {
        if let Self::Delegated(_, step) = self {
            event.payload["workflow_step_run_id"] = json!(step);
        }
    }

    fn ensure_available(&self, available: Result<Self, AppError>) -> Result<(), AppError> {
        if self != &Self::Busy && self == &available? {
            Ok(())
        } else {
            Err(delegated_input_closed())
        }
    }
}

fn delegated_input_closed() -> AppError {
    AppError::conflict("delegated session is not accepting new input; refresh before retrying")
}

fn memory_interaction_owner(store: &MemoryStore, session_id: Uuid) -> InteractionOwner {
    let dedicated_primary = store.workflow_runs.values().any(|run| {
        run.execution_strategy == "delegated_runtime" && run.primary_session_id == session_id
    });
    let mut has_owner = dedicated_primary;
    let mut candidates = Vec::new();
    for step in store.workflow_step_runs.values() {
        let Some(run) = store.workflow_runs.get(&step.workflow_run_id) else {
            continue;
        };
        if step.session_id.unwrap_or(run.primary_session_id) != session_id {
            continue;
        }
        if run.execution_strategy != "delegated_runtime"
            && (step.step_type != "delegated_runtime"
                || (matches!(step.status.as_str(), "completed" | "failed" | "skipped")
                    && (!run.stops_steps() || run.status == "completed")))
        {
            continue;
        }
        // Cancelled steps still own the session while termination is pending.
        has_owner = true;
        if run.stops_steps()
            || (step.status == "waiting_approval" && step.claimed_by_worker.is_some())
            || matches!(
                step.status.as_str(),
                "running" | "requires_action" | "cancelled" | "canceled"
            )
        {
            return InteractionOwner::Busy;
        }
        if matches!(
            step.status.as_str(),
            "queued" | "scheduled" | "waiting_approval"
        ) && step.claimed_by_worker.is_none()
        {
            let reserved =
                step.status == "waiting_approval" || step.resume_after_event_seq.is_some();
            candidates.push((reserved, step.id, run.runtime_adapter.as_deref()));
        }
    }
    if !has_owner {
        return InteractionOwner::Native;
    }
    if candidates.iter().any(|(reserved, ..)| *reserved) {
        candidates.retain(|(reserved, ..)| *reserved);
    }
    match candidates.as_slice() {
        [(_, step, Some(adapter))] if !adapter.is_empty() => {
            InteractionOwner::Delegated((*adapter).to_owned(), *step)
        }
        _ => InteractionOwner::Busy,
    }
}

fn enqueue_interaction(store: &mut MemoryStore, environment: Option<Uuid>, event: &SessionEvent) {
    let cursor = memory_loop_high_watermark(store, event.session_id)
        .filter(|n| *n > 0)
        .or_else(|| (event.seq > 1).then_some(event.seq - 1));
    let start = cursor.unwrap_or(0) + 1;
    let job = queued_loop_job(
        event.session_id,
        environment,
        Some(event.id),
        APPLIED,
        (start <= event.seq).then_some(start),
        Some(event.seq),
        cursor,
    );
    enqueue_memory_loop_job(store, job);
}
