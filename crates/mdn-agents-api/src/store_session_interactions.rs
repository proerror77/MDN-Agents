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
                    let blocked = interaction_owned_by_delegated_run(&store, session_id)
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
                let previous: Option<Value> = sqlx::query_scalar(
                    "SELECT payload FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND event_type = 'session.interaction.applied'
                     ORDER BY seq DESC LIMIT 1"
                ).bind(tenant).bind(session_id).fetch_optional(&mut *tx).await?;
                let event = command.next_event(pinned, &status, previous.as_ref(), contract)?;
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

// A dedicated delegated run owns its primary and child sessions even between leases.
fn interaction_owned_by_delegated_run(store: &MemoryStore, session_id: Uuid) -> bool {
    store.workflow_runs.values().any(|run| {
        run.execution_strategy == "delegated_runtime" && run.primary_session_id == session_id
    }) || store.workflow_step_runs.values().any(|step| {
        let Some(run) = store.workflow_runs.get(&step.workflow_run_id) else {
            return false;
        };
        step.session_id.unwrap_or(run.primary_session_id) == session_id
            && (run.execution_strategy == "delegated_runtime"
                || (step.step_type == "delegated_runtime"
                    && !crate::workflow_step_status_terminal(&step.status)))
    })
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
