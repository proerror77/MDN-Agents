use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::Result;
use chrono::Utc;
use serde_json::Value;
use sqlx::{
    PgPool,
    postgres::{PgListener, PgPoolOptions},
};
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_rows::event_from_row;
use crate::{
    AppError, AppState, AuditLog, FOUNDRY_WAKE_INGESTED_AUDIT_ACTION, SessionEvent,
    derive_foundry_wake_audit_id,
};

const SESSION_EVENT_BROADCAST_CAPACITY: usize = 1024;
const SESSION_EVENT_CATCH_UP_INTERVAL: Duration = Duration::from_secs(15);
pub(crate) const POSTGRES_SESSION_EVENT_CHANNEL: &str = "mf_session_events";

#[derive(Clone)]
struct ExecutionClaimFence {
    job_id: Uuid,
    worker_id: String,
    claim_generation: i64,
    status: crate::ExecutionJobStatus,
}

pub(crate) enum SessionEventSubscription {
    Memory(broadcast::Receiver<SessionEvent>),
    Postgres(PostgresSessionEventSubscription),
}

#[derive(Clone)]
struct PostgresSessionEventNotification {
    tenant_id: Option<Uuid>,
    session_id: Option<Uuid>,
}

pub(crate) struct PostgresSessionEventSubscription {
    _hub: Arc<PostgresSessionEventHub>,
    tenant_id: Uuid,
    receiver: broadcast::Receiver<PostgresSessionEventNotification>,
}

struct PostgresSessionEventHub {
    notifications: broadcast::Sender<PostgresSessionEventNotification>,
}

pub(crate) async fn subscribe_session_events(
    state: &AppState,
) -> Result<SessionEventSubscription, AppError> {
    match &state.store {
        StoreBackend::Memory(_) => Ok(SessionEventSubscription::Memory(
            session_event_broadcaster().subscribe(),
        )),
        StoreBackend::Postgres(pool) => {
            let tenant_id = state.current_tenant_id();
            let hub = postgres_session_event_hub(pool).await?;
            let receiver = hub.notifications.subscribe();
            Ok(SessionEventSubscription::Postgres(
                PostgresSessionEventSubscription {
                    _hub: hub,
                    tenant_id,
                    receiver,
                },
            ))
        }
    }
}

async fn postgres_session_event_hub(
    pool: &PgPool,
) -> Result<Arc<PostgresSessionEventHub>, AppError> {
    static HUB: OnceCell<Arc<PostgresSessionEventHub>> = OnceCell::const_new();
    HUB.get_or_try_init(|| async {
        let listener_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await?;
        let mut listener = PgListener::connect_with(&listener_pool).await?;
        listener.listen(POSTGRES_SESSION_EVENT_CHANNEL).await?;
        let (notifications, _) = broadcast::channel(SESSION_EVENT_BROADCAST_CAPACITY);
        tokio::spawn(run_postgres_session_event_hub(
            listener,
            notifications.clone(),
        ));
        Ok(Arc::new(PostgresSessionEventHub { notifications }))
    })
    .await
    .cloned()
}

async fn run_postgres_session_event_hub(
    mut listener: PgListener,
    notifications: broadcast::Sender<PostgresSessionEventNotification>,
) {
    loop {
        match listener.recv().await {
            Ok(notification) => {
                let (tenant_id, session_id) = notified_event_scope(notification.payload())
                    .map(|(tenant_id, session_id)| (Some(tenant_id), Some(session_id)))
                    .unwrap_or_default();
                let _ = notifications.send(PostgresSessionEventNotification {
                    tenant_id,
                    session_id,
                });
            }
            Err(error) => {
                tracing::warn!(%error, "Postgres session event listener reconnect failed");
                let _ = notifications.send(PostgresSessionEventNotification {
                    tenant_id: None,
                    session_id: None,
                });
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

fn publish_session_event(event: &SessionEvent) {
    let _ = session_event_broadcaster().send(event.clone());
}

pub(crate) fn session_event_notify_payload(tenant_id: Uuid, event: &SessionEvent) -> String {
    format!("{}:{}:{}", tenant_id, event.session_id, event.seq)
}

fn notified_event_scope(payload: &str) -> Option<(Uuid, Uuid)> {
    let mut fields = payload.split(':');
    let tenant_id = Uuid::parse_str(fields.next()?).ok()?;
    let session_id = Uuid::parse_str(fields.next()?).ok()?;
    fields.next()?;
    fields.next().is_none().then_some((tenant_id, session_id))
}

fn session_event_broadcaster() -> &'static broadcast::Sender<SessionEvent> {
    static BROADCASTER: OnceLock<broadcast::Sender<SessionEvent>> = OnceLock::new();
    BROADCASTER.get_or_init(|| {
        let (sender, _) = broadcast::channel(SESSION_EVENT_BROADCAST_CAPACITY);
        sender
    })
}

// Only these event payloads are consumed by the provider harness. Diagnostic
// spans remain in the durable timeline, but are not reread into every turn.
const HARNESS_EVENT_TYPES: &[&str] = &[
    "user.message",
    "tool.result",
    "execution.completed",
    "execution.failed",
    "execution.outcome_unknown",
    "user.custom_tool_result",
    "session.goal.created",
    "session.goal.updated",
    "session.goal.completed",
    "session.goal.blocked",
    "context_packet.refresh_deferred",
    "context_packet.refresh_completed",
    "foundry.ontology_changes",
    "foundry.machinery_replanned",
    "foundry.bridge.event",
];
const HARNESS_GOAL_TYPES: &[&str] = &[
    "session.goal.created",
    "session.goal.updated",
    "session.goal.completed",
    "session.goal.blocked",
];
const HARNESS_REFRESH_TYPES: &[&str] = &[
    "context_packet.refresh_deferred",
    "context_packet.refresh_completed",
];
const HARNESS_FOUNDRY_CHANGE_TYPES: &[&str] = &[
    "foundry.ontology_changes",
    "foundry.machinery_replanned",
    "foundry.bridge.event",
];

pub(crate) struct HarnessEventHistory {
    pub(crate) event_count: usize,
    pub(crate) pending_event_count: usize,
    pub(crate) events: Vec<SessionEvent>,
}

fn is_harness_history_tool_result(event: &SessionEvent) -> bool {
    if event.event_type != "tool.result" {
        return false;
    }
    let tool = event.payload.get("tool").and_then(Value::as_str);
    let origin = event.payload.get("origin").and_then(Value::as_str);
    if tool.is_some_and(|name| name.eq_ignore_ascii_case("native.connector.call")) {
        return false;
    }
    if tool.is_some_and(|name| name.eq_ignore_ascii_case("complete_task"))
        && origin == Some("session_loop")
    {
        return false;
    }
    true
}

impl AppState {
    pub(crate) async fn load_harness_events(
        &self,
        session_id: Uuid,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<HarnessEventHistory, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let events = store
                    .events
                    .get(&session_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let in_window = |seq| {
                    start
                        .zip(end)
                        .is_some_and(|(start, end)| seq >= start && seq <= end)
                };
                let last_user = events
                    .iter()
                    .rfind(|event| {
                        event.event_type == "user.message" && end.is_none_or(|end| event.seq <= end)
                    })
                    .map(|event| event.seq);
                let last_refresh = events
                    .iter()
                    .rfind(|event| HARNESS_REFRESH_TYPES.contains(&event.event_type.as_str()))
                    .map(|event| event.seq);
                let goals: std::collections::HashSet<_> = events
                    .iter()
                    .rev()
                    .filter(|event| {
                        HARNESS_GOAL_TYPES.contains(&event.event_type.as_str())
                            && end.is_none_or(|end| event.seq <= end)
                    })
                    .take(10)
                    .map(|event| event.seq)
                    .collect();
                let recent_tool_results: std::collections::HashSet<_> = events
                    .iter()
                    .rev()
                    .filter(|event| {
                        is_harness_history_tool_result(event)
                            && end.is_none_or(|end| event.seq <= end)
                    })
                    .take(20)
                    .map(|event| event.seq)
                    .collect();
                let recent_foundry_changes: std::collections::HashSet<_> = events
                    .iter()
                    .rev()
                    .filter(|event| {
                        HARNESS_FOUNDRY_CHANGE_TYPES.contains(&event.event_type.as_str())
                            && end.is_none_or(|end| event.seq <= end)
                    })
                    .take(10)
                    .map(|event| event.seq)
                    .collect();
                Ok(HarnessEventHistory {
                    event_count: events.len(),
                    pending_event_count: events.iter().filter(|event| in_window(event.seq)).count(),
                    events: events
                        .iter()
                        .filter(|event| {
                            HARNESS_EVENT_TYPES.contains(&event.event_type.as_str())
                                && (start.is_none() || end.is_none() || in_window(event.seq)
                            // Completion witnesses may follow the selected window.
                            || event.event_type == "execution.completed"
                            || Some(event.seq) == last_user
                            || Some(event.seq) == last_refresh
                            || goals.contains(&event.seq)
                            || recent_tool_results.contains(&event.seq)
                            || recent_foundry_changes.contains(&event.seq))
                        })
                        .cloned()
                        .collect(),
                })
            }
            StoreBackend::Postgres(pool) => {
                // Bound both reads by the immutable log's observed high-water
                // mark, so concurrent appends do not alter this turn's counts.
                let (count, pending, high): (i64, i64, i64) = sqlx::query_as(
                    "SELECT COUNT(*), COUNT(*) FILTER (WHERE seq >= $3 AND seq <= $4), COALESCE(MAX(seq), 0)
                     FROM session_events WHERE tenant_id = $1 AND session_id = $2",
                ).bind(self.current_tenant_id()).bind(session_id).bind(start).bind(end).fetch_one(pool).await?;
                let rows = sqlx::query(
                    "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2 AND seq <= $5
                       AND event_type = ANY($6)
                       AND ($3::bigint IS NULL OR $4::bigint IS NULL OR seq BETWEEN $3 AND $4
                         OR event_type = 'execution.completed'
                         OR seq = (SELECT MAX(seq) FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND seq <= $5 AND ($4::bigint IS NULL OR seq <= $4) AND event_type = 'user.message')
                         OR seq = (SELECT MAX(seq) FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND seq <= $5 AND event_type = ANY($7))
                         OR seq IN (SELECT seq FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND seq <= $5 AND ($4::bigint IS NULL OR seq <= $4) AND event_type = ANY($8) ORDER BY seq DESC LIMIT 10)
                         OR seq IN (SELECT seq FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND seq <= $5 AND ($4::bigint IS NULL OR seq <= $4) AND event_type = 'tool.result' AND LOWER(COALESCE(payload ->> 'tool', '')) <> 'native.connector.call' AND NOT (LOWER(COALESCE(payload ->> 'tool', '')) = 'complete_task' AND COALESCE(payload ->> 'origin', '') = 'session_loop') ORDER BY seq DESC LIMIT 20)
                         OR seq IN (SELECT seq FROM session_events WHERE tenant_id = $1 AND session_id = $2 AND seq <= $5 AND ($4::bigint IS NULL OR seq <= $4) AND event_type = ANY($9) ORDER BY seq DESC LIMIT 10))
                     ORDER BY seq ASC",
                ).bind(self.current_tenant_id()).bind(session_id).bind(start).bind(end).bind(high)
                    .bind(HARNESS_EVENT_TYPES).bind(HARNESS_REFRESH_TYPES).bind(HARNESS_GOAL_TYPES).bind(HARNESS_FOUNDRY_CHANGE_TYPES).fetch_all(pool).await?;
                Ok(HarnessEventHistory {
                    event_count: count as usize,
                    pending_event_count: pending as usize,
                    events: rows
                        .into_iter()
                        .map(event_from_row)
                        .collect::<Result<Vec<_>, _>>()?,
                })
            }
        }
    }
}

impl AppState {
    pub(crate) async fn has_unresolved_execution_result_at_or_before(
        &self,
        session_id: Uuid,
        event_seq: i64,
    ) -> Result<bool, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let jobs = self.execution_queue.list_for_session(session_id).await?;
                let store = inner.read().await;
                let Some(events) = store.events.get(&session_id) else {
                    return Ok(false);
                };
                let completed_jobs: std::collections::HashSet<(Uuid, Uuid, i32, i64)> = events
                    .iter()
                    .filter(|event| {
                        event.event_type == "execution.completed"
                            && event.actor_type == "worker"
                            && event.payload.get("status").and_then(Value::as_str)
                                == Some("completed")
                    })
                    .filter_map(|event| {
                        let job_id = event.actor_id?;
                        let payload_job_id = event
                            .payload
                            .get("execution_job_id")
                            .and_then(Value::as_str)
                            .and_then(|raw| Uuid::parse_str(raw).ok())?;
                        if payload_job_id != job_id {
                            return None;
                        }
                        let tool_call_id = event
                            .payload
                            .get("tool_call_id")
                            .and_then(Value::as_str)
                            .and_then(|raw| Uuid::parse_str(raw).ok())?;
                        let attempt_count = event
                            .payload
                            .get("attempt_count")
                            .and_then(Value::as_i64)
                            .and_then(|v| i32::try_from(v).ok())?;
                        let claim_generation = event
                            .payload
                            .get("claim_generation")
                            .and_then(Value::as_i64)?;
                        Some((job_id, tool_call_id, attempt_count, claim_generation))
                    })
                    .collect();
                let hidden_tool_call_ids = jobs
                    .iter()
                    .filter(|job| {
                        job.session_id == session_id
                            && !completed_jobs.contains(&(
                                job.id,
                                job.tool_call_id,
                                job.attempt_count,
                                job.claim_generation,
                            ))
                    })
                    .map(|job| job.tool_call_id)
                    .collect::<std::collections::HashSet<_>>();
                Ok(events.iter().any(|event| {
                    event.seq <= event_seq
                        && event.event_type == "tool.result"
                        && event
                            .actor_id
                            .is_some_and(|actor_id| hidden_tool_call_ids.contains(&actor_id))
                }))
            }
            StoreBackend::Postgres(pool) => {
                let blocked = sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(
                         SELECT 1
                         FROM session_events AS event
                         JOIN execution_jobs AS job
                           ON job.tenant_id = event.tenant_id
                          AND job.session_id = event.session_id
                          AND job.tool_call_id = event.actor_id
                         WHERE event.tenant_id = $1
                           AND event.session_id = $2
                           AND event.event_type = 'tool.result'
                           AND event.seq <= $3
                           AND (
                               job.status <> 'completed'
                               OR NOT EXISTS (
                                   SELECT 1
                                   FROM session_events AS completion
                                   WHERE completion.tenant_id = job.tenant_id
                                     AND completion.session_id = job.session_id
                                     AND completion.event_type = 'execution.completed'
                                     AND completion.actor_type = 'worker'
                                     AND completion.actor_id = job.id
                                     AND completion.payload ->> 'status' = 'completed'
                                     AND completion.payload ->> 'execution_job_id' = job.id::text
                                     AND completion.payload ->> 'tool_call_id' = job.tool_call_id::text
                                     AND completion.payload ->> 'attempt_count' = job.attempt_count::text
                                     AND completion.payload ->> 'claim_generation' = job.claim_generation::text
                               )
                           )
                     )",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .bind(event_seq)
                .fetch_one(pool)
                .await?;
                Ok(blocked)
            }
        }
    }

    // Existing installations can have terminal events with random IDs.
    // Read just the last event for this actor and kind, never the transcript.
    pub(crate) async fn latest_session_event(
        &self,
        session_id: Uuid,
        actor_id: Option<Uuid>,
        kind: &str,
    ) -> Result<Option<SessionEvent>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner.read().await.events.get(&session_id)
                .and_then(|events| events.iter().rev().find(|event| event.event_type==kind && event.actor_id==actor_id)).cloned()),
            StoreBackend::Postgres(pool) => sqlx::query(
                "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                 FROM session_events
                 WHERE tenant_id = $1 AND session_id = $2 AND event_type = $3
                   AND actor_id IS NOT DISTINCT FROM $4
                 ORDER BY seq DESC LIMIT 1",
            ).bind(self.current_tenant_id()).bind(session_id).bind(kind).bind(actor_id)
             .fetch_optional(pool).await?.map(event_from_row).transpose(),
        }
    }

    pub(crate) async fn has_session_event(
        &self,
        session_id: Uuid,
        event_id: Uuid,
    ) -> Result<bool, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner
                .read()
                .await
                .events
                .get(&session_id)
                .is_some_and(|events| events.iter().any(|e| e.id == event_id))),
            StoreBackend::Postgres(pool) => Ok(sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM session_events
                 WHERE tenant_id = $1 AND session_id = $2 AND id = $3)",
            )
            .bind(self.current_tenant_id())
            .bind(session_id)
            .bind(event_id)
            .fetch_one(pool)
            .await?),
        }
    }

    pub(crate) async fn list_events(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<SessionEvent>, AppError> {
        self.list_events_after(session_id, None).await
    }

    pub(crate) async fn list_all_events(&self) -> Result<Vec<SessionEvent>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let total: usize = store.events.values().map(Vec::len).sum();
                let mut all = Vec::with_capacity(total);
                for events in store.events.values() {
                    all.extend(events.iter().cloned());
                }
                Ok(all)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                     FROM session_events
                     WHERE tenant_id = $1
                     ORDER BY session_id ASC, seq ASC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(event_from_row).collect()
            }
        }
    }

    pub(crate) async fn count_events_for_existing_sessions(&self) -> Result<usize, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let count = store
                    .events
                    .iter()
                    .filter(|(session_id, _)| store.sessions.contains_key(session_id))
                    .map(|(_, events)| events.len())
                    .sum();
                Ok(count)
            }
            StoreBackend::Postgres(pool) => {
                let count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*)::bigint
                     FROM session_events e
                     INNER JOIN sessions s
                       ON s.id = e.session_id
                      AND s.tenant_id = e.tenant_id
                     WHERE e.tenant_id = $1",
                )
                .bind(self.current_tenant_id())
                .fetch_one(pool)
                .await?;
                Ok(usize::try_from(count.max(0)).unwrap_or(0))
            }
        }
    }

    pub(crate) async fn list_all_llm_events(&self) -> Result<Vec<SessionEvent>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut matching = Vec::new();
                for events in store.events.values() {
                    for event in events {
                        if matches!(event.event_type.as_str(), "llm.request" | "llm.response") {
                            matching.push(event.clone());
                        }
                    }
                }
                Ok(matching)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                     FROM session_events
                     WHERE tenant_id = $1
                       AND event_type IN ('llm.request', 'llm.response')
                     ORDER BY session_id ASC, seq ASC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(event_from_row).collect()
            }
        }
    }

    pub(crate) async fn list_llm_events_since(
        &self,
        since: chrono::DateTime<Utc>,
    ) -> Result<Vec<SessionEvent>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut matching = Vec::new();
                for events in store.events.values() {
                    for event in events {
                        if event.created_at >= since
                            && matches!(event.event_type.as_str(), "llm.request" | "llm.response")
                        {
                            matching.push(event.clone());
                        }
                    }
                }
                Ok(matching)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                     FROM session_events
                     WHERE tenant_id = $1
                       AND event_type IN ('llm.request', 'llm.response')
                       AND created_at >= $2
                     ORDER BY created_at ASC, seq ASC",
                )
                .bind(self.current_tenant_id())
                .bind(since)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(event_from_row).collect()
            }
        }
    }

    pub(crate) async fn list_events_after(
        &self,
        session_id: Uuid,
        after_seq: Option<i64>,
    ) -> Result<Vec<SessionEvent>, AppError> {
        self.list_events_after_for_tenant(self.current_tenant_id(), session_id, after_seq)
            .await
    }

    pub(crate) async fn list_events_after_for_tenant(
        &self,
        tenant_id: Uuid,
        session_id: Uuid,
        after_seq: Option<i64>,
    ) -> Result<Vec<SessionEvent>, AppError> {
        let after_seq = after_seq.unwrap_or(0);
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner
                .read()
                .await
                .events
                .get(&session_id)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter(|event| event.seq > after_seq)
                .collect()),
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2 AND seq > $3
                     ORDER BY seq ASC",
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(after_seq)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(event_from_row).collect()
            }
        }
    }

    pub(crate) async fn append_event(
        &self,
        actor_type: &str,
        actor_id: Option<Uuid>,
        session_id: Uuid,
        event_type: &str,
        payload: Value,
    ) -> Result<SessionEvent, AppError> {
        self.append_event_with_id(
            Uuid::new_v4(),
            false,
            None,
            actor_type,
            actor_id,
            session_id,
            event_type,
            payload,
        )
        .await
        .map(|(event, _)| event)
    }

    pub(crate) async fn append_event_once(
        &self,
        event_id: Uuid,
        actor_type: &str,
        actor_id: Option<Uuid>,
        session_id: Uuid,
        event_type: &str,
        payload: Value,
    ) -> Result<SessionEvent, AppError> {
        self.append_event_once_with_replay(
            event_id, actor_type, actor_id, session_id, event_type, payload,
        )
        .await
        .map(|(event, _)| event)
    }

    /// Returns an existing event with replayed=true without emitting notifications again.
    pub(crate) async fn append_event_once_with_replay(
        &self,
        event_id: Uuid,
        actor_type: &str,
        actor_id: Option<Uuid>,
        session_id: Uuid,
        event_type: &str,
        payload: Value,
    ) -> Result<(SessionEvent, bool), AppError> {
        self.append_event_with_id(
            event_id, true, None, actor_type, actor_id, session_id, event_type, payload,
        )
        .await
    }

    pub(crate) async fn append_event_once_for_execution_claim(
        &self,
        job: &crate::execution_queue::ExecutionJob,
        status: crate::ExecutionJobStatus,
        event_id: Uuid,
        actor_type: &str,
        actor_id: Option<Uuid>,
        session_id: Uuid,
        event_type: &str,
        payload: Value,
    ) -> Result<SessionEvent, AppError> {
        let worker_id = job
            .worker_id
            .clone()
            .ok_or_else(|| AppError::not_found("execution job claim has no worker"))?;
        self.append_event_with_id(
            event_id,
            true,
            Some(ExecutionClaimFence {
                job_id: job.id,
                worker_id,
                claim_generation: job.claim_generation,
                status,
            }),
            actor_type,
            actor_id,
            session_id,
            event_type,
            payload,
        )
        .await
        .map(|(event, _)| event)
    }

    async fn append_event_with_id(
        &self,
        event_id: Uuid,
        idempotent: bool,
        execution_claim: Option<ExecutionClaimFence>,
        actor_type: &str,
        actor_id: Option<Uuid>,
        session_id: Uuid,
        event_type: &str,
        payload: Value,
    ) -> Result<(SessionEvent, bool), AppError> {
        let ordinary_input = actor_type == "user"
            && matches!(
                event_type,
                "user.message"
                    | "user.custom_tool_result"
                    | "session.goal.created"
                    | "session.goal.updated"
            );
        let stopped = || AppError::conflict("delegated session is stopping");
        let event = match &self.store {
            StoreBackend::Memory(inner) => {
                let _claim_guard = match execution_claim.as_ref() {
                    Some(claim) => Some(
                        self.execution_queue
                            .lock_owned_claim(
                                claim.job_id,
                                &claim.worker_id,
                                claim.claim_generation,
                                claim.status.clone(),
                            )
                            .await?,
                    ),
                    None => None,
                };
                let mut store = inner.write().await;
                if !store.sessions.contains_key(&session_id) {
                    return Err(AppError::not_found("session not found"));
                }
                if idempotent
                    && let Some(existing) = store
                        .events
                        .values()
                        .flatten()
                        .find(|event| event.id == event_id)
                {
                    validate_idempotent_event_identity(
                        existing, actor_type, actor_id, session_id, event_type, &payload,
                    )?;
                    return Ok((existing.clone(), true));
                }
                if ordinary_input
                    && let Some((run, step)) =
                        crate::store_workflows::memory_delegated_step_for_session(
                            &store, session_id,
                        )?
                    && (run.stops_steps()
                        || matches!(step.status.as_str(), "cancelled" | "canceled"))
                {
                    return Err(stopped());
                }
                let seq = store
                    .events
                    .get(&session_id)
                    .map_or(1, |events| events.len() as i64 + 1);
                let event = SessionEvent {
                    id: event_id,
                    session_id,
                    seq,
                    parent_event_id: None,
                    actor_type: actor_type.to_string(),
                    actor_id,
                    event_type: event_type.to_string(),
                    payload,
                    created_at: Utc::now(),
                };
                store
                    .events
                    .entry(session_id)
                    .or_default()
                    .push(event.clone());
                event
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                if self.get_session(session_id).await.is_err() {
                    return Err(AppError::not_found("session not found"));
                }
                let mut tx = pool.begin().await?;
                if let Some(claim) = execution_claim.as_ref() {
                    let owned = sqlx::query_scalar::<_, i32>(
                        "SELECT 1
                         FROM execution_jobs
                         WHERE tenant_id = $1
                           AND id = $2
                           AND status = $3
                           AND worker_id = $4
                           AND claim_generation = $5
                           AND lease_expires_at > now()
                         FOR UPDATE",
                    )
                    .bind(tenant_id)
                    .bind(claim.job_id)
                    .bind(claim.status.as_str())
                    .bind(&claim.worker_id)
                    .bind(claim.claim_generation)
                    .fetch_optional(&mut *tx)
                    .await?;
                    if owned.is_none() {
                        return Err(AppError::not_found(
                            "execution job claim is no longer owned",
                        ));
                    }
                }
                sqlx::query(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))",
                )
                .bind(tenant_id)
                .bind(session_id)
                .execute(&mut *tx)
                .await?;
                if idempotent {
                    let existing = sqlx::query(
                        "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                         FROM session_events
                         WHERE tenant_id = $1 AND id = $2",
                    )
                    .bind(tenant_id)
                    .bind(event_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                    if let Some(row) = existing {
                        let event = event_from_row(row)?;
                        validate_idempotent_event_identity(
                            &event, actor_type, actor_id, session_id, event_type, &payload,
                        )?;
                        tx.commit().await?;
                        return Ok((event, true));
                    }
                }
                if ordinary_input {
                    // Match interaction admission: session advisory lock, then
                    // run locks in stable order until insertion and projection commit.
                    let blocked = sqlx::query_scalar::<_,bool>(&format!(
                        "SELECT run.status NOT IN ('queued','running','requires_action')
                             OR COALESCE(run.delegation_status,'') IN ('cancel_requested','cancelled','canceled','outcome_unknown')
                             OR step.status IN ('cancelled','canceled')
                         {} ORDER BY run.id FOR SHARE OF run",
                        crate::store_workflows::DELEGATED_SESSION_OWNERS))
                        .bind(tenant_id).bind(session_id).fetch_all(&mut *tx).await?;
                    if blocked.contains(&true) {
                        return Err(stopped());
                    }
                }
                let row = sqlx::query(
                    "WITH next_seq AS (
                        SELECT COALESCE(MAX(seq), 0) + 1 AS seq
                        FROM session_events
                        WHERE tenant_id = $1 AND session_id = $2
                     )
                     INSERT INTO session_events
                        (id, tenant_id, session_id, seq, actor_type, actor_id, event_type, payload, created_at)
                     SELECT $3, $1, $2, next_seq.seq, $4, $5, $6, $7, $8
                     FROM next_seq
                     RETURNING id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at",
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(event_id)
                .bind(actor_type)
                .bind(actor_id)
                .bind(event_type)
                .bind(payload)
                .bind(Utc::now())
                .fetch_one(&mut *tx)
                .await?;
                let event = event_from_row(row)?;
                sqlx::query("SELECT pg_notify($1, $2)")
                    .bind(POSTGRES_SESSION_EVENT_CHANNEL)
                    .bind(session_event_notify_payload(tenant_id, &event))
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                event
            }
        };
        self.emit_committed_session_events(std::slice::from_ref(&event))
            .await;
        Ok((event, false))
    }

    /// Atomically appends a deterministic Foundry change-wake event and its
    /// dedicated ingestion audit row inside the same transaction, or replays an
    /// already-committed event by `event_id` while self-healing any missing
    /// dedicated audit row. Replay is checked BEFORE rejecting terminal
    /// sessions so post-commit retries succeed cleanly even after the session
    /// later terminates; brand-new wakes to terminal sessions fail with
    /// `409 Conflict`.
    pub(crate) async fn append_foundry_change_wake_event(
        &self,
        event_id: Uuid,
        session_id: Uuid,
        event_type: &str,
        payload: Value,
        audit_log: AuditLog,
    ) -> Result<(SessionEvent, bool), AppError> {
        validate_foundry_wake_audit_log(&audit_log, session_id, event_id)?;
        let (event, replayed) = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let session_status = store
                    .sessions
                    .get(&session_id)
                    .map(|session| session.status.clone())
                    .ok_or_else(|| AppError::not_found("session not found"))?;
                if let Some(existing) = store
                    .events
                    .values()
                    .flatten()
                    .find(|event| event.id == event_id)
                    .cloned()
                {
                    validate_idempotent_foundry_wake_identity(
                        &existing, session_id, event_type, &payload,
                    )?;
                    let has_audit = store.audit_logs.contains_key(&audit_log.id)
                        || store.audit_logs.values().any(|log| {
                            log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION
                                && log.resource_type == "session_event"
                                && log.resource_id == Some(event_id)
                        });
                    if !has_audit {
                        let backfill = backfill_foundry_wake_audit_log(&existing, &audit_log);
                        #[cfg(test)]
                        maybe_fail_foundry_wake_audit_write(event_id)?;
                        store.audit_logs.entry(backfill.id).or_insert(backfill);
                    }
                    return Ok((existing, true));
                }
                if matches!(
                    session_status,
                    crate::SessionStatus::Terminated | crate::SessionStatus::Failed
                ) {
                    return Err(AppError::conflict(
                        "session is terminal and cannot accept new Foundry change wake events",
                    ));
                }
                #[cfg(test)]
                maybe_fail_foundry_wake_audit_write(event_id)?;
                let seq = store
                    .events
                    .get(&session_id)
                    .map_or(1, |events| events.len() as i64 + 1);
                let event = SessionEvent {
                    id: event_id,
                    session_id,
                    seq,
                    parent_event_id: None,
                    actor_type: "system".to_string(),
                    actor_id: None,
                    event_type: event_type.to_string(),
                    payload,
                    created_at: Utc::now(),
                };
                store
                    .events
                    .entry(session_id)
                    .or_default()
                    .push(event.clone());
                store.audit_logs.entry(audit_log.id).or_insert(audit_log);
                (event, false)
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let mut tx = pool.begin().await?;
                let result = append_wake_tx(
                    &mut tx, tenant_id, session_id, event_id, event_type, payload, audit_log,
                )
                .await?;
                tx.commit().await?;
                result
            }
        };
        if !replayed {
            self.emit_committed_session_events(std::slice::from_ref(&event))
                .await;
        }
        Ok((event, replayed))
    }

    pub(crate) async fn emit_committed_session_events(&self, events: &[SessionEvent]) {
        for event in events {
            self.emit_telemetry_event(event).await;
            if matches!(&self.store, StoreBackend::Memory(_)) {
                publish_session_event(event);
            }
        }
    }
}

pub(crate) async fn append_wake_tx(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    session_id: Uuid,
    event_id: Uuid,
    event_type: &str,
    payload: Value,
    audit_log: AuditLog,
) -> Result<(SessionEvent, bool), AppError> {
    validate_foundry_wake_audit_log(&audit_log, session_id, event_id)?;
    sqlx::query(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))",
                )
                .bind(tenant_id)
                .bind(session_id)
                .execute(&mut *conn)
                .await?;
    let session_status = sqlx::query_scalar::<_, String>(
        "SELECT status FROM sessions WHERE tenant_id = $1 AND id = $2 FOR SHARE",
    )
    .bind(tenant_id)
    .bind(session_id)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| AppError::not_found("session not found"))?;
    if let Some(row) = sqlx::query(
                    "SELECT id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at
                     FROM session_events
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(event_id)
                .fetch_optional(&mut *conn)
                .await?
                {
                    let event = event_from_row(row)?;
                    validate_idempotent_foundry_wake_identity(
                        &event, session_id, event_type, &payload,
                    )?;
                    let existing_audit = sqlx::query_scalar::<_, i32>(
                        "SELECT 1
                         FROM audit_logs
                         WHERE tenant_id = $1
                           AND (
                               id = $2
                               OR (
                                   action = $3
                                   AND resource_type = 'session_event'
                                   AND resource_id = $4
                               )
                           )
                         LIMIT 1",
                    )
                    .bind(tenant_id)
                    .bind(audit_log.id)
                    .bind(FOUNDRY_WAKE_INGESTED_AUDIT_ACTION)
                    .bind(event_id)
                    .fetch_optional(&mut *conn)
                    .await?;
                    if existing_audit.is_none() {
                        let backfill = backfill_foundry_wake_audit_log(&event, &audit_log);
                        sqlx::query(
                            "INSERT INTO audit_logs
                                (id, tenant_id, session_id, actor_type, actor_id, action, resource_type, resource_id, details, created_at)
                             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                             ON CONFLICT (id) DO NOTHING",
                        )
                        .bind(backfill.id)
                        .bind(tenant_id)
                        .bind(backfill.session_id)
                        .bind(&backfill.actor_type)
                        .bind(backfill.actor_id)
                        .bind(&backfill.action)
                        .bind(&backfill.resource_type)
                        .bind(backfill.resource_id)
                        .bind(&backfill.details)
                        .bind(backfill.created_at)
                        .execute(&mut *conn)
                        .await?;
                    }
                    return Ok((event, true));
                }
    if matches!(session_status.as_str(), "terminated" | "failed") {
        return Err(AppError::conflict(
            "session is terminal and cannot accept new Foundry change wake events",
        ));
    }
    let row = sqlx::query(
                    "WITH next_seq AS (
                        SELECT COALESCE(MAX(seq), 0) + 1 AS seq
                        FROM session_events
                        WHERE tenant_id = $1 AND session_id = $2
                     )
                     INSERT INTO session_events
                        (id, tenant_id, session_id, seq, actor_type, actor_id, event_type, payload, created_at)
                     SELECT $3, $1, $2, next_seq.seq, 'system', NULL, $4, $5, $6
                     FROM next_seq
                     RETURNING id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at",
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(event_id)
                .bind(event_type)
                .bind(payload)
                .bind(Utc::now())
                .fetch_one(&mut *conn)
                .await?;
    let event = event_from_row(row)?;
    // The general event trigger (0095) also fires for subscription events.
    // It treats in-flight ends as projected. For read-only wakes no worker
    // may see that provisional cursor, including between insert and HTTP
    // projection. We still hold the same advisory lock as job claim.
    sqlx::query(
                    "WITH acknowledged AS (
                         SELECT MAX(processed_event_seq) AS cursor
                         FROM session_loop_jobs WHERE tenant_id=$1 AND session_id=$2 AND status='completed'
                     )
                     UPDATE session_loop_jobs AS job
                     SET processed_event_seq=acknowledged.cursor,
                         pending_event_seq_start=COALESCE(acknowledged.cursor,0)+1
                     FROM acknowledged, sessions s JOIN agent_versions v
                       ON v.id=s.agent_version_id AND v.agent_id=s.agent_id
                     WHERE s.tenant_id=$1 AND s.id=$2 AND v.runtime_config ? 'readonly_wake'
                       AND job.tenant_id=$1 AND job.session_id=$2
                       AND job.status='queued' AND job.trigger_event_id=$3")
                    .bind(tenant_id).bind(session_id).bind(event_id)
                    .execute(&mut *conn).await?;
    sqlx::query(
                    "INSERT INTO audit_logs
                        (id, tenant_id, session_id, actor_type, actor_id, action, resource_type, resource_id, details, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                     ON CONFLICT (id) DO NOTHING",
                )
                .bind(audit_log.id)
                .bind(tenant_id)
                .bind(audit_log.session_id)
                .bind(&audit_log.actor_type)
                .bind(audit_log.actor_id)
                .bind(&audit_log.action)
                .bind(&audit_log.resource_type)
                .bind(audit_log.resource_id)
                .bind(&audit_log.details)
                .bind(audit_log.created_at)
                .execute(&mut *conn)
                .await?;
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(POSTGRES_SESSION_EVENT_CHANNEL)
        .bind(session_event_notify_payload(tenant_id, &event))
        .execute(&mut *conn)
        .await?;
    Ok((event, false))
}

fn validate_foundry_wake_audit_log(
    audit_log: &AuditLog,
    session_id: Uuid,
    event_id: Uuid,
) -> Result<(), AppError> {
    let expected_audit_id = derive_foundry_wake_audit_id(event_id);
    if audit_log.id != expected_audit_id
        || audit_log.session_id != Some(session_id)
        || audit_log.action != FOUNDRY_WAKE_INGESTED_AUDIT_ACTION
        || audit_log.resource_type != "session_event"
        || audit_log.resource_id != Some(event_id)
    {
        return Err(AppError::bad_request(
            "foundry change wake audit log does not match deterministic event identity",
        ));
    }
    Ok(())
}

pub(crate) fn backfill_foundry_wake_audit_log(
    existing: &SessionEvent,
    incoming_audit: &AuditLog,
) -> AuditLog {
    let mut backfill = incoming_audit.clone();
    backfill.id = derive_foundry_wake_audit_id(existing.id);
    backfill.session_id = Some(existing.session_id);
    backfill.action = FOUNDRY_WAKE_INGESTED_AUDIT_ACTION.to_string();
    backfill.resource_type = "session_event".to_string();
    backfill.resource_id = Some(existing.id);
    if let Some(details) = backfill.details.as_object_mut() {
        if let Some(original_subject) = existing
            .payload
            .get("source_subject")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let incoming_subject = details
                .get("source_subject")
                .and_then(Value::as_str)
                .map(str::trim);
            if incoming_subject != Some(original_subject) {
                if let Some(replayed_by) = incoming_subject.filter(|s| !s.is_empty()) {
                    details.insert(
                        "audit_backfilled_by_subject".to_string(),
                        serde_json::json!(replayed_by),
                    );
                }
                details.insert(
                    "source_subject".to_string(),
                    serde_json::json!(original_subject),
                );
            }
        }
        details.insert(
            "session_id".to_string(),
            serde_json::json!(existing.session_id),
        );
        details.insert("event_id".to_string(), serde_json::json!(existing.id));
        details.insert(
            "event_type".to_string(),
            serde_json::json!(existing.event_type),
        );
    }
    backfill
}

#[cfg(test)]
static FOUNDRY_WAKE_AUDIT_FAIL_EVENT_IDS: OnceLock<
    std::sync::Mutex<std::collections::HashSet<Uuid>>,
> = OnceLock::new();

#[cfg(test)]
pub(crate) fn arm_foundry_wake_audit_write_failure_once(event_id: Uuid) {
    let set = FOUNDRY_WAKE_AUDIT_FAIL_EVENT_IDS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
    set.lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(event_id);
}

#[cfg(test)]
pub(crate) fn maybe_fail_foundry_wake_audit_write(event_id: Uuid) -> Result<(), AppError> {
    if let Some(set) = FOUNDRY_WAKE_AUDIT_FAIL_EVENT_IDS.get()
        && set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&event_id)
    {
        return Err(AppError::internal(
            "injected foundry wake audit write failure",
        ));
    }
    Ok(())
}

fn strip_foundry_wake_provenance(payload: &Value) -> Value {
    let mut normalized = payload.clone();
    if let Some(obj) = normalized.as_object_mut() {
        obj.remove("source_subject");
    }
    normalized
}

fn validate_idempotent_foundry_wake_identity(
    event: &SessionEvent,
    session_id: Uuid,
    event_type: &str,
    payload: &Value,
) -> Result<(), AppError> {
    let existing_payload = strip_foundry_wake_provenance(&event.payload);
    let incoming_payload = strip_foundry_wake_provenance(payload);
    if event.actor_type == "system"
        && event.actor_id.is_none()
        && event.session_id == session_id
        && event.event_type == event_type
        && existing_payload == incoming_payload
    {
        Ok(())
    } else {
        Err(AppError::bad_request(
            "idempotent session event identity collision",
        ))
    }
}

pub(crate) fn validate_idempotent_event_identity(
    event: &SessionEvent,
    actor_type: &str,
    actor_id: Option<Uuid>,
    session_id: Uuid,
    event_type: &str,
    payload: &Value,
) -> Result<(), AppError> {
    if event.actor_type == actor_type
        && event.actor_id == actor_id
        && event.session_id == session_id
        && event.event_type == event_type
        && event.payload == *payload
    {
        Ok(())
    } else {
        Err(AppError::bad_request(
            "idempotent session event identity collision",
        ))
    }
}

impl SessionEventSubscription {
    pub(crate) async fn wait_for_session_change(
        &mut self,
        session_id: Uuid,
    ) -> Result<bool, AppError> {
        match self {
            SessionEventSubscription::Memory(receiver) => loop {
                match receiver.recv().await {
                    Ok(event) if event.session_id == session_id => return Ok(true),
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => return Ok(true),
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(false),
                }
            },
            SessionEventSubscription::Postgres(PostgresSessionEventSubscription {
                tenant_id,
                receiver,
                ..
            }) => {
                let catch_up_deadline =
                    tokio::time::Instant::now() + SESSION_EVENT_CATCH_UP_INTERVAL;
                loop {
                    let notification =
                        match tokio::time::timeout_at(catch_up_deadline, receiver.recv()).await {
                            Ok(Ok(notification)) => notification,
                            Ok(Err(broadcast::error::RecvError::Lagged(_))) => return Ok(true),
                            Ok(Err(broadcast::error::RecvError::Closed)) => return Ok(false),
                            Err(_) => return Ok(true),
                        };
                    if notification
                        .tenant_id
                        .is_some_and(|notified_tenant_id| notified_tenant_id != *tenant_id)
                        || notification
                            .session_id
                            .is_some_and(|notified_session_id| notified_session_id != session_id)
                    {
                        continue;
                    }
                    return Ok(true);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notified_event_scope_parses_tenant_and_session() {
        let tenant_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        assert_eq!(
            notified_event_scope(&format!("{tenant_id}:{session_id}:42")),
            Some((tenant_id, session_id))
        );
        assert_eq!(notified_event_scope(&format!("{session_id}:42")), None);
        assert_eq!(notified_event_scope("not-a-uuid"), None);
    }

    #[tokio::test]
    async fn memory_subscription_requests_catch_up_after_lag() {
        let (sender, _) = broadcast::channel(1);
        let session_id = Uuid::new_v4();
        let other_session_id = Uuid::new_v4();
        let mut subscription = SessionEventSubscription::Memory(sender.subscribe());

        let send_event = |session_id| SessionEvent {
            id: Uuid::new_v4(),
            session_id,
            seq: 1,
            parent_event_id: None,
            actor_type: "user".to_string(),
            actor_id: None,
            event_type: "user.message".to_string(),
            payload: Value::Null,
            created_at: Utc::now(),
        };

        let _ = sender.send(send_event(other_session_id));
        let _ = sender.send(send_event(session_id));

        assert!(
            subscription
                .wait_for_session_change(session_id)
                .await
                .expect("lag should request catch-up")
        );
    }
}
