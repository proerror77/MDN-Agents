//! Each unit of work has one root. Only the root can carry a person.
use crate::store_events::{POSTGRES_SESSION_EVENT_CHANNEL, session_event_notify_payload};
use crate::store_workflow_pack_lifecycle::insert_audit_log_tx;
use crate::{
    AgentHandoffAssignment, AppError, AppState, Role, Session, SessionEvent, StoreBackend,
    new_audit_log,
};
use axum::http::HeaderMap;
use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

const CLEARED: &str = "session.acts_for_cleared";

pub(crate) fn named_subject(headers: &HeaderMap) -> Option<String> {
    crate::header_value(headers, "x-mdn-agents-subject")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Keep the link even after a person is cleared so later steps see the reason.
/// Background and legacy sessions never had a person and need no link.
pub(crate) async fn child_root(
    state: &AppState,
    source: &Session,
) -> Result<Option<Uuid>, AppError> {
    if let Some(root) = source.acts_for_session_id {
        return Ok(Some(root));
    }
    Ok((source.acts_for.is_some() || was_cleared(state, source.id).await?).then_some(source.id))
}

/// A child always points directly to a root in the current tenant. A missing
/// root cannot confer authority. Other store errors must stop the call.
pub(crate) async fn resolve(
    state: &AppState,
    id: Uuid,
) -> Result<(Uuid, Option<String>), AppError> {
    let session = state.get_session(id).await?;
    let Some(root) = session.acts_for_session_id else {
        return Ok((id, session.acts_for));
    };
    match state.get_session(root).await {
        Ok(root_session) => Ok((root, root_session.acts_for)),
        Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => Ok((root, None)),
        Err(err) => Err(err),
    }
}

/// Check after authorizing the request and before storing the instruction.
pub(crate) async fn before_instruction(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
    route: &str,
) -> Result<(), AppError> {
    let (root, person) = resolve(state, id).await?;
    if person.is_none() || person == named_subject(headers) {
        return Ok(());
    }
    let principal = crate::principal_from_request(state, headers).await?;
    if principal.roles.as_slice() == [Role::Worker] {
        return Ok(());
    }
    clear(state, root, instruction(id, headers, route)).await
}

/// Reuse connects two existing units. Check the caller in both before
/// comparing the people that remain, including when only one has a person.
pub(crate) async fn before_reuse(
    state: &AppState,
    source: Uuid,
    specialist: Uuid,
    headers: &HeaderMap,
) -> Result<(), AppError> {
    let route = "/api/agent-handoffs/{id}/assignment";
    before_instruction(state, source, headers, route).await?;
    before_instruction(state, specialist, headers, route).await?;
    let (source_root, left) = resolve(state, source).await?;
    let (specialist_root, right) = resolve(state, specialist).await?;
    if left != right {
        if left.is_some() {
            clear(state, source_root, instruction(source, headers, route)).await?;
        }
        if right.is_some() {
            clear(
                state,
                specialist_root,
                instruction(specialist, headers, route),
            )
            .await?;
        }
    }
    Ok(())
}

/// A reused specialist can lose its person after assignment. Check again
/// after selecting the output and before publishing it to the source.
pub(crate) async fn before_handoff_return(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
) -> Result<(), AppError> {
    let (source, person) = resolve(state, assignment.source_session_id).await?;
    if person.is_none() {
        return Ok(());
    }
    let (specialist, current) = resolve(state, assignment.specialist_session_id).await?;
    if source == specialist || current == person {
        return Ok(());
    }
    // Attribute the loss to the original instruction, even for worker delivery.
    let mut details = clearing_instruction(state, specialist)
        .await?
        .unwrap_or_else(|| {
            json!({
                "subject": null, "route": "/api/agent-handoffs/{id}/complete",
                "instructed_session_id": assignment.specialist_session_id,
            })
        });
    details["via_handoff_id"] = json!(assignment.agent_handoff_event_id);
    clear(state, source, details).await
}

fn instruction(session: Uuid, headers: &HeaderMap, route: &str) -> Value {
    json!({"subject": named_subject(headers), "route": route, "instructed_session_id": session})
}

// Only the first writer clears the root and records the change.
async fn clear(state: &AppState, id: Uuid, details: Value) -> Result<(), AppError> {
    let audit = new_audit_log(
        Some(id),
        "user",
        None,
        CLEARED,
        "session",
        Some(id),
        details.clone(),
    );
    let mut event = SessionEvent {
        id: Uuid::new_v4(),
        session_id: id,
        seq: 0,
        parent_event_id: None,
        actor_type: "user".into(),
        actor_id: None,
        event_type: CLEARED.into(),
        payload: details,
        created_at: Utc::now(),
    };
    match &state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            let session = store
                .sessions
                .get_mut(&id)
                .ok_or_else(|| AppError::not_found("session not found"))?;
            if session.acts_for.take().is_none() {
                return Ok(());
            }
            session.updated_at = event.created_at;
            let events = store.events.entry(id).or_default();
            event.seq = events.len() as i64 + 1;
            events.push(event.clone());
            store.audit_logs.insert(audit.id, audit);
        }
        StoreBackend::Postgres(pool) => {
            let tenant = state.current_tenant_id();
            let mut tx = pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
                .bind(tenant).bind(id).execute(&mut *tx).await?;
            if sqlx::query(
                "UPDATE sessions SET acts_for = NULL, updated_at = now()
                            WHERE tenant_id = $1 AND id = $2 AND acts_for IS NOT NULL",
            )
            .bind(tenant)
            .bind(id)
            .execute(&mut *tx)
            .await?
            .rows_affected()
                == 0
            {
                tx.commit().await?;
                return Ok(());
            }
            event.seq = sqlx::query_scalar(
                "INSERT INTO session_events (tenant_id, session_id, id, seq, actor_type, event_type, payload, created_at)
                 SELECT $1, $2, $3, COALESCE(MAX(seq), 0) + 1, 'user', $4, $5, $6
                 FROM session_events WHERE tenant_id = $1 AND session_id = $2 RETURNING seq")
                .bind(tenant).bind(id).bind(event.id).bind(CLEARED).bind(&event.payload).bind(event.created_at)
                .fetch_one(&mut *tx).await?;
            insert_audit_log_tx(&mut tx, tenant, &audit).await?;
            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(POSTGRES_SESSION_EVENT_CHANNEL)
                .bind(session_event_notify_payload(tenant, &event))
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
    }
    state
        .emit_committed_session_events(std::slice::from_ref(&event))
        .await;
    Ok(())
}

pub(crate) async fn was_cleared(state: &AppState, id: Uuid) -> Result<bool, AppError> {
    Ok(clearing_instruction(state, id).await?.is_some())
}

async fn clearing_instruction(state: &AppState, id: Uuid) -> Result<Option<Value>, AppError> {
    Ok(match &state.store {
        StoreBackend::Memory(inner) => inner.read().await.events.get(&id)
            .and_then(|events| events.iter().find(|e| e.event_type == CLEARED))
            .map(|event| event.payload.clone()),
        StoreBackend::Postgres(pool) => sqlx::query_scalar(
            "SELECT payload FROM session_events WHERE tenant_id=$1 AND session_id=$2 AND event_type=$3 LIMIT 1")
            .bind(state.current_tenant_id()).bind(id).bind(CLEARED).fetch_optional(pool).await?,
    })
}
