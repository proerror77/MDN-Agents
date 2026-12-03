use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{AppError, AppState, Session, SessionEvent, session_interaction::InteractionContract};

#[derive(Debug, Deserialize)]
struct AppliedInteraction {
    agent_version_id: Uuid,
    revision: i64,
    state: String,
    context_type: String,
    input: Value,
    event_name: String,
    actor_subject: String,
    request_id: Uuid,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct InteractionItem {
    seq: i64,
    revision: i64,
    context_type: String,
    value: Value,
    event_name: String,
    actor_subject: String,
    request_id: Uuid,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct InteractionSnapshot {
    pub(crate) state: Option<String>,
    pub(crate) revision: i64,
    pub(crate) items: Vec<InteractionItem>,
}

impl InteractionSnapshot {
    pub(crate) fn from_events(
        contract: Option<&InteractionContract>,
        version_id: Option<Uuid>,
        events: Vec<SessionEvent>,
    ) -> Result<Self, AppError> {
        let mut snapshot = Self {
            state: contract.map(|contract| contract.initial_state().to_owned()),
            revision: 0,
            items: Vec::with_capacity(events.len()),
        };
        for event in events {
            let applied: AppliedInteraction = serde_json::from_value(event.payload)
                .map_err(|_| AppError::internal("invalid stored session interaction"))?;
            if Some(applied.agent_version_id) != version_id || applied.revision <= snapshot.revision
            {
                return Err(AppError::internal(
                    "inconsistent session interaction history",
                ));
            }
            snapshot.state = Some(applied.state);
            snapshot.revision = applied.revision;
            snapshot.items.push(InteractionItem {
                seq: event.seq,
                revision: applied.revision,
                context_type: applied.context_type,
                value: applied.input,
                actor_subject: applied.actor_subject,
                event_name: applied.event_name,
                request_id: applied.request_id,
            });
        }
        Ok(snapshot)
    }
}

/// Previous context is bounded. Never discard accepted inputs in the leased event window.
pub(crate) async fn worker_interaction_events(
    state: &AppState,
    session_id: Uuid,
    start: Option<i64>,
    end: Option<i64>,
) -> Result<Vec<SessionEvent>, AppError> {
    let Some((first, last)) = start.zip(end) else {
        return state.interaction_events(session_id, end, 12).await;
    };
    let mut events = state
        .interaction_events(session_id, Some(first.saturating_sub(1)), 12)
        .await?;
    let mut pages = Vec::new();
    let mut cursor = last;
    while cursor >= first {
        let mut page = state
            .interaction_events(session_id, Some(cursor), 64)
            .await?;
        let Some(oldest) = page.first().map(|event| event.seq) else {
            break;
        };
        let exhausted = page.len() < 64 || oldest <= first;
        page.retain(|event| event.seq >= first);
        pages.push(page);
        if exhausted {
            break;
        }
        cursor = oldest - 1;
    }
    events.extend(pages.into_iter().rev().flatten());
    Ok(events)
}

pub(crate) async fn pinned_contract(
    state: &AppState,
    session: &Session,
) -> Result<Option<InteractionContract>, AppError> {
    let Some(id) = session.agent_version_id else {
        return Ok(None);
    };
    let version = state.agent_version_for_session(session.id).await?;
    if id != version.id || version.agent_id != session.agent_id {
        return Err(AppError::conflict("session Agent version changed"));
    }
    InteractionContract::from_config(&version.runtime_config)
}
