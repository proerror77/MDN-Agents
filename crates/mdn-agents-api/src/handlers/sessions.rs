use std::{collections::VecDeque, time::Duration};

use crate::session_interaction_view::{InteractionSnapshot, pinned_contract};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::sse::{Event, KeepAlive, Sse},
    routing::{get, post},
};
use futures_util::StreamExt as _;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    AddMessage, AppError, AppState, Artifact, AuditLog, AuthorizationRequest, ContextPacket,
    CreateSessionRequest, Permission, RenderContextPacketRequest, RenderedExecutionContext,
    RuntimeTurn, RuntimeTurnListFilter, SendSessionEvents, Session, SessionEvent,
    SessionListFilter, SessionThread, StreamEventsQuery, ToolCall,
    append_incoming_session_event_with_idempotency, append_user_message_event,
    append_user_message_event_with_mode, authorize_collection_request,
    authorize_foundry_change_wake_ingress, authorize_request, authorize_session_run,
    enforce_resource_scope, enqueue_session_loop, ensure_primary_session_thread,
    generate_and_persist_context_packet, is_foundry_change_wake_event, principal_from_request,
    project_session_event_to_loop, render_execution_context_for_packet,
    session_accepts_worker_execution, store_events, validate_and_canonicalize_foundry_change_wake,
    validate_fde_mode, visible_session_ids_for_principal,
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/sessions", get(list_sessions).post(create_session))
        .route("/api/sessions/{id}", get(get_session))
        .route("/api/sessions/{id}/run", post(run_session))
        .route("/api/sessions/{id}/messages", post(add_message))
        .route(
            "/api/sessions/{id}/events",
            get(list_events).post(send_session_events),
        )
        .route("/api/sessions/{id}/stream", get(stream_events))
        .route(
            "/api/sessions/{id}/interaction",
            get(get_session_interaction),
        )
        .route("/api/sessions/{id}/artifacts", get(list_artifacts))
        .route(
            "/api/sessions/{id}/tool-calls",
            get(list_session_tool_calls),
        )
        .route(
            "/api/sessions/{id}/audit-logs",
            get(list_session_audit_logs),
        )
        .route("/api/sessions/{id}/threads", get(list_session_threads))
        .route(
            "/api/sessions/{id}/runtime-turns",
            get(list_session_runtime_turns),
        )
        .route(
            "/api/sessions/{id}/context-packet",
            get(get_session_context_packet).post(create_session_context_packet),
        )
        .route(
            "/api/sessions/{id}/context-packets",
            get(list_session_context_packets),
        )
        .route("/api/session-threads", get(list_session_threads_collection))
        .route("/api/session-threads/{id}", get(get_session_thread))
        .route("/api/context-packets/{id}", get(get_context_packet))
        .route(
            "/api/context-packets/{id}/render",
            post(render_context_packet),
        )
}

async fn stream_events(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Query(query): Query<StreamEventsQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl futures_core::Stream<Item = Result<Event, std::convert::Infallible>>>, AppError>
{
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    let tenant_id = state.current_tenant_id();
    let after_seq = stream_after_seq(&headers, query.after_seq)?;
    let live_events = store_events::subscribe_session_events(&state).await?;
    let events = state
        .list_events_after_for_tenant(tenant_id, id, after_seq)
        .await?;
    let replay_high_water = events
        .iter()
        .map(|event| event.seq)
        .max()
        .or(after_seq)
        .unwrap_or_default();
    let replay_stream = futures_util::stream::iter(events.into_iter().map(sse_session_event));
    let live_stream = futures_util::stream::unfold(
        SessionEventStreamState {
            app_state: state.clone(),
            tenant_id,
            session_id: id,
            high_water: replay_high_water,
            pending: VecDeque::new(),
            live_events,
        },
        move |mut state| async move {
            loop {
                if let Some(event) = state.pending.pop_front() {
                    return Some((sse_session_event(event), state));
                }
                match state
                    .live_events
                    .wait_for_session_change(state.session_id)
                    .await
                {
                    Ok(true) => {
                        let events = match state
                            .app_state
                            .list_events_after_for_tenant(
                                state.tenant_id,
                                state.session_id,
                                Some(state.high_water),
                            )
                            .await
                        {
                            Ok(events) => events,
                            Err(_) => return None,
                        };
                        if let Some(high_water) = events.last().map(|event| event.seq) {
                            state.high_water = high_water;
                        }
                        state.pending.extend(events);
                    }
                    Ok(false) | Err(_) => return None,
                }
            }
        },
    );
    let stream = replay_stream.chain(live_stream);
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

fn sse_session_event(event: SessionEvent) -> Result<Event, std::convert::Infallible> {
    Ok(Event::default()
        .event(event.event_type.clone())
        .id(event.seq.to_string())
        .json_data(event)
        .unwrap_or_else(|_| Event::default().event("error").data("serialization failed")))
}

fn stream_after_seq(
    headers: &HeaderMap,
    query_after_seq: Option<i64>,
) -> Result<Option<i64>, AppError> {
    let after_seq = match query_after_seq {
        Some(after_seq) => Some(after_seq),
        None => {
            let Some(raw) = headers
                .get("last-event-id")
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                return Ok(None);
            };
            Some(raw.parse::<i64>().map_err(|_| {
                AppError::bad_request("Last-Event-ID must be a session event sequence")
            })?)
        }
    };
    if after_seq.is_some_and(|seq| seq < 0) {
        return Err(AppError::bad_request(
            "stream cursor sequence must be non-negative",
        ));
    }
    Ok(after_seq)
}

struct SessionEventStreamState {
    app_state: AppState,
    tenant_id: Uuid,
    session_id: Uuid,
    high_water: i64,
    pending: VecDeque<SessionEvent>,
    live_events: store_events::SessionEventSubscription,
}

async fn list_artifacts(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<Artifact>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    Ok(Json(state.list_artifacts(id).await?))
}

async fn list_session_tool_calls(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<ToolCall>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    Ok(Json(state.list_tool_calls(Some(id)).await?))
}

async fn list_session_audit_logs(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<AuditLog>>, AppError> {
    authorize_request(&state, &headers, Permission::AuditRead, "session", Some(id)).await?;
    Ok(Json(state.list_audit_logs(Some(id)).await?))
}

async fn list_session_runtime_turns(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Query(filter): Query<RuntimeTurnListFilter>,
    headers: HeaderMap,
) -> Result<Json<Vec<RuntimeTurn>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    state.get_session(id).await?;
    Ok(Json(state.list_runtime_turns(id, &filter).await?))
}

async fn list_sessions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(filter): Query<SessionListFilter>,
) -> Result<Json<Vec<Session>>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::SessionsRead,
        resource_type: "sessions".to_string(),
        resource_id: None,
    };
    state.authorizer.authorize(&principal, &request).await?;
    if let Some(agent_id) = filter.agent_id {
        let agent_req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::SessionsRead,
            resource_type: "agent".to_string(),
            resource_id: Some(agent_id),
        };
        enforce_resource_scope(&state, &principal, &agent_req).await?;
    }
    if let Some(server_id) = filter.mcp_server_id {
        let server_req = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::SessionsRead,
            resource_type: "mcp_server".to_string(),
            resource_id: Some(server_id),
        };
        enforce_resource_scope(&state, &principal, &server_req).await?;
    }
    Ok(Json(
        state
            .list_sessions_visible_to_filtered(&principal, &filter)
            .await?,
    ))
}

async fn create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateSessionRequest>,
) -> Result<Json<Session>, AppError> {
    let principal = crate::request_auth::authorized_resource_principal(
        &state,
        &headers,
        Permission::SessionsWrite,
        "agent",
        Some(input.session.agent_id),
    )
    .await?;
    if let Some(server_id) = input.mcp_server_id {
        authorize_request(
            &state,
            &headers,
            Permission::SessionsWrite,
            "mcp_server",
            Some(server_id),
        )
        .await?;
    }
    if crate::store_entities::agent_release_enforcement_required() {
        return Err(AppError::forbidden(
            "production sessions require a WorkflowRun-issued TaskGrant",
        ));
    }
    let mut session_input = input.session;
    let message = session_input
        .message
        .take()
        .filter(|m| !m.trim().is_empty());
    // A shared token without a subject header names no person. Such a session has no creator.
    let names_person = crate::header_value(&headers, "x-mdn-agents-subject")
        .is_some_and(|subject| !subject.trim().is_empty());
    let created_by = names_person.then_some(principal.subject_id);
    let session = state
        .create_session_with_scope(
            session_input,
            input.mode,
            input.mcp_server_id,
            input.target_ontology,
            crate::types::session::SessionOrigin::direct(created_by),
        )
        .await?;
    let initialized: Result<(), AppError> = async {
        // In PostgreSQL inserting user.message wakes a worker immediately.
        crate::start_direct_session_run(&state, &session).await?;
        ensure_primary_session_thread(&state, session.id).await?;
        if let Some(message) = message {
            let event = append_user_message_event_with_mode(
                &state,
                session.id,
                message,
                session.mode.as_deref(),
            )
            .await?;
            project_session_event_to_loop(&state, &event).await?;
        }
        Ok(())
    }
    .await;
    if let Err(error) = initialized {
        if let Err(cleanup) = crate::set_managed_session_status(
            &state,
            session.id,
            crate::SessionStatus::Failed,
            "direct session initialization failed",
        )
        .await
        {
            tracing::error!(session_id = %session.id, error = %cleanup.message, "failed to end incomplete direct session");
        }
        return Err(error);
    }
    Ok(Json(session))
}

async fn get_session(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Session>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    Ok(Json(state.get_session(id).await?))
}

async fn run_session(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Session>, AppError> {
    authorize_session_run(&state, &headers, id).await?;
    crate::readonly_wake::ensure_ordinary_session(&state, id).await?;
    Box::pin(crate::session_person::before_instruction(
        &state,
        id,
        &headers,
        "/api/sessions/{id}/run",
    ))
    .await?;
    let event = append_user_message_event(
        &state,
        id,
        "Compatibility run request from POST /api/sessions/:id/run".to_string(),
    )
    .await?;
    enqueue_session_loop(&state, id, Some(event.id), "compat.run").await?;
    Ok(Json(state.get_session(id).await?))
}

async fn add_message(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<AddMessage>,
) -> Result<Json<SessionEvent>, AppError> {
    let principal = crate::request_auth::authorized_resource_principal(
        &state,
        &headers,
        Permission::SessionsWrite,
        "session",
        Some(id),
    )
    .await?;
    crate::readonly_wake::ensure_not_bridge(&principal.subject_id)?;
    crate::readonly_wake::ensure_ordinary_session(&state, id).await?;
    let active_mode = input
        .mode
        .as_deref()
        .map(validate_fde_mode)
        .transpose()?
        .map(|profile| profile.id);
    Box::pin(crate::session_person::before_instruction(
        &state,
        id,
        &headers,
        "/api/sessions/{id}/messages",
    ))
    .await?;
    if let Some(mode) = &active_mode {
        state.update_session_mode(id, mode).await?;
    }
    let event =
        append_user_message_event_with_mode(&state, id, input.message, active_mode.as_deref())
            .await?;
    project_session_event_to_loop(&state, &event).await?;
    Ok(Json(event))
}

async fn list_events(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<SessionEvent>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    Ok(Json(state.list_events(id).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitInteraction {
    event_name: String,
    request_id: Uuid,
    expected_revision: i64,
    input: Value,
}

#[derive(Deserialize)]
struct InteractionQuery {
    at_seq: Option<i64>,
    limit: Option<i64>,
}

async fn get_session_interaction(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Query(query): Query<InteractionQuery>,
) -> Result<Json<Value>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) || query.at_seq.is_some_and(|seq| seq < 0) {
        return Err(AppError::bad_request(
            "limit must be 1..200 and at_seq must be nonnegative",
        ));
    }
    let session = state.get_session(id).await?;
    let definition = pinned_contract(&state, &session).await?;
    let events = if definition.is_some() {
        state.interaction_events(id, query.at_seq, limit).await?
    } else {
        Vec::new()
    };
    let snapshot =
        InteractionSnapshot::from_events(definition.as_ref(), session.agent_version_id, events)?;
    let mut allowed = Vec::new();
    if let (Some(contract), Some(current)) = (&definition, &snapshot.state)
        && query.at_seq.is_none()
        && state.interaction_submission_open(id).await?
    {
        match authorize_request(
            &state,
            &headers,
            Permission::SessionsWrite,
            "session",
            Some(id),
        )
        .await
        {
            Ok(()) => allowed = contract.allowed_events(current),
            Err(error) if error.status == axum::http::StatusCode::FORBIDDEN => {}
            Err(error) => return Err(error),
        }
    }
    Ok(Json(
        json!({"session_id":id,"agent_version_id":session.agent_version_id,
        "definition":definition, "state":snapshot.state,"revision":snapshot.revision,
        "allowed_events":allowed,"items":snapshot.items}),
    ))
}

fn extract_idempotency_key_header(headers: &HeaderMap) -> Result<Option<String>, AppError> {
    let mut resolved: Option<String> = None;
    for value in headers.get_all("idempotency-key") {
        let raw = value
            .to_str()
            .map_err(|_| AppError::bad_request("Idempotency-Key header must be valid UTF-8"))?
            .trim();
        if raw.is_empty() {
            return Err(AppError::bad_request(
                "Idempotency-Key header must not be empty",
            ));
        }
        if let Some(existing) = &resolved
            && existing != raw
        {
            return Err(AppError::bad_request(
                "conflicting Idempotency-Key headers are not allowed",
            ));
        }
        resolved = Some(raw.to_string());
    }
    Ok(resolved)
}

async fn send_session_events(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(raw_body): Json<Value>,
) -> Result<Json<Vec<SessionEvent>>, AppError> {
    let only_foundry_wakes = raw_body["events"].as_array().is_some_and(|events| {
        !events.is_empty()
            && events.iter().all(|event| {
                event["type"]
                    .as_str()
                    .is_some_and(is_foundry_change_wake_event)
            })
    });
    let principal =
        crate::session_event_principal(&state, &headers, id, only_foundry_wakes).await?;
    let header_idempotency_key = extract_idempotency_key_header(&headers)?;
    let body_obj = raw_body
        .as_object()
        .ok_or_else(|| AppError::bad_request("session events body must be a JSON object"))?;
    let body_idempotency_keys = match body_obj.get("events") {
        None => Vec::new(),
        Some(events_value) => {
            let items = events_value
                .as_array()
                .ok_or_else(|| AppError::bad_request("events must be a JSON array"))?;
            let mut keys = Vec::with_capacity(items.len());
            for item in items {
                let item_obj = item.as_object().ok_or_else(|| {
                    AppError::bad_request("each session event must be a JSON object")
                })?;
                let key = match item_obj.get("idempotency_key") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(raw)) => {
                        let trimmed = raw.trim();
                        if trimmed.is_empty() {
                            return Err(AppError::bad_request(
                                "event idempotency_key must not be empty",
                            ));
                        }
                        Some(trimmed.to_string())
                    }
                    Some(_) => {
                        return Err(AppError::bad_request(
                            "event idempotency_key must be a string",
                        ));
                    }
                };
                keys.push(key);
            }
            keys
        }
    };
    let input: SendSessionEvents = serde_json::from_value(raw_body)?;
    let has_foundry_wake = input
        .events
        .iter()
        .any(|event| is_foundry_change_wake_event(&event.event_type));
    let mut wake = None;
    if has_foundry_wake {
        authorize_foundry_change_wake_ingress(&principal)?;
        let version = state.agent_version_for_session(id).await?;
        if crate::readonly_wake::configured(&version) {
            let (b, grant, _) =
                crate::readonly_wake::authorized_ingress(&state, id, &version).await?;
            for event in &input.events {
                if event.event_type != "foundry.ontology_changes" {
                    return Err(AppError::forbidden("only ontology changes are accepted"));
                }
                b.ingress(&principal.subject_id, &event.payload)?;
            }
            wake = Some((b, grant, version));
        } else {
            crate::readonly_wake::ensure_not_bridge(&principal.subject_id)?;
        }
    } else {
        crate::readonly_wake::ensure_not_bridge(&principal.subject_id)?;
        crate::readonly_wake::ensure_ordinary_session(&state, id).await?;
    }
    if principal.roles.contains(&crate::Role::ReadonlyWake) && wake.is_none() {
        return Err(AppError::forbidden("bound ontology change required"));
    }
    if input.events.len() > 1 && header_idempotency_key.is_some() && has_foundry_wake {
        return Err(AppError::bad_request(
            "Idempotency-Key header is only supported on single-event requests; use per-event idempotency_key for batches",
        ));
    }
    let single_event = input.events.len() == 1;
    // Validate every Foundry change-wake item upfront so a malformed item in a
    // coalesced batch rejects cleanly with 400 before persisting earlier items.
    let mut wake_batch = Vec::new();
    for (event, body_key) in input.events.iter().zip(body_idempotency_keys.iter()) {
        if is_foundry_change_wake_event(&event.event_type) {
            let (key, payload) = validate_and_canonicalize_foundry_change_wake(
                &event.event_type,
                &event.payload,
                body_key.as_deref(),
                if single_event {
                    header_idempotency_key.as_deref()
                } else {
                    None
                },
            )?;
            if wake.is_some() {
                let payload = crate::readonly_wake::check_payload(payload, &principal.subject_id)?;
                wake_batch.push((key, payload));
            }
        }
    }
    if let Some((binding, grant, version)) = wake {
        return Ok(Json(
            Box::pin(crate::readonly_wake::commit_ingress(
                &state,
                &binding,
                &grant,
                &version,
                &principal,
                &wake_batch,
            ))
            .await?,
        ));
    }
    if input.events.iter().any(|e| {
        matches!(
            e.event_type.as_str(),
            "user.message"
                | "user.interaction"
                | "user.custom_tool_result"
                | "session.goal.created"
                | "session.goal.updated"
                | "session.goal.completed"
                | "session.goal.blocked"
        )
    }) {
        Box::pin(crate::session_person::before_instruction(
            &state,
            id,
            &headers,
            "/api/sessions/{id}/events",
        ))
        .await?;
    }
    let mut stored_events = Vec::new();
    for (event, body_key) in input.events.into_iter().zip(body_idempotency_keys) {
        if event.event_type == "user.interaction" {
            let input: SubmitInteraction = serde_json::from_value(event.payload)?;
            let session = state.get_session(id).await?;
            let contract = pinned_contract(&state, &session).await?.ok_or_else(|| {
                AppError::bad_request("this session has no pinned interaction definition")
            })?;
            let version = session
                .agent_version_id
                .ok_or_else(|| AppError::conflict("session has no pinned Agent version"))?;
            let stored = state
                .commit_interaction(
                    id,
                    version,
                    input.request_id,
                    input.expected_revision,
                    &principal.subject_id,
                    &input.event_name,
                    &input.input,
                    &contract,
                )
                .await?;
            stored_events.push(stored);
            continue;
        }
        let (stored, replayed) = append_incoming_session_event_with_idempotency(
            &state,
            id,
            event,
            body_key.as_deref(),
            if single_event {
                header_idempotency_key.as_deref()
            } else {
                None
            },
            Some(&principal),
        )
        .await?;
        if !replayed || session_accepts_worker_execution(&state, id).await? {
            project_session_event_to_loop(&state, &stored).await?;
        }
        stored_events.push(stored);
    }
    Ok(Json(stored_events))
}

async fn list_session_threads(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<SessionThread>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    state.get_session(id).await?;
    Ok(Json(state.list_session_threads(Some(id)).await?))
}

async fn list_session_threads_collection(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<SessionThread>>, AppError> {
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session_threads",
    )
    .await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    Ok(Json(
        state
            .list_session_threads(None)
            .await?
            .into_iter()
            .filter(|thread| visible_session_ids.contains(&thread.session_id))
            .collect(),
    ))
}

async fn get_session_thread(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<SessionThread>, AppError> {
    let thread = state.get_session_thread(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(thread.session_id),
    )
    .await?;
    Ok(Json(thread))
}

async fn get_session_context_packet(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<ContextPacket>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    state.get_session(id).await?;
    let packet = state
        .list_context_packets(id)
        .await?
        .into_iter()
        .max_by_key(|packet| packet.version)
        .ok_or_else(|| AppError::not_found("context packet not found"))?;
    Ok(Json(packet))
}

async fn create_session_context_packet(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<ContextPacket>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    let packet = generate_and_persist_context_packet(&state, id).await?;
    Ok(Json(packet))
}

async fn list_session_context_packets(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<ContextPacket>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    state.get_session(id).await?;
    Ok(Json(state.list_context_packets(id).await?))
}

async fn get_context_packet(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<ContextPacket>, AppError> {
    let packet = state.get_context_packet(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "context_packet",
        Some(packet.id),
    )
    .await?;
    Ok(Json(packet))
}

async fn render_context_packet(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RenderContextPacketRequest>,
) -> Result<Json<RenderedExecutionContext>, AppError> {
    let packet = state.get_context_packet(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "context_packet",
        Some(packet.id),
    )
    .await?;
    Ok(Json(
        render_execution_context_for_packet(&state, &packet, input).await?,
    ))
}
