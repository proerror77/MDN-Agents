use axum::{
    Json, Router,
    extract::{Path, State},
    http::HeaderMap,
    routing::{get, post},
};
use chrono::Utc;
use std::{
    collections::HashSet,
    sync::{LazyLock, Mutex},
};
use uuid::Uuid;

use crate::types::session::SessionOrigin;
use crate::{
    AgentHandoffAssignment, AgentHandoffEvent, AppError, AppState,
    AttachAgentHandoffRemoteComputerAssignment, CreateAgentHandoffAssignment,
    CreateAgentHandoffEvent, EscalateAgentHandoffEvent, Permission, TransitionAgentHandoffEvent,
    active_task_grant_for_session, authorize_collection_request, authorize_request,
    create_agent_handoff_event_for_session, create_handoff_session_thread,
    default_handoff_assignment_message, ensure_primary_session_thread, handoff_readback,
    materialize_handoff_artifacts, materialize_workflow_handoff_assignment,
    normalize_handoff_human_escalation_status, normalize_optional_text,
    record_agent_handoff_assignment_audit_and_events,
    record_agent_handoff_assignment_remote_computer_event, record_agent_handoff_audit_and_event,
    require_active_task_grant_for_session, session_thread_event_payload,
    start_assigned_handoff_work, task_grant_remaining_budgets, transition_agent_handoff_event,
    visible_session_ids_for_principal,
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/agent-handoffs", get(list_agent_handoff_events))
        .route("/api/agent-handoffs/{id}", get(get_agent_handoff_event))
        .route(
            "/api/sessions/{id}/agent-handoffs",
            get(list_session_agent_handoff_events).post(create_agent_handoff_event),
        )
        .route(
            "/api/agent-handoffs/{id}/accept",
            post(accept_agent_handoff_event),
        )
        .route(
            "/api/agent-handoffs/{id}/reject",
            post(reject_agent_handoff_event),
        )
        .route(
            "/api/agent-handoffs/{id}/fail",
            post(fail_agent_handoff_event),
        )
        .route(
            "/api/agent-handoffs/{id}/complete",
            post(complete_agent_handoff_event),
        )
        .route(
            "/api/agent-handoffs/{id}/assignment",
            get(get_agent_handoff_assignment_for_handoff).post(assign_agent_handoff_event),
        )
        .route(
            "/api/agent-handoff-assignments/{id}/remote-computer-assignment",
            post(attach_agent_handoff_remote_computer_assignment),
        )
        .route(
            "/api/agent-handoffs/{id}/escalate",
            post(escalate_agent_handoff_event),
        )
        .route(
            "/api/agent-handoff-assignments",
            get(list_agent_handoff_assignments),
        )
        .route(
            "/api/agent-handoff-assignments/{id}",
            get(get_agent_handoff_assignment),
        )
        .route(
            "/api/sessions/{id}/agent-handoff-assignments",
            get(list_session_agent_handoff_assignments),
        )
}

async fn list_agent_handoff_events(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<AgentHandoffEvent>>, AppError> {
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "agent_handoff_events",
    )
    .await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    Ok(Json(
        state
            .list_agent_handoff_events(None)
            .await?
            .into_iter()
            .filter(|event| visible_session_ids.contains(&event.source_session_id))
            .map(handoff_readback)
            .collect(),
    ))
}

async fn get_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    let event = state.get_agent_handoff_event(id).await?;
    authorize_handoff_read(&state, &headers, &event).await?;
    Ok(Json(handoff_readback(event)))
}

async fn authorize_handoff_read(
    state: &AppState,
    headers: &HeaderMap,
    handoff: &AgentHandoffEvent,
) -> Result<(), AppError> {
    let access = authorize_request(
        state,
        headers,
        Permission::SessionsRead,
        "session",
        Some(handoff.source_session_id),
    )
    .await;
    if let Err(error) = access {
        if error.status != axum::http::StatusCode::FORBIDDEN {
            return Err(error);
        }
        let assignment = state
            .get_agent_handoff_assignment_for_handoff(handoff.id)
            .await?
            .ok_or(error)?;
        authorize_request(
            state,
            headers,
            Permission::SessionsRead,
            "session",
            Some(assignment.specialist_session_id),
        )
        .await?;
    }
    Ok(())
}

async fn list_session_agent_handoff_events(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<AgentHandoffEvent>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    Ok(Json(
        state
            .list_agent_handoff_events(Some(id))
            .await?
            .into_iter()
            .map(handoff_readback)
            .collect(),
    ))
}

async fn create_agent_handoff_event(
    State(state): State<AppState>,
    Path(session_id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CreateAgentHandoffEvent>,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(session_id),
    )
    .await?;
    Box::pin(crate::session_person::before_instruction(
        &state,
        session_id,
        &headers,
        "/api/sessions/{id}/agent-handoffs",
    ))
    .await?;
    Ok(Json(
        create_agent_handoff_event_for_session(&state, session_id, input).await?,
    ))
}

async fn accept_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<TransitionAgentHandoffEvent>,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    transition_agent_handoff_event(state, id, headers, input, "accepted").await
}

async fn reject_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<TransitionAgentHandoffEvent>,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    transition_agent_handoff_event(state, id, headers, input, "rejected").await
}

async fn fail_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<TransitionAgentHandoffEvent>,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    transition_agent_handoff_event(state, id, headers, input, "failed").await
}

async fn complete_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<TransitionAgentHandoffEvent>,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    transition_agent_handoff_event(state, id, headers, input, "completed").await
}

async fn get_agent_handoff_assignment_for_handoff(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<AgentHandoffAssignment>, AppError> {
    let handoff = state.get_agent_handoff_event(id).await?;
    authorize_handoff_read(&state, &headers, &handoff).await?;
    let assignment = state
        .get_agent_handoff_assignment_for_handoff(id)
        .await?
        .ok_or_else(|| AppError::not_found("agent handoff assignment not found"))?;
    Ok(Json(assignment))
}

// Serialize initialization across processes using a pooled lease column on
// `agent_handoff_events` (zero unpooled connections; compatible with PgBouncer
// transaction pooling; 60s TTL self-heals on crash).
enum AssignmentInitialization {
    Memory {
        _guard: MemoryAssignmentInitialization,
    },
    Postgres {
        state: Box<AppState>,
        handoff_id: Uuid,
        lock_token: Uuid,
        released: bool,
    },
}

static MEMORY_ASSIGNMENTS_INITIALIZING: LazyLock<Mutex<HashSet<(Uuid, Uuid)>>> =
    LazyLock::new(Default::default);

pub(crate) fn is_memory_handoff_assignment_initializing(tenant_id: Uuid, handoff_id: Uuid) -> bool {
    MEMORY_ASSIGNMENTS_INITIALIZING
        .lock()
        .expect("assignment initialization lock")
        .contains(&(tenant_id, handoff_id))
}

struct MemoryAssignmentInitialization((Uuid, Uuid));

impl Drop for MemoryAssignmentInitialization {
    fn drop(&mut self) {
        MEMORY_ASSIGNMENTS_INITIALIZING
            .lock()
            .expect("assignment initialization lock")
            .remove(&self.0);
    }
}

impl Drop for AssignmentInitialization {
    fn drop(&mut self) {
        if let Self::Postgres {
            state,
            handoff_id,
            lock_token,
            released,
        } = self
            && !*released
        {
            let state = state.clone();
            let handoff_id = *handoff_id;
            let lock_token = *lock_token;
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = state
                        .release_handoff_assignment_init_lock_pg(handoff_id, lock_token)
                        .await;
                });
            }
        }
    }
}

impl AssignmentInitialization {
    async fn acquire(state: &AppState, handoff_id: Uuid) -> Result<Self, AppError> {
        let tenant_id = state.current_tenant_id();
        let busy = || AppError::conflict("agent handoff assignment initialization in progress");
        match &state.store {
            crate::store_backend::StoreBackend::Memory(_) => {
                let key = (tenant_id, handoff_id);
                if !MEMORY_ASSIGNMENTS_INITIALIZING
                    .lock()
                    .expect("assignment initialization lock")
                    .insert(key)
                {
                    return Err(busy());
                }
                Ok(Self::Memory {
                    _guard: MemoryAssignmentInitialization(key),
                })
            }
            crate::store_backend::StoreBackend::Postgres(_) => {
                let lock_token = Uuid::new_v4();
                if !state
                    .try_acquire_handoff_assignment_init_lock_pg(handoff_id, lock_token)
                    .await?
                {
                    return Err(busy());
                }
                Ok(Self::Postgres {
                    state: Box::new(state.clone()),
                    handoff_id,
                    lock_token,
                    released: false,
                })
            }
        }
    }

    async fn release(mut self) {
        if let Self::Postgres {
            state,
            handoff_id,
            lock_token,
            released,
        } = &mut self
            && !*released
        {
            *released = true;
            let _ = state
                .release_handoff_assignment_init_lock_pg(*handoff_id, *lock_token)
                .await;
        }
    }
}

async fn assign_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CreateAgentHandoffAssignment>,
) -> Result<Json<AgentHandoffAssignment>, AppError> {
    let handoff = state.get_agent_handoff_event(id).await?;
    let principal = crate::authorized_resource_principal(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(handoff.source_session_id),
    )
    .await?;
    if let Some(session_id) = input.specialist_session_id {
        authorize_request(
            &state,
            &headers,
            Permission::SessionsRun,
            "session",
            Some(session_id),
        )
        .await?;
        // Check ownership before the initialization lock, thread repair or any
        // instruction that could clear the person of either unit.
        let source = crate::workflow_run_for_session(&state, handoff.source_session_id).await?;
        let other = crate::workflow_run_for_session(&state, session_id).await?;
        if source.map(|run| run.id) != other.map(|run| run.id) {
            return Err(
                AppError::conflict("specialist session belongs to another run")
                    .with_error_code("specialist_session_in_other_run"),
            );
        }
        if crate::store_entities::agent_release_enforcement_required() {
            return Err(AppError::forbidden(
                "production handoff assignment cannot reuse an existing specialist session",
            ));
        }
    }
    let initialization = AssignmentInitialization::acquire(&state, id).await?;
    let result = assign_agent_handoff_event_locked(&state, id, &headers, &principal, input).await;
    initialization.release().await;
    result.map(Json)
}

async fn assign_agent_handoff_event_locked(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
    principal: &crate::Principal,
    input: CreateAgentHandoffAssignment,
) -> Result<AgentHandoffAssignment, AppError> {
    let handoff = state.get_agent_handoff_event(id).await?;
    let request_digest = crate::canonical_json_args_sha256(&serde_json::json!({
        "subject_id": principal.subject_id,
        "assignment": input,
    }));
    let existing = state
        .get_agent_handoff_assignment_for_handoff(handoff.id)
        .await?;
    // Allow idempotent finalization of audit_trace_id if a fast worker already completed
    // this exact assignment right before `update_agent_handoff_assignment_audit_trace` ran.
    if let Some(existing_assignment) = existing.as_ref()
        && existing_assignment.audit_trace_id.is_none()
        && existing_assignment.request_digest.as_deref() == Some(request_digest.as_str())
        && handoff.status == "completed"
        && handoff
            .completion
            .as_ref()
            .is_some_and(|c| c.assignment_id == Some(existing_assignment.id))
    {
        let audit =
            record_agent_handoff_assignment_audit_and_events(state, existing_assignment, &handoff)
                .await?;
        let finalized = state
            .update_agent_handoff_assignment_audit_trace(existing_assignment.id, audit.id)
            .await?;
        return Ok(finalized);
    }
    if handoff.status != "accepted" || handoff.completion.is_some() {
        return Err(AppError::bad_request(
            "agent handoff must be accepted before assignment",
        ));
    }
    let manager_plan_id = handoff.manager_plan_id.ok_or_else(|| {
        AppError::bad_request("agent handoff assignment requires manager_plan_id")
    })?;
    let manager_plan = state.get_manager_agent_plan(manager_plan_id).await?;
    if manager_plan.status != "approved" && manager_plan.status != "reviewed" {
        return Err(AppError::bad_request(
            "manager plan must be reviewed or approved before handoff assignment",
        ));
    }
    if manager_plan.session_id != handoff.source_session_id
        || manager_plan.manager_agent_id != handoff.source_agent_id
    {
        return Err(AppError::bad_request(
            "manager plan does not match handoff source session and agent",
        ));
    }
    if let Some(specialist_agent_id) = manager_plan.specialist_agent_id
        && specialist_agent_id != handoff.target_agent_id
    {
        return Err(AppError::bad_request(
            "manager plan specialist does not match handoff target agent",
        ));
    }
    let target_agent = state.get_agent(handoff.target_agent_id).await?;
    if target_agent.agent_role != "specialist" {
        return Err(AppError::bad_request(
            "agent handoff assignment target must be a specialist agent",
        ));
    }
    // A successful recovery returns the original assignment with HTTP 200.
    // A fully initialized or legacy row retains the duplicate-request error.
    if existing.as_ref().is_some_and(|assignment| {
        assignment.audit_trace_id.is_some()
            || assignment.request_digest.as_deref() != Some(request_digest.as_str())
    }) {
        return Err(AppError::bad_request(
            "agent handoff already has an assignment",
        ));
    }
    let release_enforced = crate::store_entities::agent_release_enforcement_required();
    if !release_enforced && let Some(profile_id) = handoff.runtime_profile_id {
        let profile = state.get_agent_runtime_profile(profile_id).await?;
        if profile.status != "enabled" {
            return Err(AppError::bad_request(
                "agent handoff runtime profile must be enabled",
            ));
        }
    }
    if let Some(remote_assignment_id) = input.remote_computer_job_assignment_id {
        let remote_assignment = state
            .list_remote_computer_job_assignments()
            .await?
            .into_iter()
            .find(|assignment| assignment.id == remote_assignment_id)
            .ok_or_else(|| AppError::not_found("remote computer job assignment not found"))?;
        if remote_assignment.session_id != handoff.source_session_id {
            return Err(AppError::bad_request(
                "remote computer job assignment must belong to the source session until the specialist execution job exists",
            ));
        }
    }
    let source_session = state.get_session(handoff.source_session_id).await?;
    state.ensure_session_runnable(source_session.id).await?;
    let parent = if release_enforced {
        Some(require_active_task_grant_for_session(state, source_session.id).await?)
    } else {
        active_task_grant_for_session(state, source_session.id).await?
    };
    let direct = parent
        .as_ref()
        .is_some_and(|(run, _)| run.workflow_definition_id.is_none());
    if let Some((_, parent_grant)) = parent {
        let parent_defaults = state.policy_defaults_for_task_grant(&parent_grant).await?;
        task_grant_remaining_budgets(&parent_grant, Utc::now(), &parent_defaults)?;
    }
    let expected_target_version = state
        .runnable_agent_version(handoff.target_agent_id, source_session.environment_id)
        .await?;
    if release_enforced && handoff.runtime_profile_id != expected_target_version.runtime_profile_id
    {
        return Err(AppError::forbidden(
            "production handoff runtime profile no longer matches the promoted target agent version",
        ));
    }
    let parent_thread = ensure_primary_session_thread(state, source_session.id).await?;

    let initial_message = input.specialist_session_id.is_none().then(|| {
        input.message.clone().unwrap_or_else(|| {
            default_handoff_assignment_message(&handoff, &manager_plan, &target_agent)
        })
    });
    let new_specialist = existing.is_none() && input.specialist_session_id.is_none();
    let specialist_session = match (existing.as_ref(), input.specialist_session_id) {
        (Some(assignment), _) => {
            state
                .ensure_session_runnable(assignment.specialist_session_id)
                .await?;
            state.get_session(assignment.specialist_session_id).await?
        }
        (None, Some(session_id)) => {
            if session_id == source_session.id
                || state
                    .list_agent_handoff_assignments(Some(session_id))
                    .await?
                    .iter()
                    .any(|assignment| assignment.specialist_session_id == session_id)
            {
                return Err(AppError::bad_request(
                    "specialist session is already bound to a handoff",
                ));
            }
            let session = state.get_session(session_id).await?;
            if session.agent_id != handoff.target_agent_id {
                return Err(AppError::bad_request(
                    "specialist_session_id must belong to the handoff target agent",
                ));
            }
            if session.environment_id != source_session.environment_id {
                return Err(AppError::bad_request(
                    "specialist_session_id must use the same environment as the source session",
                ));
            }
            state.ensure_session_runnable(session.id).await?;
            Box::pin(crate::session_person::before_reuse(
                state,
                source_session.id,
                session.id,
                headers,
            ))
            .await?;
            session
        }
        (None, None) => {
            Box::pin(crate::session_person::before_instruction(
                state,
                source_session.id,
                headers,
                "/api/agent-handoffs/{id}/assignment",
            ))
            .await?;
            let root = crate::session_person::child_root(state, &source_session).await?;
            let now = Utc::now();
            let (origin_kind, origin_ref) = SessionOrigin::handoff(source_session.id).into_parts();
            crate::Session {
                acts_for: None,
                acts_for_session_id: root,
                id: Uuid::new_v4(),
                agent_id: handoff.target_agent_id,
                agent_version_id: Some(expected_target_version.id),
                environment_id: source_session.environment_id,
                title: input.title.unwrap_or_else(|| {
                    format!("Handoff {} for {}", handoff.intent, target_agent.name)
                }),
                status: crate::SessionStatus::Idle,
                origin: origin_kind,
                origin_ref,
                created_by: source_session.created_by.clone(),
                mode: None,
                mcp_server_id: None,
                target_ontology: None,
                created_at: now,
                updated_at: now,
            }
        }
    };
    let specialist_version = if new_specialist {
        expected_target_version
    } else {
        state
            .agent_version_for_session(specialist_session.id)
            .await?
    };
    if release_enforced {
        if specialist_session.agent_version_id != Some(specialist_version.id)
            || specialist_version.agent_id != handoff.target_agent_id
        {
            return Err(AppError::forbidden(
                "production handoff specialist session version binding is invalid",
            ));
        }
        if handoff.runtime_profile_id != specialist_version.runtime_profile_id {
            return Err(AppError::forbidden(
                "production handoff runtime profile no longer matches the promoted target agent version",
            ));
        }
    }
    let now = Utc::now();
    let assignment = if let Some(assignment) = existing {
        assignment
    } else {
        state
            .create_agent_handoff_assignment(
                AgentHandoffAssignment {
                    id: Uuid::new_v4(),
                    request_digest: Some(request_digest),
                    initial_message,
                    agent_handoff_event_id: handoff.id,
                    manager_plan_id,
                    source_session_id: handoff.source_session_id,
                    specialist_session_id: specialist_session.id,
                    source_agent_id: handoff.source_agent_id,
                    target_agent_id: handoff.target_agent_id,
                    semantic_scopes: if direct {
                        crate::intersect_semantic_scopes(
                            &specialist_version.semantic_scopes,
                            &handoff.semantic_scopes,
                        )
                    } else {
                        handoff.semantic_scopes.clone()
                    },
                    runtime_profile_id: if release_enforced {
                        None
                    } else {
                        handoff.runtime_profile_id
                    },
                    remote_computer_required: handoff.remote_computer_required,
                    remote_computer_job_assignment_id: input.remote_computer_job_assignment_id,
                    status: if handoff.remote_computer_required
                        && input.remote_computer_job_assignment_id.is_none()
                    {
                        "waiting_remote_computer".to_string()
                    } else {
                        "assigned".to_string()
                    },
                    assigned_by: input.assigned_by.and_then(normalize_optional_text),
                    metadata: input.metadata,
                    audit_trace_id: None,
                    created_at: now,
                    updated_at: now,
                },
                new_specialist.then_some(&specialist_session),
                direct,
            )
            .await?
    };
    // The primary thread and environment evidence can be repaired once the
    // new session and assignment have committed together.
    if input.specialist_session_id.is_none()
        && let Some(environment_id) = specialist_session.environment_id
        && (new_specialist
            || !state
                .list_events(specialist_session.id)
                .await?
                .iter()
                .any(|event| {
                    event.event_type == "session.environment_bound"
                        && event.payload["environment_id"] == serde_json::json!(environment_id)
                }))
    {
        state
            .append_event_once(
                crate::deterministic_record_id(assignment.id, "handoff-environment", &[]),
                "system",
                None,
                specialist_session.id,
                "session.environment_bound",
                serde_json::json!({"environment_id":environment_id}),
            )
            .await?;
    }
    ensure_primary_session_thread(state, specialist_session.id).await?;
    let audit =
        record_agent_handoff_assignment_audit_and_events(state, &assignment, &handoff).await?;
    let child_thread = create_handoff_session_thread(
        state,
        &assignment,
        &handoff,
        &specialist_session,
        Some(parent_thread.id),
    )
    .await?;
    let artifact_ids = materialize_handoff_artifacts(state, &assignment).await?;
    let mut thread_started = session_thread_event_payload(&child_thread);
    thread_started["status"] =
        serde_json::json!(if assignment.status == "waiting_remote_computer" {
            "waiting_environment"
        } else {
            "running"
        });
    for session_id in [handoff.source_session_id, specialist_session.id] {
        state
            .append_event_once(
                crate::deterministic_record_id(
                    assignment.id,
                    "handoff-thread-start",
                    &[&session_id.to_string()],
                ),
                "system",
                Some(child_thread.id),
                session_id,
                "thread.started",
                thread_started.clone(),
            )
            .await?;
    }
    // Re-verify handoff has not been failed/completed before materializing step & starting work.
    let latest_handoff = state.get_agent_handoff_event(handoff.id).await?;
    if latest_handoff.status != "accepted" || latest_handoff.completion.is_some() {
        return Err(AppError::conflict(
            "agent handoff is no longer accepted and cannot materialize workflow work",
        ));
    }
    materialize_workflow_handoff_assignment(
        state,
        &latest_handoff,
        &assignment,
        &manager_plan,
        &target_agent,
        &specialist_session,
        &child_thread,
        artifact_ids,
    )
    .await?;
    start_assigned_handoff_work(state, &assignment, false).await?;
    let assignment = state
        .update_agent_handoff_assignment_audit_trace(assignment.id, audit.id)
        .await?;
    Ok(assignment)
}

async fn attach_agent_handoff_remote_computer_assignment(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<AttachAgentHandoffRemoteComputerAssignment>,
) -> Result<Json<AgentHandoffAssignment>, AppError> {
    let assignment = state.get_agent_handoff_assignment(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(assignment.specialist_session_id),
    )
    .await?;
    if assignment.request_digest.is_some() && assignment.audit_trace_id.is_none() {
        return Err(AppError::conflict(
            "agent handoff assignment initialization in progress",
        ));
    }
    if !assignment.remote_computer_required {
        return Err(AppError::bad_request(
            "agent handoff assignment does not require Remote Computer",
        ));
    }
    let remote_assignment = state
        .list_remote_computer_job_assignments()
        .await?
        .into_iter()
        .find(|candidate| candidate.id == input.remote_computer_job_assignment_id)
        .ok_or_else(|| AppError::not_found("remote computer job assignment not found"))?;
    if remote_assignment.session_id != assignment.specialist_session_id {
        return Err(AppError::bad_request(
            "remote computer job assignment must belong to the specialist session",
        ));
    }
    if remote_assignment.status != "assigned" {
        return Err(AppError::bad_request(
            "remote computer job assignment must be assigned",
        ));
    }
    let handoff = state
        .get_agent_handoff_event(assignment.agent_handoff_event_id)
        .await?;
    if handoff.status != "accepted" || handoff.completion.is_some() {
        return Err(AppError::conflict("handoff is no longer accepted"));
    }
    if state
        .get_session(assignment.specialist_session_id)
        .await?
        .status
        .is_terminal()
        || crate::verified_workflow_step_for_handoff(
            &state,
            &handoff,
            Some(assignment.specialist_session_id),
        )
        .await?
        .as_ref()
        .is_some_and(crate::handoff_step_cancelled)
    {
        return Err(AppError::conflict("handoff is no longer active"));
    }
    if assignment.remote_computer_job_assignment_id == Some(remote_assignment.id) {
        if let Some(thread) = state
            .session_thread_for_handoff(assignment.agent_handoff_event_id)
            .await?
            && thread.status == "waiting_environment"
        {
            let thread = state
                .update_session_thread_status(thread.id, "running")
                .await?;
            for session_id in [
                assignment.source_session_id,
                assignment.specialist_session_id,
            ] {
                state
                    .append_event_once(
                        crate::deterministic_record_id(
                            assignment.id,
                            "handoff-remote-thread-running",
                            &[&remote_assignment.id.to_string(), &session_id.to_string()],
                        ),
                        "system",
                        Some(thread.id),
                        session_id,
                        "thread.status_changed",
                        session_thread_event_payload(&thread),
                    )
                    .await?;
            }
        }
        start_assigned_handoff_work(&state, &assignment, true).await?;
        return Ok(Json(assignment));
    }
    let updated = state
        .attach_agent_handoff_assignment_remote_computer_job(
            assignment.id,
            remote_assignment.id,
            input.metadata,
        )
        .await?;
    record_agent_handoff_assignment_remote_computer_event(&state, &updated, &remote_assignment)
        .await?;
    if let Some(thread) = state
        .session_thread_for_handoff(updated.agent_handoff_event_id)
        .await?
    {
        let thread = state
            .update_session_thread_status(thread.id, "running")
            .await?;
        for session_id in [updated.source_session_id, updated.specialist_session_id] {
            state
                .append_event_once(
                    crate::deterministic_record_id(
                        updated.id,
                        "handoff-remote-thread-running",
                        &[&remote_assignment.id.to_string(), &session_id.to_string()],
                    ),
                    "system",
                    Some(thread.id),
                    session_id,
                    "thread.status_changed",
                    session_thread_event_payload(&thread),
                )
                .await?;
        }
    }
    start_assigned_handoff_work(&state, &updated, true).await?;
    Ok(Json(updated))
}

async fn escalate_agent_handoff_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<EscalateAgentHandoffEvent>,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    let current = state.get_agent_handoff_event(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "session",
        Some(current.source_session_id),
    )
    .await?;
    if matches!(current.status.as_str(), "completed" | "rejected") || current.completion.is_some() {
        return Err(AppError::bad_request(
            "completed or rejected handoffs cannot be escalated",
        ));
    }
    if let Some(assignment) = state
        .get_agent_handoff_assignment_for_handoff(current.id)
        .await?
        && assignment.request_digest.is_some()
        && assignment.audit_trace_id.is_none()
        && !crate::ended_workflow_specialist(&state, &assignment).await?
    {
        return Err(AppError::conflict(
            "agent handoff assignment initialization in progress",
        ));
    }
    let next_status =
        normalize_handoff_human_escalation_status(input.status.as_deref().unwrap_or("requested"))?;
    if next_status == "none" {
        return Err(AppError::bad_request(
            "handoff escalation status must be required, requested, or resolved",
        ));
    }
    let updated = state
        .update_agent_handoff_event_escalation(current.id, &next_status, None)
        .await?;
    let audit = record_agent_handoff_audit_and_event(
        &state,
        &updated,
        "agent_handoff.escalated",
        input.reason,
    )
    .await?;
    let updated = state
        .link_agent_handoff_event_audit(updated.id, &updated.status, audit.id)
        .await?;
    Ok(Json(handoff_readback(updated)))
}

async fn list_agent_handoff_assignments(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<AgentHandoffAssignment>>, AppError> {
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "agent_handoff_assignments",
    )
    .await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    Ok(Json(
        state
            .list_agent_handoff_assignments(None)
            .await?
            .into_iter()
            .filter(|assignment| visible_session_ids.contains(&assignment.source_session_id))
            .collect(),
    ))
}

async fn list_session_agent_handoff_assignments(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<AgentHandoffAssignment>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(id),
    )
    .await?;
    Ok(Json(state.list_agent_handoff_assignments(Some(id)).await?))
}

async fn get_agent_handoff_assignment(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<AgentHandoffAssignment>, AppError> {
    let assignment = state.get_agent_handoff_assignment(id).await?;
    let handoff = state
        .get_agent_handoff_event(assignment.agent_handoff_event_id)
        .await?;
    authorize_handoff_read(&state, &headers, &handoff).await?;
    Ok(Json(assignment))
}
