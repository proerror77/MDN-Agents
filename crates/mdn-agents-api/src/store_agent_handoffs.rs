use anyhow::Result;
use chrono::Utc;
use sqlx::Row;
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_rows::{
    agent_handoff_assignment_from_row, agent_handoff_event_from_row, workflow_run_from_row,
    workflow_step_run_from_row,
};
use crate::{
    AgentHandoffAssignment, AgentHandoffCompletion, AgentHandoffEvent, AppError, AppState, Session,
    WORKFLOW_STEP_CLAIM_OWNER_VERSION, WorkflowRun, WorkflowStepRun, workflow_run_execution_denial,
};

#[cfg(test)]
tokio::task_local! {
    pub(crate) static BEFORE_ASSIGNMENT_WRITE: std::sync::Arc<tokio::sync::Barrier>;
}

pub(crate) struct AtomicHandoffCompletion {
    pub(crate) handoff: AgentHandoffEvent,
    pub(crate) step_and_run: Option<(WorkflowStepRun, WorkflowRun)>,
    pub(crate) previous_step_status: Option<String>,
}

impl AppState {
    pub(crate) async fn list_agent_handoff_events(
        &self,
        source_session_id: Option<Uuid>,
    ) -> Result<Vec<AgentHandoffEvent>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut handoffs: Vec<_> = inner
                    .read()
                    .await
                    .agent_handoff_events
                    .values()
                    .filter(|event| {
                        source_session_id
                            .is_none_or(|session_id| event.source_session_id == session_id)
                    })
                    .cloned()
                    .collect();
                handoffs.sort_by_key(|event| event.created_at);
                Ok(handoffs)
            }
            StoreBackend::Postgres(pool) => {
                let rows = match source_session_id {
                    Some(session_id) => {
                        sqlx::query(
                            "SELECT id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at
                             FROM agent_handoff_events
                             WHERE tenant_id = $1 AND source_session_id = $2
                             ORDER BY created_at ASC",
                        )
                        .bind(self.current_tenant_id())
                        .bind(session_id)
                        .fetch_all(pool)
                        .await?
                    }
                    None => {
                        sqlx::query(
                            "SELECT id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at
                             FROM agent_handoff_events
                             WHERE tenant_id = $1
                             ORDER BY created_at ASC",
                        )
                        .bind(self.current_tenant_id())
                        .fetch_all(pool)
                        .await?
                    }
                };
                rows.into_iter().map(agent_handoff_event_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_agent_handoff_event(
        &self,
        id: Uuid,
    ) -> Result<AgentHandoffEvent, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .agent_handoff_events
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("agent handoff event not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at
                     FROM agent_handoff_events
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                agent_handoff_event_from_row(row)
            }
        }
    }

    pub(crate) async fn create_agent_handoff_event(
        &self,
        event: AgentHandoffEvent,
    ) -> Result<AgentHandoffEvent, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .agent_handoff_events
                    .insert(event.id, event.clone());
                Ok(event)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO agent_handoff_events
                        (id, tenant_id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
                     RETURNING id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at",
                )
                .bind(event.id)
                .bind(self.current_tenant_id())
                .bind(event.source_session_id)
                .bind(event.source_agent_id)
                .bind(event.target_agent_id)
                .bind(event.manager_plan_id)
                .bind(&event.intent)
                .bind(&event.payload)
                .bind(&event.schema_version)
                .bind(&event.result_schema)
                .bind(event.completion.as_ref().map(sqlx::types::Json))
                .bind(&event.risk_level)
                .bind(event.approval_required)
                .bind(&event.semantic_scopes)
                .bind(event.runtime_profile_id)
                .bind(event.remote_computer_required)
                .bind(&event.review_status)
                .bind(&event.human_escalation_status)
                .bind(&event.status)
                .bind(event.audit_trace_id)
                .bind(event.created_at)
                .bind(event.updated_at)
                .fetch_one(pool)
                .await?;
                agent_handoff_event_from_row(row)
            }
        }
    }

    pub(crate) async fn update_agent_handoff_event_status(
        &self,
        id: Uuid,
        expected_status: &str,
        status: &str,
        audit_trace_id: Option<Uuid>,
    ) -> Result<AgentHandoffEvent, AppError> {
        let updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                if crate::handlers::agent_handoffs::is_memory_handoff_assignment_initializing(
                    self.current_tenant_id(),
                    id,
                ) {
                    return Err(AppError::conflict(
                        "agent handoff assignment initialization in progress",
                    ));
                }
                let mut store = inner.write().await;
                let event = store
                    .agent_handoff_events
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                if event.status != expected_status || event.completion.is_some() {
                    return Err(AppError::conflict("handoff status changed"));
                }
                event.status = status.to_string();
                if let Some(audit_id) = audit_trace_id {
                    event.audit_trace_id = Some(audit_id);
                }
                if status == "accepted" {
                    event.review_status = "approved".to_string();
                }
                if status == "rejected" {
                    event.review_status = "rejected".to_string();
                }
                if status == "failed" && event.human_escalation_status == "required" {
                    event.human_escalation_status = "requested".to_string();
                }
                event.updated_at = updated_at;
                Ok(event.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE agent_handoff_events
                     SET status = $3,
                         audit_trace_id = COALESCE($4, audit_trace_id),
                         review_status = CASE
                            WHEN $3 = 'accepted' THEN 'approved'
                            WHEN $3 = 'rejected' THEN 'rejected'
                            ELSE review_status
                         END,
                         human_escalation_status = CASE
                            WHEN $3 = 'failed' AND human_escalation_status = 'required' THEN 'requested'
                            ELSE human_escalation_status
                         END,
                         updated_at = $5
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status = $6
                       AND completion IS NULL
                       AND (assignment_init_lock_token IS NULL OR assignment_init_lock_expires_at <= NOW())
                     RETURNING id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(status)
                .bind(audit_trace_id)
                .bind(updated_at)
                .bind(expected_status)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::conflict("handoff status changed"))?;
                agent_handoff_event_from_row(row)
            }
        }
    }

    // Atomically commit handoff completion together with any workflow step closure and child
    // task-grant finalization inside one Postgres transaction (or one MemoryStore write guard).
    // Lock order matches `create_workflow_step_run_with_task_grant`:
    //   workflow_runs -> agent_handoff_events -> workflow_step_runs -> task_grants.
    // The first completion fixes result and provenance; retries return the already-committed row
    // without mutating step or handoff state.
    pub(crate) async fn commit_agent_handoff_completion_atomically(
        &self,
        id: Uuid,
        completion: AgentHandoffCompletion,
        expected_step: Option<&WorkflowStepRun>,
        next_step: Option<WorkflowStepRun>,
        worker: Option<&str>,
    ) -> Result<AtomicHandoffCompletion, AppError> {
        let enforce_init_lock = completion.source_tool_call_id.is_none();
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                if enforce_init_lock
                    && crate::handlers::agent_handoffs::is_memory_handoff_assignment_initializing(
                        self.current_tenant_id(),
                        id,
                    )
                {
                    return Err(AppError::conflict(
                        "agent handoff assignment initialization in progress",
                    ));
                }
                let mut store = inner.write().await;
                let existing_handoff = store
                    .agent_handoff_events
                    .get(&id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                if existing_handoff.completion.is_some() || existing_handoff.status == "completed" {
                    let step_and_run = expected_step.and_then(|exp| {
                        let step = store.workflow_step_runs.get(&exp.id)?.clone();
                        let run = store.workflow_runs.get(&step.workflow_run_id)?.clone();
                        Some((step, run))
                    });
                    return Ok(AtomicHandoffCompletion {
                        handoff: existing_handoff,
                        step_and_run,
                        previous_step_status: None,
                    });
                }
                if existing_handoff.status != "accepted" {
                    return Err(AppError::conflict("handoff status changed"));
                }
                if expected_step.is_none()
                    && store
                        .workflow_step_runs
                        .values()
                        .any(|step| step.handoff_id == Some(id))
                {
                    return Err(AppError::conflict(
                        "workflow step materialized concurrently for agent handoff",
                    ));
                }
                if completion.assignment_id.is_none()
                    && store
                        .agent_handoff_assignments
                        .values()
                        .any(|assignment| assignment.agent_handoff_event_id == id)
                {
                    return Err(AppError::conflict(
                        "agent handoff assignment materialized concurrently",
                    ));
                }
                let mut committed_step_and_run = None;
                let mut previous_step_status = None;
                if let (Some(exp), Some(mut next)) = (expected_step, next_step) {
                    let run = store
                        .workflow_runs
                        .get(&exp.workflow_run_id)
                        .cloned()
                        .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                    if let Some(reason) = workflow_run_execution_denial(&run.status) {
                        return Err(AppError::conflict(reason));
                    }
                    let current_step = store.workflow_step_runs.get(&exp.id).ok_or_else(|| {
                        AppError::conflict("workflow step changed since it was read")
                    })?;
                    if exp.status == "running"
                        && exp.claimed_by_worker.is_some()
                        && (exp.claimed_by_worker.as_deref() != worker
                            || exp.claim_owner_version != WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                    {
                        return Err(AppError::forbidden(
                            "workflow step update requires the current claim owner",
                        ));
                    }
                    if exp.updated_at != current_step.updated_at
                        || exp.status != current_step.status
                        || exp.claimed_by_worker != current_step.claimed_by_worker
                        || exp.claim_owner_version != current_step.claim_owner_version
                        || exp.lease_expires_at != current_step.lease_expires_at
                        || exp.output_payload != current_step.output_payload
                        || exp.artifact_ids != current_step.artifact_ids
                        || exp.approval_ids != current_step.approval_ids
                        || exp.tool_call_ids != current_step.tool_call_ids
                        || exp.started_at != current_step.started_at
                    {
                        return Err(AppError::conflict(
                            "workflow step changed since it was read",
                        ));
                    }
                    previous_step_status = Some(current_step.status.clone());
                    next.updated_at = next
                        .updated_at
                        .max(exp.updated_at + chrono::Duration::microseconds(1));
                    if let Some(grant_id) = next.task_grant_id
                        && run.root_task_grant_id != Some(grant_id)
                        && let Some(grant) = store.task_grants.get_mut(&grant_id)
                        && grant.status == "active"
                    {
                        grant.status = "completed".to_string();
                        grant.updated_at = now;
                    }
                    store.workflow_step_runs.insert(next.id, next.clone());
                    committed_step_and_run = Some((next, run));
                }
                let event = store
                    .agent_handoff_events
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                event.completion = Some(completion);
                event.updated_at = now;
                Ok(AtomicHandoffCompletion {
                    handoff: event.clone(),
                    step_and_run: committed_step_and_run,
                    previous_step_status,
                })
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let mut tx = pool.begin().await?;
                let locked_run = if let Some(exp) = expected_step {
                    let row = sqlx::query(
                        "SELECT * FROM workflow_runs WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
                    )
                    .bind(tenant_id)
                    .bind(exp.workflow_run_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                    Some(workflow_run_from_row(row)?)
                } else {
                    None
                };
                let handoff_row = sqlx::query(
                    "SELECT *, COALESCE(assignment_init_lock_token IS NOT NULL AND assignment_init_lock_expires_at > NOW(), FALSE) AS init_locked
                     FROM agent_handoff_events
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                let init_locked: bool = handoff_row.try_get("init_locked")?;
                let current_handoff = agent_handoff_event_from_row(handoff_row)?;
                if current_handoff.completion.is_some() || current_handoff.status == "completed" {
                    let step_and_run = if let (Some(exp), Some(run)) = (expected_step, locked_run) {
                        let step_row = sqlx::query(
                            "SELECT * FROM workflow_step_runs WHERE tenant_id = $1 AND id = $2",
                        )
                        .bind(tenant_id)
                        .bind(exp.id)
                        .fetch_optional(&mut *tx)
                        .await?;
                        step_row
                            .map(workflow_step_run_from_row)
                            .transpose()?
                            .map(|step| (step, run))
                    } else {
                        None
                    };
                    tx.commit().await?;
                    return Ok(AtomicHandoffCompletion {
                        handoff: current_handoff,
                        step_and_run,
                        previous_step_status: None,
                    });
                }
                if enforce_init_lock && init_locked {
                    return Err(AppError::conflict(
                        "agent handoff assignment initialization in progress",
                    ));
                }
                if current_handoff.status != "accepted" {
                    return Err(AppError::conflict("handoff status changed"));
                }
                if expected_step.is_none() {
                    let has_step: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM workflow_step_runs WHERE tenant_id = $1 AND handoff_id = $2)",
                    )
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_one(&mut *tx)
                    .await?;
                    if has_step {
                        return Err(AppError::conflict(
                            "workflow step materialized concurrently for agent handoff",
                        ));
                    }
                }
                if completion.assignment_id.is_none() {
                    let has_assignment: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM agent_handoff_assignments WHERE tenant_id = $1 AND agent_handoff_event_id = $2)",
                    )
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_one(&mut *tx)
                    .await?;
                    if has_assignment {
                        return Err(AppError::conflict(
                            "agent handoff assignment materialized concurrently",
                        ));
                    }
                }
                let mut committed_step_and_run = None;
                let mut previous_step_status = None;
                if let (Some(exp), Some(mut next), Some(run)) =
                    (expected_step, next_step, locked_run)
                {
                    if let Some(reason) = workflow_run_execution_denial(&run.status) {
                        return Err(AppError::conflict(reason));
                    }
                    if exp.status == "running"
                        && exp.claimed_by_worker.is_some()
                        && (exp.claimed_by_worker.as_deref() != worker
                            || exp.claim_owner_version != WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                    {
                        return Err(AppError::forbidden(
                            "workflow step update requires the current claim owner",
                        ));
                    }
                    next.updated_at = next
                        .updated_at
                        .max(exp.updated_at + chrono::Duration::microseconds(1));
                    let step_row = sqlx::query(
                        "UPDATE workflow_step_runs
                         SET status = $3, output_payload = $4, artifact_ids = $5, approval_ids = $6, tool_call_ids = $7, claimed_by_worker = $8, lease_expires_at = $9, context_packet_id = $10, started_at = $11, completed_at = $12, scheduled_at = $13, updated_at = $14, claim_owner_version = $15, external_run_ref = $16, runtime_event_cursor = $17, resume_after_event_seq = $18, active_attempt_id = $19
                         WHERE tenant_id = $1 AND id = $2
                           AND status = $20 AND updated_at = $21
                           AND claimed_by_worker IS NOT DISTINCT FROM $22
                           AND claim_owner_version = $23
                           AND lease_expires_at IS NOT DISTINCT FROM $24
                           AND output_payload = $25
                           AND artifact_ids = $26
                           AND approval_ids = $27
                           AND tool_call_ids = $28
                           AND started_at IS NOT DISTINCT FROM $29
                         RETURNING *",
                    )
                    .bind(tenant_id)
                    .bind(next.id)
                    .bind(&next.status)
                    .bind(&next.output_payload)
                    .bind(serde_json::to_value(&next.artifact_ids)?)
                    .bind(serde_json::to_value(&next.approval_ids)?)
                    .bind(serde_json::to_value(&next.tool_call_ids)?)
                    .bind(&next.claimed_by_worker)
                    .bind(next.lease_expires_at)
                    .bind(next.context_packet_id)
                    .bind(next.started_at)
                    .bind(next.completed_at)
                    .bind(next.scheduled_at)
                    .bind(next.updated_at)
                    .bind(next.claim_owner_version)
                    .bind(&next.external_run_ref)
                    .bind(&next.runtime_event_cursor)
                    .bind(next.resume_after_event_seq)
                    .bind(next.active_attempt_id)
                    .bind(&exp.status)
                    .bind(exp.updated_at)
                    .bind(&exp.claimed_by_worker)
                    .bind(exp.claim_owner_version)
                    .bind(exp.lease_expires_at)
                    .bind(&exp.output_payload)
                    .bind(serde_json::to_value(&exp.artifact_ids)?)
                    .bind(serde_json::to_value(&exp.approval_ids)?)
                    .bind(serde_json::to_value(&exp.tool_call_ids)?)
                    .bind(exp.started_at)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::conflict("workflow step changed since it was read"))?;
                    let updated_step = workflow_step_run_from_row(step_row)?;
                    if let Some(grant_id) = updated_step.task_grant_id
                        && run.root_task_grant_id != Some(grant_id)
                    {
                        sqlx::query(
                            "UPDATE task_grants
                             SET status = 'completed', updated_at = $3
                             WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                        )
                        .bind(tenant_id)
                        .bind(grant_id)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;
                    }
                    previous_step_status = Some(exp.status.clone());
                    committed_step_and_run = Some((updated_step, run));
                }
                let updated_handoff_row = sqlx::query(
                    "UPDATE agent_handoff_events
                     SET completion = $3, updated_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status = 'accepted'
                       AND completion IS NULL
                     RETURNING *",
                )
                .bind(tenant_id)
                .bind(id)
                .bind(sqlx::types::Json(completion))
                .bind(now)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::conflict("handoff status changed"))?;
                let updated_handoff = agent_handoff_event_from_row(updated_handoff_row)?;
                tx.commit().await?;
                Ok(AtomicHandoffCompletion {
                    handoff: updated_handoff,
                    step_and_run: committed_step_and_run,
                    previous_step_status,
                })
            }
        }
    }

    pub(crate) async fn link_agent_handoff_completion_audit(
        &self,
        id: Uuid,
        audit_id: Uuid,
    ) -> Result<AgentHandoffEvent, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let event = store
                    .agent_handoff_events
                    .get_mut(&id)
                    .filter(|event| event.completion.is_some())
                    .ok_or_else(|| AppError::not_found("handoff completion not found"))?;
                event.status = "completed".to_string();
                event.audit_trace_id = Some(audit_id);
                Ok(event.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE agent_handoff_events SET status = 'completed', audit_trace_id = $3
                     WHERE tenant_id = $1 AND id = $2 AND completion IS NOT NULL
                     RETURNING *",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(audit_id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("handoff completion not found"))?;
                agent_handoff_event_from_row(row)
            }
        }
    }

    pub(crate) async fn link_agent_handoff_event_audit(
        &self,
        id: Uuid,
        expected_status: &str,
        audit_id: Uuid,
    ) -> Result<AgentHandoffEvent, AppError> {
        let updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let event = store
                    .agent_handoff_events
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                if event.status == expected_status && event.completion.is_none() {
                    event.audit_trace_id = Some(audit_id);
                    event.updated_at = updated_at;
                }
                Ok(event.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE agent_handoff_events
                     SET audit_trace_id = $3,
                         updated_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status = $5
                       AND completion IS NULL
                     RETURNING id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(audit_id)
                .bind(updated_at)
                .bind(expected_status)
                .fetch_optional(pool)
                .await?;
                match row {
                    Some(row) => agent_handoff_event_from_row(row),
                    None => self.get_agent_handoff_event(id).await,
                }
            }
        }
    }

    pub(crate) async fn update_agent_handoff_event_escalation(
        &self,
        id: Uuid,
        human_escalation_status: &str,
        audit_trace_id: Option<Uuid>,
    ) -> Result<AgentHandoffEvent, AppError> {
        let updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                if crate::handlers::agent_handoffs::is_memory_handoff_assignment_initializing(
                    self.current_tenant_id(),
                    id,
                ) {
                    return Err(AppError::conflict(
                        "agent handoff assignment initialization in progress",
                    ));
                }
                let mut store = inner.write().await;
                let event = store
                    .agent_handoff_events
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                if matches!(event.status.as_str(), "completed" | "rejected")
                    || event.completion.is_some()
                {
                    return Err(AppError::conflict(
                        "completed or rejected handoffs cannot be escalated",
                    ));
                }
                event.human_escalation_status = human_escalation_status.to_string();
                if human_escalation_status == "requested" {
                    event.review_status = "human_review_required".to_string();
                }
                if let Some(audit_id) = audit_trace_id {
                    event.audit_trace_id = Some(audit_id);
                }
                event.updated_at = updated_at;
                Ok(event.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE agent_handoff_events
                     SET human_escalation_status = $3,
                         review_status = CASE
                            WHEN $3 = 'requested' THEN 'human_review_required'
                            ELSE review_status
                         END,
                         audit_trace_id = COALESCE($4, audit_trace_id),
                         updated_at = $5
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status NOT IN ('completed', 'rejected')
                       AND completion IS NULL
                       AND (assignment_init_lock_token IS NULL OR assignment_init_lock_expires_at <= NOW())
                     RETURNING id, source_session_id, source_agent_id, target_agent_id, manager_plan_id, intent, payload, schema_version, result_schema, completion, risk_level, approval_required, semantic_scopes, runtime_profile_id, remote_computer_required, review_status, human_escalation_status, status, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(human_escalation_status)
                .bind(audit_trace_id)
                .bind(updated_at)
                .fetch_optional(pool)
                .await?;
                match row {
                    Some(row) => agent_handoff_event_from_row(row),
                    None => {
                        let _ = self.get_agent_handoff_event(id).await?;
                        Err(AppError::conflict(
                            "completed or rejected handoffs cannot be escalated",
                        ))
                    }
                }
            }
        }
    }

    pub(crate) async fn try_acquire_handoff_assignment_init_lock_pg(
        &self,
        handoff_id: Uuid,
        lock_token: Uuid,
    ) -> Result<bool, AppError> {
        let StoreBackend::Postgres(pool) = &self.store else {
            return Ok(true);
        };
        let row = sqlx::query(
            "UPDATE agent_handoff_events
             SET assignment_init_lock_token = $3,
                 assignment_init_lock_expires_at = NOW() + INTERVAL '60 seconds'
             WHERE tenant_id = $1
               AND id = $2
               AND (
                   assignment_init_lock_token IS NULL
                   OR assignment_init_lock_expires_at IS NULL
                   OR assignment_init_lock_expires_at <= NOW()
               )
             RETURNING id",
        )
        .bind(self.current_tenant_id())
        .bind(handoff_id)
        .bind(lock_token)
        .fetch_optional(pool)
        .await?;
        Ok(row.is_some())
    }

    pub(crate) async fn release_handoff_assignment_init_lock_pg(
        &self,
        handoff_id: Uuid,
        lock_token: Uuid,
    ) -> Result<(), AppError> {
        let StoreBackend::Postgres(pool) = &self.store else {
            return Ok(());
        };
        sqlx::query(
            "UPDATE agent_handoff_events
             SET assignment_init_lock_token = NULL,
                 assignment_init_lock_expires_at = NULL
             WHERE tenant_id = $1
               AND id = $2
               AND assignment_init_lock_token = $3",
        )
        .bind(self.current_tenant_id())
        .bind(handoff_id)
        .bind(lock_token)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn list_agent_handoff_assignments(
        &self,
        session_id: Option<Uuid>,
    ) -> Result<Vec<AgentHandoffAssignment>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut assignments: Vec<_> = inner
                    .read()
                    .await
                    .agent_handoff_assignments
                    .values()
                    .filter(|assignment| {
                        session_id.is_none_or(|id| {
                            assignment.source_session_id == id
                                || assignment.specialist_session_id == id
                        })
                    })
                    .cloned()
                    .collect();
                assignments.sort_by_key(|assignment| assignment.created_at);
                Ok(assignments)
            }
            StoreBackend::Postgres(pool) => {
                let rows = match session_id {
                    Some(session_id) => {
                        sqlx::query(
                            "SELECT id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at
                             FROM agent_handoff_assignments
                             WHERE tenant_id = $1
                               AND (source_session_id = $2 OR specialist_session_id = $2)
                             ORDER BY created_at ASC",
                        )
                        .bind(self.current_tenant_id())
                        .bind(session_id)
                        .fetch_all(pool)
                        .await?
                    }
                    None => {
                        sqlx::query(
                            "SELECT id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at
                             FROM agent_handoff_assignments
                             WHERE tenant_id = $1
                             ORDER BY created_at ASC",
                        )
                        .bind(self.current_tenant_id())
                        .fetch_all(pool)
                        .await?
                    }
                };
                rows.into_iter()
                    .map(agent_handoff_assignment_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn get_agent_handoff_assignment(
        &self,
        id: Uuid,
    ) -> Result<AgentHandoffAssignment, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .agent_handoff_assignments
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("agent handoff assignment not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at
                     FROM agent_handoff_assignments
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("agent handoff assignment not found"))?;
                agent_handoff_assignment_from_row(row)
            }
        }
    }

    pub(crate) async fn get_agent_handoff_assignment_for_handoff(
        &self,
        agent_handoff_event_id: Uuid,
    ) -> Result<Option<AgentHandoffAssignment>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner
                .read()
                .await
                .agent_handoff_assignments
                .values()
                .find(|assignment| assignment.agent_handoff_event_id == agent_handoff_event_id)
                .cloned()),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at
                     FROM agent_handoff_assignments
                     WHERE tenant_id = $1 AND agent_handoff_event_id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(agent_handoff_event_id)
                .fetch_optional(pool)
                .await?;
                row.map(agent_handoff_assignment_from_row).transpose()
            }
        }
    }

    pub(crate) async fn create_agent_handoff_assignment(
        &self,
        assignment: AgentHandoffAssignment,
        new_specialist_session: Option<&Session>,
        direct: bool,
    ) -> Result<AgentHandoffAssignment, AppError> {
        #[cfg(test)]
        if let Ok(gate) = BEFORE_ASSIGNMENT_WRITE.try_with(Clone::clone) {
            gate.wait().await;
            gate.wait().await;
        }
        let ended = || AppError::conflict("direct handoff source session has ended");
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if direct
                    && store
                        .sessions
                        .get(&assignment.source_session_id)
                        .is_none_or(|session| session.status.is_terminal())
                {
                    return Err(ended());
                }
                let handoff = store
                    .agent_handoff_events
                    .get(&assignment.agent_handoff_event_id)
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                if handoff.status != "accepted" || handoff.completion.is_some() {
                    return Err(AppError::conflict(
                        "agent handoff is no longer accepted and cannot be assigned",
                    ));
                }
                if store.agent_handoff_assignments.values().any(|existing| {
                    existing.agent_handoff_event_id == assignment.agent_handoff_event_id
                }) {
                    return Err(AppError::bad_request(
                        "agent handoff already has an assignment",
                    ));
                }
                if let Some(session) = new_specialist_session {
                    store.sessions.insert(session.id, session.clone());
                }
                store
                    .agent_handoff_assignments
                    .insert(assignment.id, assignment.clone());
                Ok(assignment)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if direct
                    && crate::store_workflows::lock_grant_session(
                        &mut tx,
                        self.current_tenant_id(),
                        assignment.source_session_id,
                    )
                    .await?
                    .is_terminal()
                {
                    return Err(ended());
                }
                let handoff_row = sqlx::query(
                    "SELECT status, completion
                     FROM agent_handoff_events
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(self.current_tenant_id())
                .bind(assignment.agent_handoff_event_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                let handoff_status: String = handoff_row.try_get("status")?;
                let handoff_completion: Option<serde_json::Value> =
                    handoff_row.try_get("completion")?;
                if handoff_status != "accepted" || handoff_completion.is_some() {
                    return Err(AppError::conflict(
                        "agent handoff is no longer accepted and cannot be assigned",
                    ));
                }
                let duplicate = sqlx::query(
                    "SELECT id
                     FROM agent_handoff_assignments
                     WHERE tenant_id = $1 AND agent_handoff_event_id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(assignment.agent_handoff_event_id)
                .fetch_optional(&mut *tx)
                .await?;
                if duplicate.is_some() {
                    return Err(AppError::bad_request(
                        "agent handoff already has an assignment",
                    ));
                }
                if let Some(session) = new_specialist_session {
                    crate::store_entities::insert_session_row(
                        &mut *tx,
                        self.current_tenant_id(),
                        session,
                    )
                    .await?;
                }
                let row = sqlx::query(
                    "INSERT INTO agent_handoff_assignments
                        (id, tenant_id, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at, request_digest, initial_message)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
                     RETURNING id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at",
                )
                .bind(assignment.id)
                .bind(self.current_tenant_id())
                .bind(assignment.agent_handoff_event_id)
                .bind(assignment.manager_plan_id)
                .bind(assignment.source_session_id)
                .bind(assignment.specialist_session_id)
                .bind(assignment.source_agent_id)
                .bind(assignment.target_agent_id)
                .bind(&assignment.semantic_scopes)
                .bind(assignment.runtime_profile_id)
                .bind(assignment.remote_computer_required)
                .bind(assignment.remote_computer_job_assignment_id)
                .bind(&assignment.status)
                .bind(&assignment.assigned_by)
                .bind(&assignment.metadata)
                .bind(assignment.audit_trace_id)
                .bind(assignment.created_at)
                .bind(assignment.updated_at)
                .bind(&assignment.request_digest)
                .bind(&assignment.initial_message)
                .fetch_one(&mut *tx)
                .await?;
                let assignment = agent_handoff_assignment_from_row(row)?;
                tx.commit().await?;
                Ok(assignment)
            }
        }
    }

    pub(crate) async fn update_agent_handoff_assignment_audit_trace(
        &self,
        id: Uuid,
        audit_trace_id: Uuid,
    ) -> Result<AgentHandoffAssignment, AppError> {
        let updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let assignment = store
                    .agent_handoff_assignments
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("agent handoff assignment not found"))?;
                assignment.audit_trace_id = Some(audit_trace_id);
                assignment.updated_at = updated_at;
                Ok(assignment.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE agent_handoff_assignments
                     SET audit_trace_id = $3,
                         updated_at = $4
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(audit_trace_id)
                .bind(updated_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("agent handoff assignment not found"))?;
                agent_handoff_assignment_from_row(row)
            }
        }
    }

    pub(crate) async fn attach_agent_handoff_assignment_remote_computer_job(
        &self,
        id: Uuid,
        remote_computer_job_assignment_id: Uuid,
        metadata: serde_json::Value,
    ) -> Result<AgentHandoffAssignment, AppError> {
        let updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let assignment = store
                    .agent_handoff_assignments
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("agent handoff assignment not found"))?;
                assignment.remote_computer_job_assignment_id =
                    Some(remote_computer_job_assignment_id);
                assignment.status = "assigned".to_string();
                assignment.metadata =
                    merge_agent_handoff_assignment_metadata(&assignment.metadata, metadata);
                assignment.updated_at = updated_at;
                Ok(assignment.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE agent_handoff_assignments
                     SET remote_computer_job_assignment_id = $3,
                         status = 'assigned',
                         metadata = metadata || $4::jsonb,
                         updated_at = $5
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING id, request_digest, initial_message, agent_handoff_event_id, manager_plan_id, source_session_id, specialist_session_id, source_agent_id, target_agent_id, semantic_scopes, runtime_profile_id, remote_computer_required, remote_computer_job_assignment_id, status, assigned_by, metadata, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(remote_computer_job_assignment_id)
                .bind(metadata)
                .bind(updated_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("agent handoff assignment not found"))?;
                agent_handoff_assignment_from_row(row)
            }
        }
    }
}

fn merge_agent_handoff_assignment_metadata(
    existing: &serde_json::Value,
    patch: serde_json::Value,
) -> serde_json::Value {
    match (existing.as_object(), patch.as_object()) {
        (Some(existing), Some(patch)) => {
            let mut merged = existing.clone();
            for (key, value) in patch {
                merged.insert(key.clone(), value.clone());
            }
            serde_json::Value::Object(merged)
        }
        _ => patch,
    }
}
