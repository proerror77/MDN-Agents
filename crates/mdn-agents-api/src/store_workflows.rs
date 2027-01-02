use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_rows::{
    task_grant_from_row, workflow_definition_from_row, workflow_run_from_row,
    workflow_step_run_from_row, workflow_transition_from_row,
};
use crate::{
    Agent, AgentVersion, AppError, AppState, TaskGrant, WorkflowDefinition, WorkflowRun,
    WorkflowStepRun, WorkflowTransition, WorkflowTransitionFilter,
};

pub(crate) const TASK_GRANT_COLUMNS: &str = "id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at";

pub(crate) struct WorkflowStartKey {
    pub(crate) subject: String,
    pub(crate) key: String,
    pub(crate) digest: String,
}

impl WorkflowStartKey {
    fn index(&self, tenant: Uuid) -> (Uuid, String, String) {
        (tenant, self.subject.clone(), self.key.clone())
    }
}

const WORKFLOW_RUN_COLUMNS: &str = "id, workflow_definition_id, pack_installation_id, source_event_id, source_work_item_id, source_schedule_id, status, primary_session_id, root_task_grant_id, input_payload, input_digest, execution_strategy, runtime_adapter, runtime_mode, delegation_status, external_run_ref, runtime_event_cursor, runtime_envelope, started_at, completed_at, audit_trace_id, created_at, updated_at";

const WORKFLOW_STEP_RUN_COLUMNS: &str = "id, workflow_run_id, step_key, step_type, agent_id, agent_version_id, session_id, thread_id, handoff_id, task_grant_id, environment_id, status, input_payload, output_payload, artifact_ids, approval_ids, tool_call_ids, claimed_by_worker, claim_owner_version, lease_expires_at, context_packet_id, external_run_ref, runtime_event_cursor, resume_after_event_seq, active_attempt_id, started_at, completed_at, scheduled_at, created_at, updated_at";

// Ingress and precise revocation lock the session before the run, like tool starts.
pub(crate) async fn lock_wake_rows(
    conn: &mut sqlx::PgConnection,
    tenant: Uuid,
    run_id: Uuid,
    session_id: Uuid,
    grant_id: Uuid,
) -> Result<(WorkflowRun, crate::Session, TaskGrant), AppError> {
    let denied = || AppError::forbidden("expected dedicated read-only wake root grant");
    let session = crate::store_rows::session_from_row(sqlx::query(
                    "SELECT id, agent_id, agent_version_id, environment_id, title, status, fde_mode, mcp_server_id, target_ontology, origin, origin_ref, created_by, created_at, updated_at, acts_for, acts_for_session_id
                     FROM sessions WHERE tenant_id = $1 AND id = $2 FOR SHARE"
                ).bind(tenant).bind(session_id).fetch_optional(&mut *conn).await?.ok_or_else(denied)?)?;
    let run = workflow_run_from_row(
        sqlx::query(&format!(
            "SELECT {WORKFLOW_RUN_COLUMNS} FROM workflow_runs
                     WHERE tenant_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(tenant)
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(denied)?,
    )?;
    let grant = task_grant_from_row(
        sqlx::query(&format!(
            "SELECT {TASK_GRANT_COLUMNS} FROM task_grants
                     WHERE tenant_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(tenant)
        .bind(grant_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(denied)?,
    )?;
    Ok((run, session, grant))
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static WORKFLOW_WRITE_BARRIER: tokio::sync::mpsc::UnboundedSender<(i32, tokio::sync::oneshot::Sender<()>)>;
}

// Let a test wait for a competing request to block on this exact transaction.
#[cfg(test)]
async fn pause_workflow_write(conn: &mut sqlx::PgConnection) {
    if let Ok(tx) = WORKFLOW_WRITE_BARRIER.try_with(Clone::clone) {
        let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(conn)
            .await
            .unwrap();
        let (resume, wait) = tokio::sync::oneshot::channel();
        if tx.send((pid, resume)).is_ok() {
            let _ = wait.await;
        }
    }
}

fn respect_run_cancellation(step: &mut WorkflowStepRun, run_status: &str, now: DateTime<Utc>) {
    // Delegated adapters record their own terminal cancellation and evidence.
    if !matches!(run_status, "cancelled" | "canceled") || step.status == "cancelled" {
        return;
    }
    step.status = "canceled".into();
    step.completed_at = Some(now);
    step.lease_expires_at = None;
    if let Some(payload) = step.output_payload.as_object_mut() {
        payload.remove("result");
        if let Some(worker) = payload
            .get_mut("worker_execution")
            .and_then(|v| v.as_object_mut())
        {
            worker.insert("status".into(), json!("canceled"));
        }
    }
}

fn merge_step_ids(stored: &[Uuid], incoming: &[Uuid]) -> Vec<Uuid> {
    let mut seen = HashSet::new();
    stored
        .iter()
        .chain(incoming)
        .copied()
        .filter(|id| seen.insert(*id))
        .collect()
}

fn workflow_step_status_is_work_ready(status: &str) -> bool {
    matches!(status, "queued" | "ready")
}

async fn notify_if_workflow_step_ready(state: &AppState, step: &WorkflowStepRun) {
    if workflow_step_status_is_work_ready(&step.status) {
        crate::store_session_loop_jobs::notify_state_work_available(
            state,
            "workflow_step",
            step.id,
        )
        .await;
    }
}

// Lock every session referenced by the step and grant in ID order before
// locking the run, in the same order as session termination.
async fn lock_step_creation(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    step: &WorkflowStepRun,
    grant: Option<&TaskGrant>,
) -> Result<(), AppError> {
    let mut sessions = std::collections::BTreeSet::from([step.session_id]);
    if let Some(grant) = grant {
        sessions.extend([grant.session_id, grant.grantee_session_id]);
    }
    for id in sessions.into_iter().flatten() {
        if step.handoff_id.is_some() && step.session_id == Some(id) && grant.is_some() {
            if lock_grant_session(conn, tenant_id, id).await?.is_terminal() {
                return Err(AppError::conflict("specialist session is terminal"));
            }
        } else {
            sqlx::query("SELECT 1 FROM sessions WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE")
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(&mut *conn)
                .await?
                .ok_or_else(|| AppError::not_found("session not found"))?;
        }
    }
    let run_status: String = sqlx::query_scalar(
        "SELECT status FROM workflow_runs WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(tenant_id)
    .bind(step.workflow_run_id)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
    if !crate::workflow_run_status_allows_step_creation(&run_status) {
        return Err(AppError::forbidden("workflow run is not executable"));
    }
    Ok(())
}

async fn insert_workflow_step_run<'e, E>(
    executor: E,
    tenant_id: Uuid,
    step: WorkflowStepRun,
) -> Result<WorkflowStepRun, AppError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let sql = format!(
        "INSERT INTO workflow_step_runs
            (id, tenant_id, workflow_run_id, step_key, step_type, agent_id, agent_version_id, session_id, thread_id, handoff_id, task_grant_id, environment_id, status, input_payload, output_payload, artifact_ids, approval_ids, tool_call_ids, claimed_by_worker, claim_owner_version, lease_expires_at, context_packet_id, external_run_ref, runtime_event_cursor, resume_after_event_seq, active_attempt_id, started_at, completed_at, scheduled_at, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31)
         RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
    );
    let row = sqlx::query(&sql)
        .bind(step.id)
        .bind(tenant_id)
        .bind(step.workflow_run_id)
        .bind(&step.step_key)
        .bind(&step.step_type)
        .bind(step.agent_id)
        .bind(step.agent_version_id)
        .bind(step.session_id)
        .bind(step.thread_id)
        .bind(step.handoff_id)
        .bind(step.task_grant_id)
        .bind(step.environment_id)
        .bind(&step.status)
        .bind(&step.input_payload)
        .bind(&step.output_payload)
        .bind(serde_json::to_value(&step.artifact_ids)?)
        .bind(serde_json::to_value(&step.approval_ids)?)
        .bind(serde_json::to_value(&step.tool_call_ids)?)
        .bind(&step.claimed_by_worker)
        .bind(step.claim_owner_version)
        .bind(step.lease_expires_at)
        .bind(step.context_packet_id)
        .bind(&step.external_run_ref)
        .bind(&step.runtime_event_cursor)
        .bind(step.resume_after_event_seq)
        .bind(step.active_attempt_id)
        .bind(step.started_at)
        .bind(step.completed_at)
        .bind(step.scheduled_at)
        .bind(step.created_at)
        .bind(step.updated_at)
        .fetch_one(executor)
        .await?;
    workflow_step_run_from_row(row)
}

#[derive(Clone, Copy)]
enum TaskGrantReservation {
    Turn,
    ToolCall,
}

#[allow(dead_code)]
pub(crate) fn task_grant_runtime_denial(
    grant: &TaskGrant,
    now: DateTime<Utc>,
) -> Option<(&'static str, bool)> {
    task_grant_runtime_denial_with_defaults(grant, now, &crate::policy::PolicyDefaults::default())
}

pub(crate) fn task_grant_runtime_denial_with_defaults(
    grant: &TaskGrant,
    now: DateTime<Utc>,
    defaults: &crate::policy::PolicyDefaults,
) -> Option<(&'static str, bool)> {
    if grant.status != "active" {
        return Some(("task grant is not active", false));
    }
    if grant.expires_at.is_some_and(|expires_at| expires_at <= now) {
        return Some(("task grant is expired", true));
    }
    let effective_runtime_seconds = grant
        .max_runtime_seconds
        .map_or(defaults.max_runtime_seconds, |seconds| {
            seconds.min(defaults.max_runtime_seconds)
        });
    // Only the server-issued, expiring, zero-capability root can idle between events.
    // The session loop independently applies a timeout on every execution.
    if !crate::readonly_wake::is_timed_per_wake(grant)
        && now.signed_duration_since(grant.created_at).num_seconds()
            >= i64::from(effective_runtime_seconds)
    {
        return Some(("task grant runtime budget expired", true));
    }
    let effective_cost_limit = grant
        .max_cost_usd_micros
        .map_or(defaults.max_cost_usd_micros, |limit| {
            limit.min(defaults.max_cost_usd_micros)
        });
    if grant.cost_usd_micros_used >= effective_cost_limit {
        return Some(("task grant cost budget exhausted", false));
    }
    None
}

fn task_grant_reservation_denial_with_defaults(
    grant: &TaskGrant,
    reservation: TaskGrantReservation,
    now: DateTime<Utc>,
    defaults: &crate::policy::PolicyDefaults,
) -> Option<(&'static str, bool)> {
    if let Some(denial) = task_grant_runtime_denial_with_defaults(grant, now, defaults) {
        return Some(denial);
    }
    match reservation {
        TaskGrantReservation::Turn => {
            let effective_turns = grant
                .max_turns
                .map_or(defaults.max_turns, |limit| limit.min(defaults.max_turns));
            if grant.turns_used >= effective_turns {
                Some(("task grant turn budget exhausted", false))
            } else {
                None
            }
        }
        TaskGrantReservation::ToolCall => {
            let effective_tool_calls = grant
                .max_tool_calls
                .map_or(defaults.max_tool_calls, |limit| {
                    limit.min(defaults.max_tool_calls)
                });
            if grant.tool_calls_used >= effective_tool_calls {
                Some(("task grant tool call budget exhausted", false))
            } else {
                None
            }
        }
    }
}

pub(crate) fn task_grant_tool_call_reservation_denial_with_defaults(
    grant: &TaskGrant,
    now: DateTime<Utc>,
    defaults: &crate::policy::PolicyDefaults,
) -> Option<(&'static str, bool)> {
    task_grant_reservation_denial_with_defaults(
        grant,
        TaskGrantReservation::ToolCall,
        now,
        defaults,
    )
}

// Match tool start and interruption: take the session before the run. Waiting
// for the session foreign key at INSERT time would invert this order.
pub(crate) async fn lock_grant_session(
    conn: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    session_id: Uuid,
) -> Result<crate::SessionStatus, AppError> {
    let status: String = sqlx::query_scalar(
        "SELECT status FROM sessions WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(tenant_id)
    .bind(session_id)
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| AppError::not_found("session not found"))?;
    crate::SessionStatus::try_from(status.as_str())
}

pub(crate) fn ensure_memory_parent_lineage_allows_subgrant(
    store: &mut crate::store_backend::MemoryStore,
    parent_grant_id: Uuid,
    now: DateTime<Utc>,
    lineage_defaults: &HashMap<Uuid, crate::policy::PolicyDefaults>,
) -> Result<(TaskGrant, crate::policy::PolicyDefaults), AppError> {
    let mut lineage = Vec::new();
    let mut seen = HashSet::new();
    let mut current_id = Some(parent_grant_id);
    while let Some(id) = current_id {
        if !seen.insert(id) {
            return Err(AppError::bad_request("task grant parent cycle detected"));
        }
        let grant = store
            .task_grants
            .get(&id)
            .cloned()
            .ok_or_else(|| AppError::not_found("task grant parent not found"))?;
        current_id = grant.parent_grant_id;
        lineage.push(grant);
    }
    for ancestor in &lineage {
        if !lineage_defaults.contains_key(&ancestor.id) {
            return Err(AppError::internal(format!(
                "missing policy defaults for locked task grant ancestor {}",
                ancestor.id
            )));
        }
    }
    for ancestor in &lineage {
        let ancestor_defaults = lineage_defaults.get(&ancestor.id).ok_or_else(|| {
            AppError::internal(format!(
                "missing policy defaults for locked task grant ancestor {}",
                ancestor.id
            ))
        })?;
        if let Some((message, expire)) =
            task_grant_runtime_denial_with_defaults(ancestor, now, ancestor_defaults)
        {
            if expire
                && let Some(stored) = store.task_grants.get_mut(&ancestor.id)
                && stored.status == "active"
            {
                stored.status = "expired".to_string();
                stored.updated_at = now;
            }
            return Err(AppError::forbidden(message));
        }
    }
    let parent = lineage
        .into_iter()
        .next()
        .ok_or_else(|| AppError::not_found("task grant parent not found"))?;
    let parent_defaults = lineage_defaults
        .get(&parent.id)
        .ok_or_else(|| {
            AppError::internal(format!(
                "missing policy defaults for locked parent task grant {}",
                parent.id
            ))
        })?
        .clone();
    let depth = seen.len();
    if depth > parent_defaults.max_delegation_depth {
        return Err(AppError::forbidden(format!(
            "task grant delegation depth {depth} exceeds maximum allowed depth {}",
            parent_defaults.max_delegation_depth
        )));
    }
    Ok((parent, parent_defaults))
}

pub(crate) async fn ensure_postgres_parent_lineage_allows_subgrant(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: Uuid,
    parent_grant_id: Uuid,
    now: DateTime<Utc>,
    lineage_defaults: &HashMap<Uuid, crate::policy::PolicyDefaults>,
) -> Result<Result<(TaskGrant, crate::policy::PolicyDefaults), String>, AppError> {
    let select_sql = format!(
        "SELECT {TASK_GRANT_COLUMNS}
         FROM task_grants
         WHERE tenant_id = $1 AND id = $2
         FOR UPDATE"
    );
    let mut lineage = Vec::new();
    let mut seen = HashSet::new();
    let mut current_id = Some(parent_grant_id);
    while let Some(id) = current_id {
        if !seen.insert(id) {
            return Err(AppError::bad_request("task grant parent cycle detected"));
        }
        let row = sqlx::query(&select_sql)
            .bind(tenant_id)
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| AppError::not_found("task grant parent not found"))?;
        let grant = task_grant_from_row(row)?;
        current_id = grant.parent_grant_id;
        lineage.push(grant);
    }
    for ancestor in &lineage {
        if !lineage_defaults.contains_key(&ancestor.id) {
            return Err(AppError::internal(format!(
                "missing policy defaults for locked task grant ancestor {}",
                ancestor.id
            )));
        }
    }
    for ancestor in &lineage {
        let ancestor_defaults = lineage_defaults.get(&ancestor.id).ok_or_else(|| {
            AppError::internal(format!(
                "missing policy defaults for locked task grant ancestor {}",
                ancestor.id
            ))
        })?;
        if let Some((message, expire)) =
            task_grant_runtime_denial_with_defaults(ancestor, now, ancestor_defaults)
        {
            if expire {
                sqlx::query(
                    "UPDATE task_grants
                     SET status = 'expired', updated_at = $3
                     WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                )
                .bind(tenant_id)
                .bind(ancestor.id)
                .bind(now)
                .execute(&mut **tx)
                .await?;
            }
            return Ok(Err(message.to_string()));
        }
    }
    let parent = lineage
        .into_iter()
        .next()
        .ok_or_else(|| AppError::not_found("task grant parent not found"))?;
    let parent_defaults = lineage_defaults
        .get(&parent.id)
        .ok_or_else(|| {
            AppError::internal(format!(
                "missing policy defaults for locked parent task grant {}",
                parent.id
            ))
        })?
        .clone();
    let depth = seen.len();
    if depth > parent_defaults.max_delegation_depth {
        return Err(AppError::forbidden(format!(
            "task grant delegation depth {depth} exceeds maximum allowed depth {}",
            parent_defaults.max_delegation_depth
        )));
    }
    Ok(Ok((parent, parent_defaults)))
}

// Keep this predicate in sync with project_session_event_to_loop_job in 0117.
// A stopped worker may still hold the lease while it settles the session.
pub(crate) const DELEGATED_SESSION_OWNERS: &str = "
    FROM workflow_step_runs AS step
    JOIN workflow_runs AS run
      ON run.tenant_id=step.tenant_id AND run.id=step.workflow_run_id
    WHERE step.tenant_id=$1 AND COALESCE(step.session_id,run.primary_session_id)=$2
      AND (run.execution_strategy='delegated_runtime' OR step.step_type='delegated_runtime')
      AND (step.status IN ('running','waiting_approval','cancelled','canceled')
           OR (step.status='queued' AND step.resume_after_event_seq IS NOT NULL)
           OR (step.status='requires_action' AND step.output_payload->>'reconciliation_required'='unverified_delegated_turn')
           OR run.status IN ('cancelled','canceled','failed','skipped')
           OR (run.status<>'completed' AND run.delegation_status IN ('cancel_requested','cancelled','canceled'))
           OR (run.status<>'completed' AND run.delegation_status='outcome_unknown'
               AND (step.status<>'requires_action' OR step.lease_expires_at IS NOT NULL)))";

pub(crate) fn memory_delegated_step_for_session(
    store: &crate::store_backend::MemoryStore,
    session_id: Uuid,
) -> Result<Option<(&WorkflowRun, &WorkflowStepRun)>, AppError> {
    let mut owners = store.workflow_step_runs.values().filter_map(|step| {
        let run = store.workflow_runs.get(&step.workflow_run_id)?;
        if (run.execution_strategy != "delegated_runtime" && step.step_type != "delegated_runtime")
            || step.session_id.unwrap_or(run.primary_session_id) != session_id
        {
            return None;
        }
        let stopped = matches!(step.status.as_str(), "cancelled" | "canceled")
            || (step.status == "requires_action"
                && step.output_payload["reconciliation_required"] == "unverified_delegated_turn");
        // A settled requires_action step can explicitly hand the session
        // back to a person after worker loss, without reopening delegation.
        let handed_off = step.status == "requires_action"
            && step.lease_expires_at.is_none()
            && crate::workflow_run_status_allows_execution(&run.status)
            && run.delegation_status.as_deref() == Some("outcome_unknown");
        let owned = stopped
            || matches!(step.status.as_str(), "running" | "waiting_approval")
            || (step.status == "queued" && step.resume_after_event_seq.is_some())
            || (run.status != "completed"
                && run.status != "initializing"
                && run.stops_steps()
                && !handed_off);
        owned.then_some((run, step))
    });
    let owner = owners.next();
    if owners.next().is_some() {
        return Err(AppError::conflict("ambiguous delegated session ownership"));
    }
    Ok(owner)
}

impl AppState {
    pub(crate) async fn persist_prepared_agents_and_workflow_definitions(
        &self,
        agents: Vec<(Agent, AgentVersion)>,
        definitions: Vec<WorkflowDefinition>,
    ) -> Result<(), AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if agents
                    .iter()
                    .any(|(agent, _)| store.agents.contains_key(&agent.id))
                    || definitions
                        .iter()
                        .any(|definition| store.workflow_definitions.contains_key(&definition.id))
                {
                    return Err(AppError::bad_request(
                        "prepared workflow pack materialization conflicts with existing resources",
                    ));
                }
                for (agent, version) in agents {
                    store.agent_versions.insert(agent.id, vec![version]);
                    store.agents.insert(agent.id, agent);
                }
                for definition in definitions {
                    store.workflow_definitions.insert(definition.id, definition);
                }
                Ok(())
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                for (agent, version) in agents {
                    sqlx::query(
                        "INSERT INTO agents
                            (id, tenant_id, name, kind, team_id, project_id, runtime_profile_id, agent_role, provider, model, system_prompt, tools, tool_policy, mcp_server_ids, skill_ids, workflow_pack_ids, remote_computer_profile, semantic_scopes, release_state, created_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)",
                    )
                    .bind(agent.id)
                    .bind(self.current_tenant_id())
                    .bind(&agent.name)
                    .bind(&agent.kind)
                    .bind(agent.team_id)
                    .bind(agent.project_id)
                    .bind(agent.runtime_profile_id)
                    .bind(&agent.agent_role)
                    .bind(&agent.provider)
                    .bind(&agent.model)
                    .bind(&agent.system_prompt)
                    .bind(json!(&agent.tools))
                    .bind(&agent.tool_policy)
                    .bind(json!(&agent.mcp_server_ids))
                    .bind(json!(&agent.skill_ids))
                    .bind(json!(&agent.workflow_pack_ids))
                    .bind(&agent.remote_computer_profile)
                    .bind(&agent.semantic_scopes)
                    .bind(&agent.release_state)
                    .bind(agent.created_at)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query(
                        "INSERT INTO agent_versions (id, agent_id, version, provider, model, system_prompt, tools, tool_names, runtime_config, approval_policy, runtime_profile_id, runtime_profile_snapshot, mcp_server_ids, skill_ids, workflow_pack_ids, remote_computer_profile, semantic_scopes, created_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
                    )
                    .bind(version.id)
                    .bind(version.agent_id)
                    .bind(version.version)
                    .bind(&version.provider)
                    .bind(&version.model)
                    .bind(&version.system_prompt)
                    .bind(json!(&version.tools))
                    .bind(json!(&version.tool_names))
                    .bind(&version.runtime_config)
                    .bind(&version.approval_policy)
                    .bind(version.runtime_profile_id)
                    .bind(&version.runtime_profile_snapshot)
                    .bind(json!(&version.mcp_server_ids))
                    .bind(json!(&version.skill_ids))
                    .bind(json!(&version.workflow_pack_ids))
                    .bind(&version.remote_computer_profile)
                    .bind(&version.semantic_scopes)
                    .bind(version.created_at)
                    .execute(&mut *tx)
                    .await?;
                }
                for definition in definitions {
                    sqlx::query(
                        "INSERT INTO workflow_definitions
                            (id, tenant_id, pack_installation_id, pack_id, pack_version, name, entrypoint, trigger_type, default_agent_id, default_environment_id, input_schema_ref, output_schema_ref, step_graph, handoff_rules, execution_strategy, runtime_adapter, runtime_mode, runtime_capability_contract, event_ingestion_policy, approval_policy_ref, eval_gate_refs, release_state, created_at, updated_at, archived_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)",
                    )
                    .bind(definition.id)
                    .bind(self.current_tenant_id())
                    .bind(definition.pack_installation_id)
                    .bind(&definition.pack_id)
                    .bind(&definition.pack_version)
                    .bind(&definition.name)
                    .bind(&definition.entrypoint)
                    .bind(&definition.trigger_type)
                    .bind(definition.default_agent_id)
                    .bind(definition.default_environment_id)
                    .bind(&definition.input_schema_ref)
                    .bind(&definition.output_schema_ref)
                    .bind(&definition.step_graph)
                    .bind(&definition.handoff_rules)
                    .bind(&definition.execution_strategy)
                    .bind(&definition.runtime_adapter)
                    .bind(&definition.runtime_mode)
                    .bind(&definition.runtime_capability_contract)
                    .bind(&definition.event_ingestion_policy)
                    .bind(&definition.approval_policy_ref)
                    .bind(json!(&definition.eval_gate_refs))
                    .bind(&definition.release_state)
                    .bind(definition.created_at)
                    .bind(definition.updated_at)
                    .bind(definition.archived_at)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                Ok(())
            }
        }
    }

    pub(crate) async fn create_workflow_definition(
        &self,
        definition: WorkflowDefinition,
    ) -> Result<WorkflowDefinition, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .workflow_definitions
                    .insert(definition.id, definition.clone());
                Ok(definition)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO workflow_definitions
                        (id, tenant_id, pack_installation_id, pack_id, pack_version, name, entrypoint, trigger_type, default_agent_id, default_environment_id, input_schema_ref, output_schema_ref, step_graph, handoff_rules, execution_strategy, runtime_adapter, runtime_mode, runtime_capability_contract, event_ingestion_policy, approval_policy_ref, eval_gate_refs, release_state, created_at, updated_at, archived_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)
                     RETURNING id, pack_installation_id, pack_id, pack_version, name, entrypoint, trigger_type, default_agent_id, default_environment_id, input_schema_ref, output_schema_ref, step_graph, handoff_rules, execution_strategy, runtime_adapter, runtime_mode, runtime_capability_contract, event_ingestion_policy, approval_policy_ref, eval_gate_refs, release_state, created_at, updated_at, archived_at",
                )
                .bind(definition.id)
                .bind(self.current_tenant_id())
                .bind(definition.pack_installation_id)
                .bind(&definition.pack_id)
                .bind(&definition.pack_version)
                .bind(&definition.name)
                .bind(&definition.entrypoint)
                .bind(&definition.trigger_type)
                .bind(definition.default_agent_id)
                .bind(definition.default_environment_id)
                .bind(&definition.input_schema_ref)
                .bind(&definition.output_schema_ref)
                .bind(&definition.step_graph)
                .bind(&definition.handoff_rules)
                .bind(&definition.execution_strategy)
                .bind(&definition.runtime_adapter)
                .bind(&definition.runtime_mode)
                .bind(&definition.runtime_capability_contract)
                .bind(&definition.event_ingestion_policy)
                .bind(&definition.approval_policy_ref)
                .bind(serde_json::to_value(&definition.eval_gate_refs)?)
                .bind(&definition.release_state)
                .bind(definition.created_at)
                .bind(definition.updated_at)
                .bind(definition.archived_at)
                .fetch_one(pool)
                .await?;
                workflow_definition_from_row(row)
            }
        }
    }

    pub(crate) async fn list_workflow_definitions(
        &self,
    ) -> Result<Vec<WorkflowDefinition>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut definitions: Vec<_> = inner
                    .read()
                    .await
                    .workflow_definitions
                    .values()
                    .filter(|definition| definition.archived_at.is_none())
                    .cloned()
                    .collect();
                definitions.sort_by_key(|definition| definition.created_at);
                definitions.reverse();
                Ok(definitions)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, pack_installation_id, pack_id, pack_version, name, entrypoint, trigger_type, default_agent_id, default_environment_id, input_schema_ref, output_schema_ref, step_graph, handoff_rules, execution_strategy, runtime_adapter, runtime_mode, runtime_capability_contract, event_ingestion_policy, approval_policy_ref, eval_gate_refs, release_state, created_at, updated_at, archived_at
                     FROM workflow_definitions
                     WHERE tenant_id = $1 AND archived_at IS NULL
                     ORDER BY created_at DESC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(workflow_definition_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_workflow_definition(
        &self,
        id: uuid::Uuid,
    ) -> Result<WorkflowDefinition, AppError> {
        self.workflow_definition_for_start(id, false).await
    }

    // A retry still needs the default agent for its permission check after archival.
    pub(crate) async fn workflow_definition_for_start(
        &self,
        id: Uuid,
        include_archived: bool,
    ) -> Result<WorkflowDefinition, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .workflow_definitions
                .get(&id)
                .filter(|definition| include_archived || definition.archived_at.is_none())
                .cloned()
                .ok_or_else(|| AppError::not_found("workflow definition not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, pack_installation_id, pack_id, pack_version, name, entrypoint, trigger_type, default_agent_id, default_environment_id, input_schema_ref, output_schema_ref, step_graph, handoff_rules, execution_strategy, runtime_adapter, runtime_mode, runtime_capability_contract, event_ingestion_policy, approval_policy_ref, eval_gate_refs, release_state, created_at, updated_at, archived_at
                     FROM workflow_definitions
                     WHERE tenant_id = $1 AND id = $2 AND ($3 OR archived_at IS NULL)",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(include_archived)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("workflow definition not found"))?;
                workflow_definition_from_row(row)
            }
        }
    }

    pub(crate) async fn update_workflow_definition(
        &self,
        definition: WorkflowDefinition,
    ) -> Result<WorkflowDefinition, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .workflow_definitions
                    .get_mut(&definition.id)
                    .filter(|existing| existing.archived_at.is_none())
                    .ok_or_else(|| AppError::not_found("workflow definition not found"))?;
                *existing = definition.clone();
                Ok(definition)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE workflow_definitions
                     SET name = $3,
                         entrypoint = $4,
                         trigger_type = $5,
                         default_agent_id = $6,
                         default_environment_id = $7,
                         input_schema_ref = $8,
                         output_schema_ref = $9,
                         step_graph = $10,
                         handoff_rules = $11,
                         execution_strategy = $12,
                         runtime_adapter = $13,
                         runtime_mode = $14,
                         runtime_capability_contract = $15,
                         event_ingestion_policy = $16,
                         approval_policy_ref = $17,
                         eval_gate_refs = $18,
                         release_state = $19,
                         updated_at = $20,
                         archived_at = $21
                     WHERE tenant_id = $1
                       AND id = $2
                       AND archived_at IS NULL
                     RETURNING id, pack_installation_id, pack_id, pack_version, name, entrypoint, trigger_type, default_agent_id, default_environment_id, input_schema_ref, output_schema_ref, step_graph, handoff_rules, execution_strategy, runtime_adapter, runtime_mode, runtime_capability_contract, event_ingestion_policy, approval_policy_ref, eval_gate_refs, release_state, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(definition.id)
                .bind(&definition.name)
                .bind(&definition.entrypoint)
                .bind(&definition.trigger_type)
                .bind(definition.default_agent_id)
                .bind(definition.default_environment_id)
                .bind(&definition.input_schema_ref)
                .bind(&definition.output_schema_ref)
                .bind(&definition.step_graph)
                .bind(&definition.handoff_rules)
                .bind(&definition.execution_strategy)
                .bind(&definition.runtime_adapter)
                .bind(&definition.runtime_mode)
                .bind(&definition.runtime_capability_contract)
                .bind(&definition.event_ingestion_policy)
                .bind(&definition.approval_policy_ref)
                .bind(serde_json::to_value(&definition.eval_gate_refs)?)
                .bind(&definition.release_state)
                .bind(definition.updated_at)
                .bind(definition.archived_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("workflow definition not found"))?;
                workflow_definition_from_row(row)
            }
        }
    }

    pub(crate) async fn workflow_run_for_key(
        &self,
        key: &WorkflowStartKey,
    ) -> Result<Option<(WorkflowRun, String)>, AppError> {
        let tenant = self.current_tenant_id();
        let (run, digest) = match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let Some((id, digest)) = store.workflow_start_keys.get(&key.index(tenant)) else {
                    return Ok(None);
                };
                let run = store
                    .workflow_runs
                    .get(id)
                    .ok_or_else(|| AppError::internal("workflow start index has no run"))?;
                (run.clone(), digest.clone())
            }
            StoreBackend::Postgres(pool) => {
                let Some(row) = sqlx::query(&format!(
                    "SELECT {WORKFLOW_RUN_COLUMNS}, idempotency_digest FROM workflow_runs
                     WHERE tenant_id = $1 AND idempotency_subject = $2 AND idempotency_key = $3"
                ))
                .bind(tenant)
                .bind(&key.subject)
                .bind(&key.key)
                .fetch_optional(pool)
                .await?
                else {
                    return Ok(None);
                };
                let digest = row.try_get::<String, _>("idempotency_digest")?;
                (workflow_run_from_row(row)?, digest)
            }
        };
        Ok(Some((run, digest)))
    }

    pub(crate) async fn create_workflow_run(
        &self,
        run: WorkflowRun,
    ) -> Result<WorkflowRun, AppError> {
        self.insert_workflow_run(run, None)
            .await?
            .ok_or_else(|| AppError::internal("unkeyed workflow insert returned no row"))
    }

    // None means a concurrent insert owns this key. The caller closes its own session
    // before it reads the winner in a new statement.
    pub(crate) async fn insert_workflow_run(
        &self,
        run: WorkflowRun,
        key: Option<&WorkflowStartKey>,
    ) -> Result<Option<WorkflowRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if let Some(key) = key {
                    let std::collections::hash_map::Entry::Vacant(entry) = store
                        .workflow_start_keys
                        .entry(key.index(self.current_tenant_id()))
                    else {
                        return Ok(None);
                    };
                    entry.insert((run.id, key.digest.clone()));
                }
                store.workflow_runs.insert(run.id, run.clone());
                Ok(Some(run))
            }
            StoreBackend::Postgres(pool) => self.insert_workflow_run_row(pool, &run, key).await,
        }
    }

    pub(super) async fn insert_workflow_run_row<'e>(
        &self,
        executor: impl sqlx::PgExecutor<'e>,
        run: &WorkflowRun,
        key: Option<&WorkflowStartKey>,
    ) -> Result<Option<WorkflowRun>, AppError> {
        sqlx::query(&format!(
            "INSERT INTO workflow_runs
                (id, tenant_id, workflow_definition_id, pack_installation_id, source_event_id, source_work_item_id, source_schedule_id, status, primary_session_id, root_task_grant_id, input_payload, input_digest, execution_strategy, runtime_adapter, runtime_mode, delegation_status, external_run_ref, runtime_event_cursor, runtime_envelope, started_at, completed_at, audit_trace_id, created_at, updated_at,
                 idempotency_subject, idempotency_key, idempotency_digest)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27)
             ON CONFLICT (tenant_id, idempotency_subject, idempotency_key)
                 WHERE idempotency_key IS NOT NULL DO NOTHING
             RETURNING {WORKFLOW_RUN_COLUMNS}"
        ))
        .bind(run.id)
        .bind(self.current_tenant_id())
        .bind(run.workflow_definition_id)
        .bind(run.pack_installation_id)
        .bind(run.source_event_id)
        .bind(run.source_work_item_id)
        .bind(run.source_schedule_id)
        .bind(&run.status)
        .bind(run.primary_session_id)
        .bind(run.root_task_grant_id)
        .bind(&run.input_payload)
        .bind(&run.input_digest)
        .bind(&run.execution_strategy)
        .bind(&run.runtime_adapter)
        .bind(&run.runtime_mode)
        .bind(&run.delegation_status)
        .bind(&run.external_run_ref)
        .bind(&run.runtime_event_cursor)
        .bind(&run.runtime_envelope)
        .bind(run.started_at)
        .bind(run.completed_at)
        .bind(run.audit_trace_id)
        .bind(run.created_at)
        .bind(run.updated_at)
        .bind(key.map(|k| &k.subject))
        .bind(key.map(|k| &k.key))
        .bind(key.map(|k| &k.digest))
        .fetch_optional(executor)
        .await?
        .map(workflow_run_from_row)
        .transpose()
    }

    pub(crate) async fn workflow_run_for_session(
        &self,
        session_id: uuid::Uuid,
    ) -> Result<Option<WorkflowRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(store
                    .workflow_runs
                    .values()
                    .filter(|run| run.primary_session_id == session_id)
                    .max_by_key(|run| run.created_at)
                    .or_else(|| {
                        store
                            .workflow_step_runs
                            .values()
                            .filter(|step| step.session_id == Some(session_id))
                            .filter_map(|step| store.workflow_runs.get(&step.workflow_run_id))
                            .max_by_key(|run| run.created_at)
                    })
                    .cloned())
            }
            StoreBackend::Postgres(pool) => {
                // A primary session takes precedence even if an older assignment
                // also used it as a specialist. Both lookups are indexed.
                for predicate in [
                    "primary_session_id = $2",
                    "id IN (SELECT workflow_run_id FROM workflow_step_runs
                            WHERE tenant_id = $1 AND session_id = $2)",
                ] {
                    let row = sqlx::query(&format!(
                        "SELECT {WORKFLOW_RUN_COLUMNS} FROM workflow_runs
                         WHERE tenant_id = $1 AND {predicate} ORDER BY created_at DESC LIMIT 1"
                    ))
                    .bind(self.current_tenant_id())
                    .bind(session_id)
                    .fetch_optional(pool)
                    .await?;
                    if let Some(row) = row {
                        return workflow_run_from_row(row).map(Some);
                    }
                }
                Ok(None)
            }
        }
    }

    // The latest reporter is not stored with the run summary. If any step
    // session is hidden, the source cannot safely be inferred from the pair.
    pub(crate) async fn runs_with_hidden_steps(
        &self,
        runs: &HashSet<Uuid>,
        visible: &HashSet<Uuid>,
    ) -> Result<HashSet<Uuid>, AppError> {
        if runs.is_empty() {
            return Ok(HashSet::new());
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(store
                    .workflow_step_runs
                    .values()
                    .filter(|s| {
                        runs.contains(&s.workflow_run_id)
                            && s.session_id.is_some_and(|id| !visible.contains(&id))
                    })
                    .map(|s| s.workflow_run_id)
                    .collect())
            }
            StoreBackend::Postgres(pool) => Ok(sqlx::query_scalar(
                "SELECT DISTINCT workflow_run_id FROM workflow_step_runs
                 WHERE tenant_id=$1 AND workflow_run_id=ANY($2) AND session_id<>ALL($3)",
            )
            .bind(self.current_tenant_id())
            .bind(runs.iter().copied().collect::<Vec<_>>())
            .bind(visible.iter().copied().collect::<Vec<_>>())
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect()),
        }
    }

    // Workflow lists and scheduler sweeps never enumerate direct conversations.
    pub(crate) async fn list_workflow_runs(&self) -> Result<Vec<WorkflowRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut runs: Vec<_> = inner
                    .read()
                    .await
                    .workflow_runs
                    .values()
                    .filter(|run| run.workflow_definition_id.is_some())
                    .cloned()
                    .collect();
                runs.sort_by_key(|run| run.created_at);
                runs.reverse();
                Ok(runs)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, workflow_definition_id, pack_installation_id, source_event_id, source_work_item_id, source_schedule_id, status, primary_session_id, root_task_grant_id, input_payload, input_digest, execution_strategy, runtime_adapter, runtime_mode, delegation_status, external_run_ref, runtime_event_cursor, runtime_envelope, started_at, completed_at, audit_trace_id, created_at, updated_at
                     FROM workflow_runs
                     WHERE tenant_id = $1 AND workflow_definition_id IS NOT NULL
                     ORDER BY created_at DESC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(workflow_run_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_workflow_run(&self, id: uuid::Uuid) -> Result<WorkflowRun, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .workflow_runs
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("workflow run not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, workflow_definition_id, pack_installation_id, source_event_id, source_work_item_id, source_schedule_id, status, primary_session_id, root_task_grant_id, input_payload, input_digest, execution_strategy, runtime_adapter, runtime_mode, delegation_status, external_run_ref, runtime_event_cursor, runtime_envelope, started_at, completed_at, audit_trace_id, created_at, updated_at
                     FROM workflow_runs
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                workflow_run_from_row(row)
            }
        }
    }

    pub(crate) async fn update_workflow_run_root_task_grant(
        &self,
        id: uuid::Uuid,
        root_task_grant_id: uuid::Uuid,
    ) -> Result<WorkflowRun, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                run.root_task_grant_id = Some(root_task_grant_id);
                run.updated_at = chrono::Utc::now();
                Ok(run.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE workflow_runs
                     SET root_task_grant_id = $3, updated_at = now()
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING id, workflow_definition_id, pack_installation_id, source_event_id, source_work_item_id, source_schedule_id, status, primary_session_id, root_task_grant_id, input_payload, input_digest, execution_strategy, runtime_adapter, runtime_mode, delegation_status, external_run_ref, runtime_event_cursor, runtime_envelope, started_at, completed_at, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(root_task_grant_id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                workflow_run_from_row(row)
            }
        }
    }

    pub(crate) async fn update_workflow_run_status(
        &self,
        id: uuid::Uuid,
        status: String,
        started_at: Option<chrono::DateTime<chrono::Utc>>,
        completed_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<WorkflowRun, AppError> {
        match self
            .try_update_workflow_run_status(id, status, started_at, completed_at)
            .await?
        {
            Some(updated) => Ok(updated),
            None => self.get_workflow_run(id).await,
        }
    }

    // Only the writer that changed the status should publish its consequences.
    pub(crate) async fn try_update_workflow_run_status(
        &self,
        id: Uuid,
        status: String,
        started_at: Option<DateTime<Utc>>,
        completed_at: Option<DateTime<Utc>>,
    ) -> Result<Option<WorkflowRun>, AppError> {
        self.set_workflow_run_status(id, status, started_at, completed_at, false, None)
            .await
    }

    // Only one initializer or timeout can finish the run. A late start must
    // never overwrite a failure, and a late retry must not fail a running workflow.
    pub(crate) async fn finish_workflow_initialization(
        &self,
        run: &WorkflowRun,
        outcome: Result<&str, &str>,
    ) -> Result<Option<WorkflowRun>, AppError> {
        // Persist the failure audit with the status. A retry can resume
        // cleanup without guessing the original error or writing another audit.
        let (status, audit) = match outcome {
            Ok(status) => (status, None),
            Err(reason) => (
                "failed",
                Some(crate::new_audit_log(
                    Some(run.primary_session_id),
                    "system",
                    Some(run.id),
                    "workflow_run.initialization_failed",
                    "workflow_run",
                    Some(run.id),
                    json!({"workflow_definition_id":run.workflow_definition_id,
                    "primary_session_id":run.primary_session_id,"error":reason}),
                )),
            ),
        };
        let completed_at = audit.is_some().then(Utc::now);
        self.set_workflow_run_status(run.id, status.to_owned(), None, completed_at, true, audit)
            .await
    }

    async fn set_workflow_run_status(
        &self,
        id: Uuid,
        status: String,
        started_at: Option<DateTime<Utc>>,
        completed_at: Option<DateTime<Utc>>,
        only_initializing: bool,
        audit: Option<crate::AuditLog>,
    ) -> Result<Option<WorkflowRun>, AppError> {
        let updated = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if only_initializing && run.status != "initializing" {
                    return Ok(None);
                }
                if run.status == status || matches!(run.status.as_str(), "cancelled" | "canceled") {
                    return Ok(None);
                }
                run.status = status;
                run.started_at = started_at;
                run.completed_at = completed_at;
                run.updated_at = chrono::Utc::now();
                let saved = run.clone();
                if crate::workflow_step_status_terminal(&saved.status) {
                    crate::store_turn_interrupts::capture(
                        self.current_tenant_id(),
                        &mut store,
                        &saved,
                    );
                }
                if let Some(audit) = audit {
                    store.audit_logs.insert(audit.id, audit);
                }
                Ok(Some(saved))
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE workflow_runs
                     SET status = $3, started_at = $4, completed_at = $5, updated_at = now()
                     WHERE tenant_id = $1 AND id = $2 AND (NOT $6 OR status = 'initializing')
                       AND status <> $3 AND status NOT IN ('cancelled', 'canceled')
                     RETURNING {WORKFLOW_RUN_COLUMNS}"
                );
                let query = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(id)
                    .bind(&status)
                    .bind(started_at)
                    .bind(completed_at)
                    .bind(only_initializing);
                let row = if let Some(audit) = audit {
                    let mut tx = pool.begin().await?;
                    let row = query.fetch_optional(&mut *tx).await?;
                    if row.is_some() {
                        crate::store_workflow_pack_lifecycle::insert_audit_log_tx(
                            &mut tx,
                            self.current_tenant_id(),
                            &audit,
                        )
                        .await?;
                    }
                    tx.commit().await?;
                    row
                } else {
                    query.fetch_optional(pool).await?
                };
                row.map(workflow_run_from_row).transpose()
            }
        }?;
        if let Some(run) = &updated
            && crate::workflow_step_status_terminal(&run.status)
        {
            self.reconcile_stopped_turns(run).await?;
        }
        Ok(updated)
    }

    pub(crate) async fn update_workflow_run_delegation_state(
        &self,
        id: uuid::Uuid,
        delegation_status: Option<String>,
        external_run_ref: Option<String>,
        runtime_event_cursor: Option<String>,
    ) -> Result<WorkflowRun, AppError> {
        let now = chrono::Utc::now();
        let stopping = matches!(
            delegation_status.as_deref(),
            Some("cancel_requested" | "cancelled" | "canceled" | "outcome_unknown")
        );
        let updated = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                let was_stopped = run.stops_steps();
                if let Some(next_status) = delegation_status {
                    // A late report from a sibling must never reopen a stopped run.
                    let finish_cancel = next_status == "cancelled"
                        && run.delegation_status.as_deref() != Some("outcome_unknown")
                        && (matches!(run.status.as_str(), "cancelled" | "canceled")
                            || run.delegation_status.as_deref() == Some("cancel_requested"));
                    if !run.stops_steps() || finish_cancel {
                        run.delegation_status = Some(next_status);
                    }
                }
                if let Some(external_ref) = external_run_ref {
                    run.external_run_ref = Some(external_ref);
                }
                if let Some(cursor) = runtime_event_cursor {
                    run.runtime_event_cursor = Some(cursor);
                }
                run.updated_at = now;
                let updated = run.clone();
                if !was_stopped && updated.stops_steps() {
                    crate::store_turn_interrupts::capture(
                        self.current_tenant_id(),
                        &mut store,
                        &updated,
                    );
                }
                updated
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE workflow_runs
                     SET delegation_status = CASE
                             WHEN $3::text IS NULL OR delegation_status='outcome_unknown' THEN delegation_status
                             WHEN $3 = 'cancelled' AND (status IN ('cancelled', 'canceled') OR delegation_status = 'cancel_requested') THEN $3
                             WHEN status NOT IN ('queued', 'running', 'requires_action')
                               OR delegation_status IN ('cancel_requested', 'cancelled', 'canceled', 'outcome_unknown') THEN delegation_status
                             ELSE $3::text
                         END,
                         external_run_ref = COALESCE($4, external_run_ref),
                         runtime_event_cursor = COALESCE($5, runtime_event_cursor),
                         updated_at = $6
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {WORKFLOW_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(id)
                    .bind(&delegation_status)
                    .bind(&external_run_ref)
                    .bind(&runtime_event_cursor)
                    .bind(now)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                workflow_run_from_row(row)?
            }
        };
        if stopping && updated.stops_steps() {
            self.reconcile_stopped_turns(&updated).await?;
        }
        Ok(updated)
    }

    pub(crate) async fn request_workflow_run_cancellation(
        &self,
        id: uuid::Uuid,
    ) -> Result<(WorkflowRun, bool, bool), AppError> {
        let now = chrono::Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = &mut *inner.write().await;
                let run = store
                    .workflow_runs
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                // Between polls or after a decision, a delegated step still owns
                // the session. Only a live lease lets a worker finish cancellation.
                let mut has_active_running_step = false;
                let mut delegated_lease = None;
                for step in store.workflow_step_runs.values().filter(|step| {
                    step.workflow_run_id == id
                        && (matches!(step.status.as_str(), "running" | "waiting_approval")
                            || (step.status == "queued"
                                && step.step_type == "delegated_runtime"
                                && step.resume_after_event_seq.is_some()))
                }) {
                    let leased = step.lease_expires_at.is_some_and(|expiry| expiry > now);
                    has_active_running_step |= leased;
                    if step.step_type == "delegated_runtime" {
                        *delegated_lease.get_or_insert(false) |= leased;
                    }
                }
                if matches!(run.status.as_str(), "cancelled" | "canceled") {
                    return Ok((run.clone(), false, has_active_running_step));
                }
                if matches!(run.status.as_str(), "completed" | "failed" | "skipped") {
                    return Err(AppError::bad_request(
                        "terminal workflow run cannot be cancelled",
                    ));
                }
                run.status = "cancelled".to_string();
                run.completed_at = Some(now);
                if run.execution_strategy == "delegated_runtime" {
                    delegated_lease = Some(has_active_running_step);
                }
                if let Some(leased) = delegated_lease
                    && run.delegation_status.as_deref() != Some("outcome_unknown")
                {
                    run.delegation_status = Some(if leased {
                        "cancel_requested".to_string()
                    } else {
                        "cancelled".to_string()
                    });
                }
                run.updated_at = now;
                let updated_run = run.clone();
                crate::store_turn_interrupts::capture(
                    self.current_tenant_id(),
                    store,
                    &updated_run,
                );
                for step in store.workflow_step_runs.values_mut() {
                    if step.workflow_run_id == id
                        && (matches!(
                            step.status.as_str(),
                            "queued" | "scheduled" | "requires_action"
                        ) || (matches!(step.status.as_str(), "running" | "waiting_approval")
                            && step
                                .lease_expires_at
                                .is_none_or(|expires_at| expires_at <= now)))
                    {
                        step.status = "cancelled".to_string();
                        step.claimed_by_worker = None;
                        step.claim_owner_version = 0;
                        step.lease_expires_at = None;
                        step.completed_at = Some(now);
                        step.updated_at = now;
                    }
                }
                Ok((updated_run, true, has_active_running_step))
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {WORKFLOW_RUN_COLUMNS}
                     FROM workflow_runs
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                let current = workflow_run_from_row(row)?;
                let (has_active_running_step, mut delegated_lease): (bool, Option<bool>) =
                    sqlx::query_as(
                        "SELECT COALESCE(bool_or(lease_expires_at > $3), false),
                                bool_or(COALESCE(lease_expires_at > $3, false))
                                    FILTER (WHERE step_type = 'delegated_runtime')
                         FROM workflow_step_runs
                         WHERE tenant_id = $1
                           AND workflow_run_id = $2
                           AND (status IN ('running', 'waiting_approval')
                                OR (status = 'queued' AND step_type = 'delegated_runtime' AND resume_after_event_seq IS NOT NULL))",
                    )
                    .bind(tenant_id)
                    .bind(id)
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await?;
                if matches!(current.status.as_str(), "cancelled" | "canceled") {
                    tx.commit().await?;
                    return Ok((current, false, has_active_running_step));
                }
                if matches!(current.status.as_str(), "completed" | "failed" | "skipped") {
                    return Err(AppError::bad_request(
                        "terminal workflow run cannot be cancelled",
                    ));
                }
                if current.execution_strategy == "delegated_runtime" {
                    delegated_lease = Some(has_active_running_step);
                }
                let next_delegation_status = if let Some(leased) = delegated_lease
                    && current.delegation_status.as_deref() != Some("outcome_unknown")
                {
                    Some(if leased {
                        "cancel_requested".to_string()
                    } else {
                        "cancelled".to_string()
                    })
                } else {
                    current.delegation_status.clone()
                };
                let update_sql = format!(
                    "UPDATE workflow_runs
                     SET status = 'cancelled',
                         delegation_status = $3,
                         completed_at = $4,
                         updated_at = $4
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {WORKFLOW_RUN_COLUMNS}"
                );
                let updated_row = sqlx::query(&update_sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&next_delegation_status)
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await?;
                #[cfg(test)]
                pause_workflow_write(&mut tx).await;
                sqlx::query(
                    "UPDATE workflow_step_runs
                     SET status = 'cancelled',
                         claimed_by_worker = NULL,
                         claim_owner_version = 0,
                         lease_expires_at = NULL,
                         completed_at = $3,
                         updated_at = $3
                     WHERE tenant_id = $1
                       AND workflow_run_id = $2
                       AND (status IN ('queued', 'scheduled', 'requires_action')
                         OR (status IN ('running', 'waiting_approval') AND (lease_expires_at IS NULL OR lease_expires_at <= $3)))",
                )
                .bind(tenant_id)
                .bind(id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                let updated_run = workflow_run_from_row(updated_row)?;
                tx.commit().await?;
                Ok((updated_run, true, has_active_running_step))
            }
        }
    }

    pub(crate) async fn update_workflow_step_delegation_state(
        &self,
        step_id: uuid::Uuid,
        worker_id: &str,
        active_attempt_id: Option<uuid::Uuid>,
        external_run_ref: Option<String>,
        runtime_event_cursor: Option<String>,
        resume_after_event_seq: Option<i64>,
    ) -> Result<WorkflowStepRun, AppError> {
        // A progress update cannot rebind a later attempt on the same worker.
        let progress = external_run_ref.is_some()
            || runtime_event_cursor.is_some()
            || resume_after_event_seq.is_some();
        let now = chrono::Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if progress
                    && store
                        .workflow_step_runs
                        .get(&step_id)
                        .and_then(|step| store.workflow_runs.get(&step.workflow_run_id))
                        .is_some_and(WorkflowRun::stops_steps)
                {
                    return Err(AppError::conflict("workflow run stopped before progress"));
                }
                let step = store
                    .workflow_step_runs
                    .get_mut(&step_id)
                    .filter(|step| {
                        matches!(step.status.as_str(), "running" | "waiting_approval")
                            && (!progress
                                || step.active_attempt_id.is_none()
                                || (step.active_attempt_id == active_attempt_id
                                    && step.lease_expires_at.is_some_and(|lease| lease > now)))
                            && step.claimed_by_worker.as_deref() == Some(worker_id)
                            && step.claim_owner_version == crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                    })
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                if let Some(attempt_id) = active_attempt_id {
                    step.active_attempt_id = Some(attempt_id);
                }
                if let Some(external_ref) = external_run_ref {
                    step.external_run_ref = Some(external_ref);
                }
                if let Some(cursor) = runtime_event_cursor {
                    step.runtime_event_cursor = Some(cursor);
                }
                if let Some(seq) = resume_after_event_seq {
                    step.resume_after_event_seq = Some(seq);
                }
                step.updated_at = now;
                Ok(step.clone())
            }
            StoreBackend::Postgres(pool) => {
                // Cancellation locks the run FOR UPDATE before capturing remote
                // turns. Publish before that snapshot, or refuse late publication.
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET active_attempt_id = COALESCE($4, active_attempt_id),
                         external_run_ref = COALESCE($5, external_run_ref),
                         runtime_event_cursor = COALESCE($6, runtime_event_cursor),
                         resume_after_event_seq = COALESCE($7, resume_after_event_seq),
                         updated_at = $8
                     WHERE tenant_id = $1 AND id = $2
                       AND status IN ('running', 'waiting_approval')
                       AND claimed_by_worker = $3
                       AND claim_owner_version = $9
                       AND (NOT $10 OR EXISTS (
                           SELECT 1 FROM workflow_runs AS r
                           WHERE r.tenant_id = $1 AND r.id = workflow_step_runs.workflow_run_id
                             AND r.status IN ('queued','running','requires_action')
                             AND COALESCE(r.delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')
                           FOR SHARE
                       ))
                       AND (NOT $10 OR active_attempt_id IS NULL OR (active_attempt_id = $4 AND lease_expires_at > now()))
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(step_id)
                    .bind(worker_id)
                    .bind(active_attempt_id)
                    .bind(&external_run_ref)
                    .bind(&runtime_event_cursor)
                    .bind(resume_after_event_seq)
                    .bind(now)
                    .bind(crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                    .bind(progress)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                workflow_step_run_from_row(row)
            }
        }
    }

    pub(crate) async fn mark_delegated_step_waiting_approval_from_bridge(
        &self,
        step_id: uuid::Uuid,
        attempt_id: uuid::Uuid,
        resume_after_event_seq: i64,
        approval_id: uuid::Uuid,
        tool_call_id: Option<uuid::Uuid>,
    ) -> Result<WorkflowStepRun, AppError> {
        #[cfg(test)]
        crate::delegated_write_completed("before_approval_link").await;
        let now = chrono::Utc::now();
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let step = store
                    .workflow_step_runs
                    .get_mut(&step_id)
                    .filter(|step| {
                        matches!(step.status.as_str(), "running" | "waiting_approval")
                            && step.active_attempt_id == Some(attempt_id)
                    })
                    .ok_or_else(|| {
                        AppError::forbidden(
                            "delegated step is no longer active for this bridge attempt",
                        )
                    })?;
                step.status = "waiting_approval".to_string();
                step.resume_after_event_seq = Some(
                    step.resume_after_event_seq
                        .map_or(resume_after_event_seq, |prev| {
                            prev.min(resume_after_event_seq)
                        }),
                );
                if !step.approval_ids.contains(&approval_id) {
                    step.approval_ids.push(approval_id);
                }
                if let Some(tcid) = tool_call_id
                    && !step.tool_call_ids.contains(&tcid)
                {
                    step.tool_call_ids.push(tcid);
                }
                step.updated_at = now;
                let workflow_run_id = step.workflow_run_id;
                let updated_step = step.clone();
                if let Some(run) = store.workflow_runs.get_mut(&workflow_run_id)
                    && !run.stops_steps()
                {
                    run.delegation_status = Some("waiting_approval".to_string());
                    run.updated_at = now;
                }
                Ok(updated_step)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                // Match parking and cancellation. Lock only the run in this
                // read, then recheck the attempt under the step lock.
                let inactive = || {
                    AppError::forbidden(
                        "delegated step is no longer active for this bridge attempt",
                    )
                };
                let run_id: Uuid = sqlx::query_scalar(
                    "SELECT r.id FROM workflow_runs r
                     JOIN workflow_step_runs s ON s.tenant_id = r.tenant_id AND s.workflow_run_id = r.id
                     WHERE s.tenant_id = $1 AND s.id = $2 AND s.active_attempt_id = $3
                     FOR NO KEY UPDATE OF r",
                )
                .bind(tenant_id)
                .bind(step_id)
                .bind(attempt_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(inactive)?;
                let select_sql = format!(
                    "SELECT {WORKFLOW_STEP_RUN_COLUMNS}
                     FROM workflow_step_runs
                     WHERE tenant_id = $1 AND id = $2
                       AND status IN ('running', 'waiting_approval')
                       AND active_attempt_id = $3
                       AND workflow_run_id = $4
                     FOR UPDATE"
                );
                let row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(step_id)
                    .bind(attempt_id)
                    .bind(run_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(inactive)?;
                let mut step = workflow_step_run_from_row(row)?;
                step.status = "waiting_approval".to_string();
                step.resume_after_event_seq = Some(
                    step.resume_after_event_seq
                        .map_or(resume_after_event_seq, |prev| {
                            prev.min(resume_after_event_seq)
                        }),
                );
                if !step.approval_ids.contains(&approval_id) {
                    step.approval_ids.push(approval_id);
                }
                if let Some(tcid) = tool_call_id
                    && !step.tool_call_ids.contains(&tcid)
                {
                    step.tool_call_ids.push(tcid);
                }
                let update_sql = format!(
                    "UPDATE workflow_step_runs
                     SET status = 'waiting_approval',
                         resume_after_event_seq = $3,
                         approval_ids = $4,
                         tool_call_ids = $5,
                         updated_at = $6
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let updated_row = sqlx::query(&update_sql)
                    .bind(tenant_id)
                    .bind(step_id)
                    .bind(step.resume_after_event_seq)
                    .bind(serde_json::to_value(&step.approval_ids)?)
                    .bind(serde_json::to_value(&step.tool_call_ids)?)
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await?;
                let updated_step = workflow_step_run_from_row(updated_row)?;
                sqlx::query(
                    "UPDATE workflow_runs
                     SET delegation_status = 'waiting_approval', updated_at = $3
                     WHERE tenant_id = $1 AND id = $2
                       AND status IN ('queued', 'running', 'requires_action')
                       AND COALESCE(delegation_status, '') NOT IN ('cancel_requested', 'cancelled', 'canceled', 'outcome_unknown')",
                )
                .bind(tenant_id)
                .bind(updated_step.workflow_run_id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(updated_step)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn park_workflow_step_for_approval(
        &self,
        step_id: uuid::Uuid,
        worker_id: &str,
        attempt_id: uuid::Uuid,
        resume_after_event_seq: i64,
        external_run_ref: Option<String>,
        runtime_event_cursor: Option<String>,
        output_payload: serde_json::Value,
    ) -> Result<WorkflowStepRun, AppError> {
        let now = chrono::Utc::now();
        let tenant_id = self.current_tenant_id();
        let park = |step: &mut WorkflowStepRun, run_status: &str| {
            step.status = "waiting_approval".to_string();
            step.lease_expires_at = None;
            step.output_payload = output_payload;
            respect_run_cancellation(step, run_status, now);
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = &mut *inner.write().await;
                let step = store
                    .workflow_step_runs
                    .get_mut(&step_id)
                    .filter(|step| {
                        matches!(step.status.as_str(), "running" | "waiting_approval")
                            && step.active_attempt_id.is_none_or(|id| {
                                id == attempt_id
                                    && step.lease_expires_at.is_some_and(|lease| lease > now)
                            })
                            && step.claimed_by_worker.as_deref() == Some(worker_id)
                            && step.claim_owner_version == crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                    })
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                let run = store
                    .workflow_runs
                    .get_mut(&step.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                park(step, &run.status);
                step.claimed_by_worker = None;
                step.claim_owner_version = 0;
                step.active_attempt_id = Some(attempt_id);
                step.external_run_ref = external_run_ref.or_else(|| step.external_run_ref.clone());
                step.runtime_event_cursor =
                    runtime_event_cursor.or_else(|| step.runtime_event_cursor.clone());
                step.resume_after_event_seq = Some(
                    step.resume_after_event_seq
                        .map_or(resume_after_event_seq, |prev| {
                            prev.min(resume_after_event_seq)
                        }),
                );
                step.updated_at = now;
                if !run.stops_steps() {
                    run.delegation_status = Some("waiting_approval".to_string());
                    if let Some(ref ext) = step.external_run_ref {
                        run.external_run_ref = Some(ext.clone());
                    }
                    if let Some(ref cur) = step.runtime_event_cursor {
                        run.runtime_event_cursor = Some(cur.clone());
                    }
                    run.updated_at = now;
                }
                Ok(step.clone())
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                // Parking also changes the run. Take its write lock before
                // the step so no lock upgrade is needed after releasing the claim.
                let row = sqlx::query(
                    "SELECT s.*, r.status AS run_status FROM workflow_step_runs s
                     JOIN workflow_runs r ON r.tenant_id = s.tenant_id AND r.id = s.workflow_run_id
                     WHERE s.tenant_id = $1 AND s.id = $2 FOR NO KEY UPDATE OF r",
                )
                .bind(tenant_id)
                .bind(step_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                let run_status: String = row.try_get("run_status")?;
                let mut step = workflow_step_run_from_row(row)?;
                park(&mut step, &run_status);
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET status = $11,
                         completed_at = $12,
                         claimed_by_worker = NULL,
                         claim_owner_version = 0,
                         lease_expires_at = NULL,
                         active_attempt_id = $4,
                         external_run_ref = COALESCE($5, external_run_ref),
                         runtime_event_cursor = COALESCE($6, runtime_event_cursor),
                         resume_after_event_seq = LEAST(COALESCE(resume_after_event_seq, $7), $7),
                         output_payload = $8,
                         updated_at = $9
                     WHERE tenant_id = $1 AND id = $2 AND workflow_run_id = $13
                       AND status IN ('running', 'waiting_approval')
                       AND claimed_by_worker = $3
                       AND claim_owner_version = $10
                       AND (active_attempt_id IS NULL OR (active_attempt_id = $4 AND lease_expires_at > now()))
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(step_id)
                    .bind(worker_id)
                    .bind(attempt_id)
                    .bind(&external_run_ref)
                    .bind(&runtime_event_cursor)
                    .bind(resume_after_event_seq)
                    .bind(step.output_payload)
                    .bind(now)
                    .bind(crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                    .bind(step.status)
                    .bind(step.completed_at)
                    .bind(step.workflow_run_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                let updated_step = workflow_step_run_from_row(row)?;
                sqlx::query(
                    "UPDATE workflow_runs
                     SET delegation_status = 'waiting_approval',
                         external_run_ref = COALESCE($3, external_run_ref),
                         runtime_event_cursor = COALESCE($4, runtime_event_cursor),
                         updated_at = $5
                     WHERE tenant_id = $1 AND id = $2
                       AND status IN ('queued', 'running', 'requires_action')
                       AND COALESCE(delegation_status, '') NOT IN ('cancel_requested', 'cancelled', 'canceled', 'outcome_unknown')",
                )
                .bind(tenant_id)
                .bind(updated_step.workflow_run_id)
                .bind(&updated_step.external_run_ref)
                .bind(&updated_step.runtime_event_cursor)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(updated_step)
            }
        }
    }

    // Both links identify the owner even if a sibling shares the session
    // or is re-armed as the execution settles.
    pub(crate) async fn delegated_runs_for_execution(
        &self,
        job: &crate::execution_queue::ExecutionJob,
    ) -> Result<HashSet<Uuid>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(store
                    .workflow_step_runs
                    .values()
                    .filter_map(|step| {
                        let run = store.workflow_runs.get(&step.workflow_run_id)?;
                        ((run.execution_strategy == "delegated_runtime"
                            || step.step_type == "delegated_runtime")
                            && step.session_id.unwrap_or(run.primary_session_id) == job.session_id
                            && matches!(
                                step.status.as_str(),
                                "running" | "waiting_approval" | "queued" | "requires_action"
                            )
                            && step.approval_ids.contains(&job.approval_id)
                            && step.tool_call_ids.contains(&job.tool_call_id))
                        .then_some(run.id)
                    })
                    .collect())
            }
            StoreBackend::Postgres(pool) => Ok(sqlx::query_scalar(
                "SELECT * FROM delegated_runs_for_execution($1,$2,$3,$4)",
            )
            .bind(self.current_tenant_id())
            .bind(job.session_id)
            .bind(job.approval_id)
            .bind(job.tool_call_id)
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect()),
        }
    }

    // Legacy interactions have no step tag. Count historical owners too:
    // completing one sibling must not give another access to its inputs.
    pub(crate) async fn sole_delegated_step_for_session(
        &self,
        session: Uuid,
        step: Uuid,
    ) -> Result<bool, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut owners = store.workflow_step_runs.values().filter_map(|s| {
                    let run = store.workflow_runs.get(&s.workflow_run_id)?;
                    let delegated = run.execution_strategy == "delegated_runtime"
                        || s.step_type == "delegated_runtime";
                    (delegated && s.session_id.unwrap_or(run.primary_session_id) == session)
                        .then_some(s.id)
                });
                Ok(owners.next() == Some(step) && owners.next().is_none())
            }
            StoreBackend::Postgres(pool) => Ok(sqlx::query_scalar(
                "SELECT count(*)=1 AND bool_and(s.id=$3)
                 FROM workflow_step_runs s JOIN workflow_runs r
                   ON r.tenant_id=s.tenant_id AND r.id=s.workflow_run_id
                 WHERE s.tenant_id=$1 AND COALESCE(s.session_id,r.primary_session_id)=$2
                   AND (r.execution_strategy='delegated_runtime' OR s.step_type='delegated_runtime')"
            ).bind(self.current_tenant_id()).bind(session).bind(step).fetch_one(pool).await?),
        }
    }

    pub(crate) async fn delegated_runtime_step_for_session(
        &self,
        session_id: uuid::Uuid,
    ) -> Result<Option<(WorkflowRun, WorkflowStepRun)>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(memory_delegated_step_for_session(&store, session_id)?
                    .map(|(run, step)| (run.clone(), step.clone())))
            }
            StoreBackend::Postgres(pool) => {
                let step_sql = format!("SELECT step.* {DELEGATED_SESSION_OWNERS} LIMIT 2");
                let mut rows = sqlx::query(&step_sql)
                    .bind(tenant_id)
                    .bind(session_id)
                    .fetch_all(pool)
                    .await?;
                if rows.len() > 1 {
                    return Err(AppError::conflict("ambiguous delegated session ownership"));
                }
                let Some(step_row) = rows.pop() else {
                    return Ok(None);
                };
                let step = workflow_step_run_from_row(step_row)?;
                let run = self.get_workflow_run(step.workflow_run_id).await?;
                Ok(Some((run, step)))
            }
        }
    }

    pub(crate) async fn rearm_delegated_step_after_resolution(
        &self,
        session_id: uuid::Uuid,
    ) -> Result<Option<WorkflowStepRun>, AppError> {
        let Some((run, step)) = self.delegated_runtime_step_for_session(session_id).await? else {
            return Ok(None);
        };
        if step.status != "waiting_approval"
            || step.claimed_by_worker.is_some()
            || step.claim_owner_version != 0
        {
            return Ok(None);
        }
        if run.stops_steps() {
            if run.delegation_status.as_deref() == Some("outcome_unknown") {
                self.reconcile_stopped_turns(&run).await?;
            }
            return Ok(None);
        }

        let execution_jobs = self.execution_queue.list_for_session(session_id).await?;
        if execution_jobs.iter().any(|job| {
            job.status == crate::ExecutionJobStatus::OutcomeUnknown
                && step.approval_ids.contains(&job.approval_id)
                && step.tool_call_ids.contains(&job.tool_call_id)
        }) {
            self.update_workflow_run_delegation_state(
                run.id,
                Some("outcome_unknown".to_string()),
                None,
                None,
            )
            .await?;
            return Ok(None);
        }
        if execution_jobs.iter().any(|job| {
            matches!(
                job.status,
                crate::ExecutionJobStatus::Queued
                    | crate::ExecutionJobStatus::Running
                    | crate::ExecutionJobStatus::Executing
                    | crate::ExecutionJobStatus::Finalizing
                    | crate::ExecutionJobStatus::CancelRequested
            )
        }) {
            return Ok(None);
        }

        let approvals = self.list_approvals().await?;
        if approvals
            .iter()
            .any(|approval| approval.session_id == session_id && approval.status == "pending")
        {
            return Ok(None);
        }
        let tool_calls = self.list_tool_calls(Some(session_id)).await?;
        if tool_calls.iter().any(|call| {
            matches!(
                call.status.as_str(),
                "waiting_approval" | "queued" | "running"
            )
        }) {
            return Ok(None);
        }

        let now = chrono::Utc::now();
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if store
                    .sessions
                    .get(&session_id)
                    .is_none_or(|session| session.status.is_terminal())
                {
                    return Ok(None);
                }
                if store
                    .workflow_runs
                    .get(&run.id)
                    .is_none_or(WorkflowRun::stops_steps)
                {
                    return Ok(None);
                }
                let Some(stored_step) = store.workflow_step_runs.get_mut(&step.id) else {
                    return Ok(None);
                };
                if stored_step.status != "waiting_approval"
                    || stored_step.claimed_by_worker.is_some()
                    || stored_step.claim_owner_version != 0
                {
                    return Ok(None);
                }
                stored_step.status = "queued".to_string();
                stored_step.resume_after_event_seq.get_or_insert(0);
                stored_step.claimed_by_worker = None;
                stored_step.claim_owner_version = 0;
                stored_step.lease_expires_at = None;
                stored_step.updated_at = now;
                let rearmed = stored_step.clone();
                if let Some(stored_run) = store.workflow_runs.get_mut(&run.id)
                    && stored_run.delegation_status.as_deref() == Some("waiting_approval")
                {
                    stored_run.delegation_status = Some("resumable".to_string());
                    stored_run.updated_at = now;
                }
                drop(store);
                notify_if_workflow_step_ready(self, &rearmed).await;
                Ok(Some(rearmed))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                // Serialize the last rearm check with the session's terminal write.
                let status = sqlx::query_scalar::<_, String>(
                    "SELECT status FROM sessions WHERE tenant_id = $1 AND id = $2 FOR SHARE",
                )
                .bind(tenant_id)
                .bind(session_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("session not found"))?;
                if crate::SessionStatus::try_from(status.as_str())?.is_terminal() {
                    tx.commit().await?;
                    return Ok(None);
                }
                // Approval decisions can also requeue in the event trigger.
                // Both writers take the run before the step, like cancellation.
                if sqlx::query(
                    "SELECT 1 FROM workflow_runs WHERE tenant_id = $1 AND id = $2
                       AND status IN ('queued', 'running', 'requires_action')
                       AND COALESCE(delegation_status, '') NOT IN ('cancel_requested', 'cancelled', 'canceled', 'outcome_unknown')
                     FOR NO KEY UPDATE",
                )
                .bind(tenant_id)
                .bind(run.id)
                .fetch_optional(&mut *tx)
                .await?.is_none() {
                    return Ok(None);
                }
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET status = 'queued',
                         resume_after_event_seq = COALESCE(resume_after_event_seq, 0),
                         claimed_by_worker = NULL,
                         claim_owner_version = 0,
                         lease_expires_at = NULL,
                         updated_at = $3
                     WHERE tenant_id = $1 AND id = $2
                       AND status = 'waiting_approval'
                       AND claimed_by_worker IS NULL
                       AND claim_owner_version = 0
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(step.id)
                    .bind(now)
                    .fetch_optional(&mut *tx)
                    .await?
                else {
                    tx.commit().await?;
                    return Ok(None);
                };
                let rearmed = workflow_step_run_from_row(row)?;
                #[cfg(test)]
                pause_workflow_write(&mut tx).await;
                sqlx::query(
                    "UPDATE workflow_runs
                     SET delegation_status = 'resumable', updated_at = $3
                     WHERE tenant_id = $1 AND id = $2
                       AND delegation_status = 'waiting_approval'
                       AND status NOT IN ('completed', 'failed', 'cancelled')",
                )
                .bind(tenant_id)
                .bind(run.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                notify_if_workflow_step_ready(self, &rearmed).await;
                Ok(Some(rearmed))
            }
        }
    }

    pub(crate) async fn create_workflow_step_run(
        &self,
        step: WorkflowStepRun,
    ) -> Result<WorkflowStepRun, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get(&step.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if !crate::workflow_run_status_allows_step_creation(&run.status) {
                    return Err(AppError::forbidden("workflow run is not executable"));
                }
                if let Some(handoff_id) = step.handoff_id
                    && store
                        .workflow_step_runs
                        .values()
                        .any(|existing| existing.handoff_id == Some(handoff_id))
                {
                    return Err(AppError::conflict(
                        "workflow step already exists for this agent handoff",
                    ));
                }
                store.workflow_step_runs.insert(step.id, step.clone());
                drop(store);
                notify_if_workflow_step_ready(self, &step).await;
                Ok(step)
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let mut tx = pool.begin().await?;
                lock_step_creation(&mut tx, tenant_id, &step, None).await?;
                let step = insert_workflow_step_run(&mut *tx, tenant_id, step).await?;
                tx.commit().await?;
                notify_if_workflow_step_ready(self, &step).await;
                Ok(step)
            }
        }
    }

    pub(crate) async fn create_workflow_step_run_if_key_absent(
        &self,
        step: WorkflowStepRun,
    ) -> Result<Option<WorkflowStepRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get(&step.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if !crate::workflow_run_status_allows_step_creation(&run.status) {
                    return Err(AppError::forbidden("workflow run is not executable"));
                }
                if let Some(handoff_id) = step.handoff_id {
                    let handoff = store
                        .agent_handoff_events
                        .get(&handoff_id)
                        .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                    if handoff.status != "accepted" || handoff.completion.is_some() {
                        return Err(AppError::conflict(
                            "agent handoff is no longer accepted and cannot materialize workflow work",
                        ));
                    }
                    if store
                        .workflow_step_runs
                        .values()
                        .any(|existing| existing.handoff_id == Some(handoff_id))
                    {
                        return Err(AppError::conflict(
                            "workflow step already exists for this agent handoff",
                        ));
                    }
                }
                if store.workflow_step_runs.values().any(|existing| {
                    existing.workflow_run_id == step.workflow_run_id
                        && existing.step_key == step.step_key
                }) {
                    return Ok(None);
                }
                store.workflow_step_runs.insert(step.id, step.clone());
                drop(store);
                notify_if_workflow_step_ready(self, &step).await;
                Ok(Some(step))
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let lock_key = format!("{tenant_id}:{}:{}", step.workflow_run_id, step.step_key);
                let mut tx = pool.begin().await?;
                lock_step_creation(&mut tx, tenant_id, &step, None).await?;
                if let Some(handoff_id) = step.handoff_id {
                    let handoff_row = sqlx::query(
                        "SELECT status, completion
                         FROM agent_handoff_events
                         WHERE tenant_id = $1 AND id = $2
                         FOR UPDATE",
                    )
                    .bind(tenant_id)
                    .bind(handoff_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                    let handoff_status: String = handoff_row.try_get("status")?;
                    let handoff_completion: Option<serde_json::Value> =
                        handoff_row.try_get("completion")?;
                    if handoff_status != "accepted" || handoff_completion.is_some() {
                        return Err(AppError::conflict(
                            "agent handoff is no longer accepted and cannot materialize workflow work",
                        ));
                    }
                }
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                    .bind(lock_key)
                    .execute(&mut *tx)
                    .await?;
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                        SELECT 1
                        FROM workflow_step_runs
                        WHERE tenant_id = $1 AND workflow_run_id = $2 AND step_key = $3
                     )",
                )
                .bind(tenant_id)
                .bind(step.workflow_run_id)
                .bind(&step.step_key)
                .fetch_one(&mut *tx)
                .await?;
                if exists {
                    tx.commit().await?;
                    return Ok(None);
                }
                let step = insert_workflow_step_run(&mut *tx, tenant_id, step).await?;
                tx.commit().await?;
                notify_if_workflow_step_ready(self, &step).await;
                Ok(Some(step))
            }
        }
    }

    pub(crate) async fn create_workflow_step_run_with_task_grant(
        &self,
        mut step: WorkflowStepRun,
        grant: TaskGrant,
    ) -> Result<(WorkflowStepRun, TaskGrant), AppError> {
        crate::validate_task_grant_scope_objects(&grant)?;
        crate::validate_task_grant_budgets(&grant)?;
        if grant.status != "active" {
            return Err(AppError::bad_request(
                "workflow step task grant must be active",
            ));
        }
        if grant.workflow_run_id != step.workflow_run_id
            || grant.workflow_step_run_id != Some(step.id)
        {
            return Err(AppError::bad_request(
                "workflow step and task grant must reference each other in the same workflow run",
            ));
        }
        if step
            .task_grant_id
            .is_some_and(|task_grant_id| task_grant_id != grant.id)
        {
            return Err(AppError::bad_request(
                "workflow step task grant id does not match task grant",
            ));
        }
        if let Some(session_id) = step.session_id
            && grant.session_id != Some(session_id)
            && grant.grantee_session_id != Some(session_id)
        {
            return Err(AppError::bad_request(
                "workflow step and task grant must reference the same session",
            ));
        }
        step.task_grant_id = Some(grant.id);
        let now = Utc::now();
        let lineage_defaults = match grant.parent_grant_id {
            Some(parent_grant_id) => {
                self.policy_defaults_for_task_grant_lineage(parent_grant_id)
                    .await?
            }
            None => HashMap::new(),
        };

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get(&step.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if !crate::workflow_run_status_allows_step_creation(&run.status) {
                    return Err(AppError::forbidden("workflow run is not executable"));
                }
                if let Some(handoff_id) = step.handoff_id {
                    if let Some(id) = step.session_id
                        && store
                            .sessions
                            .get(&id)
                            .is_none_or(|s| s.status.is_terminal())
                    {
                        return Err(AppError::conflict("specialist session is terminal"));
                    }
                    let handoff = store
                        .agent_handoff_events
                        .get(&handoff_id)
                        .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                    if handoff.status != "accepted" || handoff.completion.is_some() {
                        return Err(AppError::conflict(
                            "agent handoff is no longer accepted and cannot materialize workflow work",
                        ));
                    }
                    if store
                        .workflow_step_runs
                        .values()
                        .any(|existing| existing.handoff_id == Some(handoff_id))
                    {
                        return Err(AppError::conflict(
                            "workflow step already exists for this agent handoff",
                        ));
                    }
                }
                if store.workflow_step_runs.contains_key(&step.id) {
                    return Err(AppError::bad_request("workflow step run already exists"));
                }
                if store.task_grants.contains_key(&grant.id) {
                    return Err(AppError::bad_request("task grant already exists"));
                }
                if let Some(parent_grant_id) = grant.parent_grant_id {
                    let (parent, parent_policy_defaults) =
                        ensure_memory_parent_lineage_allows_subgrant(
                            &mut store,
                            parent_grant_id,
                            now,
                            &lineage_defaults,
                        )?;
                    crate::ensure_child_task_grant_within_parent_with_defaults(
                        &parent,
                        &grant,
                        &parent_policy_defaults,
                    )?;
                }
                store.task_grants.insert(grant.id, grant.clone());
                store.workflow_step_runs.insert(step.id, step.clone());
                Ok((step, grant))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                lock_step_creation(&mut tx, self.current_tenant_id(), &step, Some(&grant)).await?;
                if let Some(handoff_id) = step.handoff_id {
                    let handoff_row = sqlx::query(
                        "SELECT status, completion
                         FROM agent_handoff_events
                         WHERE tenant_id = $1 AND id = $2
                         FOR UPDATE",
                    )
                    .bind(self.current_tenant_id())
                    .bind(handoff_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("agent handoff event not found"))?;
                    let handoff_status: String = handoff_row.try_get("status")?;
                    let handoff_completion: Option<serde_json::Value> =
                        handoff_row.try_get("completion")?;
                    if handoff_status != "accepted" || handoff_completion.is_some() {
                        return Err(AppError::conflict(
                            "agent handoff is no longer accepted and cannot materialize workflow work",
                        ));
                    }
                }
                if let Some(parent_grant_id) = grant.parent_grant_id {
                    let (parent, parent_policy_defaults) =
                        match ensure_postgres_parent_lineage_allows_subgrant(
                            &mut tx,
                            self.current_tenant_id(),
                            parent_grant_id,
                            now,
                            &lineage_defaults,
                        )
                        .await?
                        {
                            Ok(resolved) => resolved,
                            Err(message) => {
                                tx.commit().await?;
                                return Err(AppError::forbidden(message));
                            }
                        };
                    crate::ensure_child_task_grant_within_parent_with_defaults(
                        &parent,
                        &grant,
                        &parent_policy_defaults,
                    )?;
                }

                sqlx::query(
                    "INSERT INTO workflow_step_runs
                        (id, tenant_id, workflow_run_id, step_key, step_type, agent_id, agent_version_id, session_id, thread_id, handoff_id, task_grant_id, environment_id, status, input_payload, output_payload, artifact_ids, approval_ids, tool_call_ids, claimed_by_worker, claim_owner_version, lease_expires_at, context_packet_id, external_run_ref, runtime_event_cursor, resume_after_event_seq, active_attempt_id, started_at, completed_at, scheduled_at, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NULL, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30)",
                )
                .bind(step.id)
                .bind(self.current_tenant_id())
                .bind(step.workflow_run_id)
                .bind(&step.step_key)
                .bind(&step.step_type)
                .bind(step.agent_id)
                .bind(step.agent_version_id)
                .bind(step.session_id)
                .bind(step.thread_id)
                .bind(step.handoff_id)
                .bind(step.environment_id)
                .bind(&step.status)
                .bind(&step.input_payload)
                .bind(&step.output_payload)
                .bind(serde_json::to_value(&step.artifact_ids)?)
                .bind(serde_json::to_value(&step.approval_ids)?)
                .bind(serde_json::to_value(&step.tool_call_ids)?)
                .bind(&step.claimed_by_worker)
                .bind(step.claim_owner_version)
                .bind(step.lease_expires_at)
                .bind(step.context_packet_id)
                .bind(&step.external_run_ref)
                .bind(&step.runtime_event_cursor)
                .bind(step.resume_after_event_seq)
                .bind(step.active_attempt_id)
                .bind(step.started_at)
                .bind(step.completed_at)
                .bind(step.scheduled_at)
                .bind(step.created_at)
                .bind(step.updated_at)
                .execute(&mut *tx)
                .await?;

                let grant_row = sqlx::query(
                    "INSERT INTO task_grants
                        (id, tenant_id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35)
                     RETURNING id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at",
                )
                .bind(grant.id)
                .bind(self.current_tenant_id())
                .bind(grant.workflow_run_id)
                .bind(grant.workflow_step_run_id)
                .bind(grant.session_id)
                .bind(grant.parent_grant_id)
                .bind(grant.source_event_id)
                .bind(grant.source_handoff_id)
                .bind(&grant.issuer_subject)
                .bind(grant.grantee_agent_id)
                .bind(grant.grantee_session_id)
                .bind(&grant.agent_class)
                .bind(&grant.objective)
                .bind(&grant.risk_level)
                .bind(&grant.status)
                .bind(grant.expires_at)
                .bind(grant.max_turns)
                .bind(grant.max_tool_calls)
                .bind(grant.max_runtime_seconds)
                .bind(grant.max_cost_usd_micros)
                .bind(grant.turns_used)
                .bind(grant.tool_calls_used)
                .bind(grant.cost_usd_micros_used)
                .bind(&grant.semantic_scopes)
                .bind(&grant.memory_scope)
                .bind(&grant.tool_scope)
                .bind(&grant.connector_scope)
                .bind(&grant.approval_policy)
                .bind(&grant.external_effects)
                .bind(grant.context_packet_id)
                .bind(grant.policy_revision_id)
                .bind(&grant.immutable_args_hash)
                .bind(grant.audit_trace_id)
                .bind(grant.created_at)
                .bind(grant.updated_at)
                .fetch_one(&mut *tx)
                .await?;
                let grant = task_grant_from_row(grant_row)?;

                let step_sql = format!(
                    "UPDATE workflow_step_runs
                     SET task_grant_id = $3, updated_at = $4
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let step_row = sqlx::query(&step_sql)
                    .bind(self.current_tenant_id())
                    .bind(step.id)
                    .bind(grant.id)
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await?;
                let step = workflow_step_run_from_row(step_row)?;
                tx.commit().await?;
                notify_if_workflow_step_ready(self, &step).await;
                Ok((step, grant))
            }
        }
    }

    pub(crate) async fn workflow_step_for_handoff(
        &self,
        handoff_id: Uuid,
    ) -> Result<Option<WorkflowStepRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner
                .read()
                .await
                .workflow_step_runs
                .values()
                .find(|step| step.handoff_id == Some(handoff_id))
                .cloned()),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT * FROM workflow_step_runs WHERE tenant_id = $1 AND handoff_id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(handoff_id)
                .fetch_optional(pool)
                .await?;
                row.map(workflow_step_run_from_row).transpose()
            }
        }
    }

    pub(crate) async fn get_workflow_step_run(
        &self,
        id: uuid::Uuid,
    ) -> Result<WorkflowStepRun, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .workflow_step_runs
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("workflow step run not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_STEP_RUN_COLUMNS}
                     FROM workflow_step_runs
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                workflow_step_run_from_row(row)
            }
        }
    }

    pub(crate) async fn update_workflow_step_run(
        &self,
        step: WorkflowStepRun,
    ) -> Result<WorkflowStepRun, AppError> {
        self.save_workflow_step_run(step, None).await
    }

    pub(crate) async fn patch_typed_workflow_step(
        &self,
        expected: &WorkflowStepRun,
        mut step: WorkflowStepRun,
        owner: Option<&str>,
    ) -> Result<WorkflowStepRun, AppError> {
        if expected.id != step.id {
            return Err(AppError::conflict(
                "workflow step snapshot does not match the update",
            ));
        }
        if expected.status == "running"
            && expected.claimed_by_worker.is_some()
            && (expected.claimed_by_worker.as_deref() != owner
                || expected.claim_owner_version != crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION)
        {
            return Err(AppError::forbidden(
                "workflow step update requires the current claim owner",
            ));
        }
        // PostgreSQL stores microseconds. Consecutive patches must have distinct versions.
        step.updated_at = step
            .updated_at
            .max(expected.updated_at + chrono::Duration::microseconds(1));
        self.save_workflow_step_run(step, Some(expected)).await
    }

    async fn save_workflow_step_run(
        &self,
        step: WorkflowStepRun,
        expected: Option<&WorkflowStepRun>,
    ) -> Result<WorkflowStepRun, AppError> {
        let missing_or_changed = || {
            if expected.is_some() {
                AppError::conflict("workflow step changed since it was read")
            } else {
                AppError::not_found("workflow step run not found")
            }
        };
        let updated = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let current = store
                    .workflow_step_runs
                    .get(&step.id)
                    .ok_or_else(missing_or_changed)?;
                if expected.is_some_and(|old| {
                    old.updated_at != current.updated_at
                        || old.status != current.status
                        || old.claimed_by_worker != current.claimed_by_worker
                        || old.claim_owner_version != current.claim_owner_version
                        || old.lease_expires_at != current.lease_expires_at
                        || old.output_payload != current.output_payload
                        || old.artifact_ids != current.artifact_ids
                        || old.approval_ids != current.approval_ids
                        || old.tool_call_ids != current.tool_call_ids
                        || old.started_at != current.started_at
                }) {
                    return Err(missing_or_changed());
                }
                store.workflow_step_runs.insert(step.id, step.clone());
                Ok(step)
            }
            StoreBackend::Postgres(pool) => {
                let condition = if expected.is_some() {
                    "AND status = $20 AND updated_at = $21 AND claimed_by_worker IS NOT DISTINCT FROM $22
                     AND claim_owner_version = $23 AND lease_expires_at IS NOT DISTINCT FROM $24 AND output_payload = $25
                     AND artifact_ids = $26 AND approval_ids = $27 AND tool_call_ids = $28 AND started_at IS NOT DISTINCT FROM $29"
                } else {
                    ""
                };
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET status = $3, output_payload = $4, artifact_ids = $5, approval_ids = $6, tool_call_ids = $7, claimed_by_worker = $8, lease_expires_at = $9, context_packet_id = $10, started_at = $11, completed_at = $12, scheduled_at = $13, updated_at = $14, claim_owner_version = $15, external_run_ref = $16, runtime_event_cursor = $17, resume_after_event_seq = $18, active_attempt_id = $19
                     WHERE tenant_id = $1 AND id = $2 {condition}
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let mut query = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(step.id)
                    .bind(&step.status)
                    .bind(&step.output_payload)
                    .bind(serde_json::to_value(&step.artifact_ids)?)
                    .bind(serde_json::to_value(&step.approval_ids)?)
                    .bind(serde_json::to_value(&step.tool_call_ids)?)
                    .bind(&step.claimed_by_worker)
                    .bind(step.lease_expires_at)
                    .bind(step.context_packet_id)
                    .bind(step.started_at)
                    .bind(step.completed_at)
                    .bind(step.scheduled_at)
                    .bind(step.updated_at)
                    .bind(step.claim_owner_version)
                    .bind(&step.external_run_ref)
                    .bind(&step.runtime_event_cursor)
                    .bind(step.resume_after_event_seq)
                    .bind(step.active_attempt_id);
                if let Some(old) = expected {
                    query = query
                        .bind(&old.status)
                        .bind(old.updated_at)
                        .bind(&old.claimed_by_worker)
                        .bind(old.claim_owner_version)
                        .bind(old.lease_expires_at)
                        .bind(&old.output_payload)
                        .bind(serde_json::to_value(&old.artifact_ids)?)
                        .bind(serde_json::to_value(&old.approval_ids)?)
                        .bind(serde_json::to_value(&old.tool_call_ids)?)
                        .bind(old.started_at);
                }
                let row = query
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(missing_or_changed)?;
                workflow_step_run_from_row(row)
            }
        }?;
        self.finalize_workflow_step_task_grant(&updated).await?;
        notify_if_workflow_step_ready(self, &updated).await;
        Ok(updated)
    }

    pub(crate) async fn claim_workflow_step_run_if_available(
        &self,
        step: WorkflowStepRun,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<WorkflowStepRun, AppError> {
        if step.claimed_by_worker.is_none()
            || step.claim_owner_version != crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
        {
            return Err(AppError::not_found("workflow step run not found"));
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get(&step.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if run.stops_steps() {
                    return Err(AppError::forbidden("workflow run is not executable"));
                }
                let session_id = step.session_id.unwrap_or(run.primary_session_id);
                let occupied = crate::store_session_threads::memory_session_has_pending_actions(
                    &store, session_id,
                ) || store.workflow_step_runs.values().any(|other| {
                    other.id != step.id
                        && (matches!(
                            other.status.as_str(),
                            "running" | "requires_action" | "waiting_approval"
                        ) || (other.status == "queued"
                            && other.resume_after_event_seq.is_some()))
                        && other.session_id.or_else(|| {
                            store
                                .workflow_runs
                                .get(&other.workflow_run_id)
                                .map(|run| run.primary_session_id)
                        }) == Some(session_id)
                }) || store.session_loop_jobs.values().any(|job| {
                    job.session_id == session_id
                        && job.status == crate::SessionLoopJobStatus::Running
                });
                if occupied {
                    return Err(AppError::not_found(
                        "workflow step session is already in use",
                    ));
                }
                // updated_at is the revision observed before preparing the claim.
                // Only install lease fields on that revision, never an old row image.
                let current = store
                    .workflow_step_runs
                    .get_mut(&step.id)
                    .filter(|current| {
                        current.workflow_run_id == step.workflow_run_id
                            && current.session_id == step.session_id
                            && current.updated_at == step.updated_at
                            && ((current.status == "queued"
                                && current.claimed_by_worker.is_none()
                                && current.claim_owner_version == 0)
                                || (current.status == "running"
                                    && current.claim_owner_version
                                        == crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                                    && current
                                        .lease_expires_at
                                        .is_some_and(|expires_at| expires_at <= now)))
                    })
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                current.status = "running".to_owned();
                current.claimed_by_worker = step.claimed_by_worker;
                current.claim_owner_version = step.claim_owner_version;
                current.lease_expires_at = step.lease_expires_at;
                current.context_packet_id = step.context_packet_id;
                current.started_at = current.started_at.or(Some(now));
                // A generic claim may carry the previous attempt unchanged.
                // Never reactivate that attempt's bridge credentials.
                current.active_attempt_id = step
                    .active_attempt_id
                    .filter(|id| Some(*id) != current.active_attempt_id);
                current.updated_at =
                    now.max(current.updated_at + chrono::Duration::microseconds(1));
                Ok(current.clone())
            }
            StoreBackend::Postgres(pool) => {
                let session_id = match step.session_id {
                    Some(id) => id,
                    None => {
                        self.get_workflow_run(step.workflow_run_id)
                            .await?
                            .primary_session_id
                    }
                };
                let mut tx = pool.begin().await?;
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
                    .bind(self.current_tenant_id()).bind(session_id).execute(&mut *tx).await?;
                let pending: bool =
                    sqlx::query_scalar(crate::store_session_threads::SESSION_PENDING_ACTIONS_SQL)
                        .bind(self.current_tenant_id())
                        .bind(session_id)
                        .fetch_one(&mut *tx)
                        .await?;
                if pending {
                    return Err(AppError::not_found(
                        "session is waiting for a tool action or approval",
                    ));
                }
                let occupied: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM workflow_step_runs AS step JOIN workflow_runs AS run
                       ON run.tenant_id = step.tenant_id AND run.id = step.workflow_run_id
                       WHERE step.tenant_id = $1 AND step.id <> $3 AND COALESCE(step.session_id, run.primary_session_id) = $2
                         AND (step.status IN ('running', 'requires_action', 'waiting_approval')
                            OR (step.status='queued' AND step.resume_after_event_seq IS NOT NULL)))
                     OR EXISTS (SELECT 1 FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2 AND status = 'running')",
                ).bind(self.current_tenant_id()).bind(session_id).bind(step.id).fetch_one(&mut *tx).await?;
                if occupied {
                    return Err(AppError::not_found(
                        "workflow step session is already in use",
                    ));
                }
                if sqlx::query(
                    "SELECT 1 FROM workflow_runs WHERE tenant_id = $1 AND id = $2
                       AND status IN ('queued', 'running', 'requires_action')
                       AND COALESCE(delegation_status,'') NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')
                     FOR SHARE",
                ).bind(self.current_tenant_id()).bind(step.workflow_run_id)
                   .fetch_optional(&mut *tx).await?.is_none() {
                    return Err(AppError::forbidden("workflow run is not executable"));
                }
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET status='running', claimed_by_worker=$3, lease_expires_at=$4, context_packet_id=$5,
                         started_at=COALESCE(started_at,$6), updated_at=GREATEST($6,updated_at+interval '1 microsecond'),
                         claim_owner_version=$7, active_attempt_id=NULLIF($8::uuid,active_attempt_id)
                     WHERE tenant_id=$1 AND id=$2 AND updated_at=$9 AND workflow_run_id=$10
                       AND session_id IS NOT DISTINCT FROM $11
                       AND ((status = 'queued' AND claimed_by_worker IS NULL AND claim_owner_version = 0)
                         OR (status = 'running' AND claim_owner_version = 1 AND lease_expires_at <= $6))
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(step.id)
                    .bind(&step.claimed_by_worker)
                    .bind(step.lease_expires_at)
                    .bind(step.context_packet_id)
                    .bind(now)
                    .bind(step.claim_owner_version)
                    .bind(step.active_attempt_id)
                    .bind(step.updated_at)
                    .bind(step.workflow_run_id)
                    .bind(step.session_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                let step = workflow_step_run_from_row(row)?;
                tx.commit().await?;
                Ok(step)
            }
        }
    }

    /// A replacement worker may settle an expired step only while it owns a
    /// live session-loop claim for that exact session and attempt.
    pub(crate) async fn adopt_workflow_step_for_loop(
        &self,
        step_id: Uuid,
        job: &crate::SessionLoopJob,
        worker_id: &str,
    ) -> Result<WorkflowStepRun, AppError> {
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let owns_job = store.session_loop_jobs.get(&job.id).is_some_and(|current| {
                    current.status == crate::SessionLoopJobStatus::Running
                        && current.worker_id.as_deref() == Some(worker_id)
                        && current.session_id == job.session_id
                        && current.attempt_count == job.attempt_count
                        && current
                            .lease_expires_at
                            .is_some_and(|deadline| deadline > now)
                });
                let step = store
                    .workflow_step_runs
                    .get(&step_id)
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                let session_id = step.session_id.or_else(|| {
                    store
                        .workflow_runs
                        .get(&step.workflow_run_id)
                        .map(|run| run.primary_session_id)
                });
                if !owns_job
                    || session_id != Some(job.session_id)
                    || step.status != "running"
                    || step.claim_owner_version != crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                    || step.lease_expires_at.is_some_and(|deadline| deadline > now)
                {
                    return Err(AppError::not_found(
                        "workflow step claim is not recoverable",
                    ));
                }
                let step = store
                    .workflow_step_runs
                    .get_mut(&step_id)
                    .expect("checked step");
                step.claimed_by_worker = Some(worker_id.to_string());
                step.claim_owner_version = crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION;
                step.lease_expires_at =
                    Some(now + chrono::Duration::seconds(crate::WORKER_JOB_LEASE_SECONDS));
                Ok(step.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE workflow_step_runs AS step SET claimed_by_worker = $3, claim_owner_version = $4,
                         lease_expires_at = now() + interval '5 minutes'
                     WHERE step.tenant_id = $1 AND step.id = $2 AND step.status = 'running' AND step.claim_owner_version = $4
                       AND (step.lease_expires_at IS NULL OR step.lease_expires_at <= now())
                       AND EXISTS (SELECT 1 FROM session_loop_jobs AS job JOIN workflow_runs AS run
                         ON run.tenant_id = job.tenant_id AND run.id = step.workflow_run_id
                         WHERE job.tenant_id = step.tenant_id AND job.id = $5 AND job.worker_id = $3
                           AND job.status = 'running' AND job.attempt_count = $6 AND job.lease_expires_at > now()
                           AND job.session_id = COALESCE(step.session_id, run.primary_session_id))
                     RETURNING step.*",
                ).bind(self.current_tenant_id()).bind(step_id).bind(worker_id).bind(crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                    .bind(job.id).bind(job.attempt_count).fetch_optional(pool).await?
                    .ok_or_else(|| AppError::not_found("workflow step claim is not recoverable"))?;
                workflow_step_run_from_row(row)
            }
        }
    }

    pub(crate) async fn update_claimed_workflow_step_run(
        &self,
        step: WorkflowStepRun,
        worker_id: &str,
    ) -> Result<WorkflowStepRun, AppError> {
        self.update_workflow_step_for_claim(step, worker_id, None)
            .await
    }

    // A person can continue a blocked step under an ordinary job's claim.
    // Its old attempt ID is still evidence, never authority for a late adapter.
    pub(crate) async fn update_workflow_step_for_claim(
        &self,
        mut step: WorkflowStepRun,
        worker_id: &str,
        session_job: Option<&crate::SessionLoopJob>,
    ) -> Result<WorkflowStepRun, AppError> {
        let delegated = step.active_attempt_id.is_some() && session_job.is_none();
        let continuation = session_job.filter(|_| step.active_attempt_id.is_some());
        if step.claimed_by_worker.as_deref() != Some(worker_id)
            || step.claim_owner_version != crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
        {
            return Err(AppError::not_found("workflow step run not found"));
        }
        if delegated
            && matches!(
                step.status.as_str(),
                "requires_action" | "canceled" | "cancelled"
            )
        {
            step.claimed_by_worker = None;
            step.claim_owner_version = 0;
            step.lease_expires_at = None;
        }
        let now = chrono::Utc::now();
        let updated = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get(&step.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                respect_run_cancellation(&mut step, &run.status, now);
                let current = store
                    .workflow_step_runs
                    .get(&step.id)
                    .filter(|current| current.workflow_run_id == step.workflow_run_id)
                    .filter(|current| {
                        if current.active_attempt_id != step.active_attempt_id {
                            return false;
                        }
                        if !delegated && current.status == "requires_action" {
                            return current.lease_expires_at.is_none_or(|lease| lease <= now);
                        }
                        let cancelling = delegated
                            && current.status == "waiting_approval"
                            && matches!(step.status.as_str(), "canceled" | "cancelled");
                        (current.status == "running" || cancelling)
                            && (!delegated
                                || current.lease_expires_at.is_some_and(|lease| lease > now))
                            && current.claimed_by_worker.as_deref() == Some(worker_id)
                            && current.claim_owner_version
                                == crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                    })
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                if let Some(job) = continuation
                    && !store.session_loop_jobs.get(&job.id).is_some_and(|current| {
                        current.session_id == step.session_id.unwrap_or(run.primary_session_id)
                            && current.reason != crate::worker_scheduler::DELEGATED_JOB_REASON
                            && current.status == crate::SessionLoopJobStatus::Running
                            && current.worker_id.as_deref() == Some(worker_id)
                            && current.attempt_count == job.attempt_count
                            && current.lease_expires_at.is_some_and(|lease| lease > now)
                    })
                {
                    return Err(AppError::not_found("session loop job not found"));
                }
                // A bridge request can link an approval after the worker read
                // this attempt. Keep its links and the earliest resume point.
                step.approval_ids = merge_step_ids(&current.approval_ids, &step.approval_ids);
                step.tool_call_ids = merge_step_ids(&current.tool_call_ids, &step.tool_call_ids);
                step.resume_after_event_seq = current
                    .resume_after_event_seq
                    .into_iter()
                    .chain(step.resume_after_event_seq)
                    .min();
                store.workflow_step_runs.insert(step.id, step.clone());
                Ok(step)
            }
            StoreBackend::Postgres(pool) => {
                // This path only reads the run. KEY SHARE waits for cancellation
                // without serializing ordinary step results on the same run.
                let mut tx = pool.begin().await?;
                let status = sqlx::query_scalar::<_, String>(
                    "SELECT status FROM workflow_runs WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE",
                )
                .bind(self.current_tenant_id())
                .bind(step.workflow_run_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if let Some(job) = continuation {
                    sqlx::query(
                        "SELECT 1 FROM session_loop_jobs AS j JOIN workflow_runs AS r
                           ON r.tenant_id = j.tenant_id AND r.id = $2
                         WHERE j.tenant_id = $1 AND j.id = $3 AND j.worker_id = $4
                           AND j.attempt_count = $5 AND j.status = 'running' AND j.lease_expires_at > now()
                           AND j.session_id = COALESCE($6, r.primary_session_id) AND j.reason <> $7
                         FOR SHARE OF j",
                    )
                    .bind(self.current_tenant_id())
                    .bind(step.workflow_run_id)
                    .bind(job.id)
                    .bind(worker_id)
                    .bind(job.attempt_count)
                    .bind(step.session_id)
                    .bind(crate::worker_scheduler::DELEGATED_JOB_REASON)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                }
                respect_run_cancellation(&mut step, &status, now);
                // Merge against the locked row in this write. First occurrence
                // keeps stored links in order, followed by new worker links.
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET status = $3, output_payload = $4, artifact_ids = $5,
                         approval_ids = to_jsonb(ARRAY(
                             SELECT link::uuid FROM jsonb_array_elements_text(approval_ids || $6::jsonb)
                             WITH ORDINALITY AS links(link, pos)
                             GROUP BY link::uuid ORDER BY min(pos)
                         )),
                         tool_call_ids = to_jsonb(ARRAY(
                             SELECT link::uuid FROM jsonb_array_elements_text(tool_call_ids || $7::jsonb)
                             WITH ORDINALITY AS links(link, pos)
                             GROUP BY link::uuid ORDER BY min(pos)
                         )),
                         claimed_by_worker = $8, lease_expires_at = $9, context_packet_id = $10,
                         started_at = $11, completed_at = $12, scheduled_at = $13, updated_at = $14,
                         claim_owner_version = $15, external_run_ref = $17, runtime_event_cursor = $18,
                         resume_after_event_seq = LEAST(resume_after_event_seq, $19), active_attempt_id = $20
                     WHERE tenant_id = $1 AND id = $2 AND workflow_run_id = $21
                       AND active_attempt_id IS NOT DISTINCT FROM $20
                       AND (NOT $23 OR lease_expires_at > now())
                       AND (((status = 'running' OR (status = 'waiting_approval' AND $3 IN ('canceled', 'cancelled') AND $23))
                              AND claimed_by_worker = $16 AND claim_owner_version = $22)
                         OR (status = 'requires_action' AND NOT $23 AND (lease_expires_at IS NULL OR lease_expires_at <= now())))
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(step.id)
                    .bind(&step.status)
                    .bind(&step.output_payload)
                    .bind(serde_json::to_value(&step.artifact_ids)?)
                    .bind(serde_json::to_value(&step.approval_ids)?)
                    .bind(serde_json::to_value(&step.tool_call_ids)?)
                    .bind(&step.claimed_by_worker)
                    .bind(step.lease_expires_at)
                    .bind(step.context_packet_id)
                    .bind(step.started_at)
                    .bind(step.completed_at)
                    .bind(step.scheduled_at)
                    .bind(step.updated_at)
                    .bind(step.claim_owner_version)
                    .bind(worker_id)
                    .bind(&step.external_run_ref)
                    .bind(&step.runtime_event_cursor)
                    .bind(step.resume_after_event_seq)
                    .bind(step.active_attempt_id)
                    .bind(step.workflow_run_id)
                    .bind(crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                    .bind(delegated)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                let saved = workflow_step_run_from_row(row);
                tx.commit().await?;
                saved
            }
        }?;
        self.finalize_workflow_step_task_grant(&updated).await?;
        Ok(updated)
    }

    async fn finalize_workflow_step_task_grant(
        &self,
        updated: &WorkflowStepRun,
    ) -> Result<(), AppError> {
        if crate::workflow_step_status_terminal(&updated.status)
            && let Some(task_grant_id) = updated.task_grant_id
        {
            let run = self.get_workflow_run(updated.workflow_run_id).await?;
            if run.root_task_grant_id != Some(task_grant_id) {
                let grant = self.get_task_grant(task_grant_id).await?;
                if grant.status == "active" {
                    let next_status = if crate::workflow_step_status_successful(&updated.status) {
                        "completed"
                    } else {
                        "cancelled"
                    };
                    self.update_task_grant_status(task_grant_id, next_status)
                        .await?;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn renew_workflow_step_run_lease(
        &self,
        id: uuid::Uuid,
        worker_id: &str,
        lease_seconds: i64,
    ) -> Result<WorkflowStepRun, AppError> {
        self.renew_workflow_step_run_lease_for_attempt(id, worker_id, lease_seconds, None)
            .await
    }

    pub(crate) async fn renew_workflow_step_run_lease_for_attempt(
        &self,
        id: uuid::Uuid,
        worker_id: &str,
        lease_seconds: i64,
        attempt_id: Option<uuid::Uuid>,
    ) -> Result<WorkflowStepRun, AppError> {
        if !(1..=86_400).contains(&lease_seconds) {
            return Err(AppError::bad_request(
                "workflow step lease_seconds must be between 1 and 86400",
            ));
        }
        let now = chrono::Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let step = store
                    .workflow_step_runs
                    .get_mut(&id)
                    .filter(|step| {
                        (step.status == "running"
                            || (attempt_id.is_some() && step.status == "waiting_approval"))
                            && step.active_attempt_id == attempt_id
                            && (attempt_id.is_none()
                                || step.lease_expires_at.is_some_and(|lease| lease > now))
                            && step.claimed_by_worker.as_deref() == Some(worker_id)
                            && step.claim_owner_version == crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                    })
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                step.lease_expires_at = Some(now + chrono::Duration::seconds(lease_seconds));
                step.updated_at = now;
                Ok(step.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET lease_expires_at = now() + $1 * interval '1 second', updated_at = $2
                     WHERE tenant_id = $3 AND id = $4 AND claimed_by_worker = $5 AND claim_owner_version = 1
                       AND (status = 'running' OR ($6::uuid IS NOT NULL AND status = 'waiting_approval'))
                       AND active_attempt_id IS NOT DISTINCT FROM $6
                       AND ($6 IS NULL OR lease_expires_at > now())
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(lease_seconds)
                    .bind(now)
                    .bind(self.current_tenant_id())
                    .bind(id)
                    .bind(worker_id)
                    .bind(attempt_id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
                workflow_step_run_from_row(row)
            }
        }
    }

    pub(crate) async fn activate_scheduled_workflow_step_run(
        &self,
        step_id: uuid::Uuid,
        checked_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<WorkflowStepRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let Some(step) = store.workflow_step_runs.get_mut(&step_id) else {
                    return Err(AppError::not_found("workflow step run not found"));
                };
                if step.status != "scheduled"
                    || step
                        .scheduled_at
                        .is_none_or(|scheduled_at| scheduled_at > checked_at)
                {
                    return Ok(None);
                }
                step.status = "queued".to_string();
                step.updated_at = checked_at;
                let activated = step.clone();
                drop(store);
                notify_if_workflow_step_ready(self, &activated).await;
                Ok(Some(activated))
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE workflow_step_runs
                     SET status = 'queued', updated_at = $3
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status = 'scheduled'
                       AND scheduled_at IS NOT NULL
                       AND scheduled_at <= $3
                     RETURNING {WORKFLOW_STEP_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(step_id)
                    .bind(checked_at)
                    .fetch_optional(pool)
                    .await?;
                let activated = row.map(workflow_step_run_from_row).transpose()?;
                if let Some(ref step) = activated {
                    notify_if_workflow_step_ready(self, step).await;
                }
                Ok(activated)
            }
        }
    }

    /// Resolve a session's active steps without scanning other runs or
    /// projecting a primary session's result onto a specialist's session.
    pub(crate) async fn list_active_workflow_steps_for_session(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<WorkflowStepRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut steps: Vec<_> = store
                    .workflow_step_runs
                    .values()
                    .filter(|step| {
                        matches!(step.status.as_str(), "running" | "requires_action")
                            && step.session_id.or_else(|| {
                                store
                                    .workflow_runs
                                    .get(&step.workflow_run_id)
                                    .map(|run| run.primary_session_id)
                            }) == Some(session_id)
                    })
                    .cloned()
                    .collect();
                steps.sort_by_key(|step| step.created_at);
                Ok(steps)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT step.* FROM workflow_step_runs AS step
                     JOIN workflow_runs AS run ON run.tenant_id = step.tenant_id AND run.id = step.workflow_run_id
                     WHERE step.tenant_id = $1
                       AND COALESCE(step.session_id, run.primary_session_id) = $2
                       AND step.status IN ('running', 'requires_action')
                     ORDER BY step.created_at ASC",
                ).bind(self.current_tenant_id()).bind(session_id).fetch_all(pool).await?;
                rows.into_iter().map(workflow_step_run_from_row).collect()
            }
        }
    }

    pub(crate) async fn list_workflow_step_runs(
        &self,
        workflow_run_id: uuid::Uuid,
    ) -> Result<Vec<WorkflowStepRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut steps: Vec<_> = inner
                    .read()
                    .await
                    .workflow_step_runs
                    .values()
                    .filter(|step| step.workflow_run_id == workflow_run_id)
                    .cloned()
                    .collect();
                steps.sort_by_key(|step| step.created_at);
                Ok(steps)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_STEP_RUN_COLUMNS}
                     FROM workflow_step_runs
                     WHERE tenant_id = $1 AND workflow_run_id = $2
                     ORDER BY created_at ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(workflow_run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(workflow_step_run_from_row).collect()
            }
        }
    }

    pub(crate) async fn create_workflow_transition(
        &self,
        transition: WorkflowTransition,
    ) -> Result<WorkflowTransition, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .workflow_transitions
                    .insert(transition.id, transition.clone());
                Ok(transition)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO workflow_transitions
                        (id, tenant_id, workflow_run_id, from_step_run_id, from_step_key, to_step_run_id, to_step_key, transition_type, status, condition_payload, result_payload, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                     RETURNING id, workflow_run_id, from_step_run_id, from_step_key, to_step_run_id, to_step_key, transition_type, status, condition_payload, result_payload, created_at",
                )
                .bind(transition.id)
                .bind(self.current_tenant_id())
                .bind(transition.workflow_run_id)
                .bind(transition.from_step_run_id)
                .bind(&transition.from_step_key)
                .bind(transition.to_step_run_id)
                .bind(&transition.to_step_key)
                .bind(&transition.transition_type)
                .bind(&transition.status)
                .bind(&transition.condition_payload)
                .bind(&transition.result_payload)
                .bind(transition.created_at)
                .fetch_one(pool)
                .await?;
                workflow_transition_from_row(row)
            }
        }
    }

    pub(crate) async fn list_workflow_transitions(
        &self,
        workflow_run_id: uuid::Uuid,
    ) -> Result<Vec<WorkflowTransition>, AppError> {
        self.list_workflow_transitions_with_filter(
            workflow_run_id,
            &WorkflowTransitionFilter::default(),
        )
        .await
    }

    pub(crate) async fn list_workflow_transitions_with_filter(
        &self,
        workflow_run_id: uuid::Uuid,
        filter: &WorkflowTransitionFilter,
    ) -> Result<Vec<WorkflowTransition>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut transitions: Vec<_> = inner
                    .read()
                    .await
                    .workflow_transitions
                    .values()
                    .filter(|transition| {
                        transition.workflow_run_id == workflow_run_id
                            && filter
                                .transition_type
                                .as_ref()
                                .is_none_or(|value| transition.transition_type == *value)
                            && filter
                                .status
                                .as_ref()
                                .is_none_or(|value| transition.status == *value)
                            && filter.from_step_key.as_ref().is_none_or(|value| {
                                transition.from_step_key.as_ref() == Some(value)
                            })
                            && filter
                                .to_step_key
                                .as_ref()
                                .is_none_or(|value| transition.to_step_key.as_ref() == Some(value))
                    })
                    .cloned()
                    .collect();
                transitions.sort_by_key(|transition| transition.created_at);
                if let Some(limit) = filter.limit {
                    let start = transitions.len().saturating_sub(limit);
                    transitions = transitions.split_off(start);
                }
                Ok(transitions)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, workflow_run_id, from_step_run_id, from_step_key, to_step_run_id, to_step_key, transition_type, status, condition_payload, result_payload, created_at
                     FROM workflow_transitions
                     WHERE tenant_id = $1
                       AND workflow_run_id = $2
                       AND ($3::text IS NULL OR transition_type = $3)
                       AND ($4::text IS NULL OR status = $4)
                       AND ($5::text IS NULL OR from_step_key = $5)
                       AND ($6::text IS NULL OR to_step_key = $6)
                     ORDER BY created_at DESC
                     LIMIT $7",
                )
                .bind(self.current_tenant_id())
                .bind(workflow_run_id)
                .bind(&filter.transition_type)
                .bind(&filter.status)
                .bind(&filter.from_step_key)
                .bind(&filter.to_step_key)
                .bind(filter.limit.map_or(i64::MAX, |limit| limit as i64))
                .fetch_all(pool)
                .await?;
                let mut transitions = rows
                    .into_iter()
                    .map(workflow_transition_from_row)
                    .collect::<Result<Vec<_>, _>>()?;
                transitions.reverse();
                Ok(transitions)
            }
        }
    }

    pub(crate) async fn create_task_grant(&self, grant: TaskGrant) -> Result<TaskGrant, AppError> {
        crate::validate_task_grant_scope_objects(&grant)?;
        crate::validate_task_grant_budgets(&grant)?;
        if grant.status != "active" {
            return Err(AppError::bad_request("new task grant must be active"));
        }
        if grant.turns_used != 0 || grant.tool_calls_used != 0 || grant.cost_usd_micros_used != 0 {
            return Err(AppError::bad_request(
                "new task grant usage counters must be zero",
            ));
        }
        let now = Utc::now();
        let lineage_defaults = match grant.parent_grant_id {
            Some(parent_grant_id) => {
                self.policy_defaults_for_task_grant_lineage(parent_grant_id)
                    .await?
            }
            None => HashMap::new(),
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let run = store
                    .workflow_runs
                    .get(&grant.workflow_run_id)
                    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if grant.parent_grant_id.is_some() {
                    if !crate::workflow_run_status_allows_execution(&run.status) {
                        return Err(AppError::forbidden("workflow run is not executable"));
                    }
                } else {
                    if (run.status != "initializing"
                        && !crate::workflow_run_status_allows_execution(&run.status))
                        || run.root_task_grant_id.is_some()
                    {
                        return Err(AppError::forbidden(
                            "workflow run does not allow root task grant issuance",
                        ));
                    }
                    if store.task_grants.values().any(|candidate| {
                        candidate.workflow_run_id == grant.workflow_run_id
                            && candidate.parent_grant_id.is_none()
                    }) {
                        return Err(AppError::bad_request(
                            "workflow run already has a root task grant",
                        ));
                    }
                }
                if store.task_grants.contains_key(&grant.id) {
                    return Err(AppError::bad_request("task grant already exists"));
                }
                if let Some(parent_grant_id) = grant.parent_grant_id {
                    let (parent, parent_policy_defaults) =
                        ensure_memory_parent_lineage_allows_subgrant(
                            &mut store,
                            parent_grant_id,
                            now,
                            &lineage_defaults,
                        )?;
                    crate::ensure_child_task_grant_within_parent_with_defaults(
                        &parent,
                        &grant,
                        &parent_policy_defaults,
                    )?;
                }
                store.task_grants.insert(grant.id, grant.clone());
                Ok(grant)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if let Some(id) = grant.session_id.or(grant.grantee_session_id) {
                    lock_grant_session(&mut tx, self.current_tenant_id(), id).await?;
                }
                let (run_status, root_task_grant_id): (String, Option<Uuid>) = sqlx::query_as(
                    "SELECT status, root_task_grant_id
                     FROM workflow_runs
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(self.current_tenant_id())
                .bind(grant.workflow_run_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("workflow run not found"))?;
                if grant.parent_grant_id.is_some() {
                    if !crate::workflow_run_status_allows_execution(&run_status) {
                        return Err(AppError::forbidden("workflow run is not executable"));
                    }
                } else {
                    if (run_status != "initializing"
                        && !crate::workflow_run_status_allows_execution(&run_status))
                        || root_task_grant_id.is_some()
                    {
                        return Err(AppError::forbidden(
                            "workflow run does not allow root task grant issuance",
                        ));
                    }
                    let root_exists: bool = sqlx::query_scalar(
                        "SELECT EXISTS (
                            SELECT 1
                            FROM task_grants
                            WHERE tenant_id = $1
                              AND workflow_run_id = $2
                              AND parent_grant_id IS NULL
                        )",
                    )
                    .bind(self.current_tenant_id())
                    .bind(grant.workflow_run_id)
                    .fetch_one(&mut *tx)
                    .await?;
                    if root_exists {
                        return Err(AppError::bad_request(
                            "workflow run already has a root task grant",
                        ));
                    }
                }
                if let Some(parent_grant_id) = grant.parent_grant_id {
                    let (parent, parent_policy_defaults) =
                        match ensure_postgres_parent_lineage_allows_subgrant(
                            &mut tx,
                            self.current_tenant_id(),
                            parent_grant_id,
                            now,
                            &lineage_defaults,
                        )
                        .await?
                        {
                            Ok(resolved) => resolved,
                            Err(message) => {
                                tx.commit().await?;
                                return Err(AppError::forbidden(message));
                            }
                        };
                    crate::ensure_child_task_grant_within_parent_with_defaults(
                        &parent,
                        &grant,
                        &parent_policy_defaults,
                    )?;
                }
                let insert_sql = format!(
                    "INSERT INTO task_grants
                        (id, tenant_id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35)
                     RETURNING {TASK_GRANT_COLUMNS}"
                );
                let row = sqlx::query(&insert_sql)
                    .bind(grant.id)
                    .bind(self.current_tenant_id())
                    .bind(grant.workflow_run_id)
                    .bind(grant.workflow_step_run_id)
                    .bind(grant.session_id)
                    .bind(grant.parent_grant_id)
                    .bind(grant.source_event_id)
                    .bind(grant.source_handoff_id)
                    .bind(&grant.issuer_subject)
                    .bind(grant.grantee_agent_id)
                    .bind(grant.grantee_session_id)
                    .bind(&grant.agent_class)
                    .bind(&grant.objective)
                    .bind(&grant.risk_level)
                    .bind(&grant.status)
                    .bind(grant.expires_at)
                    .bind(grant.max_turns)
                    .bind(grant.max_tool_calls)
                    .bind(grant.max_runtime_seconds)
                    .bind(grant.max_cost_usd_micros)
                    .bind(grant.turns_used)
                    .bind(grant.tool_calls_used)
                    .bind(grant.cost_usd_micros_used)
                    .bind(&grant.semantic_scopes)
                    .bind(&grant.memory_scope)
                    .bind(&grant.tool_scope)
                    .bind(&grant.connector_scope)
                    .bind(&grant.approval_policy)
                    .bind(&grant.external_effects)
                    .bind(grant.context_packet_id)
                    .bind(grant.policy_revision_id)
                    .bind(&grant.immutable_args_hash)
                    .bind(grant.audit_trace_id)
                    .bind(grant.created_at)
                    .bind(grant.updated_at)
                    .fetch_one(&mut *tx)
                    .await?;
                let grant = task_grant_from_row(row)?;
                tx.commit().await?;
                Ok(grant)
            }
        }
    }

    pub(crate) async fn get_task_grant(&self, id: uuid::Uuid) -> Result<TaskGrant, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .task_grants
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("task grant not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at
                     FROM task_grants
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("task grant not found"))?;
                task_grant_from_row(row)
            }
        }
    }

    pub(crate) async fn task_grant_lineage(
        &self,
        grant_id: Uuid,
    ) -> Result<Vec<TaskGrant>, AppError> {
        let mut lineage = Vec::new();
        let mut seen = HashSet::new();
        let mut current_id = Some(grant_id);
        while let Some(id) = current_id {
            if !seen.insert(id) {
                return Err(AppError::bad_request("task grant parent cycle detected"));
            }
            let grant = self.get_task_grant(id).await?;
            current_id = grant.parent_grant_id;
            lineage.push(grant);
        }
        Ok(lineage)
    }

    pub(crate) async fn policy_defaults_for_task_grant(
        &self,
        grant: &TaskGrant,
    ) -> Result<crate::policy::PolicyDefaults, AppError> {
        match grant.session_id.or(grant.grantee_session_id) {
            Some(session_id) => Ok(self.policy_for_session(session_id).await?.defaults),
            None => Ok(self.active_policy().await?.defaults),
        }
    }

    pub(crate) async fn policy_defaults_for_task_grant_lineage(
        &self,
        grant_id: Uuid,
    ) -> Result<HashMap<Uuid, crate::policy::PolicyDefaults>, AppError> {
        let mut defaults_by_grant = HashMap::new();
        for grant in self.task_grant_lineage(grant_id).await? {
            let defaults = self.policy_defaults_for_task_grant(&grant).await?;
            defaults_by_grant.insert(grant.id, defaults);
        }
        Ok(defaults_by_grant)
    }

    async fn reserve_task_grant_usage(
        &self,
        grant_id: Uuid,
        reservation: TaskGrantReservation,
    ) -> Result<TaskGrant, AppError> {
        let now = Utc::now();
        // Resolve each lineage grant's own rollout cohort before acquiring write locks.
        let lineage_defaults = self
            .policy_defaults_for_task_grant_lineage(grant_id)
            .await?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut lineage = Vec::new();
                let mut seen = HashSet::new();
                let mut current_id = Some(grant_id);
                while let Some(id) = current_id {
                    if !seen.insert(id) {
                        return Err(AppError::bad_request("task grant parent cycle detected"));
                    }
                    let grant = store
                        .task_grants
                        .get(&id)
                        .cloned()
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    current_id = grant.parent_grant_id;
                    lineage.push(grant);
                }
                for grant in &lineage {
                    if !lineage_defaults.contains_key(&grant.id) {
                        return Err(AppError::internal(format!(
                            "missing policy defaults for locked task grant {}",
                            grant.id
                        )));
                    }
                }
                for grant in &lineage {
                    let grant_defaults = lineage_defaults.get(&grant.id).ok_or_else(|| {
                        AppError::internal(format!(
                            "missing policy defaults for locked task grant {}",
                            grant.id
                        ))
                    })?;
                    if let Some((message, expire)) = task_grant_reservation_denial_with_defaults(
                        grant,
                        reservation,
                        now,
                        grant_defaults,
                    ) {
                        if expire
                            && let Some(stored) = store.task_grants.get_mut(&grant.id)
                            && stored.status == "active"
                        {
                            stored.status = "expired".to_string();
                            stored.updated_at = now;
                        }
                        return Err(AppError::forbidden(message));
                    }
                }
                for grant in &lineage {
                    let stored = store
                        .task_grants
                        .get_mut(&grant.id)
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    match reservation {
                        TaskGrantReservation::Turn => {
                            stored.turns_used =
                                stored.turns_used.checked_add(1).ok_or_else(|| {
                                    AppError::bad_request("task grant turn counter overflow")
                                })?;
                        }
                        TaskGrantReservation::ToolCall => {
                            stored.tool_calls_used =
                                stored.tool_calls_used.checked_add(1).ok_or_else(|| {
                                    AppError::bad_request("task grant tool call counter overflow")
                                })?;
                        }
                    }
                    stored.updated_at = now;
                }
                store
                    .task_grants
                    .get(&grant_id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("task grant not found"))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {TASK_GRANT_COLUMNS}
                     FROM task_grants
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let mut lineage = Vec::new();
                let mut seen = HashSet::new();
                let mut current_id = Some(grant_id);
                while let Some(id) = current_id {
                    if !seen.insert(id) {
                        return Err(AppError::bad_request("task grant parent cycle detected"));
                    }
                    let row = sqlx::query(&select_sql)
                        .bind(self.current_tenant_id())
                        .bind(id)
                        .fetch_optional(&mut *tx)
                        .await?
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    let grant = task_grant_from_row(row)?;
                    current_id = grant.parent_grant_id;
                    lineage.push(grant);
                }
                for grant in &lineage {
                    if !lineage_defaults.contains_key(&grant.id) {
                        return Err(AppError::internal(format!(
                            "missing policy defaults for locked task grant {}",
                            grant.id
                        )));
                    }
                }
                for grant in &lineage {
                    let grant_defaults = lineage_defaults.get(&grant.id).ok_or_else(|| {
                        AppError::internal(format!(
                            "missing policy defaults for locked task grant {}",
                            grant.id
                        ))
                    })?;
                    if let Some((message, expire)) = task_grant_reservation_denial_with_defaults(
                        grant,
                        reservation,
                        now,
                        grant_defaults,
                    ) {
                        if expire {
                            sqlx::query(
                                "UPDATE task_grants
                                 SET status = 'expired', updated_at = $3
                                 WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                            )
                            .bind(self.current_tenant_id())
                            .bind(grant.id)
                            .bind(now)
                            .execute(&mut *tx)
                            .await?;
                        }
                        tx.commit().await?;
                        return Err(AppError::forbidden(message));
                    }
                }
                for grant in &lineage {
                    match reservation {
                        TaskGrantReservation::Turn => {
                            sqlx::query(
                                "UPDATE task_grants
                                 SET turns_used = turns_used + 1, updated_at = $3
                                 WHERE tenant_id = $1 AND id = $2",
                            )
                            .bind(self.current_tenant_id())
                            .bind(grant.id)
                            .bind(now)
                            .execute(&mut *tx)
                            .await?;
                        }
                        TaskGrantReservation::ToolCall => {
                            sqlx::query(
                                "UPDATE task_grants
                                 SET tool_calls_used = tool_calls_used + 1, updated_at = $3
                                 WHERE tenant_id = $1 AND id = $2",
                            )
                            .bind(self.current_tenant_id())
                            .bind(grant.id)
                            .bind(now)
                            .execute(&mut *tx)
                            .await?;
                        }
                    }
                }
                let row = sqlx::query(&select_sql)
                    .bind(self.current_tenant_id())
                    .bind(grant_id)
                    .fetch_one(&mut *tx)
                    .await?;
                let grant = task_grant_from_row(row)?;
                tx.commit().await?;
                Ok(grant)
            }
        }
    }

    pub(crate) async fn reserve_task_grant_turn(
        &self,
        grant_id: Uuid,
    ) -> Result<TaskGrant, AppError> {
        self.reserve_task_grant_usage(grant_id, TaskGrantReservation::Turn)
            .await
    }

    pub(crate) async fn reserve_task_grant_tool_call(
        &self,
        grant_id: Uuid,
    ) -> Result<TaskGrant, AppError> {
        self.reserve_task_grant_usage(grant_id, TaskGrantReservation::ToolCall)
            .await
    }

    pub(crate) async fn add_task_grant_cost(
        &self,
        grant_id: Uuid,
        cost_usd_micros: i64,
    ) -> Result<TaskGrant, AppError> {
        if cost_usd_micros < 0 {
            return Err(AppError::bad_request(
                "task grant cost increment cannot be negative",
            ));
        }
        if cost_usd_micros == 0 {
            return self.get_task_grant(grant_id).await;
        }
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut lineage_ids = Vec::new();
                let mut seen = HashSet::new();
                let mut current_id = Some(grant_id);
                while let Some(id) = current_id {
                    if !seen.insert(id) {
                        return Err(AppError::bad_request("task grant parent cycle detected"));
                    }
                    let grant = store
                        .task_grants
                        .get(&id)
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    current_id = grant.parent_grant_id;
                    lineage_ids.push(id);
                }
                for &id in &lineage_ids {
                    let grant = store
                        .task_grants
                        .get(&id)
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    grant
                        .cost_usd_micros_used
                        .checked_add(cost_usd_micros)
                        .ok_or_else(|| AppError::bad_request("task grant cost counter overflow"))?;
                }
                for id in lineage_ids {
                    let grant = store
                        .task_grants
                        .get_mut(&id)
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    grant.cost_usd_micros_used = grant
                        .cost_usd_micros_used
                        .checked_add(cost_usd_micros)
                        .ok_or_else(|| AppError::bad_request("task grant cost counter overflow"))?;
                    grant.updated_at = now;
                }
                store
                    .task_grants
                    .get(&grant_id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("task grant not found"))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {TASK_GRANT_COLUMNS}
                     FROM task_grants
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let mut lineage = Vec::new();
                let mut seen = HashSet::new();
                let mut current_id = Some(grant_id);
                while let Some(id) = current_id {
                    if !seen.insert(id) {
                        return Err(AppError::bad_request("task grant parent cycle detected"));
                    }
                    let row = sqlx::query(&select_sql)
                        .bind(self.current_tenant_id())
                        .bind(id)
                        .fetch_optional(&mut *tx)
                        .await?
                        .ok_or_else(|| AppError::not_found("task grant not found"))?;
                    let grant = task_grant_from_row(row)?;
                    current_id = grant.parent_grant_id;
                    lineage.push(grant);
                }
                for grant in &lineage {
                    grant
                        .cost_usd_micros_used
                        .checked_add(cost_usd_micros)
                        .ok_or_else(|| AppError::bad_request("task grant cost counter overflow"))?;
                }
                for grant in &lineage {
                    sqlx::query(
                        "UPDATE task_grants
                         SET cost_usd_micros_used = cost_usd_micros_used + $3,
                             updated_at = $4
                         WHERE tenant_id = $1 AND id = $2",
                    )
                    .bind(self.current_tenant_id())
                    .bind(grant.id)
                    .bind(cost_usd_micros)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                }
                let row = sqlx::query(&select_sql)
                    .bind(self.current_tenant_id())
                    .bind(grant_id)
                    .fetch_one(&mut *tx)
                    .await?;
                let grant = task_grant_from_row(row)?;
                tx.commit().await?;
                Ok(grant)
            }
        }
    }

    /// Serialize against grant reservations and record the transition in the same write.
    /// Keep the workflow, session, and any other grants intact.
    pub(crate) async fn revoke_readonly_wake_grant(
        &self,
        grant_id: Uuid,
        run_id: Uuid,
        session_id: Uuid,
        version: &AgentVersion,
        principal: &crate::Principal,
    ) -> Result<TaskGrant, AppError> {
        let tenant = self.current_tenant_id();
        let denied = || AppError::forbidden("expected dedicated read-only wake root grant");
        let validate = |run: &WorkflowRun, session: &crate::Session, grant: &TaskGrant| {
            if principal.tenant_id != tenant
                || run.root_task_grant_id != Some(grant_id)
                || run.primary_session_id != session_id
                || run.execution_strategy != "native_steps"
                || run.runtime_adapter.is_some()
                || session.origin != crate::types::session::SessionOriginKind::Workflow
                || session.agent_version_id != Some(version.id)
                || session.agent_id != version.agent_id
                || session.target_ontology.as_deref()
                    != version.runtime_config["readonly_wake"].as_str()
                || grant.workflow_run_id != run_id
                || grant.session_id != Some(session_id)
                || grant.grantee_agent_id != Some(version.agent_id)
                || !crate::readonly_wake::is_timed_per_wake(grant)
                || !matches!(grant.status.as_str(), "active" | "revoked")
            {
                return Err(denied());
            }
            Ok(())
        };
        let audit = |grant: &TaskGrant| {
            crate::new_audit_log(
                Some(session_id),
                "user",
                Uuid::parse_str(&principal.subject_id).ok(),
                "task_grant.readonly_wake_revoked",
                "task_grant",
                Some(grant_id),
                json!({
                    "task_grant_id": grant_id,
                    "workflow_run_id": run_id,
                    "issuer_subject": grant.issuer_subject,
                    "requested_by": principal.subject_id,
                    "status": "revoked",
                }),
            )
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                if tenant != self.configured_tenant_id() {
                    return Err(denied());
                }
                let mut store = inner.write().await;
                let run = store.workflow_runs.get(&run_id).ok_or_else(denied)?;
                let session = store.sessions.get(&session_id).ok_or_else(denied)?;
                let mut grant = store
                    .task_grants
                    .get(&grant_id)
                    .cloned()
                    .ok_or_else(denied)?;
                validate(run, session, &grant)?;
                if grant.status == "active" {
                    let log = audit(&grant);
                    grant.status = "revoked".into();
                    grant.updated_at = log.created_at;
                    store.task_grants.insert(grant_id, grant.clone());
                    store.audit_logs.insert(log.id, log);
                }
                Ok(grant)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let (run, session, mut grant) =
                    lock_wake_rows(&mut tx, tenant, run_id, session_id, grant_id).await?;
                validate(&run, &session, &grant)?;
                if grant.status == "active" {
                    let log = audit(&grant);
                    grant = task_grant_from_row(
                        sqlx::query(&format!(
                            "UPDATE task_grants SET status = 'revoked', updated_at = $3
                         WHERE tenant_id = $1 AND id = $2 AND status = 'active'
                         RETURNING {TASK_GRANT_COLUMNS}"
                        ))
                        .bind(tenant)
                        .bind(grant_id)
                        .bind(log.created_at)
                        .fetch_one(&mut *tx)
                        .await?,
                    )?;
                    crate::store_workflow_pack_lifecycle::insert_audit_log_tx(
                        &mut tx, tenant, &log,
                    )
                    .await?;
                }
                tx.commit().await?;
                Ok(grant)
            }
        }
    }

    pub(crate) async fn update_task_grant_status(
        &self,
        grant_id: Uuid,
        next_status: &str,
    ) -> Result<TaskGrant, AppError> {
        if !matches!(
            next_status,
            "revoked" | "expired" | "completed" | "cancelled"
        ) {
            return Err(AppError::bad_request(
                "unsupported task grant terminal status",
            ));
        }
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let grant = store
                    .task_grants
                    .get_mut(&grant_id)
                    .ok_or_else(|| AppError::not_found("task grant not found"))?;
                if grant.status == next_status {
                    return Ok(grant.clone());
                }
                if grant.status != "active" {
                    return Err(AppError::bad_request(
                        "terminal task grant status cannot be changed",
                    ));
                }
                grant.status = next_status.to_string();
                grant.updated_at = now;
                Ok(grant.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE task_grants
                     SET status = $3, updated_at = $4
                     WHERE tenant_id = $1 AND id = $2
                       AND (status = 'active' OR status = $3)
                     RETURNING {TASK_GRANT_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(grant_id)
                    .bind(next_status)
                    .bind(now)
                    .fetch_optional(pool)
                    .await?;
                match row {
                    Some(row) => task_grant_from_row(row),
                    None => {
                        self.get_task_grant(grant_id).await?;
                        Err(AppError::bad_request(
                            "terminal task grant status cannot be changed",
                        ))
                    }
                }
            }
        }
    }

    pub(crate) async fn close_active_task_grants_for_workflow_run(
        &self,
        workflow_run_id: Uuid,
        next_status: &str,
    ) -> Result<Vec<TaskGrant>, AppError> {
        let mut closed = Vec::new();
        for grant in self
            .list_task_grants_for_workflow_run(workflow_run_id)
            .await?
            .into_iter()
            .filter(|grant| grant.status == "active")
        {
            closed.push(self.update_task_grant_status(grant.id, next_status).await?);
        }
        Ok(closed)
    }

    pub(crate) async fn update_task_grant_context_packet(
        &self,
        grant_id: uuid::Uuid,
        context_packet_id: uuid::Uuid,
    ) -> Result<TaskGrant, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let grant = store
                    .task_grants
                    .get_mut(&grant_id)
                    .ok_or_else(|| AppError::not_found("task grant not found"))?;
                grant.context_packet_id = Some(context_packet_id);
                grant.updated_at = chrono::Utc::now();
                Ok(grant.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE task_grants
                     SET context_packet_id = $3, updated_at = now()
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at",
                )
                .bind(self.current_tenant_id())
                .bind(grant_id)
                .bind(context_packet_id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("task grant not found"))?;
                task_grant_from_row(row)
            }
        }
    }

    pub(crate) async fn list_task_grants_for_workflow_run(
        &self,
        workflow_run_id: uuid::Uuid,
    ) -> Result<Vec<TaskGrant>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut grants: Vec<_> = inner
                    .read()
                    .await
                    .task_grants
                    .values()
                    .filter(|grant| grant.workflow_run_id == workflow_run_id)
                    .cloned()
                    .collect();
                grants.sort_by_key(|grant| grant.created_at);
                Ok(grants)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at
                     FROM task_grants
                     WHERE tenant_id = $1 AND workflow_run_id = $2
                     ORDER BY created_at ASC",
                )
                .bind(self.current_tenant_id())
                .bind(workflow_run_id)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(task_grant_from_row).collect()
            }
        }
    }
}
