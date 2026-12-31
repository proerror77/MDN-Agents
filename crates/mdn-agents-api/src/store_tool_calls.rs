use std::collections::{HashMap, HashSet};

use anyhow::Result;
use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::store_backend::{MemoryStore, StoreBackend};
use crate::store_events::{POSTGRES_SESSION_EVENT_CHANNEL, session_event_notify_payload};
use crate::store_rows::{task_grant_from_row, tool_call_from_row};
use crate::store_workflows::{
    TASK_GRANT_COLUMNS, task_grant_tool_call_reservation_denial_with_defaults,
};
use crate::{
    AppError, AppState, AuditLog, SessionEvent, SessionStatus, TaskGrant, ToolCall, new_audit_log,
    workflow_run_execution_denial, workflow_step_status_terminal,
};

fn validate_memory_task_grant_workflow(
    store: &MemoryStore,
    grant: &TaskGrant,
) -> Result<(), AppError> {
    let run = store
        .workflow_runs
        .get(&grant.workflow_run_id)
        .ok_or_else(|| AppError::not_found("workflow run not found"))?;
    if let Some(message) = workflow_run_execution_denial(&run.status) {
        return Err(AppError::forbidden(message));
    }
    if let Some(step_id) = grant.workflow_step_run_id {
        let step = store
            .workflow_step_runs
            .get(&step_id)
            .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
        if step.workflow_run_id != grant.workflow_run_id {
            return Err(AppError::bad_request(
                "task grant workflow step does not belong to its workflow run",
            ));
        }
        if workflow_step_status_terminal(&step.status) {
            return Err(AppError::forbidden("workflow step run is terminal"));
        }
    }
    Ok(())
}

async fn lock_postgres_workflow_run_for_task_grant(
    connection: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    grant_id: Uuid,
) -> Result<Uuid, AppError> {
    let workflow_run_id = sqlx::query_scalar::<_, Uuid>(
        "SELECT workflow_run_id
         FROM task_grants
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(grant_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| AppError::not_found("task grant not found"))?;
    let status = sqlx::query_scalar::<_, String>(
        "SELECT status
         FROM workflow_runs
         WHERE tenant_id = $1 AND id = $2
         FOR UPDATE",
    )
    .bind(tenant_id)
    .bind(workflow_run_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| AppError::not_found("workflow run not found"))?;
    if let Some(message) = workflow_run_execution_denial(&status) {
        return Err(AppError::forbidden(message));
    }
    Ok(workflow_run_id)
}

async fn validate_postgres_task_grant_step(
    connection: &mut sqlx::PgConnection,
    tenant_id: Uuid,
    workflow_run_id: Uuid,
    grant: &TaskGrant,
) -> Result<(), AppError> {
    if grant.workflow_run_id != workflow_run_id {
        return Err(AppError::bad_request(
            "task grant lineage crosses workflow runs",
        ));
    }
    let Some(step_id) = grant.workflow_step_run_id else {
        return Ok(());
    };
    let step = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT workflow_run_id, status
         FROM workflow_step_runs
         WHERE tenant_id = $1 AND id = $2
         FOR UPDATE",
    )
    .bind(tenant_id)
    .bind(step_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| AppError::not_found("workflow step run not found"))?;
    if step.0 != workflow_run_id {
        return Err(AppError::bad_request(
            "task grant workflow step does not belong to its workflow run",
        ));
    }
    if workflow_step_status_terminal(&step.1) {
        return Err(AppError::forbidden("workflow step run is terminal"));
    }
    Ok(())
}

fn invocation_event(
    id: Uuid,
    tool_call: &ToolCall,
    actor_type: &str,
    actor_id: Option<Uuid>,
    event_type: &str,
    payload: Value,
) -> SessionEvent {
    SessionEvent {
        id,
        session_id: tool_call.session_id,
        seq: 0,
        parent_event_id: None,
        actor_type: actor_type.to_string(),
        actor_id,
        event_type: event_type.to_string(),
        payload,
        created_at: Utc::now(),
    }
}

fn tool_invocation_records(
    tool_call: &ToolCall,
    task_grant: Option<&TaskGrant>,
    agent_version_id: Uuid,
    agent_version: i32,
) -> Result<(Vec<SessionEvent>, Option<AuditLog>), AppError> {
    let call_event_id = tool_call
        .event_id
        .ok_or_else(|| AppError::bad_request("tool call requires a call event id"))?;
    let mut events = Vec::with_capacity(if task_grant.is_some() { 3 } else { 2 });
    let audit = task_grant.map(|grant| {
        let details = json!({
            "task_grant_id": grant.id,
            "workflow_run_id": grant.workflow_run_id,
            "tool": tool_call.tool_name,
            "status": "allowed",
            "turns_used": grant.turns_used,
            "tool_calls_used": grant.tool_calls_used,
            "cost_usd_micros_used": grant.cost_usd_micros_used,
        });
        events.push(invocation_event(
            Uuid::new_v4(),
            tool_call,
            "system",
            Some(grant.id),
            "task_grant.checked",
            details.clone(),
        ));
        new_audit_log(
            Some(tool_call.session_id),
            "system",
            Some(grant.id),
            "task_grant.checked",
            "task_grant",
            Some(grant.id),
            details,
        )
    });
    events.push(invocation_event(
        call_event_id,
        tool_call,
        "tool",
        None,
        "tool.call",
        json!({
            "tool": tool_call.tool_name,
            "args": tool_call.args,
            "agent_version_id": agent_version_id,
            "agent_version": agent_version,
        }),
    ));
    events.push(invocation_event(
        Uuid::new_v4(),
        tool_call,
        "agent",
        Some(call_event_id),
        "agent.tool_use",
        json!({
            "event_id": call_event_id,
            "tool": tool_call.tool_name,
            "args": tool_call.args,
            "agent_version_id": agent_version_id,
            "agent_version": agent_version,
        }),
    ));
    Ok((events, audit))
}

fn tool_invocation_result_records(
    tool_call: &ToolCall,
    status: &str,
    result: &Value,
    origin: &str,
) -> (Vec<SessionEvent>, AuditLog) {
    let event_type = if status == "waiting_approval" {
        "policy.requires_approval"
    } else {
        "tool.result"
    };
    let events = vec![
        invocation_event(
            Uuid::new_v4(),
            tool_call,
            if status == "waiting_approval" {
                "system"
            } else {
                "tool"
            },
            Some(tool_call.id),
            event_type,
            json!({
                "tool_call_id": tool_call.id,
                "tool": tool_call.tool_name,
                "origin": origin,
                "content": result,
            }),
        ),
        invocation_event(
            Uuid::new_v4(),
            tool_call,
            "agent",
            Some(tool_call.id),
            "agent.tool_result",
            json!({
                "tool_call_id": tool_call.id,
                "tool": tool_call.tool_name,
                "status": status,
                "content": result,
            }),
        ),
    ];
    let audit = new_audit_log(
        Some(tool_call.session_id),
        "tool",
        Some(tool_call.id),
        if status == "waiting_approval" {
            "tool.waiting_approval"
        } else {
            "tool.completed"
        },
        "tool_call",
        Some(tool_call.id),
        json!({
            "tool": tool_call.tool_name,
            "risk_level": tool_call.risk_level,
            "status": status,
        }),
    );
    (events, audit)
}

impl AppState {
    pub(crate) async fn commit_tool_invocation_start(
        &self,
        tool_call: ToolCall,
        agent_version_id: Uuid,
        agent_version: i32,
    ) -> Result<(ToolCall, Option<TaskGrant>), AppError> {
        let policy_defaults = self
            .policy_for_session(tool_call.session_id)
            .await?
            .defaults;
        let lineage_defaults = if let Some(grant_id) = tool_call.task_grant_id {
            self.policy_defaults_for_task_grant_lineage(grant_id)
                .await?
        } else {
            HashMap::new()
        };
        let (task_grant, events) = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let session = store
                    .sessions
                    .get(&tool_call.session_id)
                    .ok_or_else(|| AppError::not_found("session not found"))?;
                if matches!(
                    session.status,
                    SessionStatus::Terminated | SessionStatus::Failed
                ) {
                    return Err(AppError::bad_request(
                        "terminal session cannot accept new tool calls",
                    ));
                }
                let task_grant = if let Some(grant_id) = tool_call.task_grant_id {
                    let now = Utc::now();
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
                        let grant_defaults =
                            lineage_defaults.get(&grant.id).unwrap_or(&policy_defaults);
                        if let Some((message, expire)) =
                            task_grant_tool_call_reservation_denial_with_defaults(
                                grant,
                                now,
                                grant_defaults,
                            )
                        {
                            if expire
                                && let Some(stored) = store.task_grants.get_mut(&grant.id)
                                && stored.status == "active"
                            {
                                stored.status = "expired".to_string();
                                stored.updated_at = now;
                            }
                            return Err(AppError::forbidden(message));
                        }
                        validate_memory_task_grant_workflow(&store, grant)?;
                        grant.tool_calls_used.checked_add(1).ok_or_else(|| {
                            AppError::bad_request("task grant tool call counter overflow")
                        })?;
                    }
                    for grant in &lineage {
                        let stored = store
                            .task_grants
                            .get_mut(&grant.id)
                            .expect("validated task grant lineage");
                        stored.tool_calls_used += 1;
                        stored.updated_at = now;
                    }
                    Some(
                        store
                            .task_grants
                            .get(&grant_id)
                            .expect("reserved task grant")
                            .clone(),
                    )
                } else {
                    let prior_tool_calls = store
                        .tool_calls
                        .values()
                        .filter(|existing| existing.session_id == tool_call.session_id)
                        .count();
                    if prior_tool_calls >= policy_defaults.max_tool_calls as usize {
                        return Err(AppError::forbidden(
                            "session tool call budget exceeded policy default",
                        ));
                    }
                    None
                };
                let (mut events, audit) = tool_invocation_records(
                    &tool_call,
                    task_grant.as_ref(),
                    agent_version_id,
                    agent_version,
                )?;
                let persisted_events = store.events.entry(tool_call.session_id).or_default();
                let next_seq = persisted_events.len() as i64 + 1;
                for (offset, event) in events.iter_mut().enumerate() {
                    event.seq = next_seq + offset as i64;
                    persisted_events.push(event.clone());
                }
                store.tool_calls.insert(tool_call.id, tool_call.clone());
                if let Some(audit) = audit {
                    store.audit_logs.insert(audit.id, audit);
                }
                (task_grant, events)
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let mut tx = pool.begin().await?;
                sqlx::query(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))",
                )
                .bind(tenant_id)
                .bind(tool_call.session_id)
                .execute(&mut *tx)
                .await?;
                let session_status = sqlx::query_scalar::<_, String>(
                    "SELECT status
                     FROM sessions
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(tool_call.session_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("session not found"))?;
                if matches!(session_status.as_str(), "terminated" | "failed") {
                    return Err(AppError::bad_request(
                        "terminal session cannot accept new tool calls",
                    ));
                }
                let task_grant = if let Some(grant_id) = tool_call.task_grant_id {
                    let now = Utc::now();
                    let workflow_run_id =
                        lock_postgres_workflow_run_for_task_grant(&mut tx, tenant_id, grant_id)
                            .await?;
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
                            .bind(tenant_id)
                            .bind(id)
                            .fetch_optional(&mut *tx)
                            .await?
                            .ok_or_else(|| AppError::not_found("task grant not found"))?;
                        let grant = task_grant_from_row(row)?;
                        current_id = grant.parent_grant_id;
                        lineage.push(grant);
                    }
                    for grant in &lineage {
                        let grant_defaults =
                            lineage_defaults.get(&grant.id).unwrap_or(&policy_defaults);
                        if let Some((message, expire)) =
                            task_grant_tool_call_reservation_denial_with_defaults(
                                grant,
                                now,
                                grant_defaults,
                            )
                        {
                            if expire {
                                sqlx::query(
                                    "UPDATE task_grants
                                     SET status = 'expired', updated_at = $3
                                     WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                                )
                                .bind(tenant_id)
                                .bind(grant.id)
                                .bind(now)
                                .execute(&mut *tx)
                                .await?;
                                tx.commit().await?;
                            }
                            return Err(AppError::forbidden(message));
                        }
                        validate_postgres_task_grant_step(
                            &mut tx,
                            tenant_id,
                            workflow_run_id,
                            grant,
                        )
                        .await?;
                        grant.tool_calls_used.checked_add(1).ok_or_else(|| {
                            AppError::bad_request("task grant tool call counter overflow")
                        })?;
                    }
                    for grant in &lineage {
                        sqlx::query(
                            "UPDATE task_grants
                             SET tool_calls_used = tool_calls_used + 1, updated_at = $3
                             WHERE tenant_id = $1 AND id = $2",
                        )
                        .bind(tenant_id)
                        .bind(grant.id)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;
                    }
                    let mut grant = lineage
                        .into_iter()
                        .next()
                        .expect("requested task grant is in lineage");
                    grant.tool_calls_used += 1;
                    grant.updated_at = now;
                    Some(grant)
                } else {
                    let prior_tool_calls: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*)
                         FROM tool_calls
                         WHERE tenant_id = $1 AND session_id = $2",
                    )
                    .bind(tenant_id)
                    .bind(tool_call.session_id)
                    .fetch_one(&mut *tx)
                    .await?;
                    if prior_tool_calls >= i64::from(policy_defaults.max_tool_calls) {
                        return Err(AppError::forbidden(
                            "session tool call budget exceeded policy default",
                        ));
                    }
                    None
                };
                let (mut events, audit) = tool_invocation_records(
                    &tool_call,
                    task_grant.as_ref(),
                    agent_version_id,
                    agent_version,
                )?;
                let next_seq = sqlx::query_scalar::<_, i64>(
                    "SELECT COALESCE(MAX(seq), 0) + 1
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2",
                )
                .bind(tenant_id)
                .bind(tool_call.session_id)
                .fetch_one(&mut *tx)
                .await?;
                for (offset, event) in events.iter_mut().enumerate() {
                    event.seq = next_seq + offset as i64;
                    sqlx::query(
                        "INSERT INTO session_events
                            (id, tenant_id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    )
                    .bind(event.id)
                    .bind(tenant_id)
                    .bind(event.session_id)
                    .bind(event.seq)
                    .bind(event.parent_event_id)
                    .bind(&event.actor_type)
                    .bind(event.actor_id)
                    .bind(&event.event_type)
                    .bind(&event.payload)
                    .bind(event.created_at)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("SELECT pg_notify($1, $2)")
                        .bind(POSTGRES_SESSION_EVENT_CHANNEL)
                        .bind(session_event_notify_payload(tenant_id, event))
                        .execute(&mut *tx)
                        .await?;
                }
                sqlx::query(
                    "INSERT INTO tool_calls
                        (id, tenant_id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, result, status, risk_level, policy_decision, started_at, completed_at, error, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
                )
                .bind(tool_call.id)
                .bind(tenant_id)
                .bind(tool_call.session_id)
                .bind(tool_call.event_id)
                .bind(&tool_call.tool_name)
                .bind(&tool_call.args)
                .bind(tool_call.task_grant_id)
                .bind(&tool_call.normalized_args_hash)
                .bind(&tool_call.target_binding)
                .bind(&tool_call.result)
                .bind(&tool_call.status)
                .bind(&tool_call.risk_level)
                .bind(&tool_call.policy_decision)
                .bind(tool_call.started_at)
                .bind(tool_call.completed_at)
                .bind(&tool_call.error)
                .bind(tool_call.created_at)
                .execute(&mut *tx)
                .await?;
                if let Some(audit) = audit {
                    sqlx::query(
                        "INSERT INTO audit_logs
                            (id, tenant_id, session_id, actor_type, actor_id, action, resource_type, resource_id, details, created_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    )
                    .bind(audit.id)
                    .bind(tenant_id)
                    .bind(audit.session_id)
                    .bind(&audit.actor_type)
                    .bind(audit.actor_id)
                    .bind(&audit.action)
                    .bind(&audit.resource_type)
                    .bind(audit.resource_id)
                    .bind(&audit.details)
                    .bind(audit.created_at)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                (task_grant, events)
            }
        };
        self.emit_committed_session_events(&events).await;
        Ok((tool_call, task_grant))
    }

    pub(crate) async fn commit_tool_invocation_result(
        &self,
        id: Uuid,
        status: &str,
        result: Value,
        origin: &str,
    ) -> Result<SessionEvent, AppError> {
        if !matches!(status, "completed" | "waiting_approval") {
            return Err(AppError::bad_request(
                "tool invocation result status must be completed or waiting_approval",
            ));
        }
        let (tool_call, events) = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut tool_call = store
                    .tool_calls
                    .get(&id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("tool call not found"))?;
                if tool_call.status != "running" {
                    return Err(AppError::bad_request(
                        "only running tool calls can commit an invocation result",
                    ));
                }
                tool_call.status = status.to_string();
                tool_call.result = Some(result.clone());
                tool_call.error = None;
                tool_call.completed_at = Some(Utc::now());
                let (mut events, audit) =
                    tool_invocation_result_records(&tool_call, status, &result, origin);
                let persisted_events = store.events.entry(tool_call.session_id).or_default();
                let next_seq = persisted_events.len() as i64 + 1;
                for (offset, event) in events.iter_mut().enumerate() {
                    event.seq = next_seq + offset as i64;
                    persisted_events.push(event.clone());
                }
                store.tool_calls.insert(tool_call.id, tool_call.clone());
                store.audit_logs.insert(audit.id, audit);
                (tool_call, events)
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let mut tx = pool.begin().await?;
                // Approval decisions take the session event lock before the tool row.
                let session_id = sqlx::query_scalar::<_, Uuid>(
                    "SELECT session_id FROM tool_calls WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("tool call not found"))?;
                sqlx::query(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))",
                )
                .bind(tenant_id)
                .bind(session_id)
                .execute(&mut *tx)
                .await?;
                let current = sqlx::query(
                    "SELECT id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at
                     FROM tool_calls
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("tool call not found"))?;
                let current = tool_call_from_row(current)?;
                if current.status != "running" {
                    return Err(AppError::bad_request(
                        "only running tool calls can commit an invocation result",
                    ));
                }
                let row = sqlx::query(
                    "UPDATE tool_calls
                     SET status = $1, result = $2, error = NULL, completed_at = now()
                     WHERE tenant_id = $3 AND id = $4 AND status = 'running'
                     RETURNING id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at",
                )
                .bind(status)
                .bind(&result)
                .bind(tenant_id)
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
                let tool_call = tool_call_from_row(row)?;
                let (mut events, audit) =
                    tool_invocation_result_records(&tool_call, status, &result, origin);
                let next_seq = sqlx::query_scalar::<_, i64>(
                    "SELECT COALESCE(MAX(seq), 0) + 1
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2",
                )
                .bind(tenant_id)
                .bind(tool_call.session_id)
                .fetch_one(&mut *tx)
                .await?;
                for (offset, event) in events.iter_mut().enumerate() {
                    event.seq = next_seq + offset as i64;
                    sqlx::query(
                        "INSERT INTO session_events
                            (id, tenant_id, session_id, seq, parent_event_id, actor_type, actor_id, event_type, payload, created_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    )
                    .bind(event.id)
                    .bind(tenant_id)
                    .bind(event.session_id)
                    .bind(event.seq)
                    .bind(event.parent_event_id)
                    .bind(&event.actor_type)
                    .bind(event.actor_id)
                    .bind(&event.event_type)
                    .bind(&event.payload)
                    .bind(event.created_at)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("SELECT pg_notify($1, $2)")
                        .bind(POSTGRES_SESSION_EVENT_CHANNEL)
                        .bind(session_event_notify_payload(tenant_id, event))
                        .execute(&mut *tx)
                        .await?;
                }
                sqlx::query(
                    "INSERT INTO audit_logs
                        (id, tenant_id, session_id, actor_type, actor_id, action, resource_type, resource_id, details, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(audit.id)
                .bind(tenant_id)
                .bind(audit.session_id)
                .bind(&audit.actor_type)
                .bind(audit.actor_id)
                .bind(&audit.action)
                .bind(&audit.resource_type)
                .bind(audit.resource_id)
                .bind(&audit.details)
                .bind(audit.created_at)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                (tool_call, events)
            }
        };
        self.emit_committed_session_events(&events).await;
        let result_event = events
            .into_iter()
            .next()
            .expect("tool invocation result always has a primary event");
        debug_assert_eq!(tool_call.status, status);
        Ok(result_event)
    }

    #[cfg(test)]
    pub(crate) async fn insert_tool_call(&self, tool_call: ToolCall) -> Result<ToolCall, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let session = store
                    .sessions
                    .get(&tool_call.session_id)
                    .ok_or_else(|| AppError::not_found("session not found"))?;
                if matches!(
                    session.status,
                    SessionStatus::Terminated | SessionStatus::Failed
                ) {
                    return Err(AppError::bad_request(
                        "terminal session cannot accept new tool calls",
                    ));
                }
                store.tool_calls.insert(tool_call.id, tool_call.clone());
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let session_status = sqlx::query_scalar::<_, String>(
                    "SELECT status
                     FROM sessions
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(self.current_tenant_id())
                .bind(tool_call.session_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("session not found"))?;
                if matches!(session_status.as_str(), "terminated" | "failed") {
                    return Err(AppError::bad_request(
                        "terminal session cannot accept new tool calls",
                    ));
                }
                sqlx::query(
                    "INSERT INTO tool_calls
                        (id, tenant_id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, result, status, risk_level, policy_decision, started_at, completed_at, error, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
                )
                .bind(tool_call.id)
                .bind(self.current_tenant_id())
                .bind(tool_call.session_id)
                .bind(tool_call.event_id)
                .bind(&tool_call.tool_name)
                .bind(&tool_call.args)
                .bind(tool_call.task_grant_id)
                .bind(&tool_call.normalized_args_hash)
                .bind(&tool_call.target_binding)
                .bind(&tool_call.result)
                .bind(&tool_call.status)
                .bind(&tool_call.risk_level)
                .bind(&tool_call.policy_decision)
                .bind(tool_call.started_at)
                .bind(tool_call.completed_at)
                .bind(&tool_call.error)
                .bind(tool_call.created_at)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
            }
        }
        Ok(tool_call)
    }

    pub(crate) async fn project_claimed_tool_status(
        &self,
        job: &crate::execution_queue::ExecutionJob,
        status: &str,
        result: Option<Value>,
        error: Option<Value>,
    ) -> Result<(), AppError> {
        let worker = job
            .worker_id
            .as_deref()
            .ok_or_else(|| AppError::not_found("missing execution owner"))?;
        match &self.store {
            StoreBackend::Memory(_) => {
                let _guard = self
                    .execution_queue
                    .lock_owned_claim(job.id, worker, job.claim_generation, job.status.clone())
                    .await?;
                self.update_tool_call_status(job.tool_call_id, status, result, error)
                    .await?;
            }
            StoreBackend::Postgres(pool) => {
                let updated = sqlx::query(
                    "WITH owned AS (
                        SELECT tool_call_id FROM execution_jobs
                        WHERE tenant_id = $1 AND id = $2 AND worker_id = $3 AND claim_generation = $4
                          AND status = $5 AND lease_expires_at > now() FOR UPDATE
                     )
                     UPDATE tool_calls SET status = $6, result = $7, error = $8, completed_at = now()
                     FROM owned WHERE tool_calls.tenant_id = $1 AND tool_calls.id = owned.tool_call_id",
                ).bind(self.current_tenant_id()).bind(job.id).bind(worker).bind(job.claim_generation)
                    .bind(job.status.as_str()).bind(status).bind(result).bind(error).execute(pool).await?;
                if updated.rows_affected() != 1 {
                    return Err(AppError::not_found(
                        "execution job claim is no longer owned",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn update_tool_call_status(
        &self,
        id: Uuid,
        status: &str,
        result: Option<Value>,
        error: Option<Value>,
    ) -> Result<ToolCall, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                #[cfg(test)]
                if status == "failed" && store.interrupt_error_projection == Some(id) {
                    store.interrupt_error_projection = None;
                    return Err(AppError::internal("interrupted error projection"));
                }
                let tool_call = store
                    .tool_calls
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("tool call not found"))?;
                // This write attaches the approval id. It cannot reopen a
                // call that an approval decision or session cleanup settled.
                if status == "waiting_approval" && tool_call.status != status {
                    return Err(AppError::conflict(
                        "tool call is no longer waiting for approval",
                    ));
                }
                tool_call.status = status.to_string();
                tool_call.completed_at = Some(Utc::now());
                tool_call.result = result;
                tool_call.error = error;
                Ok(tool_call.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE tool_calls
                     SET status = $1, result = $2, error = $3, completed_at = now()
                     WHERE tenant_id = $4 AND id = $5
                       AND ($1 <> 'waiting_approval' OR status = 'waiting_approval')
                     RETURNING id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at",
                )
                .bind(status)
                .bind(result)
                .bind(error)
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| {
                    if status == "waiting_approval" {
                        AppError::conflict("tool call is no longer waiting for approval")
                    } else {
                        AppError::not_found("tool call not found")
                    }
                })?;
                tool_call_from_row(row)
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn update_tool_call_args(
        &self,
        id: Uuid,
        args: Value,
    ) -> Result<ToolCall, AppError> {
        let _ = self.get_tool_call(id).await?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let tool_call = store
                    .tool_calls
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("tool call not found"))?;
                if tool_call.status != "waiting_approval" {
                    return Err(AppError::bad_request(
                        "only waiting approval tool calls can be modified",
                    ));
                }
                tool_call.args = args;
                Ok(tool_call.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE tool_calls
                     SET args = $1
                     WHERE tenant_id = $2 AND id = $3 AND status = 'waiting_approval'
                     RETURNING id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at",
                )
                .bind(args)
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("waiting approval tool call not found"))?;
                tool_call_from_row(row)
            }
        }
    }

    pub(crate) async fn get_tool_call(&self, id: Uuid) -> Result<ToolCall, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .tool_calls
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("tool call not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at
                     FROM tool_calls
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("tool call not found"))?;
                tool_call_from_row(row)
            }
        }
    }

    pub(crate) async fn list_tool_calls(
        &self,
        session_id: Option<Uuid>,
    ) -> Result<Vec<ToolCall>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut calls: Vec<_> = inner
                    .read()
                    .await
                    .tool_calls
                    .values()
                    .filter(|call| session_id.is_none_or(|id| call.session_id == id))
                    .cloned()
                    .collect();
                calls.sort_by(|a, b| {
                    b.created_at
                        .cmp(&a.created_at)
                        .then_with(|| b.id.cmp(&a.id))
                });
                Ok(calls)
            }
            StoreBackend::Postgres(pool) => {
                let rows = match session_id {
                    Some(session_id) => {
                        sqlx::query(
                            "SELECT id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at
                             FROM tool_calls
                             WHERE tenant_id = $1 AND session_id = $2
                             ORDER BY created_at DESC, id DESC",
                        )
                        .bind(self.current_tenant_id())
                        .bind(session_id)
                        .fetch_all(pool)
                        .await?
                    }
                    None => {
                        sqlx::query(
                            "SELECT id, session_id, event_id, tool_name, args, task_grant_id, normalized_args_hash, target_binding, status, risk_level, policy_decision, result, error, started_at, completed_at, created_at
                             FROM tool_calls
                             WHERE tenant_id = $1
                             ORDER BY created_at DESC, id DESC",
                        )
                        .bind(self.current_tenant_id())
                        .fetch_all(pool)
                        .await?
                    }
                };
                rows.into_iter().map(tool_call_from_row).collect()
            }
        }
    }
}
