use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::*;

pub(crate) fn direct_session_run(session: &Session) -> WorkflowRun {
    let now = session.created_at;
    let input_payload = empty_json_object();
    WorkflowRun {
        id: Uuid::new_v4(),
        workflow_definition_id: None,
        pack_installation_id: None,
        source_event_id: None,
        source_work_item_id: None,
        source_schedule_id: None,
        status: "running".into(),
        primary_session_id: session.id,
        root_task_grant_id: None,
        input_digest: workflow_input_digest(&input_payload),
        input_payload,
        execution_strategy: "native_steps".into(),
        runtime_adapter: None,
        runtime_mode: None,
        delegation_status: None,
        external_run_ref: None,
        runtime_event_cursor: None,
        runtime_envelope: empty_json_object(),
        started_at: Some(now),
        completed_at: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    }
}

pub(crate) async fn issue_direct_session_grant(
    state: &AppState,
    run: &WorkflowRun,
    session: &Session,
) -> Result<(), AppError> {
    let grant = issue_root_task_grant(state, run, None, session).await?;
    state
        .update_workflow_run_root_task_grant(run.id, grant.id)
        .await?;
    Ok(())
}

// A direct session delegates tool selection to each pinned version. These
// scopes carry no permission for an external effect or a connector commit.
fn direct_tool_scope() -> Value {
    json!({"read":["*"], "write":["*"], "external_write":[]})
}

// Retain the ordinary session snapshot and reviewed writeback candidates.
// The specialist's child_handoff_memory_scope still disables writeback.
fn direct_memory_scope() -> Value {
    json!({
        "mode": "snapshot_only",
        "allowed_scope_keys": [],
        "allowed_object_types": [],
        "allowed_source_types": [],
        "allowed_object_ids": [],
        "writeback_allowed": true
    })
}

fn direct_connector_scope() -> Value {
    let mut scope = default_task_grant_connector_scope();
    scope["mode"] = json!("draft_write");
    scope["allowed_connector_ids"] = json!(["*"]);
    scope["allowed_tool_names"] = json!(["*"]);
    scope
}

pub(crate) async fn issue_root_task_grant_for_workflow_run(
    state: &AppState,
    run: &WorkflowRun,
    definition: &WorkflowDefinition,
    session: &Session,
) -> Result<TaskGrant, AppError> {
    issue_root_task_grant(state, run, Some(definition), session).await
}

async fn issue_root_task_grant(
    state: &AppState,
    run: &WorkflowRun,
    definition: Option<&WorkflowDefinition>,
    session: &Session,
) -> Result<TaskGrant, AppError> {
    let now = definition.map_or(session.created_at, |_| Utc::now());
    let grantee_agent = state
        .get_agent(definition.map_or(session.agent_id, |d| d.default_agent_id))
        .await?;
    let agent_class = if grantee_agent.agent_role.trim().is_empty() {
        grantee_agent.kind.clone()
    } else {
        grantee_agent.agent_role.clone()
    };
    let policy = state.policy_for_session(session.id).await?;
    let defaults = &policy.defaults;
    let budget = |key: &str, default: i32| -> Result<Option<i32>, AppError> {
        let limit = definition
            .map(|d| workflow_definition_root_task_grant_budget_i32(d, key))
            .transpose()?
            .flatten();
        Ok(Some(limit.unwrap_or(default).min(default)))
    };
    let cost = definition
        .map(|d| workflow_definition_root_task_grant_budget_i64(d, "max_cost_usd_micros"))
        .transpose()?
        .flatten()
        .unwrap_or(defaults.max_cost_usd_micros);
    let scope = |key: &str, default: fn() -> Value| {
        definition.map_or_else(default, |d| {
            workflow_definition_root_task_grant_scope(d, key, default)
        })
    };
    let mut grant = TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: run.id,
        workflow_step_run_id: None,
        session_id: Some(session.id),
        parent_grant_id: None,
        source_event_id: run.source_event_id,
        source_handoff_id: None,
        issuer_subject: "system".to_string(),
        grantee_agent_id: Some(grantee_agent.id),
        grantee_session_id: Some(session.id),
        agent_class: Some(agent_class),
        objective: session.title.clone(),
        risk_level: "low".to_string(),
        status: "active".to_string(),
        expires_at: None,
        max_turns: budget("max_turns", defaults.max_turns)?,
        max_tool_calls: budget("max_tool_calls", defaults.max_tool_calls)?,
        max_runtime_seconds: budget("max_runtime_seconds", defaults.max_runtime_seconds)?,
        max_cost_usd_micros: Some(cost.min(defaults.max_cost_usd_micros)),
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: scope("semantic_scopes", empty_json_object),
        memory_scope: definition.map_or_else(direct_memory_scope, |d| {
            workflow_definition_root_task_grant_scope(
                d,
                "memory_scope",
                default_task_grant_memory_scope,
            )
        }),
        tool_scope: definition.map_or_else(direct_tool_scope, |d| {
            workflow_definition_root_task_grant_scope(
                d,
                "tool_scope",
                default_task_grant_tool_scope,
            )
        }),
        connector_scope: definition.map_or_else(direct_connector_scope, |d| {
            workflow_definition_root_task_grant_scope(
                d,
                "connector_scope",
                default_task_grant_connector_scope,
            )
        }),
        approval_policy: scope("approval_policy", default_task_grant_approval_policy),
        external_effects: scope("external_effects", default_task_grant_external_effects),
        context_packet_id: None,
        policy_revision_id: None,
        immutable_args_hash: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    };
    if session.target_ontology.is_some() {
        crate::readonly_wake::issue(state, session, run, &mut grant).await?;
    }
    validate_task_grant_scope_objects(&grant)?;
    validate_task_grant_budgets(&grant)?;
    let grantee_version = state.agent_version_for_session(session.id).await;
    let grantee_version = if definition.is_none() {
        Some(grantee_version?)
    } else {
        grantee_version.ok()
    };
    // OAG validates concrete built-in names. Check the effective tools at
    // admission without saving a second copy of the agent's tool rules.
    let mut admission;
    let checked = if definition.is_none()
        && let Some(version) = &grantee_version
    {
        admission = grant.clone();
        let builtins = built_in_tool_names();
        let tools = task_grant_effective_tools(version, &grant)
            .into_iter()
            .filter(|tool| builtins.contains(tool))
            .collect::<Vec<_>>();
        admission.tool_scope = json!({"read":tools});
        &admission
    } else {
        &grant
    };
    crate::oag_policy::enforce_task_grant_admission(
        state,
        &policy,
        &grantee_agent,
        grantee_version.as_ref(),
        checked,
    )
    .await?;
    let grant = state.create_task_grant(grant).await?;
    record_task_grant_issued(state, &grant, run.primary_session_id).await?;
    Ok(grant)
}

pub(crate) async fn record_task_grant_issued(
    state: &AppState,
    grant: &TaskGrant,
    primary_session_id: Uuid,
) -> Result<(), AppError> {
    let details = json!({
        "task_grant_id": grant.id,
        "workflow_run_id": grant.workflow_run_id,
        "parent_grant_id": grant.parent_grant_id,
        "workflow_step_run_id": grant.workflow_step_run_id,
        "grantee_agent_id": grant.grantee_agent_id,
        "grantee_session_id": grant.grantee_session_id,
        "agent_class": grant.agent_class,
        "risk_level": grant.risk_level,
        "status": grant.status,
        "max_turns": grant.max_turns,
        "max_tool_calls": grant.max_tool_calls,
        "max_runtime_seconds": grant.max_runtime_seconds,
        "max_cost_usd_micros": grant.max_cost_usd_micros,
        "turns_used": grant.turns_used,
        "tool_calls_used": grant.tool_calls_used,
        "cost_usd_micros_used": grant.cost_usd_micros_used
    });
    let mut audit = new_audit_log(
        Some(primary_session_id),
        "system",
        Some(grant.id),
        "task_grant.issued",
        "task_grant",
        Some(grant.id),
        json!({
            "workflow_run_id": grant.workflow_run_id,
            "parent_grant_id": grant.parent_grant_id,
            "grantee_agent_id": grant.grantee_agent_id,
            "grantee_session_id": grant.grantee_session_id,
            "risk_level": grant.risk_level,
            "status": grant.status,
            "max_turns": grant.max_turns,
            "max_tool_calls": grant.max_tool_calls,
            "max_runtime_seconds": grant.max_runtime_seconds,
            "max_cost_usd_micros": grant.max_cost_usd_micros
        }),
    );
    if grant.source_handoff_id.is_some() {
        let event_id = deterministic_record_id(grant.id, "task-grant-issued", &[]);
        audit.id = deterministic_record_id(event_id, "audit", &[]);
        state
            .append_event_once(
                event_id,
                "system",
                Some(grant.id),
                primary_session_id,
                "task_grant.issued",
                details,
            )
            .await?;
    } else {
        state
            .append_event(
                "system",
                Some(grant.id),
                primary_session_id,
                "task_grant.issued",
                details,
            )
            .await?;
    }
    state.append_audit_log(audit).await?;
    Ok(())
}

pub(crate) async fn record_workflow_step_run_created(
    state: &AppState,
    run: &WorkflowRun,
    step: &WorkflowStepRun,
) -> Result<(), AppError> {
    let details = json!({
        "workflow_run_id": run.id,
        "workflow_step_run_id": step.id,
        "step_key": step.step_key,
        "step_type": step.step_type,
        "status": step.status,
        "scheduled_at": step.scheduled_at,
        "agent_id": step.agent_id,
        "session_id": step.session_id,
        "handoff_id": step.handoff_id,
        "task_grant_id": step.task_grant_id
    });
    let mut audit = new_audit_log(
        Some(run.primary_session_id),
        "system",
        Some(step.id),
        "workflow_step_run.created",
        "workflow_step_run",
        Some(step.id),
        json!({
            "workflow_run_id": run.id,
            "step_key": step.step_key,
            "step_type": step.step_type,
            "status": step.status,
            "scheduled_at": step.scheduled_at,
            "handoff_id": step.handoff_id,
            "task_grant_id": step.task_grant_id
        }),
    );
    if step.handoff_id.is_some() {
        let event_id = deterministic_record_id(step.id, "workflow-step-created", &[]);
        audit.id = deterministic_record_id(event_id, "audit", &[]);
        state
            .append_event_once(
                event_id,
                "system",
                Some(step.id),
                run.primary_session_id,
                "workflow.step.created",
                details,
            )
            .await?;
    } else {
        state
            .append_event(
                "system",
                Some(step.id),
                run.primary_session_id,
                "workflow.step.created",
                details,
            )
            .await?;
    }
    state.append_audit_log(audit).await?;
    Ok(())
}

pub(crate) async fn record_workflow_transition(
    state: &AppState,
    run: &WorkflowRun,
    from_step: Option<&WorkflowStepRun>,
    to_step: Option<&WorkflowStepRun>,
    transition_type: &str,
    status: &str,
    condition_payload: Value,
    result_payload: Value,
) -> Result<WorkflowTransition, AppError> {
    let transition_type =
        require_non_empty(transition_type.to_string(), "workflow transition type")?;
    let status = require_non_empty(status.to_string(), "workflow transition status")?;
    let now = Utc::now();
    let transition = state
        .create_workflow_transition(WorkflowTransition {
            id: Uuid::new_v4(),
            workflow_run_id: run.id,
            from_step_run_id: from_step.map(|step| step.id),
            from_step_key: from_step.map(|step| step.step_key.clone()),
            to_step_run_id: to_step.map(|step| step.id),
            to_step_key: to_step.map(|step| step.step_key.clone()),
            transition_type,
            status,
            condition_payload,
            result_payload,
            created_at: now,
        })
        .await?;
    state
        .append_event(
            "system",
            Some(transition.id),
            run.primary_session_id,
            "workflow.transition.created",
            json!({
                "workflow_transition_id": transition.id,
                "workflow_run_id": transition.workflow_run_id,
                "from_step_run_id": transition.from_step_run_id,
                "from_step_key": transition.from_step_key,
                "to_step_run_id": transition.to_step_run_id,
                "to_step_key": transition.to_step_key,
                "transition_type": transition.transition_type,
                "status": transition.status,
                "condition_payload": transition.condition_payload,
                "result_payload": transition.result_payload
            }),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(run.primary_session_id),
            "system",
            Some(transition.id),
            "workflow_transition.created",
            "workflow_transition",
            Some(transition.id),
            json!({
                "workflow_run_id": transition.workflow_run_id,
                "from_step_run_id": transition.from_step_run_id,
                "from_step_key": transition.from_step_key,
                "to_step_run_id": transition.to_step_run_id,
                "to_step_key": transition.to_step_key,
                "transition_type": transition.transition_type,
                "status": transition.status
            }),
        ))
        .await?;
    Ok(transition)
}

pub(crate) async fn record_task_grant_checked(
    state: &AppState,
    grant: &TaskGrant,
    session_id: Uuid,
    tool_name: &str,
) -> Result<(), AppError> {
    state
        .append_event(
            "system",
            Some(grant.id),
            session_id,
            "task_grant.checked",
            json!({
                "task_grant_id": grant.id,
                "workflow_run_id": grant.workflow_run_id,
                "tool": tool_name,
                "status": "allowed",
                "turns_used": grant.turns_used,
                "tool_calls_used": grant.tool_calls_used,
                "cost_usd_micros_used": grant.cost_usd_micros_used
            }),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(session_id),
            "system",
            Some(grant.id),
            "task_grant.checked",
            "task_grant",
            Some(grant.id),
            json!({
                "workflow_run_id": grant.workflow_run_id,
                "tool": tool_name,
                "status": "allowed",
                "turns_used": grant.turns_used,
                "tool_calls_used": grant.tool_calls_used,
                "cost_usd_micros_used": grant.cost_usd_micros_used
            }),
        ))
        .await?;
    Ok(())
}

pub(crate) async fn record_task_grant_denied(
    state: &AppState,
    session_id: Uuid,
    grant: Option<&TaskGrant>,
    workflow_run_id: Option<Uuid>,
    tool_name: &str,
    reason: &str,
) -> Result<(), AppError> {
    state
        .append_event(
            "system",
            grant.map(|grant| grant.id),
            session_id,
            "task_grant.denied",
            json!({
                "task_grant_id": grant.map(|grant| grant.id),
                "workflow_run_id": grant.map(|grant| grant.workflow_run_id).or(workflow_run_id),
                "tool": tool_name,
                "status": "denied",
                "reason": reason
            }),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(session_id),
            "system",
            grant.map(|grant| grant.id),
            "task_grant.denied",
            "task_grant",
            grant.map(|grant| grant.id),
            json!({
                "workflow_run_id": grant.map(|grant| grant.workflow_run_id).or(workflow_run_id),
                "tool": tool_name,
                "status": "denied",
                "reason": reason
            }),
        ))
        .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) async fn enforce_task_grant_for_tool_invocation(
    state: &AppState,
    tool_name: &str,
    input: &ExecuteTool,
) -> Result<Option<TaskGrant>, AppError> {
    validate_task_grant_for_tool_invocation(state, tool_name, input, true, true, true).await
}

pub(crate) async fn revalidate_task_grant_for_tool_invocation(
    state: &AppState,
    tool_name: &str,
    input: &ExecuteTool,
) -> Result<Option<TaskGrant>, AppError> {
    validate_task_grant_for_tool_invocation(state, tool_name, input, false, true, true).await
}

pub(crate) async fn preview_task_grant_for_tool_invocation(
    state: &AppState,
    tool_name: &str,
    input: &ExecuteTool,
) -> Result<Option<TaskGrant>, AppError> {
    validate_task_grant_for_tool_invocation(state, tool_name, input, false, true, false).await
}

async fn validate_task_grant_for_tool_invocation(
    state: &AppState,
    tool_name: &str,
    input: &ExecuteTool,
    reserve_tool_call: bool,
    record_denied: bool,
    record_checked: bool,
) -> Result<Option<TaskGrant>, AppError> {
    let workflow_run = workflow_run_for_session(state, input.session_id).await?;

    // Existing direct-session clients send only a session id. Resolve their
    // own grant, then perform the same checks as for an explicit grant.
    let mut grant = match (input.task_grant_id, workflow_run.as_ref()) {
        (Some(id), _) => state.get_task_grant(id).await?,
        (None, Some(run)) if run.workflow_definition_id.is_none() => {
            session_grant_in_run(state, run, input.session_id).await?
        }
        (None, Some(run)) => {
            let reason = "task grant is required for workflow tool execution";
            if record_denied {
                record_task_grant_denied(
                    state,
                    input.session_id,
                    None,
                    Some(run.id),
                    tool_name,
                    reason,
                )
                .await?;
            }
            return Err(AppError::forbidden(reason));
        }
        (None, None) => return Ok(None),
    };
    let run = state.get_workflow_run(grant.workflow_run_id).await?;
    if let Some(reason) = workflow_run_execution_denial(&run.status) {
        if record_denied {
            record_task_grant_denied(
                state,
                input.session_id,
                Some(&grant),
                Some(run.id),
                tool_name,
                reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }
    if workflow_run
        .as_ref()
        .is_some_and(|workflow_run| workflow_run.id != run.id)
        || !task_grant_session_matches(&grant, &run, input.session_id)
    {
        let reason = "task grant is not valid for this session";
        if record_denied {
            record_task_grant_denied(
                state,
                input.session_id,
                Some(&grant),
                Some(run.id),
                tool_name,
                reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }
    let session = state.get_session(input.session_id).await?;
    if grant
        .grantee_agent_id
        .is_some_and(|agent_id| agent_id != session.agent_id)
    {
        let reason = "task grant grantee agent does not match this session";
        if record_denied {
            record_task_grant_denied(
                state,
                input.session_id,
                Some(&grant),
                Some(run.id),
                tool_name,
                reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }
    if let Some(agent_class) = grant.agent_class.as_deref() {
        let agent = state.get_agent(session.agent_id).await?;
        if !task_grant_agent_class_matches(&agent, agent_class) {
            let reason = "task grant agent class does not match this session";
            if record_denied {
                record_task_grant_denied(
                    state,
                    input.session_id,
                    Some(&grant),
                    Some(run.id),
                    tool_name,
                    reason,
                )
                .await?;
            }
            return Err(AppError::forbidden(reason));
        }
    }
    if let Some(reason) = task_grant_lineage_denial(state, &grant).await? {
        if record_denied {
            record_task_grant_denied(
                state,
                input.session_id,
                Some(&grant),
                Some(run.id),
                tool_name,
                &reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }
    if !task_grant_allows_tool(&grant, tool_name) {
        let reason = "task grant tool scope does not allow tool";
        if record_denied {
            record_task_grant_denied(
                state,
                input.session_id,
                Some(&grant),
                Some(run.id),
                tool_name,
                reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }
    if let Some(reason) = task_grant_connector_invocation_denial(&grant, tool_name, &input.args)? {
        if record_denied {
            record_task_grant_denied(
                state,
                input.session_id,
                Some(&grant),
                Some(run.id),
                tool_name,
                &reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }

    if reserve_tool_call {
        grant = match state.reserve_task_grant_tool_call(grant.id).await {
            Ok(grant) => grant,
            Err(error) => {
                if record_denied {
                    record_task_grant_denied(
                        state,
                        input.session_id,
                        Some(&grant),
                        Some(run.id),
                        tool_name,
                        &error.message,
                    )
                    .await?;
                }
                return Err(error);
            }
        };
    }

    if record_checked {
        record_task_grant_checked(state, &grant, input.session_id, tool_name).await?;
    }
    Ok(Some(grant))
}

async fn task_grant_lineage_denial(
    state: &AppState,
    grant: &TaskGrant,
) -> Result<Option<String>, AppError> {
    let now = Utc::now();
    for candidate in state.task_grant_lineage(grant.id).await? {
        if let Some(step_id) = candidate.workflow_step_run_id {
            let step = state.get_workflow_step_run(step_id).await?;
            if workflow_step_status_terminal(&step.status) {
                return Ok(Some("task grant workflow step is terminal".to_string()));
            }
        }
        let policy_defaults = state.policy_defaults_for_task_grant(&candidate).await?;
        if let Some((reason, expire)) =
            crate::store_workflows::task_grant_runtime_denial_with_defaults(
                &candidate,
                now,
                &policy_defaults,
            )
        {
            if expire && candidate.status == "active" {
                state
                    .update_task_grant_status(candidate.id, "expired")
                    .await?;
            }
            return Ok(Some(reason.to_string()));
        }
    }
    Ok(None)
}

pub(crate) fn task_grant_session_matches(
    grant: &TaskGrant,
    run: &WorkflowRun,
    session_id: Uuid,
) -> bool {
    run.primary_session_id == session_id
        || grant.session_id == Some(session_id)
        || grant.grantee_session_id == Some(session_id)
}

pub(crate) fn task_grant_agent_class_matches(agent: &Agent, agent_class: &str) -> bool {
    let expected = agent_class.trim();
    expected.is_empty() || agent.kind == expected || agent.agent_role == expected
}

pub(crate) async fn workflow_run_owns_session(
    state: &AppState,
    run: &WorkflowRun,
    session_id: Uuid,
) -> Result<bool, AppError> {
    if run.primary_session_id == session_id {
        return Ok(true);
    }
    Ok(state
        .list_workflow_step_runs(run.id)
        .await?
        .into_iter()
        .any(|step| step.session_id == Some(session_id)))
}

pub(crate) async fn workflow_run_for_session(
    state: &AppState,
    session_id: Uuid,
) -> Result<Option<WorkflowRun>, AppError> {
    if let Some(run) = state.workflow_run_for_session(session_id).await? {
        return Ok(Some(run));
    }
    // The assignment and specialist commit before the step and grant. Its
    // source already owns a run (or is a standalone, pre-run session).
    let session = match state.get_session(session_id).await {
        Ok(session) => session,
        Err(error) if error.status == axum::http::StatusCode::NOT_FOUND => return Ok(None),
        Err(error) => return Err(error),
    };
    if session.origin != crate::types::session::SessionOriginKind::Handoff {
        return Ok(None);
    }
    let source = session
        .origin_ref
        .as_deref()
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| AppError::internal("handoff session has no valid source"))?;
    state.workflow_run_for_session(source).await
}

async fn session_grant_in_run(
    state: &AppState,
    run: &WorkflowRun,
    session_id: Uuid,
) -> Result<TaskGrant, AppError> {
    let missing = || AppError::forbidden("task grant is required for workflow session");
    if run.primary_session_id == session_id {
        return state
            .get_task_grant(run.root_task_grant_id.ok_or_else(missing)?)
            .await;
    }
    state
        .list_task_grants_for_workflow_run(run.id)
        .await?
        .into_iter()
        .filter(|grant| task_grant_session_matches(grant, run, session_id))
        .max_by_key(|grant| grant.created_at)
        .ok_or_else(missing)
}

pub(crate) async fn active_task_grant_for_session(
    state: &AppState,
    session_id: Uuid,
) -> Result<Option<(WorkflowRun, TaskGrant)>, AppError> {
    let Some(run) = workflow_run_for_session(state, session_id).await? else {
        return Ok(None);
    };
    let grant = session_grant_in_run(state, &run, session_id).await?;
    if let Some(reason) = task_grant_lineage_denial(state, &grant).await? {
        return Err(AppError::forbidden(reason));
    }
    Ok(Some((run, grant)))
}

pub(crate) async fn governing_task_grant_for_memory_writeback(
    state: &AppState,
    session_id: Uuid,
) -> Result<Option<(WorkflowRun, TaskGrant)>, AppError> {
    let Some(run) = workflow_run_for_session(state, session_id).await? else {
        return Ok(None);
    };
    if run.status != "completed" {
        return active_task_grant_for_session(state, session_id).await;
    }

    let grant = session_grant_in_run(state, &run, session_id).await?;
    if !task_grant_session_matches(&grant, &run, session_id) {
        return Err(AppError::forbidden(
            "task grant is not valid for this session",
        ));
    }
    if state
        .task_grant_lineage(grant.id)
        .await?
        .iter()
        .any(|candidate| candidate.status != "completed")
    {
        return Err(AppError::forbidden(
            "completed workflow memory governance requires completed task grants",
        ));
    }
    Ok(Some((run, grant)))
}

pub(crate) async fn require_active_task_grant_for_session(
    state: &AppState,
    session_id: Uuid,
) -> Result<(WorkflowRun, TaskGrant), AppError> {
    let (run, grant) = active_task_grant_for_session(state, session_id)
        .await?
        .ok_or_else(|| AppError::forbidden("workflow session requires an active TaskGrant"))?;
    if let Some(reason) = workflow_run_execution_denial(&run.status) {
        return Err(AppError::forbidden(reason));
    }
    Ok((run, grant))
}

pub(crate) fn task_grant_allows_tool(grant: &TaskGrant, tool_name: &str) -> bool {
    ["read", "write", "external_write"]
        .iter()
        .any(|key| json_string_array_contains(grant.tool_scope.get(*key), tool_name))
}

pub(crate) fn task_grant_connector_invocation_denial(
    grant: &TaskGrant,
    tool_name: &str,
    args: &Value,
) -> Result<Option<String>, AppError> {
    if tool_name == "mcp.call" {
        return task_grant_mcp_call_denial(grant, args);
    }
    if !native_connector_invocation_requested(tool_name, args) {
        return Ok(None);
    }
    let target = native_connector_call_target(args)?;
    let mode = grant
        .connector_scope
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if mode != "commit_write" {
        return Ok(Some(
            "native connector side effects require commit_write connector scope".to_string(),
        ));
    }
    if let Some(bindings) = grant.connector_scope.get("native_operation_bindings") {
        let bindings = bindings.as_array().ok_or_else(|| {
            AppError::bad_request(
                "task grant connector scope native_operation_bindings must be an array",
            )
        })?;
        let binding_allowed = bindings.iter().any(|binding| {
            binding.get("connector_id").and_then(Value::as_str)
                == Some(target.connector_id.as_str())
                && binding.get("operation").and_then(Value::as_str)
                    == Some(target.operation.as_str())
                && binding.get("side_effect_class").and_then(Value::as_str)
                    == Some(target.side_effect_class.as_str())
        });
        if !binding_allowed {
            return Ok(Some(
                "task grant connector scope does not allow native connector operation binding"
                    .to_string(),
            ));
        }
    }
    if !json_string_array_contains(
        grant.connector_scope.get("allowed_connector_ids"),
        &target.connector_id,
    ) {
        return Ok(Some(
            "task grant connector scope does not allow native connector id".to_string(),
        ));
    }
    if !json_string_array_contains(
        grant.connector_scope.get("allowed_tool_names"),
        &target.operation,
    ) && !json_string_array_contains(grant.connector_scope.get("allowed_tool_names"), tool_name)
    {
        return Ok(Some(
            "task grant connector scope does not allow native connector operation".to_string(),
        ));
    }
    if !task_grant_allows_side_effect_class(grant, &target.side_effect_class) {
        return Ok(Some(format!(
            "task grant side effect class {} is not allowed",
            target.side_effect_class
        )));
    }
    Ok(None)
}

pub(crate) fn task_grant_mcp_call_denial(
    grant: &TaskGrant,
    args: &Value,
) -> Result<Option<String>, AppError> {
    let request: McpCallRequest = serde_json::from_value(args.clone())?;
    let server = request.server.trim();
    let tool = request.tool.trim();
    if server.is_empty() || tool.is_empty() {
        return Ok(Some(
            "task grant connector scope requires MCP server and tool".to_string(),
        ));
    }
    let mode = grant
        .connector_scope
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !matches!(mode, "read_only" | "draft_write" | "commit_write") {
        return Ok(Some(
            "task grant connector scope does not allow MCP call mode".to_string(),
        ));
    }
    if !json_string_array_contains(grant.connector_scope.get("allowed_connector_ids"), server) {
        return Ok(Some(
            "task grant connector scope does not allow MCP server".to_string(),
        ));
    }
    if !json_string_array_contains(grant.connector_scope.get("allowed_tool_names"), tool) {
        return Ok(Some(
            "task grant connector scope does not allow MCP tool".to_string(),
        ));
    }
    if let Some(side_effect_class) = request
        .args
        .get("side_effect_class")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        && !task_grant_allows_side_effect_class(grant, side_effect_class)
    {
        return Ok(Some(format!(
            "task grant side effect class {} is not allowed",
            side_effect_class
        )));
    }
    Ok(None)
}

pub(crate) fn task_grant_allows_side_effect_class(
    grant: &TaskGrant,
    side_effect_class: &str,
) -> bool {
    json_string_array_contains(
        grant.connector_scope.get("side_effect_classes"),
        side_effect_class,
    ) && grant
        .external_effects
        .get(side_effect_class)
        .and_then(Value::as_bool)
        == Some(true)
}

pub(crate) fn native_connector_invocation_requested(tool_name: &str, args: &Value) -> bool {
    tool_name == "native.connector.call"
        || args.get("connector_id").is_some()
        || args.get("connector").is_some()
}

#[derive(Debug, Clone)]
pub(crate) struct NativeConnectorCallTarget {
    pub(crate) connector_id: String,
    pub(crate) operation: String,
    pub(crate) side_effect_class: String,
}

pub(crate) fn native_connector_call_target(
    args: &Value,
) -> Result<NativeConnectorCallTarget, AppError> {
    let object = args
        .as_object()
        .ok_or_else(|| AppError::bad_request("native connector args must be a JSON object"))?;
    let connector_id = object
        .get("connector_id")
        .or_else(|| object.get("connector"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| AppError::bad_request("native connector call requires connector_id"))?
        .to_string();
    let operation = object
        .get("operation")
        .or_else(|| object.get("tool"))
        .or_else(|| object.get("action"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| AppError::bad_request("native connector call requires operation"))?
        .to_string();
    let side_effect_class = object
        .get("side_effect_class")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| AppError::bad_request("native connector call requires side_effect_class"))?
        .to_string();
    Ok(NativeConnectorCallTarget {
        connector_id,
        operation,
        side_effect_class,
    })
}

pub(crate) fn workflow_transition_filter_from_query(
    query: WorkflowTransitionQuery,
) -> Result<WorkflowTransitionFilter, AppError> {
    let limit = match query.limit {
        Some(limit) if limit == 0 || limit > 500 => {
            return Err(AppError::bad_request(
                "workflow transition filter limit must be between 1 and 500",
            ));
        }
        other => other,
    };
    Ok(WorkflowTransitionFilter {
        transition_type: normalize_optional_filter(query.transition_type),
        status: normalize_optional_filter(query.status),
        from_step_key: normalize_optional_filter(query.from_step_key),
        to_step_key: normalize_optional_filter(query.to_step_key),
        limit,
    })
}

pub(crate) fn normalize_optional_filter(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(crate) async fn build_task_board_snapshot(
    state: &AppState,
    visible_session_ids: Option<&HashSet<Uuid>>,
    visible_work_item_ids: Option<&HashSet<Uuid>>,
) -> Result<TaskBoardSnapshot, AppError> {
    let generated_at = Utc::now();
    let work_items = state
        .list_work_items()
        .await?
        .into_iter()
        .map(|item| (item.id, item))
        .collect::<HashMap<_, _>>();
    let runs = state.list_workflow_runs().await?;
    let mut items = Vec::new();
    let mut status_counts = BTreeMap::new();
    let mut workflow_step_count = 0usize;
    let mut claimable_count = 0usize;
    let mut counted_work_item_ids = HashSet::new();
    let mut visible_workflow_run_ids = HashSet::new();
    for run in &runs {
        let Some(workflow_definition_id) = run.workflow_definition_id else {
            continue;
        };
        let work_item = run.source_work_item_id.and_then(|work_item_id| {
            visible_work_item_ids
                .is_none_or(|visible| visible.contains(&work_item_id))
                .then(|| work_items.get(&work_item_id))
                .flatten()
        });
        for step in state.list_workflow_step_runs(run.id).await? {
            let session_id = step.session_id.unwrap_or(run.primary_session_id);
            if visible_session_ids.is_some_and(|visible| !visible.contains(&session_id)) {
                continue;
            }
            visible_workflow_run_ids.insert(run.id);
            if let Some(work_item_id) = work_item.map(|item| item.id) {
                counted_work_item_ids.insert(work_item_id);
            }
            workflow_step_count += 1;
            *status_counts.entry(step.status.clone()).or_insert(0) += 1;
            let blockers = workflow_step_claim_blockers(&step, step.agent_id, generated_at);
            let claimable = blockers.is_empty();
            if claimable {
                claimable_count += 1;
            }
            items.push(TaskBoardItem {
                work_item_id: work_item.map(|item| item.id),
                work_item_title: work_item.map(|item| item.title.clone()),
                work_item_priority: work_item.map(|item| item.priority.clone()),
                workflow_run_id: run.id,
                workflow_definition_id,
                workflow_step_run_id: step.id,
                step_key: step.step_key,
                step_type: step.step_type,
                agent_id: step.agent_id,
                task_grant_id: step.task_grant_id,
                context_packet_id: step.context_packet_id,
                status: step.status,
                claimable,
                blockers,
                claimed_by_worker: step.claimed_by_worker,
                lease_expires_at: step.lease_expires_at,
                updated_at: step.updated_at,
            });
        }
    }
    items.sort_by_key(|item| item.updated_at);
    items.reverse();
    Ok(TaskBoardSnapshot {
        generated_at,
        work_item_count: visible_session_ids
            .map_or(work_items.len(), |_| counted_work_item_ids.len()),
        workflow_run_count: visible_session_ids
            .map_or(runs.len(), |_| visible_workflow_run_ids.len()),
        workflow_step_count,
        claimable_count,
        status_counts,
        items,
    })
}

pub(crate) async fn build_agent_inbox_snapshot(
    state: &AppState,
    agent_id: Uuid,
    visible_work_item_ids: Option<&HashSet<Uuid>>,
) -> Result<AgentInboxSnapshot, AppError> {
    let generated_at = Utc::now();
    let work_items = state
        .list_work_items()
        .await?
        .into_iter()
        .map(|item| (item.id, item))
        .collect::<HashMap<_, _>>();
    let mut entries = Vec::new();
    for run in state.list_workflow_runs().await? {
        let Some(workflow_definition_id) = run.workflow_definition_id else {
            continue;
        };
        let work_item = run.source_work_item_id.and_then(|work_item_id| {
            visible_work_item_ids
                .is_none_or(|visible| visible.contains(&work_item_id))
                .then(|| work_items.get(&work_item_id).cloned())
                .flatten()
        });
        for step in state.list_workflow_step_runs(run.id).await? {
            if step.agent_id != Some(agent_id) || workflow_step_status_terminal(&step.status) {
                continue;
            }
            let blockers = workflow_step_claim_blockers(&step, Some(agent_id), generated_at);
            entries.push(AgentInboxEntry {
                workflow_run_id: run.id,
                workflow_definition_id,
                workflow_step_run_id: step.id,
                step_key: step.step_key.clone(),
                step_type: step.step_type.clone(),
                status: step.status.clone(),
                task_grant_id: step.task_grant_id,
                context_packet_id: step.context_packet_id,
                work_item: work_item.clone(),
                claimable: blockers.is_empty(),
                blockers,
                claimed_by_worker: step.claimed_by_worker.clone(),
                lease_expires_at: step.lease_expires_at,
                input_summary: workflow_graph_console_summary(&step.input_payload),
                updated_at: step.updated_at,
            });
        }
    }
    entries.sort_by_key(|entry| entry.updated_at);
    entries.reverse();
    let claimable_count = entries.iter().filter(|entry| entry.claimable).count();
    Ok(AgentInboxSnapshot {
        agent_id,
        generated_at,
        entry_count: entries.len(),
        claimable_count,
        entries,
    })
}

pub(crate) fn workflow_step_claim_blockers(
    step: &WorkflowStepRun,
    expected_agent_id: Option<Uuid>,
    now: DateTime<Utc>,
) -> Vec<String> {
    let mut blockers = Vec::new();
    if workflow_step_status_terminal(&step.status) {
        blockers.push("terminal_status".to_string());
    }
    if step.status == "scheduled" {
        match step.scheduled_at {
            Some(scheduled_at) if scheduled_at > now => {
                blockers.push("scheduled_for_future".to_string())
            }
            Some(_) => blockers.push("scheduled_until_scheduler_activation".to_string()),
            None => blockers.push("scheduled_without_due_time".to_string()),
        }
    } else if step.status != "queued" {
        if step.status == "running" {
            if step
                .lease_expires_at
                .is_none_or(|lease_expires_at| lease_expires_at > now)
            {
                blockers.push("already_claimed".to_string());
            }
        } else {
            blockers.push(format!("status_{}", step.status));
        }
    }
    match (step.agent_id, expected_agent_id) {
        (None, _) => blockers.push("missing_agent_binding".to_string()),
        (Some(actual), Some(expected)) if actual != expected => {
            blockers.push("agent_mismatch".to_string())
        }
        _ => {}
    }
    if step.task_grant_id.is_none() {
        blockers.push("missing_task_grant".to_string());
    }
    blockers
}

pub(crate) fn workflow_graph_step_keys_visible_to_agents(
    definition: &WorkflowDefinition,
    visible_agent_ids: &HashSet<Uuid>,
) -> Result<(HashSet<String>, HashSet<String>), AppError> {
    let mut defined_step_keys = HashSet::new();
    let mut visible_step_keys = HashSet::new();
    for graph_step in definition
        .step_graph
        .get("steps")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let step_key = workflow_graph_step_key(graph_step)?;
        defined_step_keys.insert(step_key.clone());
        if workflow_graph_step_agent_id(definition, graph_step)?
            .is_none_or(|agent_id| visible_agent_ids.contains(&agent_id))
        {
            visible_step_keys.insert(step_key);
        }
    }
    Ok((defined_step_keys, visible_step_keys))
}

pub(crate) async fn build_workflow_run_graph_console(
    state: &AppState,
    run: &WorkflowRun,
    visible_session_ids: &HashSet<Uuid>,
    visible_agent_ids: &HashSet<Uuid>,
) -> Result<WorkflowRunGraphConsole, AppError> {
    let generated_at = Utc::now();
    let workflow_definition_id = run
        .workflow_definition_id
        .ok_or_else(|| AppError::not_found("direct session has no workflow graph"))?;
    let definition = state
        .get_workflow_definition(workflow_definition_id)
        .await?;
    let all_steps = state.list_workflow_step_runs(run.id).await?;
    let steps = all_steps
        .iter()
        .filter(|step| {
            visible_session_ids.contains(&step.session_id.unwrap_or(run.primary_session_id))
        })
        .collect::<Vec<_>>();
    let visible_step_ids = steps.iter().map(|step| step.id).collect::<HashSet<_>>();
    let visible_step_keys = steps
        .iter()
        .map(|step| step.step_key.clone())
        .collect::<HashSet<_>>();
    let materialized_step_keys = all_steps
        .iter()
        .map(|step| step.step_key.clone())
        .collect::<BTreeSet<_>>();
    let graph_steps = definition
        .step_graph
        .get("steps")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let (_, agent_visible_step_keys) =
        workflow_graph_step_keys_visible_to_agents(&definition, visible_agent_ids)?;
    let visible_declared_step_keys = agent_visible_step_keys
        .into_iter()
        .filter(|step_key| !materialized_step_keys.contains(step_key))
        .collect::<HashSet<_>>();
    let mut visible_node_keys = visible_step_keys.clone();
    visible_node_keys.extend(visible_declared_step_keys.iter().cloned());
    let transitions = state
        .list_workflow_transitions(run.id)
        .await?
        .into_iter()
        .filter(|transition| {
            transition
                .from_step_run_id
                .is_none_or(|step_id| visible_step_ids.contains(&step_id))
                && transition
                    .to_step_run_id
                    .is_none_or(|step_id| visible_step_ids.contains(&step_id))
                && transition
                    .from_step_key
                    .as_ref()
                    .is_none_or(|step_key| visible_node_keys.contains(step_key))
                && transition
                    .to_step_key
                    .as_ref()
                    .is_none_or(|step_key| visible_node_keys.contains(step_key))
        })
        .collect::<Vec<_>>();
    let mut status_counts = BTreeMap::new();
    let due_scheduled_count = steps
        .iter()
        .filter(|step| {
            step.status == "scheduled"
                && step
                    .scheduled_at
                    .is_some_and(|scheduled_at| scheduled_at <= generated_at)
        })
        .count();
    let mut nodes = steps
        .iter()
        .map(|step| -> Result<WorkflowGraphConsoleNode, AppError> {
            *status_counts.entry(step.status.clone()).or_insert(0) += 1;
            let graph_step = workflow_graph_step_by_key(&definition.step_graph, &step.step_key)?;
            let dependencies = graph_step
                .map(workflow_graph_step_dependencies)
                .transpose()?
                .unwrap_or_default()
                .into_iter()
                .filter(|step_key| visible_node_keys.contains(step_key))
                .collect();
            let definition_summary = graph_step
                .map(workflow_graph_console_summary)
                .unwrap_or_else(empty_json_object);
            Ok(WorkflowGraphConsoleNode {
                id: step.id,
                step_run_id: Some(step.id),
                step_key: step.step_key.clone(),
                step_type: step.step_type.clone(),
                status: step.status.clone(),
                declared: false,
                dependencies,
                agent_id: step.agent_id,
                task_grant_id: step.task_grant_id,
                context_packet_id: step.context_packet_id,
                claimed_by_worker: step.claimed_by_worker.clone(),
                lease_expires_at: step.lease_expires_at,
                scheduled_at: step.scheduled_at,
                due: step.status == "scheduled"
                    && step
                        .scheduled_at
                        .is_some_and(|scheduled_at| scheduled_at <= generated_at),
                started_at: step.started_at,
                completed_at: step.completed_at,
                definition_summary,
                input_summary: workflow_graph_console_summary(&step.input_payload),
                output_summary: workflow_graph_console_summary(&step.output_payload),
            })
        })
        .collect::<Result<Vec<_>, AppError>>()?;
    for graph_step in graph_steps {
        let step_key = workflow_graph_step_key(graph_step)?;
        if !visible_declared_step_keys.contains(&step_key) {
            continue;
        }
        let status = "declared".to_string();
        *status_counts.entry(status.clone()).or_insert(0) += 1;
        nodes.push(WorkflowGraphConsoleNode {
            id: workflow_graph_declared_node_id(run.id, &step_key),
            step_run_id: None,
            step_key: step_key.clone(),
            step_type: workflow_graph_step_type(graph_step),
            status,
            declared: true,
            dependencies: workflow_graph_step_dependencies(graph_step)?
                .into_iter()
                .filter(|step_key| visible_node_keys.contains(step_key))
                .collect(),
            agent_id: workflow_graph_step_agent_id(&definition, graph_step)?,
            task_grant_id: None,
            context_packet_id: None,
            claimed_by_worker: None,
            lease_expires_at: None,
            scheduled_at: None,
            due: false,
            started_at: None,
            completed_at: None,
            definition_summary: workflow_graph_console_summary(graph_step),
            input_summary: json!({
                "source": "workflow_definition",
                "graph_step": workflow_graph_console_summary(graph_step)
            }),
            output_summary: empty_json_object(),
        });
    }
    let mut edges = transitions
        .iter()
        .map(|transition| WorkflowGraphConsoleEdge {
            id: transition.id,
            from_step_key: transition.from_step_key.clone(),
            to_step_key: transition.to_step_key.clone(),
            transition_type: transition.transition_type.clone(),
            status: transition.status.clone(),
            declared: false,
            condition_summary: workflow_graph_console_summary(&transition.condition_payload),
            result_summary: workflow_graph_console_summary(&transition.result_payload),
            created_at: transition.created_at,
        })
        .collect::<Vec<_>>();
    for graph_step in graph_steps {
        let to_step_key = workflow_graph_step_key(graph_step)?;
        if !visible_declared_step_keys.contains(&to_step_key) {
            continue;
        }
        for from_step_key in workflow_graph_step_dependencies(graph_step)? {
            if !visible_node_keys.contains(&from_step_key) {
                continue;
            }
            edges.push(WorkflowGraphConsoleEdge {
                id: workflow_graph_declared_edge_id(run.id, &from_step_key, &to_step_key),
                from_step_key: Some(from_step_key),
                to_step_key: Some(to_step_key.clone()),
                transition_type: "declared_dependency".to_string(),
                status: "declared".to_string(),
                declared: true,
                condition_summary: workflow_graph_console_summary(graph_step),
                result_summary: empty_json_object(),
                created_at: generated_at,
            });
        }
    }
    Ok(WorkflowRunGraphConsole {
        workflow_run_id: run.id,
        workflow_definition_id,
        pack_installation_id: run.pack_installation_id,
        generated_at,
        status: run.status.clone(),
        node_count: nodes.len(),
        edge_count: edges.len(),
        due_scheduled_count,
        status_counts,
        nodes,
        edges,
    })
}

pub(crate) fn workflow_graph_declared_node_id(run_id: Uuid, step_key: &str) -> Uuid {
    workflow_graph_deterministic_uuid(run_id, "declared-node", &[step_key])
}

pub(crate) fn workflow_graph_declared_edge_id(
    run_id: Uuid,
    from_step_key: &str,
    to_step_key: &str,
) -> Uuid {
    workflow_graph_deterministic_uuid(run_id, "declared-edge", &[from_step_key, to_step_key])
}

pub(crate) fn workflow_graph_deterministic_uuid(run_id: Uuid, kind: &str, parts: &[&str]) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(b"mdn-agents-workflow-graph-console");
    hasher.update(run_id.as_bytes());
    hasher.update(kind.as_bytes());
    for part in parts {
        hasher.update([0]);
        hasher.update(part.as_bytes());
    }
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

pub(crate) fn workflow_graph_console_summary(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut summary = serde_json::Map::new();
            summary.insert("field_count".to_string(), json!(object.len()));
            let keys = object.keys().take(8).cloned().collect::<Vec<_>>();
            summary.insert("keys".to_string(), json!(keys));
            for key in [
                "source",
                "retry",
                "fan_in",
                "fan_out",
                "branch",
                "skip_reason",
                "error",
                "result",
            ] {
                if let Some(item) = object.get(key) {
                    summary.insert(key.to_string(), item.clone());
                }
            }
            Value::Object(summary)
        }
        Value::Array(items) => json!({"array_length": items.len()}),
        other => other.clone(),
    }
}
