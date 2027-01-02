use std::collections::HashSet;

use axum::{
    Json, Router,
    extract::{FromRequest, Path, Query, Request, State},
    http::HeaderMap,
    routing::{get, patch, post},
};
use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::store_workflows::WorkflowStartKey;
use crate::{
    AgentInboxSnapshot, AppError, AppState, AuthorizationRequest, CancelWorkflowRun,
    ClaimWorkflowStepRun, ClaimWorkflowStepRunResponse, CreateSession, CreateTaskGrant,
    CreateWorkflowDefinition, CreateWorkflowRun, CreateWorkflowStepRun, EventIngestionPolicy,
    FoundryTraceCorrelationReceipt, Permission, Principal, RecordFoundryTraceCorrelationRequest,
    Role, RunDueWorkflowSteps, RunWorkflowStepRun, RunWorkflowStepRunResponse,
    RuntimeAdapterCatalogEntry, RuntimeAdapterRegistry, SanitizedRuntimeBridgeTokenView,
    SessionStatus, TaskBoardSnapshot, TaskGrant, UpdateWorkflowDefinition, UpdateWorkflowStepRun,
    WorkflowDefinition, WorkflowDelegatedActionView, WorkflowDelegationStepView,
    WorkflowDelegationSummary, WorkflowRun, WorkflowRunDelegationReadback, WorkflowRunGraphConsole,
    WorkflowScheduledStepActivationRun, WorkflowStepRun, WorkflowTransition,
    WorkflowTransitionQuery, activate_due_workflow_steps_for_run,
    advance_workflow_graph_after_step_update, append_user_message_event,
    authorize_collection_request, authorize_request, authorize_workflow_step_session,
    build_agent_inbox_snapshot, build_task_board_snapshot, build_workflow_run_graph_console,
    claim_workflow_step_run as claim_workflow_step_run_inner, collect_session_runtime_refs,
    enforce_resource_scope, enforce_worker_environment_binding, enforce_worker_pool_binding,
    enqueue_session_loop, ensure_child_task_grant_within_parent_with_defaults,
    ensure_http_execution_process_role, ensure_primary_session_thread, ensure_session_event_exists,
    ensure_worker_process_role, issue_root_task_grant_for_workflow_run,
    materialize_workflow_graph_start_steps, new_audit_log, normalize_event_ingestion_policy,
    normalize_optional_runtime_adapter, normalize_optional_runtime_mode, normalize_optional_text,
    normalize_task_grant_risk_level, normalize_workflow_execution_strategy,
    normalize_workflow_release_state, normalize_workflow_run_status,
    normalize_workflow_trigger_type, principal_from_request, record_task_grant_issued,
    record_workflow_run_foundry_trace_correlation, record_workflow_step_run_created,
    record_workflow_step_run_updated, record_workflow_step_worker_started, require_non_empty,
    run_session_loop_with_lease_renewal, run_workflow_compensation_adapter_step,
    run_workflow_delegated_runtime_step, set_managed_session_status, task_grant_remaining_budgets,
    task_grant_session_matches, validate_retired_materialization_provenance_update,
    validate_task_grant_scope_objects, validate_workflow_execution_binding,
    validate_workflow_graph_definition_with_policy_defaults, visible_session_ids_for_principal,
    visible_work_items_for_principal, workflow_definition_agent_version_id,
    workflow_definition_step_graph_for_execution, workflow_graph_step_agent_id,
    workflow_graph_step_by_key, workflow_graph_step_keys_visible_to_agents,
    workflow_graph_step_requires_isolated_handoff_context,
    workflow_handoff_rules_has_retired_materialization, workflow_input_digest,
    workflow_run_execution_denial, workflow_run_owns_session, workflow_run_runtime_envelope,
    workflow_run_status_allows_execution, workflow_step_execution_owner,
    workflow_step_is_adapter_owned_compensation, workflow_step_run_is_handoff_approval_blocked,
    workflow_step_status_terminal, workflow_step_worker_message,
    workflow_transition_filter_from_query,
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/runtime-adapters", get(list_runtime_adapters))
        .route(
            "/api/workflow-definitions",
            get(list_workflow_definitions).post(create_workflow_definition),
        )
        .route(
            "/api/workflow-definitions/{id}",
            get(get_workflow_definition).patch(update_workflow_definition),
        )
        .route(
            "/api/workflow-runs",
            get(list_workflow_runs).post(create_workflow_run),
        )
        .route("/api/workflow-runs/{id}", get(get_workflow_run))
        .route(
            "/api/workflow-runs/{id}/delegation",
            get(get_workflow_run_delegation),
        )
        .route("/api/workflow-runs/{id}/cancel", post(cancel_workflow_run))
        .route(
            "/api/workflow-runs/{id}/foundry-trace-correlation",
            post(record_workflow_run_foundry_trace_correlation_handler),
        )
        .route(
            "/api/workflow-runs/{id}/transitions",
            get(list_workflow_transitions),
        )
        .route(
            "/api/workflow-runs/{id}/graph",
            get(get_workflow_run_graph_console),
        )
        .route(
            "/api/workflow-runs/{id}/scheduled-steps/run-due",
            post(run_due_workflow_steps),
        )
        .route(
            "/api/workflow-runs/{id}/steps",
            get(list_workflow_step_runs).post(create_workflow_step_run),
        )
        .route(
            "/api/workflow-step-runs/{id}",
            patch(update_workflow_step_run),
        )
        .route(
            "/api/workflow-step-runs/{id}/claim",
            post(claim_workflow_step_run),
        )
        .route(
            "/api/workflow-step-runs/{id}/run",
            post(run_workflow_step_run),
        )
        .route(
            "/api/workflow-runs/{id}/task-grants",
            get(list_workflow_task_grants).post(create_workflow_task_grant),
        )
        .route("/api/task-grants/{id}", get(get_task_grant))
        .route(
            "/api/task-grants/{id}/revoke-readonly-wake",
            post(revoke_readonly_wake),
        )
        .route("/api/task-board", get(get_task_board))
        .route("/api/agents/{id}/inbox", get(get_agent_inbox))
}

async fn authorized_workflow_session_ids(
    state: &AppState,
    headers: &HeaderMap,
    permission: Permission,
    run: &WorkflowRun,
) -> Result<(Principal, HashSet<Uuid>), AppError> {
    let principal = authorize_collection_request(state, headers, permission, "session").await?;
    let session_ids: HashSet<_> = state
        .list_sessions_open_to(&principal, permission)
        .await?
        .into_iter()
        .map(|session| session.id)
        .collect();
    if !session_ids.contains(&run.primary_session_id) {
        return Err(AppError::forbidden(
            "principal has no membership for the workflow primary session",
        ));
    }
    Ok((principal, session_ids))
}

pub(crate) async fn worker_get_task_board(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<TaskBoardSnapshot, AppError> {
    ensure_worker_process_role(state)?;
    let principal =
        authorize_collection_request(state, headers, Permission::SessionsRead, "task_board")
            .await?;
    if !principal.roles.contains(&Role::Worker) {
        return Err(AppError::forbidden(
            "worker task-board polling requires worker authentication",
        ));
    }
    let visible_session_ids = visible_session_ids_for_principal(state, &principal).await?;
    let visible_work_item_ids = visible_work_items_for_principal(state, &principal)
        .await?
        .into_iter()
        .map(|item| item.id)
        .collect();
    build_task_board_snapshot(
        state,
        Some(&visible_session_ids),
        Some(&visible_work_item_ids),
    )
    .await
}

pub(crate) async fn worker_run_workflow_step_run(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
    input: RunWorkflowStepRun,
) -> Result<RunWorkflowStepRunResponse, AppError> {
    ensure_worker_process_role(state)?;
    run_workflow_step_run_inner(state, id, headers, input).await
}

async fn run_workflow_step_run_inner(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
    mut input: RunWorkflowStepRun,
) -> Result<RunWorkflowStepRunResponse, AppError> {
    let principal = principal_from_request(state, headers).await?;
    input.worker_id = Some(workflow_step_execution_owner(&principal, headers)?);
    let lease_seconds = input.lease_seconds.unwrap_or(300);
    let current = state.get_workflow_step_run(id).await?;
    let run = state.get_workflow_run(current.workflow_run_id).await?;
    if run.stops_steps() {
        return Err(AppError::forbidden(
            workflow_run_execution_denial(&run.status)
                .unwrap_or("workflow run has stopped delegation"),
        ));
    }
    let session_id = authorize_workflow_step_session(state, headers, &current, &run).await?;
    enforce_worker_environment_binding(state, headers, session_id, current.environment_id).await?;
    enforce_worker_pool_binding(state, headers, session_id, current.environment_id).await?;
    if let Some(graph_step) = current.input_payload.get("graph_step") {
        crate::validate_step_output_executor(
            graph_step,
            &run.execution_strategy,
            &current.step_type,
        )?;
    }
    if workflow_step_is_adapter_owned_compensation(&current) {
        return run_workflow_compensation_adapter_step(state, headers, current, run, input)
            .await
            .map(|Json(response)| response);
    }
    if current.step_type == "delegated_runtime" || run.execution_strategy == "delegated_runtime" {
        return run_workflow_delegated_runtime_step(state, headers, current, run, input)
            .await
            .map(|Json(response)| response);
    }
    let agent_id = input
        .agent_id
        .or(current.agent_id)
        .ok_or_else(|| AppError::bad_request("workflow step run requires agent_id"))?;
    let worker_id = input
        .worker_id
        .clone()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            headers
                .get("x-mdn-agents-worker-id")
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("agent:{agent_id}"))
        });
    let claim = claim_workflow_step_run_inner(
        state,
        headers,
        current,
        run.clone(),
        ClaimWorkflowStepRun {
            agent_id,
            lease_seconds: input.lease_seconds,
        },
    )
    .await?;
    let session_id = claim.step.session_id.unwrap_or(run.primary_session_id);
    let before_refs = collect_session_runtime_refs(state, session_id).await?;
    record_workflow_step_worker_started(
        state,
        &run,
        &claim.step,
        &worker_id,
        claim.context_packet.id,
    )
    .await?;
    let trigger_event = append_user_message_event(
        state,
        session_id,
        workflow_step_worker_message(&claim.step, &claim.task_grant),
    )
    .await?;
    let queued = enqueue_session_loop(
        state,
        session_id,
        Some(trigger_event.id),
        "workflow.step.run",
    )
    .await?;
    let running = state.start_session_loop_job(queued.id, &worker_id).await?;
    state
        .append_event(
            "worker",
            Some(running.id),
            running.session_id,
            "session.loop.started",
            json!({
                "session_loop_job_id": running.id,
                "environment_id": running.environment_id,
                "worker_id": worker_id,
                "attempt_count": running.attempt_count,
                "workflow_step_run_id": claim.step.id
            }),
        )
        .await?;

    let result = run_session_loop_with_lease_renewal(
        state,
        &running,
        &worker_id,
        Some((claim.step.id, lease_seconds)),
    )
    .await;
    let settled = crate::settle_session_loop_attempt(
        state,
        &running,
        &worker_id,
        &result,
        Some(crate::WorkflowStepAttempt {
            run: &run,
            step: &claim.step,
            before_refs: &before_refs,
        }),
    )
    .await?;
    Ok(RunWorkflowStepRunResponse {
        step: settled
            .workflow_step
            .expect("workflow attempt returns its step"),
        task_grant: claim.task_grant,
        context_packet: claim.context_packet,
        session: settled.session,
        session_loop_job: settled.job,
    })
}

async fn list_workflow_definitions(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<Value>>, AppError> {
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::AgentsRead,
        "workflow_definitions",
    )
    .await?;
    let definitions = state.list_workflow_definitions().await?;
    if principal.roles.contains(&Role::Admin) {
        return Ok(Json(
            definitions
                .into_iter()
                .map(serde_json::to_value)
                .collect::<Result<Vec<_>, _>>()?,
        ));
    }
    let visible_agents: HashSet<_> = state
        .list_agents_visible_to(&principal)
        .await?
        .into_iter()
        .map(|agent| agent.id)
        .collect();
    // Operators need a launch catalog, not administrative workflow internals.
    Ok(Json(definitions.into_iter().filter(|definition| definition.release_state == "released" && visible_agents.contains(&definition.default_agent_id))
        .map(|definition| json!({
            "id": definition.id, "name": definition.name, "release_state": definition.release_state,
            "default_environment_id": definition.default_environment_id,
            "execution_strategy": definition.execution_strategy,
            "runtime_adapter": definition.runtime_adapter,
        })).collect()))
}

async fn get_workflow_definition(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<WorkflowDefinition>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "workflow_definition",
        Some(id),
    )
    .await?;
    Ok(Json(state.get_workflow_definition(id).await?))
}

async fn create_workflow_definition(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateWorkflowDefinition>,
) -> Result<Json<WorkflowDefinition>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "workflow_definitions",
        None,
    )
    .await?;
    let name = require_non_empty(input.name, "workflow definition name")?;
    let entrypoint = require_non_empty(input.entrypoint, "workflow definition entrypoint")?;
    let trigger_type = normalize_workflow_trigger_type(&input.trigger_type)?;
    let release_state = normalize_workflow_release_state(&input.release_state)?;
    state.get_agent(input.default_agent_id).await?;
    if let Some(environment_id) = input.default_environment_id {
        state.get_environment(environment_id).await?;
    }
    if !input.step_graph.is_object() {
        return Err(AppError::bad_request(
            "workflow definition step_graph must be a JSON object",
        ));
    }
    let mut input_graph = input.step_graph;
    crate::workflow_output::pin_definition_schemas(
        &state,
        input.pack_installation_id,
        &mut input_graph,
    )
    .await?;
    let active_policy = state.active_policy().await?;
    validate_workflow_graph_definition_with_policy_defaults(&input_graph, &active_policy.defaults)?;
    if !input.handoff_rules.is_object() {
        return Err(AppError::bad_request(
            "workflow definition handoff_rules must be a JSON object",
        ));
    }
    if workflow_handoff_rules_has_retired_materialization(&input.handoff_rules) {
        return Err(AppError::bad_request(
            "retired workflow materialization definitions can no longer be created",
        ));
    }
    let execution_strategy = normalize_workflow_execution_strategy(&input.execution_strategy)?;
    let runtime_adapter = normalize_optional_runtime_adapter(input.runtime_adapter)?;
    let runtime_mode = normalize_optional_runtime_mode(input.runtime_mode)?;
    let event_ingestion_policy = normalize_event_ingestion_policy(&input.event_ingestion_policy)?;
    validate_workflow_execution_binding(
        &execution_strategy,
        runtime_adapter.as_deref(),
        &input.runtime_capability_contract,
        &input_graph,
    )?;
    let step_graph =
        workflow_definition_step_graph_for_execution(&execution_strategy, &input_graph);
    let (pack_id, pack_version) = if let Some(installation_id) = input.pack_installation_id {
        let installation = state
            .get_workflow_pack_installation(installation_id)
            .await?;
        (Some(installation.pack_id), Some(installation.version))
    } else {
        (None, None)
    };
    let now = Utc::now();
    let definition = state
        .create_workflow_definition(WorkflowDefinition {
            id: Uuid::new_v4(),
            pack_installation_id: input.pack_installation_id,
            pack_id,
            pack_version,
            name,
            entrypoint,
            trigger_type,
            default_agent_id: input.default_agent_id,
            default_environment_id: input.default_environment_id,
            input_schema_ref: input.input_schema_ref,
            output_schema_ref: input.output_schema_ref,
            step_graph,
            handoff_rules: input.handoff_rules,
            execution_strategy,
            runtime_adapter,
            runtime_mode,
            runtime_capability_contract: input.runtime_capability_contract,
            event_ingestion_policy,
            approval_policy_ref: input.approval_policy_ref,
            eval_gate_refs: input.eval_gate_refs,
            release_state,
            created_at: now,
            updated_at: now,
            archived_at: None,
        })
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "workflow_definition.created",
            "workflow_definition",
            Some(definition.id),
            json!({
                "name": definition.name,
                "entrypoint": definition.entrypoint,
                "default_agent_id": definition.default_agent_id,
                "pack_installation_id": definition.pack_installation_id,
                "execution_strategy": definition.execution_strategy,
                "runtime_adapter": definition.runtime_adapter,
                "runtime_mode": definition.runtime_mode,
                "event_ingestion_policy": definition.event_ingestion_policy,
                "release_state": definition.release_state
            }),
        ))
        .await?;
    Ok(Json(definition))
}

async fn update_workflow_definition(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<UpdateWorkflowDefinition>,
) -> Result<Json<WorkflowDefinition>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "workflow_definition",
        Some(id),
    )
    .await?;
    let mut definition = state.get_workflow_definition(id).await?;
    let retired_materialization =
        workflow_handoff_rules_has_retired_materialization(&definition.handoff_rules);
    let mut changed_fields = Vec::new();

    if let Some(name) = input.name {
        definition.name = require_non_empty(name, "workflow definition name")?;
        changed_fields.push("name");
    }
    if let Some(entrypoint) = input.entrypoint {
        definition.entrypoint = require_non_empty(entrypoint, "workflow definition entrypoint")?;
        changed_fields.push("entrypoint");
    }
    if let Some(trigger_type) = input.trigger_type {
        definition.trigger_type = normalize_workflow_trigger_type(&trigger_type)?;
        changed_fields.push("trigger_type");
    }
    if let Some(default_agent_id) = input.default_agent_id {
        state.get_agent(default_agent_id).await?;
        definition.default_agent_id = default_agent_id;
        changed_fields.push("default_agent_id");
    }
    if let Some(default_environment_id) = input.default_environment_id {
        if let Some(environment_id) = default_environment_id {
            state.get_environment(environment_id).await?;
        }
        definition.default_environment_id = default_environment_id;
        changed_fields.push("default_environment_id");
    }
    if let Some(input_schema_ref) = input.input_schema_ref {
        definition.input_schema_ref = input_schema_ref.and_then(normalize_optional_text);
        changed_fields.push("input_schema_ref");
    }
    if let Some(output_schema_ref) = input.output_schema_ref {
        definition.output_schema_ref = output_schema_ref.and_then(normalize_optional_text);
        changed_fields.push("output_schema_ref");
    }
    if let Some(mut step_graph) = input.step_graph {
        if !step_graph.is_object() {
            return Err(AppError::bad_request(
                "workflow definition step_graph must be a JSON object",
            ));
        }
        crate::workflow_output::pin_definition_schemas(
            &state,
            definition.pack_installation_id,
            &mut step_graph,
        )
        .await?;
        let active_policy = state.active_policy().await?;
        validate_workflow_graph_definition_with_policy_defaults(
            &step_graph,
            &active_policy.defaults,
        )?;
        definition.step_graph = step_graph;
        changed_fields.push("step_graph");
    }
    if let Some(handoff_rules) = input.handoff_rules {
        if !handoff_rules.is_object() {
            return Err(AppError::bad_request(
                "workflow definition handoff_rules must be a JSON object",
            ));
        }
        validate_retired_materialization_provenance_update(
            &definition.handoff_rules,
            &handoff_rules,
        )?;
        definition.handoff_rules = handoff_rules;
        changed_fields.push("handoff_rules");
    }
    if let Some(execution_strategy) = input.execution_strategy {
        definition.execution_strategy = normalize_workflow_execution_strategy(&execution_strategy)?;
        changed_fields.push("execution_strategy");
    }
    if let Some(runtime_adapter) = input.runtime_adapter {
        definition.runtime_adapter = normalize_optional_runtime_adapter(runtime_adapter)?;
        changed_fields.push("runtime_adapter");
    }
    if let Some(runtime_mode) = input.runtime_mode {
        definition.runtime_mode = normalize_optional_runtime_mode(runtime_mode)?;
        changed_fields.push("runtime_mode");
    }
    if let Some(runtime_capability_contract) = input.runtime_capability_contract {
        if !runtime_capability_contract.is_object() {
            return Err(AppError::bad_request(
                "runtime_capability_contract must be a JSON object",
            ));
        }
        definition.runtime_capability_contract = runtime_capability_contract;
        changed_fields.push("runtime_capability_contract");
    }
    if let Some(event_ingestion_policy) = input.event_ingestion_policy {
        definition.event_ingestion_policy =
            normalize_event_ingestion_policy(&event_ingestion_policy)?;
        changed_fields.push("event_ingestion_policy");
    }
    validate_workflow_execution_binding(
        &definition.execution_strategy,
        definition.runtime_adapter.as_deref(),
        &definition.runtime_capability_contract,
        &definition.step_graph,
    )?;
    definition.step_graph = workflow_definition_step_graph_for_execution(
        &definition.execution_strategy,
        &definition.step_graph,
    );
    if let Some(approval_policy_ref) = input.approval_policy_ref {
        definition.approval_policy_ref = approval_policy_ref.and_then(normalize_optional_text);
        changed_fields.push("approval_policy_ref");
    }
    if let Some(eval_gate_refs) = input.eval_gate_refs {
        definition.eval_gate_refs = eval_gate_refs
            .into_iter()
            .filter_map(normalize_optional_text)
            .collect();
        changed_fields.push("eval_gate_refs");
    }
    if let Some(release_state) = input.release_state {
        let release_state = normalize_workflow_release_state(&release_state)?;
        if retired_materialization && release_state == "released" {
            return Err(AppError::forbidden(
                "retired workflow materializations cannot be released through generic workflow definition updates; publish a Workflow Pack with release gates",
            ));
        }
        definition.release_state = release_state;
        changed_fields.push("release_state");
    }

    if changed_fields.is_empty() {
        return Ok(Json(definition));
    }

    let now = Utc::now();
    definition.updated_at = now;
    if definition.release_state == "archived" {
        definition.archived_at = Some(now);
    }
    let updated = state.update_workflow_definition(definition).await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "workflow_definition.updated",
            "workflow_definition",
            Some(updated.id),
            json!({
                "changed_fields": changed_fields,
                "name": updated.name,
                "entrypoint": updated.entrypoint,
                "default_agent_id": updated.default_agent_id,
                "pack_installation_id": updated.pack_installation_id,
                "execution_strategy": updated.execution_strategy,
                "runtime_adapter": updated.runtime_adapter,
                "runtime_mode": updated.runtime_mode,
                "event_ingestion_policy": updated.event_ingestion_policy,
                "release_state": updated.release_state
            }),
        ))
        .await?;
    Ok(Json(updated))
}

async fn list_workflow_runs(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<WorkflowRun>>, AppError> {
    let principal =
        authorize_collection_request(&state, &headers, Permission::SessionsRead, "workflow_runs")
            .await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    Ok(Json(
        state
            .list_workflow_runs()
            .await?
            .into_iter()
            .filter(|run| visible_session_ids.contains(&run.primary_session_id))
            .collect(),
    ))
}

async fn list_runtime_adapters(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<RuntimeAdapterCatalogEntry>>, AppError> {
    authorize_collection_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "runtime_adapter",
    )
    .await?;
    Ok(Json(RuntimeAdapterRegistry::catalog()))
}

async fn get_workflow_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<WorkflowRun>, AppError> {
    let run = state.get_workflow_run(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(run.primary_session_id),
    )
    .await?;
    Ok(Json(run))
}

async fn get_workflow_run_delegation(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<WorkflowRunDelegationReadback>, AppError> {
    let principal =
        authorize_collection_request(&state, &headers, Permission::SessionsRead, "session").await?;
    let run = state.get_workflow_run(id).await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    if !visible_session_ids.contains(&run.primary_session_id) {
        return Err(AppError::forbidden(
            "principal has no membership for the workflow primary session",
        ));
    }
    let now = Utc::now();

    let steps: Vec<WorkflowDelegationStepView> = state
        .list_workflow_step_runs(id)
        .await?
        .into_iter()
        .filter(|step| {
            visible_session_ids.contains(&step.session_id.unwrap_or(run.primary_session_id))
        })
        .map(|step| WorkflowDelegationStepView {
            id: step.id,
            step_key: step.step_key,
            step_type: step.step_type,
            status: step.status,
            session_id: step.session_id,
            task_grant_id: step.task_grant_id,
            context_packet_id: step.context_packet_id,
            claimed_by_worker: step.claimed_by_worker,
            active_attempt_id: step.active_attempt_id,
            external_run_ref: step.external_run_ref,
            runtime_event_cursor: step.runtime_event_cursor,
            resume_after_event_seq: step.resume_after_event_seq,
            lease_expires_at: step.lease_expires_at,
            started_at: step.started_at,
            completed_at: step.completed_at,
            updated_at: step.updated_at,
        })
        .collect();

    let bridge_tokens: Vec<SanitizedRuntimeBridgeTokenView> = state
        .list_runtime_bridge_tokens_for_workflow_run(id)
        .await?
        .into_iter()
        .filter(|token| visible_session_ids.contains(&token.session_id))
        .map(|token| {
            let active = token.revoked_at.is_none() && token.expires_at > now;
            SanitizedRuntimeBridgeTokenView {
                id: token.id,
                workflow_run_id: token.workflow_run_id,
                workflow_step_run_id: token.workflow_step_run_id,
                session_id: token.session_id,
                task_grant_id: token.task_grant_id,
                context_packet_id: token.context_packet_id,
                parent_bridge_token_id: token.parent_bridge_token_id,
                attempt_id: token.attempt_id,
                worker_id: token.worker_id,
                adapter_name: token.adapter_name,
                allowed_surface: token.allowed_surface,
                active,
                expires_at: token.expires_at,
                revoked_at: token.revoked_at,
                revoked_reason: token.revoked_reason,
                last_used_at: token.last_used_at,
                created_at: token.created_at,
            }
        })
        .collect();

    let delegated_actions: Vec<WorkflowDelegatedActionView> = state
        .list_runtime_delegated_actions_for_workflow_run(id)
        .await?
        .into_iter()
        .filter(|action| visible_session_ids.contains(&action.session_id))
        .map(|action| WorkflowDelegatedActionView {
            id: action.id,
            workflow_step_run_id: action.workflow_step_run_id,
            session_id: action.session_id,
            attempt_id: action.attempt_id,
            idempotency_key: action.idempotency_key,
            action_kind: action.action_kind,
            tool_name: action.tool_name,
            tool_call_id: action.tool_call_id,
            approval_id: action.approval_id,
            status: action.status,
            created_at: action.created_at,
            updated_at: action.updated_at,
        })
        .collect();

    let active_bridge_token_count = bridge_tokens.iter().filter(|token| token.active).count();
    let revoked_bridge_token_count = bridge_tokens
        .iter()
        .filter(|token| token.revoked_at.is_some())
        .count();
    let expired_bridge_token_count = bridge_tokens
        .iter()
        .filter(|token| token.revoked_at.is_none() && !token.active)
        .count();
    let waiting_approval_action_count = delegated_actions
        .iter()
        .filter(|action| action.status == "waiting_approval")
        .count();
    let outcome_unknown_action_count = delegated_actions
        .iter()
        .filter(|action| action.status == "outcome_unknown")
        .count();

    let run_cancellable = !matches!(
        run.status.as_str(),
        "completed" | "failed" | "canceled" | "cancelled" | "skipped"
    ) && !matches!(
        run.delegation_status.as_deref(),
        Some("cancel_requested" | "cancelled")
    );
    let cancel_allowed = if run_cancellable {
        let cancel_auth_request = AuthorizationRequest {
            tenant_id: state.current_tenant_id(),
            permission: Permission::SessionsRun,
            resource_type: "session".to_string(),
            resource_id: Some(run.primary_session_id),
        };
        state
            .authorizer
            .authorize(&principal, &cancel_auth_request)
            .await
            .is_ok()
            && enforce_resource_scope(&state, &principal, &cancel_auth_request)
                .await
                .is_ok()
    } else {
        false
    };

    let adapter_capabilities = run
        .runtime_adapter
        .as_deref()
        .and_then(RuntimeAdapterRegistry::descriptor)
        .map(|descriptor| descriptor.capabilities);
    let event_ingestion_policy = EventIngestionPolicy::from_runtime_envelope(&run.runtime_envelope);
    let runtime_capability_contract = run
        .runtime_envelope
        .get("runtime_capability_contract")
        .cloned()
        .unwrap_or_else(|| json!({}));

    Ok(Json(WorkflowRunDelegationReadback {
        workflow_run_id: run.id,
        primary_session_id: run.primary_session_id,
        status: run.status,
        execution_strategy: run.execution_strategy,
        runtime_adapter: run.runtime_adapter,
        runtime_mode: run.runtime_mode,
        delegation_status: run.delegation_status,
        external_run_ref: run.external_run_ref,
        runtime_event_cursor: run.runtime_event_cursor,
        event_ingestion_policy,
        runtime_capability_contract,
        adapter_capabilities,
        summary: WorkflowDelegationSummary {
            step_count: steps.len(),
            active_bridge_token_count,
            revoked_bridge_token_count,
            expired_bridge_token_count,
            delegated_action_count: delegated_actions.len(),
            waiting_approval_action_count,
            outcome_unknown_action_count,
            cancel_allowed,
        },
        steps,
        bridge_tokens,
        delegated_actions,
    }))
}

async fn cancel_workflow_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<CancelWorkflowRun>>,
) -> Result<Json<WorkflowRun>, AppError> {
    let current = state.get_workflow_run(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(current.primary_session_id),
    )
    .await?;
    let principal = principal_from_request(&state, &headers).await?;
    let reason = input
        .and_then(|Json(body)| body.reason)
        .and_then(normalize_optional_text)
        .unwrap_or_else(|| "cancelled by operator".to_string());
    let (updated, newly_cancelled, has_running_step, mut pending_turns) =
        state.request_workflow_run_cancellation(id).await?;
    let revoked_bridge_tokens = state
        .revoke_runtime_bridge_tokens_for_run(updated.id, "workflow_run_cancelled")
        .await;
    if newly_cancelled {
        let mut remote_interrupt_state = None;
        let mut interrupted_turns = serde_json::Map::new();
        if let Some(config) = state.codex_app_server_config.as_ref() {
            pending_turns.sort_unstable();
            pending_turns.dedup();
            for external_ref in pending_turns
                .iter()
                .filter(|value| !value.trim().is_empty())
            {
                let turn_id = external_ref
                    .split_once(':')
                    .map(|(_, turn_id)| turn_id)
                    .unwrap_or(external_ref);
                match state
                    .codex_app_server_client
                    .interrupt_turn(config, turn_id)
                    .await
                {
                    Ok(response) => {
                        let status = response.status.unwrap_or_else(|| "interrupted".to_string());
                        if response.turn_id == turn_id
                            && matches!(
                                status.as_str(),
                                "interrupted" | "cancelled" | "canceled" | "completed"
                            )
                        {
                            interrupted_turns.insert(external_ref.clone(), json!(status));
                        }
                        remote_interrupt_state.get_or_insert(status);
                    }
                    Err(error) => {
                        // Continue with the other turns and preserve a failure in the audit.
                        remote_interrupt_state = Some(format!("interrupt_error:{}", error.message));
                    }
                }
            }
        }
        // Only the caller that changed the run records the decision. Record
        // it before returning any cleanup error so a retry can finish the work.
        let revoked_bridge_tokens = revoked_bridge_tokens.as_ref().ok();
        let event_type = if has_running_step
            && updated.delegation_status.as_deref() == Some("cancel_requested")
        {
            "workflow.run.cancel_requested"
        } else {
            "workflow.run.cancelled"
        };
        state
            .append_event(
                "user",
                Some(updated.id),
                updated.primary_session_id,
                event_type,
                json!({
                    "workflow_run_id": updated.id,
                    "status": updated.status,
                    "delegation_status": updated.delegation_status,
                    "external_run_ref": updated.external_run_ref,
                    "reason": reason,
                    "requested_by": principal.subject_id,
                    "has_running_step": has_running_step,
                    "revoked_bridge_tokens": revoked_bridge_tokens,
                    "remote_interrupt_state": remote_interrupt_state,
                }),
            )
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(updated.primary_session_id),
                "user",
                Some(updated.id),
                event_type,
                "workflow_run",
                Some(updated.id),
                json!({
                    "status": updated.status,
                    "delegation_status": updated.delegation_status,
                    "external_run_ref": updated.external_run_ref,
                    "reason": reason,
                    "requested_by": principal.subject_id,
                    "has_running_step": has_running_step,
                    "revoked_bridge_tokens": revoked_bridge_tokens,
                    "remote_interrupt_state": remote_interrupt_state,
                    "interrupted_turns": interrupted_turns,
                }),
            ))
            .await?;
    }
    revoked_bridge_tokens?;
    state
        .close_active_task_grants_for_workflow_run(updated.id, "cancelled")
        .await?;
    end_unfinished_workflow_sessions(
        &state,
        &updated,
        SessionStatus::Terminated,
        "workflow run cancelled",
    )
    .await?;
    Ok(Json(updated))
}

pub(crate) fn workflow_start_key(
    headers: &HeaderMap,
    principal: &Principal,
    input: &CreateWorkflowRun,
) -> Result<Option<WorkflowStartKey>, AppError> {
    use sha2::{Digest, Sha256};
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(value) = values.next() else {
        if principal.roles.contains(&Role::RunStarter) {
            return Err(AppError::bad_request(
                "run_starter requires Idempotency-Key",
            ));
        }
        return Ok(None);
    };
    if values.next().is_some()
        || !(1..=200).contains(&value.len())
        || !value.as_bytes().iter().all(u8::is_ascii_graphic)
    {
        return Err(AppError::bad_request(
            "supply one Idempotency-Key with 1 to 200 visible ASCII characters",
        ));
    }
    // Value maps are sorted. Keep the parsed integers intact and let future
    // optional fields default to null without changing an existing key.
    let mut request = serde_json::to_value(input)?;
    if let Value::Object(fields) = &mut request {
        fields.retain(|_, value| !value.is_null());
    }
    let canonical = serde_json::to_vec(&request)?;
    Ok(Some(WorkflowStartKey {
        subject: principal.subject_id.clone(),
        key: value
            .to_str()
            .map_err(|_| AppError::bad_request("invalid Idempotency-Key"))?
            .to_owned(),
        digest: format!("{:x}", Sha256::digest(canonical)),
    }))
}

async fn end_unfinished_workflow_sessions(
    state: &AppState,
    run: &WorkflowRun,
    status: SessionStatus,
    reason: &str,
) -> Result<(), AppError> {
    let steps = state.list_workflow_step_runs(run.id).await?;
    let cancelling = status == SessionStatus::Terminated;
    let mut sessions = HashSet::from([run.primary_session_id]);
    sessions.extend(
        steps
            .iter()
            .filter(|step| {
                cancelling || !matches!(step.status.as_str(), "completed" | "failed" | "skipped")
            })
            .filter_map(|step| step.session_id),
    );
    if cancelling {
        // Remove these sessions last because other steps can share them.
        let now = Utc::now();
        for step in steps {
            if (run.execution_strategy == "delegated_runtime"
                || step.step_type == "delegated_runtime")
                && !workflow_step_status_terminal(&step.status)
                && step.lease_expires_at.is_some_and(|expires| expires > now)
            {
                sessions.remove(&step.session_id.unwrap_or(run.primary_session_id));
            }
        }
    }
    let mut first_error = None;
    for id in sessions {
        if let Err(err) = set_managed_session_status(state, id, status.clone(), reason).await {
            first_error.get_or_insert(err);
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn fail_workflow_initialization(
    state: &AppState,
    run: &WorkflowRun,
    reason: &str,
) -> Result<(WorkflowRun, bool), AppError> {
    let (ended, changed) = match state
        .finish_workflow_initialization(run, Err(reason))
        .await?
    {
        Some(failed) => (failed, true),
        None => (state.get_workflow_run(run.id).await?, false),
    };
    // Only failed starts own this cleanup. A cancelled run can still have
    // a leased step even when the run itself has no start time.
    if ended.status == "failed" && ended.started_at.is_none() {
        state
            .close_active_task_grants_for_workflow_run(ended.id, "cancelled")
            .await?;
        end_unfinished_workflow_sessions(
            state,
            &ended,
            SessionStatus::Failed,
            "workflow run initialization failed",
        )
        .await?;
    }
    Ok((ended, changed))
}

async fn authorize_start_agent(
    state: &AppState,
    principal: &Principal,
    id: Uuid,
) -> Result<(), AppError> {
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: if principal.roles.contains(&Role::RunStarter) {
            Permission::StartWorkflowRun
        } else {
            Permission::SessionsWrite
        },
        resource_type: "agent".into(),
        resource_id: Some(id),
    };
    state.authorizer.authorize(principal, &request).await?;
    crate::enforce_resource_scope(state, principal, &request).await
}

async fn replay_workflow_start(
    state: &AppState,
    principal: &Principal,
    key: Option<&WorkflowStartKey>,
) -> Result<Option<Json<WorkflowRun>>, AppError> {
    let Some(key) = key else {
        return Ok(None);
    };
    let Some((mut run, digest)) = state.workflow_run_for_key(key).await? else {
        return Ok(None);
    };
    // The definition can now point to another agent. A replay reads the
    // original run and may also finish its cleanup.
    let session = state.get_session(run.primary_session_id).await?;
    authorize_start_agent(state, principal, session.agent_id).await?;
    if digest != key.digest {
        return Err(AppError::conflict(
            "Idempotency-Key already used with a different workflow request",
        )
        .with_error_code("idempotency_key_reused"));
    }
    let stale =
        run.status == "initializing" && run.created_at < Utc::now() - chrono::Duration::minutes(5);
    let interrupted = run.started_at.is_none() && run.status == "failed";
    if stale || interrupted {
        (run, _) =
            fail_workflow_initialization(state, &run, "workflow initialization timed out").await?;
    }
    Ok(Some(Json(run)))
}

pub(crate) async fn start_granted_workflow_run(
    state: &AppState,
    run: &WorkflowRun,
    definition: &WorkflowDefinition,
    session: &crate::Session,
    root_grant: &crate::TaskGrant,
) -> Result<WorkflowRun, AppError> {
    let linked_run = state
        .update_workflow_run_root_task_grant(run.id, root_grant.id)
        .await?;
    if linked_run.status != "initializing" {
        return Err(AppError::conflict(
            "workflow initialization has already ended",
        ));
    }
    materialize_workflow_graph_start_steps(state, definition, &linked_run, session, root_grant)
        .await
}

async fn create_workflow_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
) -> axum::response::Result<Json<WorkflowRun>> {
    let principal = crate::workflow_start_principal(&state, &headers).await?;
    let input = if principal.roles.contains(&Role::RunStarter) {
        // Inspect the original keys, including unknown fields and explicit nulls.
        let Json(raw) = Json::<Value>::from_request(request, &state).await?;
        let fields = raw
            .as_object()
            .ok_or_else(|| AppError::bad_request("run_starter requires a JSON object"))?;
        if let Some(field) = fields.keys().find(|key| {
            !matches!(
                key.as_str(),
                "workflow_definition_id" | "title" | "input_payload"
            )
        }) {
            return Err(AppError::bad_request(format!("run_starter cannot set {field}")).into());
        }
        serde_json::from_value(raw).map_err(|e| AppError::bad_request(e.to_string()))?
    } else {
        Json::<CreateWorkflowRun>::from_request(request, &state)
            .await?
            .0
    };
    Ok(start_workflow_run(state, headers, principal, input).await?)
}

async fn start_workflow_run(
    state: AppState,
    headers: HeaderMap,
    principal: Principal,
    input: CreateWorkflowRun,
) -> Result<Json<WorkflowRun>, AppError> {
    let definition = state
        .workflow_definition_for_start(
            input.workflow_definition_id,
            headers.contains_key("idempotency-key"),
        )
        .await?;
    let starter = principal.roles.contains(&Role::RunStarter);
    authorize_start_agent(&state, &principal, definition.default_agent_id).await?;
    let key = workflow_start_key(&headers, &principal, &input)?;
    // A replay can return a run or finish its cleanup. Check the item first.
    if let Some(work_item_id) = input.source_work_item_id {
        let item = state.get_work_item(work_item_id).await?;
        crate::enforce_work_item_scope(
            &state,
            &principal,
            Permission::SessionsWrite,
            item.team_id,
            item.project_id,
        )
        .await?;
    }
    if let Some(existing) = replay_workflow_start(&state, &principal, key.as_ref()).await? {
        return Ok(existing);
    }
    if definition.archived_at.is_some() {
        return Err(AppError::not_found("workflow definition not found"));
    }
    if starter && definition.trigger_type != "api" {
        return Err(AppError::forbidden("run_starter requires an api trigger"));
    }
    if definition.release_state != "released" {
        return Err(AppError::bad_request(
            "workflow run requires a released workflow definition",
        ));
    }
    if let Some(source_event_id) = input.source_event_id {
        ensure_session_event_exists(&state, source_event_id).await?;
    }
    let environment_id = input.environment_id.or(definition.default_environment_id);
    if let Some(environment_id) = environment_id {
        state.get_environment(environment_id).await?;
    }
    let title = input
        .title
        .filter(|title| !title.trim().is_empty())
        .unwrap_or_else(|| format!("Workflow: {}", definition.name));
    let input_digest = workflow_input_digest(&input.input_payload);
    let execution_strategy = input
        .execution_strategy
        .as_deref()
        .map(normalize_workflow_execution_strategy)
        .transpose()?
        .unwrap_or_else(|| definition.execution_strategy.clone());
    let runtime_adapter = match input.runtime_adapter {
        Some(runtime_adapter) => normalize_optional_runtime_adapter(Some(runtime_adapter))?,
        None => definition.runtime_adapter.clone(),
    };
    let runtime_mode = match input.runtime_mode {
        Some(runtime_mode) => normalize_optional_runtime_mode(Some(runtime_mode))?,
        None => definition.runtime_mode.clone(),
    };
    validate_workflow_execution_binding(
        &execution_strategy,
        runtime_adapter.as_deref(),
        &definition.runtime_capability_contract,
        &definition.step_graph,
    )?;
    let external_run_ref = input.external_run_ref.and_then(normalize_optional_text);
    let runtime_event_cursor = input.runtime_event_cursor.and_then(normalize_optional_text);
    let delegation_status =
        (execution_strategy == "delegated_runtime").then_some("submitted".to_string());
    let runtime_envelope = workflow_run_runtime_envelope(
        &definition,
        &execution_strategy,
        runtime_adapter.as_deref(),
        runtime_mode.as_deref(),
        external_run_ref.as_deref(),
        &input.runtime_envelope,
    );
    let session_input = CreateSession {
        agent_id: definition.default_agent_id,
        environment_id,
        title,
        message: None,
    };
    let acts_for = if starter {
        None
    } else {
        crate::session_person::named_subject(&headers)
    };
    let session = state
        .create_workflow_session(
            session_input,
            definition.id,
            workflow_definition_agent_version_id(&definition, definition.default_agent_id)?,
            acts_for,
        )
        .await?;
    if let Err(error) = ensure_primary_session_thread(&state, session.id).await {
        let _ = set_managed_session_status(
            &state,
            session.id,
            SessionStatus::Failed,
            "workflow run initialization failed before primary thread creation",
        )
        .await;
        return Err(error);
    }
    let now = Utc::now();
    let run = match state
        .insert_workflow_run(
            WorkflowRun {
                id: Uuid::new_v4(),
                workflow_definition_id: Some(definition.id),
                pack_installation_id: definition.pack_installation_id,
                source_event_id: input.source_event_id,
                source_work_item_id: input.source_work_item_id,
                source_schedule_id: input.source_schedule_id,
                status: "initializing".to_string(),
                primary_session_id: session.id,
                root_task_grant_id: None,
                input_payload: input.input_payload,
                input_digest,
                execution_strategy,
                runtime_adapter,
                runtime_mode,
                delegation_status,
                external_run_ref,
                runtime_event_cursor,
                runtime_envelope,
                started_at: None,
                completed_at: None,
                audit_trace_id: None,
                created_at: now,
                updated_at: now,
            },
            key.as_ref(),
        )
        .await
    {
        Ok(Some(run)) => run,
        result => {
            let closed = set_managed_session_status(
                &state,
                session.id,
                SessionStatus::Failed,
                "workflow run persistence failed",
            )
            .await;
            let _ = result?;
            closed?;
            return replay_workflow_start(&state, &principal, key.as_ref())
                .await?
                .ok_or_else(|| AppError::internal("workflow start winner is missing"));
        }
    };
    let grant = issue_root_task_grant_for_workflow_run(&state, &run, &definition, &session).await;
    let issued_root = grant.as_ref().ok().map(|grant| grant.id);
    let initialized = match grant {
        Ok(root) => start_granted_workflow_run(&state, &run, &definition, &session, &root).await,
        Err(error) => Err(error),
    };
    finish_workflow_start(&state, &run, issued_root, initialized).await
}

pub(crate) async fn finish_workflow_start(
    state: &AppState,
    run: &WorkflowRun,
    issued_root: Option<Uuid>,
    initialized: Result<WorkflowRun, AppError>,
) -> Result<Json<WorkflowRun>, AppError> {
    let run = match initialized {
        Ok(run) => run,
        Err(error) => {
            let (stored, changed) =
                fail_workflow_initialization(state, run, &error.message).await?;
            if changed {
                return Err(error);
            }
            // The operator owns cancellation. Only retire the root we issued
            // and its initial graph grants. A replay never takes this path.
            if matches!(stored.status.as_str(), "cancelled" | "canceled")
                && let Some(root) = issued_root
            {
                for grant in state.list_task_grants_for_workflow_run(stored.id).await? {
                    if grant.status == "active"
                        && (grant.id == root
                            || (grant.parent_grant_id == Some(root)
                                && grant.workflow_step_run_id.is_some()
                                && grant.source_handoff_id.is_none()
                                && grant.issuer_subject == "system"))
                    {
                        state
                            .update_task_grant_status(grant.id, "cancelled")
                            .await?;
                    }
                }
            }
            if matches!(stored.status.as_str(), "failed" | "cancelled" | "canceled") {
                return Err(AppError::conflict(
                    "workflow initialization has already ended",
                ));
            }
            // A step advanced the run, or the final commit lost its response.
            stored
        }
    };
    state
        .append_event(
            "system",
            Some(run.id),
            run.primary_session_id,
            "workflow.run.created",
            json!({
                "workflow_run_id": run.id,
                "workflow_definition_id": run.workflow_definition_id,
                "pack_installation_id": run.pack_installation_id,
                "root_task_grant_id": run.root_task_grant_id,
                "input_digest": run.input_digest,
                "execution_strategy": run.execution_strategy,
                "runtime_adapter": run.runtime_adapter,
                "runtime_mode": run.runtime_mode,
                "delegation_status": run.delegation_status,
                "external_run_ref": run.external_run_ref,
                "status": run.status
            }),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(run.primary_session_id),
            "system",
            Some(run.id),
            "workflow_run.created",
            "workflow_run",
            Some(run.id),
            json!({
                "workflow_definition_id": run.workflow_definition_id,
                "pack_installation_id": run.pack_installation_id,
                "primary_session_id": run.primary_session_id,
                "root_task_grant_id": run.root_task_grant_id,
                "input_digest": run.input_digest,
                "execution_strategy": run.execution_strategy,
                "runtime_adapter": run.runtime_adapter,
                "runtime_mode": run.runtime_mode,
                "delegation_status": run.delegation_status,
                "external_run_ref": run.external_run_ref
            }),
        ))
        .await?;
    Ok(Json(run))
}

async fn list_workflow_transitions(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Query(query): Query<WorkflowTransitionQuery>,
    headers: HeaderMap,
) -> Result<Json<Vec<WorkflowTransition>>, AppError> {
    let run = state.get_workflow_run(id).await?;
    let (principal, visible_session_ids) =
        authorized_workflow_session_ids(&state, &headers, Permission::SessionsRead, &run).await?;
    let steps = state.list_workflow_step_runs(id).await?;
    let hidden_step_ids = steps
        .iter()
        .filter(|step| {
            !visible_session_ids.contains(&step.session_id.unwrap_or(run.primary_session_id))
        })
        .map(|step| step.id)
        .collect::<HashSet<_>>();
    let visible_step_keys = steps
        .iter()
        .filter(|step| !hidden_step_ids.contains(&step.id))
        .map(|step| step.step_key.clone())
        .collect::<HashSet<_>>();
    let mut hidden_step_keys = steps
        .iter()
        .filter(|step| hidden_step_ids.contains(&step.id))
        .map(|step| step.step_key.clone())
        .collect::<HashSet<_>>();
    let visible_agent_ids = state
        .list_agents_visible_to(&principal)
        .await?
        .into_iter()
        .map(|agent| agent.id)
        .collect();
    if let Some(definition_id) = run.workflow_definition_id {
        let definition = state.get_workflow_definition(definition_id).await?;
        let (defined_step_keys, agent_visible_step_keys) =
            workflow_graph_step_keys_visible_to_agents(&definition, &visible_agent_ids)?;
        hidden_step_keys.extend(defined_step_keys.into_iter().filter(|step_key| {
            !agent_visible_step_keys.contains(step_key) && !visible_step_keys.contains(step_key)
        }));
    }
    let filter = workflow_transition_filter_from_query(query)?;
    Ok(Json(
        state
            .list_workflow_transitions_with_filter(id, &filter)
            .await?
            .into_iter()
            .filter(|transition| {
                !transition
                    .from_step_run_id
                    .is_some_and(|step_id| hidden_step_ids.contains(&step_id))
                    && !transition
                        .to_step_run_id
                        .is_some_and(|step_id| hidden_step_ids.contains(&step_id))
                    && !transition
                        .from_step_key
                        .as_deref()
                        .is_some_and(|step_key| hidden_step_keys.contains(step_key))
                    && !transition
                        .to_step_key
                        .as_deref()
                        .is_some_and(|step_key| hidden_step_keys.contains(step_key))
            })
            .collect(),
    ))
}

async fn get_workflow_run_graph_console(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<WorkflowRunGraphConsole>, AppError> {
    let run = state.get_workflow_run(id).await?;
    let (principal, visible_session_ids) =
        authorized_workflow_session_ids(&state, &headers, Permission::SessionsRead, &run).await?;
    let visible_agent_ids = state
        .list_agents_visible_to(&principal)
        .await?
        .into_iter()
        .map(|agent| agent.id)
        .collect();
    Ok(Json(
        build_workflow_run_graph_console(&state, &run, &visible_session_ids, &visible_agent_ids)
            .await?,
    ))
}

async fn run_due_workflow_steps(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RunDueWorkflowSteps>,
) -> Result<Json<WorkflowScheduledStepActivationRun>, AppError> {
    let _ = input;
    let run = state.get_workflow_run(id).await?;
    let (_, runnable_session_ids) =
        authorized_workflow_session_ids(&state, &headers, Permission::SessionsRun, &run).await?;
    let checked_at = Utc::now();
    Ok(Json(
        activate_due_workflow_steps_for_run(&state, &run, checked_at, Some(&runnable_session_ids))
            .await?,
    ))
}

async fn list_workflow_step_runs(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<WorkflowStepRun>>, AppError> {
    let run = state.get_workflow_run(id).await?;
    let (_, visible_session_ids) =
        authorized_workflow_session_ids(&state, &headers, Permission::SessionsRead, &run).await?;
    Ok(Json(
        state
            .list_workflow_step_runs(id)
            .await?
            .into_iter()
            .filter(|step| {
                visible_session_ids.contains(&step.session_id.unwrap_or(run.primary_session_id))
            })
            .collect(),
    ))
}

async fn create_workflow_step_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CreateWorkflowStepRun>,
) -> Result<Json<WorkflowStepRun>, AppError> {
    let run = state.get_workflow_run(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(run.primary_session_id),
    )
    .await?;
    if !workflow_run_status_allows_execution(&run.status) {
        return Err(AppError::forbidden("workflow run is not executable"));
    }
    let step_key = require_non_empty(input.step_key, "workflow step key")?;
    let definition_id = run
        .workflow_definition_id
        .ok_or_else(|| AppError::bad_request("direct session has no workflow definition"))?;
    let definition = state.get_workflow_definition(definition_id).await?;
    if let Some(graph_step) = workflow_graph_step_by_key(&definition.step_graph, &step_key)? {
        let target_agent_id = workflow_graph_step_agent_id(&definition, graph_step)?;
        let isolated_handoff_context = workflow_graph_step_requires_isolated_handoff_context(
            graph_step,
            target_agent_id,
            definition.default_agent_id,
        )?;
        let approval_required = match graph_step.get("approval_required") {
            Some(value) => value.as_bool().ok_or_else(|| {
                AppError::bad_request("workflow graph step approval_required must be boolean")
            })?,
            None => false,
        };
        if isolated_handoff_context
            || approval_required
            || graph_step.get("output_schema").is_some()
        {
            return Err(AppError::forbidden(
                "governed definition-owned workflow steps cannot be created through the workflow step API",
            ));
        }
    }
    let step_type = require_non_empty(input.step_type, "workflow step type")?;
    let status = normalize_workflow_run_status(&input.status)?;
    let session_id = input.session_id.unwrap_or(run.primary_session_id);
    if !workflow_run_owns_session(&state, &run, session_id).await? {
        return Err(AppError::forbidden(
            "session is not part of this workflow run",
        ));
    }
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(session_id),
    )
    .await?;
    let session = state.get_session(session_id).await?;
    if input
        .environment_id
        .is_some_and(|environment_id| Some(environment_id) != session.environment_id)
    {
        return Err(AppError::bad_request(
            "workflow step environment must match its session environment",
        ));
    }
    if input
        .agent_id
        .is_some_and(|agent_id| agent_id != session.agent_id)
    {
        return Err(AppError::bad_request(
            "workflow step agent must match its session agent",
        ));
    }
    if let Some(thread_id) = input.thread_id {
        state.get_session_thread(thread_id).await?;
    }
    if input.handoff_id.is_some() {
        return Err(AppError::forbidden(
            "handoff-backed workflow steps are materialized by handoff assignment",
        ));
    }
    let agent_version_id = match (input.agent_version_id, input.agent_id) {
        (Some(agent_version_id), Some(_)) => {
            if Some(agent_version_id) != session.agent_version_id {
                return Err(AppError::bad_request(
                    "workflow step agent_version_id must match its session agent version",
                ));
            }
            Some(agent_version_id)
        }
        (Some(_), None) => {
            return Err(AppError::bad_request(
                "workflow step agent_id is required when agent_version_id is provided",
            ));
        }
        (None, Some(_)) => session.agent_version_id,
        (None, None) => None,
    };
    if let Some(task_grant_id) = input.task_grant_id {
        let grant = state.get_task_grant(task_grant_id).await?;
        if grant.workflow_run_id != run.id
            || grant.status != "active"
            || !task_grant_session_matches(&grant, &run, session_id)
        {
            return Err(AppError::bad_request(
                "workflow step task_grant_id must reference an active grant for the workflow session",
            ));
        }
    }
    let mut input_payload = input.input_payload;
    if let Some(graph_step) = input_payload.get_mut("graph_step") {
        crate::validate_step_output_executor(graph_step, &run.execution_strategy, &step_type)?;
        crate::workflow_output::pin_graph_step_schema(&state, run.pack_installation_id, graph_step)
            .await?;
        if graph_step.get("output_schema").is_some()
            && input.output_payload.get("worker_execution").is_some()
        {
            return Err(AppError::bad_request(
                "worker_execution is recorded by the workflow worker",
            ));
        }
        if let Some(schema) = graph_step.get("output_schema")
            && (status == "completed" || input.output_payload.get("result").is_some())
        {
            crate::workflow_output::validate_step_output(
                schema,
                input.output_payload.get("result"),
            )?;
        }
    }
    Box::pin(crate::session_person::before_instruction(
        &state,
        session_id,
        &headers,
        "/api/workflow-runs/{id}/steps",
    ))
    .await?;
    let now = Utc::now();
    let step = state
        .create_workflow_step_run_if_key_absent(WorkflowStepRun {
            id: Uuid::new_v4(),
            workflow_run_id: run.id,
            step_key,
            step_type,
            agent_id: input.agent_id,
            agent_version_id,
            session_id: Some(session_id),
            thread_id: input.thread_id,
            handoff_id: input.handoff_id,
            task_grant_id: input.task_grant_id,
            environment_id: session.environment_id,
            status,
            input_payload,
            output_payload: input.output_payload,
            artifact_ids: input.artifact_ids,
            approval_ids: input.approval_ids,
            tool_call_ids: input.tool_call_ids,
            claimed_by_worker: None,
            claim_owner_version: 0,
            lease_expires_at: None,
            context_packet_id: None,
            external_run_ref: None,
            runtime_event_cursor: None,
            resume_after_event_seq: None,
            active_attempt_id: None,
            started_at: None,
            completed_at: None,
            scheduled_at: None,
            created_at: now,
            updated_at: now,
        })
        .await?
        .ok_or_else(|| {
            AppError::conflict("workflow step key already exists for this workflow run")
        })?;
    record_workflow_step_run_created(&state, &run, &step).await?;
    Ok(Json(step))
}

fn has_workflow_step_execution_evidence(step: &WorkflowStepRun) -> bool {
    !step.artifact_ids.is_empty()
        || !step.approval_ids.is_empty()
        || !step.tool_call_ids.is_empty()
        || step.output_payload.get("worker_execution").is_some()
        || step.handoff_id.is_some()
        || step.active_attempt_id.is_some()
        || step.external_run_ref.is_some()
        || step.runtime_event_cursor.is_some()
        || step.resume_after_event_seq.is_some()
}

async fn update_workflow_step_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<UpdateWorkflowStepRun>,
) -> Result<Json<WorkflowStepRun>, AppError> {
    let current = state.get_workflow_step_run(id).await?;
    let run = state.get_workflow_run(current.workflow_run_id).await?;
    let session_id = authorize_workflow_step_session(&state, &headers, &current, &run).await?;

    if run.workflow_definition_id.is_none() {
        return Err(AppError::bad_request(
            "direct handoffs run on the session queue",
        ));
    }
    if workflow_step_run_is_handoff_approval_blocked(&current) {
        return Err(AppError::forbidden(
            "approval-gated workflow handoffs cannot be updated through the workflow step API",
        ));
    }
    let next_status = input
        .status
        .as_deref()
        .map(normalize_workflow_run_status)
        .transpose()?
        .unwrap_or_else(|| current.status.clone());
    if current.handoff_id.is_some()
        && (crate::workflow_step_status_successful(&next_status) || input.output_payload.is_some())
    {
        return Err(AppError::forbidden(
            "handoff-backed workflow steps must complete through the handoff completion contract",
        ));
    }

    let previous_status = current.status.clone();
    if workflow_step_status_terminal(&previous_status) && previous_status != next_status {
        return Err(AppError::bad_request(
            "terminal workflow step runs cannot be transitioned",
        ));
    }

    if (input.output_payload.is_some()
        || (previous_status != next_status && next_status == "completed"))
        && let Some(schema) = crate::workflow_output::step_output_schema(&state, &current).await?
    {
        if next_status == "completed" {
            crate::validate_step_output_executor(
                &current.input_payload["graph_step"],
                &run.execution_strategy,
                &current.step_type,
            )?;
        }
        if let Some(submitted) = input.output_payload.as_ref() {
            let fields = submitted.as_object().ok_or_else(|| {
                AppError::bad_request("workflow step output_payload must be a JSON object")
            })?;
            let evidence = current.output_payload.get("worker_execution");
            if fields.get("worker_execution").is_some()
                && fields.get("worker_execution") != evidence
            {
                return Err(AppError::bad_request(
                    "worker_execution is recorded by the workflow worker",
                ));
            }
        }
        let output = input
            .output_payload
            .as_ref()
            .unwrap_or(&current.output_payload);
        if next_status == "completed" || output.get("result").is_some() {
            crate::workflow_output::validate_step_output(&schema, output.get("result"))?;
        }
        if previous_status == "completed"
            && output.get("result") != current.output_payload.get("result")
        {
            return Err(AppError::conflict(
                "a completed workflow step result cannot change after graph advancement",
            ));
        }
    }
    let now = Utc::now();
    let owner = if previous_status == "running"
        && let Some(claimed) = &current.claimed_by_worker
    {
        let principal = principal_from_request(&state, &headers).await?;
        let owner = workflow_step_execution_owner(&principal, &headers)?;
        if claimed != &owner {
            return Err(AppError::forbidden(
                "workflow step update requires the current claim owner",
            ));
        }
        Some(owner)
    } else {
        None
    };
    // Only a never-claimed native step can report a transient scheduling
    // failure. Use the snapshot update to fence a concurrent worker claim.
    let failed_before_claim = next_status == "failed"
        && run.execution_strategy == "native_steps"
        && current.status == "queued"
        && current.claimed_by_worker.is_none()
        && current.started_at.is_none()
        && !matches!(current.step_type.as_str(), "delegated_runtime" | "handoff");
    let no_prior_execution_evidence = !has_workflow_step_execution_evidence(&current);
    let snapshot = (failed_before_claim
        || current
            .input_payload
            .pointer("/graph_step/output_schema")
            .is_some())
    .then(|| current.clone());
    let mut next = current;
    next.status = next_status;
    if let Some(mut output_payload) = input.output_payload {
        let fields = output_payload.as_object_mut().ok_or_else(|| {
            AppError::bad_request("workflow step output_payload must be a JSON object")
        })?;
        if let Some(evidence) = next.output_payload.get("worker_execution") {
            fields.insert("worker_execution".into(), evidence.clone());
        }
        Box::pin(crate::session_person::before_instruction(
            &state,
            session_id,
            &headers,
            "/api/workflow-step-runs/{id}",
        ))
        .await?;
        next.output_payload = output_payload;
    }
    if let Some(artifact_ids) = input.artifact_ids {
        next.artifact_ids = artifact_ids;
    }
    if let Some(approval_ids) = input.approval_ids {
        next.approval_ids = approval_ids;
    }
    if let Some(tool_call_ids) = input.tool_call_ids {
        next.tool_call_ids = tool_call_ids;
    }
    if next.status == "running" && next.started_at.is_none() {
        next.started_at = Some(now);
    }
    if workflow_step_status_terminal(&next.status) && next.completed_at.is_none() {
        next.completed_at = Some(now);
        if next.started_at.is_none() {
            next.started_at = Some(now);
        }
    }
    next.updated_at = now;

    let updated = if let Some(snapshot) = snapshot {
        state
            .patch_typed_workflow_step(&snapshot, next, owner.as_deref())
            .await?
    } else if let Some(owner) = owner {
        state.update_claimed_workflow_step_run(next, &owner).await?
    } else {
        state.update_workflow_step_run(next).await?
    };
    record_workflow_step_run_updated(&state, &run, &updated, &previous_status).await?;
    if failed_before_claim
        && no_prior_execution_evidence
        && !has_workflow_step_execution_evidence(&updated)
    {
        crate::advance_workflow_graph_after_step_failure(&state, &run, &updated, true).await?;
    } else if previous_status != updated.status {
        advance_workflow_graph_after_step_update(&state, &run, &updated).await?;
    }
    Ok(Json(updated))
}

async fn claim_workflow_step_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<ClaimWorkflowStepRun>,
) -> Result<Json<ClaimWorkflowStepRunResponse>, AppError> {
    let current = state.get_workflow_step_run(id).await?;
    let run = state.get_workflow_run(current.workflow_run_id).await?;
    Ok(Json(
        claim_workflow_step_run_inner(&state, &headers, current, run, input).await?,
    ))
}

async fn run_workflow_step_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RunWorkflowStepRun>,
) -> Result<Json<RunWorkflowStepRunResponse>, AppError> {
    ensure_http_execution_process_role(&state)?;
    Ok(Json(
        run_workflow_step_run_inner(&state, id, &headers, input).await?,
    ))
}

async fn list_workflow_task_grants(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<TaskGrant>>, AppError> {
    let run = state.get_workflow_run(id).await?;
    let (_, visible_session_ids) =
        authorized_workflow_session_ids(&state, &headers, Permission::SessionsRead, &run).await?;
    Ok(Json(
        state
            .list_task_grants_for_workflow_run(id)
            .await?
            .into_iter()
            .filter(|grant| {
                visible_session_ids.contains(
                    &grant
                        .session_id
                        .or(grant.grantee_session_id)
                        .unwrap_or(run.primary_session_id),
                )
            })
            .collect(),
    ))
}

async fn get_task_grant(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<TaskGrant>, AppError> {
    let grant = state.get_task_grant(id).await?;
    let run = state.get_workflow_run(grant.workflow_run_id).await?;
    let session_id = grant
        .session_id
        .or(grant.grantee_session_id)
        .unwrap_or(run.primary_session_id);
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session",
        Some(session_id),
    )
    .await?;
    Ok(Json(grant))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeReadonlyWake {
    workflow_run_id: Uuid,
    session_id: Uuid,
}

async fn revoke_readonly_wake(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RevokeReadonlyWake>,
) -> Result<Json<TaskGrant>, AppError> {
    let principal = crate::request_auth::authorized_resource_principal(
        &state,
        &headers,
        Permission::SessionsWrite,
        "session",
        Some(input.session_id),
    )
    .await?;
    crate::readonly_wake::ensure_not_bridge(&principal.subject_id)?;
    let version = state.agent_version_for_session(input.session_id).await?;
    crate::readonly_wake::require_revocation_binding(
        state.current_tenant_id(),
        &version,
        input.session_id,
    )?;
    Ok(Json(
        state
            .revoke_readonly_wake_grant(
                id,
                input.workflow_run_id,
                input.session_id,
                &version,
                &principal,
            )
            .await?,
    ))
}

async fn create_workflow_task_grant(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CreateTaskGrant>,
) -> Result<Json<TaskGrant>, AppError> {
    let run = state.get_workflow_run(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(run.primary_session_id),
    )
    .await?;
    if let Some(reason) = workflow_run_execution_denial(&run.status) {
        return Err(AppError::forbidden(reason));
    }
    let principal = principal_from_request(&state, &headers).await?;
    let parent_grant_id = input
        .parent_grant_id
        .ok_or_else(|| AppError::bad_request("task grant parent_grant_id is required"))?;
    let parent = state.get_task_grant(parent_grant_id).await?;
    if parent.workflow_run_id != run.id {
        return Err(AppError::bad_request(
            "task grant parent_grant_id must belong to workflow run",
        ));
    }
    if parent.status != "active" {
        return Err(AppError::bad_request(
            "task grant parent_grant_id must reference an active grant",
        ));
    }
    let parent_session_id = parent
        .session_id
        .or(parent.grantee_session_id)
        .unwrap_or(run.primary_session_id);
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(parent_session_id),
    )
    .await?;
    if let Some(step_run_id) = input.workflow_step_run_id {
        let step_exists = state
            .list_workflow_step_runs(run.id)
            .await?
            .into_iter()
            .any(|step| step.id == step_run_id);
        if !step_exists {
            return Err(AppError::bad_request(
                "task grant workflow_step_run_id must belong to workflow run",
            ));
        }
    }
    let session_id = match (input.session_id, input.grantee_session_id) {
        (Some(session_id), Some(grantee_session_id)) if session_id != grantee_session_id => {
            return Err(AppError::bad_request(
                "task grant session_id and grantee_session_id must match",
            ));
        }
        (Some(session_id), _) | (_, Some(session_id)) => session_id,
        (None, None) => run.primary_session_id,
    };
    if !workflow_run_owns_session(&state, &run, session_id).await? {
        return Err(AppError::forbidden(
            "session is not part of this workflow run",
        ));
    }
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(session_id),
    )
    .await?;
    let session = state.get_session(session_id).await?;
    if let Some(source_event_id) = input.source_event_id {
        ensure_session_event_exists(&state, source_event_id).await?;
    }
    if let Some(handoff_id) = input.source_handoff_id {
        state.get_agent_handoff_event(handoff_id).await?;
    }
    if let Some(agent_id) = input.grantee_agent_id {
        state.get_agent(agent_id).await?;
        if agent_id != session.agent_id {
            return Err(AppError::bad_request(
                "task grant grantee agent must match its session agent",
            ));
        }
    }
    if let Some(context_packet_id) = input.context_packet_id {
        let context_packet = state.get_context_packet(context_packet_id).await?;
        if context_packet.session_id != session_id {
            return Err(AppError::bad_request(
                "task grant context packet must belong to its session",
            ));
        }
    }
    if let Some(policy_revision_id) = input.policy_revision_id {
        state.get_policy_revision(policy_revision_id).await?;
    }
    let now = Utc::now();
    let policy_defaults = state.policy_for_session(session_id).await?.defaults;
    let parent_lineage = state.task_grant_lineage(parent.id).await?;
    let child_depth = parent_lineage.len();
    if child_depth > policy_defaults.max_delegation_depth {
        return Err(AppError::forbidden(format!(
            "task grant delegation depth {child_depth} exceeds maximum allowed depth {}",
            policy_defaults.max_delegation_depth
        )));
    }
    let remaining = task_grant_remaining_budgets(&parent, now, &policy_defaults)?;
    let issuer_subject = input
        .issuer_subject
        .filter(|subject| !subject.trim().is_empty())
        .unwrap_or(principal.subject_id);
    let instruction = input
        .objective
        .filter(|objective| !objective.trim().is_empty());
    let supplied_objective = instruction.is_some();
    let objective = instruction.unwrap_or_else(|| parent.objective.clone());
    let grant = TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: run.id,
        workflow_step_run_id: input.workflow_step_run_id,
        session_id: Some(session_id),
        parent_grant_id: Some(parent.id),
        source_event_id: input.source_event_id,
        source_handoff_id: input.source_handoff_id,
        issuer_subject,
        grantee_agent_id: input.grantee_agent_id,
        grantee_session_id: input.grantee_session_id.or(Some(session_id)),
        agent_class: input.agent_class.filter(|value| !value.trim().is_empty()),
        objective,
        risk_level: normalize_task_grant_risk_level(&input.risk_level)?,
        status: "active".to_string(),
        expires_at: input.expires_at,
        max_turns: input
            .max_turns
            .or(remaining.max_turns)
            .or(Some(policy_defaults.max_turns)),
        max_tool_calls: input
            .max_tool_calls
            .or(remaining.max_tool_calls)
            .or(Some(policy_defaults.max_tool_calls)),
        max_runtime_seconds: input
            .max_runtime_seconds
            .or(remaining.max_runtime_seconds)
            .or(Some(policy_defaults.max_runtime_seconds)),
        max_cost_usd_micros: input
            .max_cost_usd_micros
            .or(remaining.max_cost_usd_micros)
            .or(Some(policy_defaults.max_cost_usd_micros)),
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: input.semantic_scopes,
        memory_scope: input.memory_scope,
        tool_scope: input.tool_scope,
        connector_scope: input.connector_scope,
        approval_policy: input.approval_policy,
        external_effects: input.external_effects,
        context_packet_id: input.context_packet_id,
        policy_revision_id: input.policy_revision_id,
        immutable_args_hash: input
            .immutable_args_hash
            .filter(|value| !value.trim().is_empty()),
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    };
    validate_task_grant_scope_objects(&grant)?;
    ensure_child_task_grant_within_parent_with_defaults(&parent, &grant, &policy_defaults)?;
    if supplied_objective {
        Box::pin(crate::session_person::before_instruction(
            &state,
            session_id,
            &headers,
            "/api/workflow-runs/{id}/task-grants",
        ))
        .await?;
    }
    let grant = state.create_task_grant(grant).await?;
    record_task_grant_issued(&state, &grant, session_id).await?;
    Ok(Json(grant))
}

async fn get_task_board(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<TaskBoardSnapshot>, AppError> {
    let principal =
        authorize_collection_request(&state, &headers, Permission::SessionsRead, "task_board")
            .await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    let visible_work_item_ids = visible_work_items_for_principal(&state, &principal)
        .await?
        .into_iter()
        .map(|item| item.id)
        .collect();
    Ok(Json(
        build_task_board_snapshot(
            &state,
            Some(&visible_session_ids),
            Some(&visible_work_item_ids),
        )
        .await?,
    ))
}

async fn get_agent_inbox(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<AgentInboxSnapshot>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "agent_inbox",
        Some(id),
    )
    .await?;
    state.get_agent(id).await?;
    let principal = principal_from_request(&state, &headers).await?;
    let visible_work_item_ids = visible_work_items_for_principal(&state, &principal)
        .await?
        .into_iter()
        .map(|item| item.id)
        .collect();
    Ok(Json(
        build_agent_inbox_snapshot(&state, id, Some(&visible_work_item_ids)).await?,
    ))
}

async fn record_workflow_run_foundry_trace_correlation_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RecordFoundryTraceCorrelationRequest>,
) -> Result<Json<FoundryTraceCorrelationReceipt>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "workflow_run",
        Some(id),
    )
    .await?;
    let principal = principal_from_request(&state, &headers).await?;
    let run = state.get_workflow_run(id).await?;
    let session = state.get_session(run.primary_session_id).await?;
    let agent = state.get_agent(session.agent_id).await?;
    let required_mcp_permission = if agent.team_id.is_some() {
        Permission::SessionsRun
    } else {
        Permission::Admin
    };
    authorize_request(
        &state,
        &headers,
        required_mcp_permission,
        "mcp_server",
        Some(input.mcp_server_id),
    )
    .await?;
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    if let Some(agent_team_id) = agent.team_id
        && agent_team_id != server.team_id
    {
        return Err(AppError::forbidden(
            "workflow run agent team does not match MCP server team",
        ));
    }
    let receipt =
        record_workflow_run_foundry_trace_correlation(&state, &principal, &run, &server, input)
            .await?;
    Ok(Json(receipt))
}
