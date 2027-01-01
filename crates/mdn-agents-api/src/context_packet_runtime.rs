use std::collections::{BTreeSet, HashMap, HashSet};

use axum::http::HeaderMap;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::model_clearance::ModelClearance;
use crate::*;

pub(crate) fn merge_semantic_scopes(base: &Value, override_scopes: &Value) -> Value {
    let mut merged = base.as_object().cloned().unwrap_or_default();
    if let Some(object) = override_scopes.as_object() {
        for (key, value) in object {
            merged.insert(key.clone(), value.clone());
        }
    }
    Value::Object(merged)
}

pub(crate) fn intersect_semantic_scopes(parent: &Value, child: &Value) -> Value {
    let mut intersected = serde_json::Map::new();
    if let (Some(parent_obj), Some(child_obj)) = (parent.as_object(), child.as_object()) {
        for (key, child_value) in child_obj {
            if parent_obj.get(key) == Some(child_value) {
                intersected.insert(key.clone(), child_value.clone());
            }
        }
    }
    Value::Object(intersected)
}

pub(crate) async fn build_context_packet(
    state: &AppState,
    session_id: Uuid,
) -> Result<ContextPacket, AppError> {
    build_context_packet_for_task_grant(state, session_id, None, None).await
}

pub(crate) async fn build_context_packet_for_task_grant(
    state: &AppState,
    session_id: Uuid,
    explicit_grant: Option<(WorkflowRun, TaskGrant)>,
    parent_packet: Option<(&ContextPacket, bool)>,
) -> Result<ContextPacket, AppError> {
    let session = state.get_session(session_id).await?;
    let mut context_workflow_run = None;
    let resolved_grant = match explicit_grant {
        Some(pair) => Some(pair),
        None => active_task_grant_for_session(state, session_id).await?,
    };
    let context_task_grant = if let Some((run, grant)) = resolved_grant {
        if grant.status != "active" {
            record_task_grant_denied(
                state,
                session_id,
                Some(&grant),
                Some(run.id),
                "context_packet",
                "task grant is not active",
            )
            .await?;
            return Err(AppError::forbidden("task grant is not active"));
        }
        context_workflow_run = Some(run);
        Some(grant)
    } else {
        None
    };
    let agent = state.get_agent(session.agent_id).await?;
    let agent_version = state.agent_version_for_session(session_id).await?;
    let mut context_agent_version = agent_version.clone();
    if let Some(grant) = context_task_grant.as_ref() {
        let effective_tools = task_grant_effective_tools(&agent_version, grant);
        context_agent_version.tools = effective_tools.clone();
        context_agent_version.tool_names = effective_tools;
    }
    let handoff_assignment_context =
        effective_handoff_assignment_context(state, session_id).await?;
    let base_semantic_scopes = handoff_assignment_context
        .as_ref()
        .map(|assignment| assignment.semantic_scopes.clone())
        .unwrap_or_else(|| agent_version.semantic_scopes.clone());
    let effective_semantic_scopes = if let Some((parent, semantic_scopes_narrowed)) = parent_packet
    {
        if semantic_scopes_narrowed {
            context_task_grant
                .as_ref()
                .map(|grant| {
                    intersect_semantic_scopes(&parent.semantic_scopes, &grant.semantic_scopes)
                })
                .unwrap_or_else(|| parent.semantic_scopes.clone())
        } else {
            parent.semantic_scopes.clone()
        }
    } else {
        context_task_grant
            .as_ref()
            .map(|grant| merge_semantic_scopes(&base_semantic_scopes, &grant.semantic_scopes))
            .unwrap_or(base_semantic_scopes)
    };
    let events = state.list_events(session_id).await?;
    let policy = state.policy_for_session(session_id).await?;
    let (effective_runtime_profile_id, runtime_profile_source, runtime_profile_lookup) =
        resolve_context_packet_runtime_profile(
            state,
            &session,
            &agent_version,
            handoff_assignment_context.as_ref(),
        )
        .await?;
    let runtime_profile = runtime_profile_lookup
        .as_ref()
        .and_then(|(_, result)| result.as_ref().ok())
        .map(context_packet_runtime_profile);
    let runtime_profile_error = runtime_profile_lookup
        .as_ref()
        .and_then(|(profile_id, result)| result.as_ref().err().map(|error| (*profile_id, error)));
    let version = state.next_context_packet_version(session_id).await?;
    let mut retrieved_objects = if let Some((parent, _)) = parent_packet {
        let source_scopes = semantic_source_scope_cache(state).await?;
        let mut inherited = Vec::new();
        for object in &parent.retrieved_objects {
            if !semantic_scopes_value_matches(&object.semantic_scopes, &effective_semantic_scopes) {
                continue;
            }
            if !context_packet_semantic_object_visible_to_session_agent(
                state,
                object,
                &source_scopes,
                session_id,
                agent.team_id,
                agent.project_id,
            )
            .await?
            {
                continue;
            }
            inherited.push(object.clone());
        }
        inherited
    } else {
        retrieve_context_packet_semantic_objects(
            state,
            session_id,
            &agent,
            &effective_semantic_scopes,
        )
        .await?
    };
    if let Some(grant) = context_task_grant.as_ref() {
        retrieved_objects = apply_task_grant_memory_scope_to_context_objects(
            retrieved_objects,
            &grant.memory_scope,
        );
        record_task_grant_checked(state, grant, session_id, "context_packet").await?;
    }
    let mut source_refs = build_context_packet_source_refs(
        &session,
        &agent,
        &agent_version,
        runtime_profile.as_ref(),
        runtime_profile_error.map(|(profile_id, _)| profile_id),
        runtime_profile_source,
        events.len(),
        &retrieved_objects,
        handoff_assignment_context.as_ref(),
        context_task_grant.as_ref(),
    );
    if let Some(run) = context_workflow_run.as_ref() {
        source_refs.push(context_source_ref(
            "workflow_run",
            run.id,
            "pinned_snapshot",
        ));
    }
    if let Some(step_id) = context_task_grant
        .as_ref()
        .and_then(|grant| grant.workflow_step_run_id)
    {
        source_refs.push(context_source_ref(
            "workflow_step_run",
            step_id,
            "task_grant_bound",
        ));
    }
    let last_user_message = events
        .iter()
        .rev()
        .find(|event| event.event_type == "user.message")
        .and_then(|event| event.payload.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let freshness_warnings = build_context_freshness_warnings(
        &agent,
        &context_agent_version,
        &effective_semantic_scopes,
        effective_runtime_profile_id,
        runtime_profile_lookup.as_ref(),
        last_user_message.as_deref(),
    );

    let generated_at = Utc::now();
    // Direct sessions get their context from the pinned version or handoff.
    // Keep run and grant evidence in source_refs and task_grant_authority,
    // outside the prompt budget for the conversation's semantic objects.
    let defined_run = context_workflow_run
        .as_ref()
        .filter(|run| run.workflow_definition_id.is_some());
    let defined_grant = defined_run.and(context_task_grant.as_ref());
    let context_layers = context_packet_layer_projection(
        &session,
        &context_agent_version,
        runtime_profile.as_ref(),
        defined_run,
        defined_grant,
    );
    let task = json!({
        "title": session.title,
        "status": session.status.as_str(),
        "objective": defined_grant.map(|grant| grant.objective.as_str()),
        "workflow_run_id": defined_run.map(|run| run.id),
        "workflow_step_run_id": defined_grant.and_then(|grant| grant.workflow_step_run_id),
        "last_user_message": last_user_message,
        "event_count": events.len(),
        "created_at": session.created_at,
        "updated_at": session.updated_at,
    });
    let policy_reminders = build_context_policy_reminders(&policy, &context_agent_version);
    let tool_policy = defined_grant
        .map(|grant| {
            json!({
                "agent_version_policy": agent_version.approval_policy.clone(),
                "task_grant_approval_policy": grant.approval_policy.clone(),
                "task_grant_tool_scope": grant.tool_scope.clone(),
                "task_grant_connector_scope": grant.connector_scope.clone(),
                "task_grant_external_effects": grant.external_effects.clone()
            })
        })
        .unwrap_or_else(|| agent_version.approval_policy.clone());
    let replay_summary = json!({
        "version": version,
        "source_ref_count": source_refs.len(),
        "retrieved_object_count": retrieved_objects.len(),
        "policy_reminder_count": policy_reminders.len(),
        "freshness_warning_count": freshness_warnings.len(),
        "semantic_scope_keys": semantic_scope_keys(&effective_semantic_scopes),
        "effective_context_source": if defined_grant.is_some() {
            "task_grant"
        } else if handoff_assignment_context.is_some() {
            "agent_handoff_assignment"
        } else {
            "agent_version"
        },
        "runtime_profile_source": runtime_profile_source,
        "task_grant_authority": context_task_grant.as_ref().map(task_grant_context_authority),
        "context_layers": context_layers,
    });
    Ok(ContextPacket {
        id: Uuid::new_v4(),
        session_id,
        agent_id: agent.id,
        agent_version_id: session.agent_version_id.or(Some(agent_version.id)),
        version,
        generated_at,
        task,
        agent: ContextPacketAgent {
            id: agent.id,
            name: agent.name.clone(),
            kind: agent.kind.clone(),
            agent_role: agent.agent_role.clone(),
            release_state: agent.release_state.clone(),
            tools: context_agent_version.tools.clone(),
            mcp_server_ids: agent_version.mcp_server_ids.clone(),
            skill_ids: agent_version.skill_ids.clone(),
            workflow_pack_ids: agent_version.workflow_pack_ids.clone(),
            remote_computer_profile: agent_version.remote_computer_profile.clone(),
        },
        runtime_profile,
        semantic_scopes: effective_semantic_scopes,
        tool_policy,
        policy_reminders,
        freshness_warnings,
        source_refs,
        retrieved_objects,
        replay_summary,
        audit_trace_id: None,
        created_at: generated_at,
    })
}

pub(crate) fn task_grant_effective_tools(
    agent_version: &AgentVersion,
    grant: &TaskGrant,
) -> Vec<String> {
    agent_version
        .tools
        .iter()
        .chain(agent_version.tool_names.iter())
        .filter(|tool| !tool.trim().is_empty() && task_grant_allows_tool(grant, tool))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub(crate) fn task_grant_context_authority(grant: &TaskGrant) -> Value {
    json!({
        "task_grant_id": grant.id,
        "workflow_run_id": grant.workflow_run_id,
        "workflow_step_run_id": grant.workflow_step_run_id,
        "parent_grant_id": grant.parent_grant_id,
        "status": grant.status,
        "risk_level": grant.risk_level,
        "tool_scope": grant.tool_scope.clone(),
        "connector_scope": grant.connector_scope.clone(),
        "approval_policy": grant.approval_policy.clone(),
        "external_effects": grant.external_effects.clone(),
        "budgets": {
            "max_turns": grant.max_turns,
            "max_tool_calls": grant.max_tool_calls,
            "max_runtime_seconds": grant.max_runtime_seconds,
            "max_cost_usd_micros": grant.max_cost_usd_micros,
            "turns_used": grant.turns_used,
            "tool_calls_used": grant.tool_calls_used,
            "cost_usd_micros_used": grant.cost_usd_micros_used
        }
    })
}

pub(crate) fn context_packet_layer_projection(
    session: &Session,
    agent_version: &AgentVersion,
    runtime_profile: Option<&ContextPacketRuntimeProfile>,
    workflow_run: Option<&WorkflowRun>,
    task_grant: Option<&TaskGrant>,
) -> Value {
    json!({
        "work_surfaces": {
            "source_event_id": workflow_run.and_then(|run| run.source_event_id),
            "source_schedule_id": workflow_run.and_then(|run| run.source_schedule_id),
        },
        "collaboration": {
            "source_work_item_id": workflow_run.and_then(|run| run.source_work_item_id),
        },
        "manager_agent": {
            "source_handoff_id": task_grant.and_then(|grant| grant.source_handoff_id),
            "issuer_subject": task_grant.map(|grant| grant.issuer_subject.as_str()),
            "grantee_agent_id": task_grant.and_then(|grant| grant.grantee_agent_id),
        },
        "managed_runtime": {
            "session_id": session.id,
            "agent_id": session.agent_id,
            "agent_version_id": session.agent_version_id,
            "workflow_run_id": workflow_run.map(|run| run.id),
            "workflow_step_run_id": task_grant.and_then(|grant| grant.workflow_step_run_id),
        },
        "governance": {
            "task_grant_id": task_grant.map(|grant| grant.id),
            "parent_grant_id": task_grant.and_then(|grant| grant.parent_grant_id),
            "policy_revision_id": task_grant.and_then(|grant| grant.policy_revision_id),
            "risk_level": task_grant.map(|grant| grant.risk_level.as_str()),
        },
        "environment_scheduling": {
            "environment_id": session.environment_id,
        },
        "execution_substrate": {
            "runtime_profile_id": runtime_profile.map(|profile| profile.id),
            "runtime_type": runtime_profile.map(|profile| profile.runtime_type.as_str()),
            "provider": agent_version.provider,
            "model": agent_version.model,
            "tools": agent_version.tools,
        },
    })
}

pub(crate) async fn effective_handoff_assignment_context(
    state: &AppState,
    session_id: Uuid,
) -> Result<Option<AgentHandoffAssignment>, AppError> {
    Ok(state
        .list_agent_handoff_assignments(Some(session_id))
        .await?
        .into_iter()
        .filter(|assignment| assignment.specialist_session_id == session_id)
        .max_by_key(|assignment| assignment.created_at))
}

pub(crate) async fn resolve_context_packet_runtime_profile(
    state: &AppState,
    session: &Session,
    agent_version: &AgentVersion,
    handoff_assignment: Option<&AgentHandoffAssignment>,
) -> Result<
    (
        Option<Uuid>,
        Option<&'static str>,
        Option<(Uuid, Result<AgentRuntimeProfile, AppError>)>,
    ),
    AppError,
> {
    if let Some(environment_id) = session.environment_id {
        let environment = state.get_environment(environment_id).await?;
        if let Some(profile_id) = environment.runtime_profile_id {
            return Ok((
                Some(profile_id),
                Some("environment"),
                Some((
                    profile_id,
                    state.get_agent_runtime_profile(profile_id).await,
                )),
            ));
        }
    }
    if let Some(profile_id) =
        handoff_assignment.and_then(|assignment| assignment.runtime_profile_id)
    {
        return Ok((
            Some(profile_id),
            Some("handoff"),
            Some((
                profile_id,
                state.get_agent_runtime_profile(profile_id).await,
            )),
        ));
    }
    let Some(profile_id) = agent_version.runtime_profile_id else {
        return Ok((None, None, None));
    };
    let snapshot_present = agent_version
        .runtime_profile_snapshot
        .as_object()
        .is_some_and(|snapshot| !snapshot.is_empty());
    let (source, profile) = if snapshot_present {
        (
            "agent_version_snapshot",
            serde_json::from_value::<AgentRuntimeProfile>(
                agent_version.runtime_profile_snapshot.clone(),
            )
            .map_err(|error| {
                AppError::bad_request(format!(
                    "agent version runtime profile snapshot is invalid: {error}"
                ))
            }),
        )
    } else {
        (
            "agent_version_profile_fallback",
            state.get_agent_runtime_profile(profile_id).await,
        )
    };
    Ok((Some(profile_id), Some(source), Some((profile_id, profile))))
}

pub(crate) fn context_packet_runtime_profile(
    profile: &AgentRuntimeProfile,
) -> ContextPacketRuntimeProfile {
    ContextPacketRuntimeProfile {
        id: profile.id,
        name: profile.name.clone(),
        runtime_type: profile.runtime_type.clone(),
        remote_computer_required: profile.remote_computer_required,
        status: profile.status.clone(),
    }
}

pub(crate) fn apply_task_grant_memory_scope_to_context_objects(
    objects: Vec<ContextPacketSemanticObject>,
    memory_scope: &Value,
) -> Vec<ContextPacketSemanticObject> {
    let allowed_object_types = memory_scope
        .get("allowed_object_types")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();
    let allowed_object_ids = memory_scope
        .get("allowed_object_ids")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();
    let minimum_trust_level = memory_scope
        .get("minimum_trust_level")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut filtered = objects
        .into_iter()
        .filter(|object| {
            allowed_object_types.is_empty() || allowed_object_types.contains(&object.object_type)
        })
        .filter(|object| {
            allowed_object_ids.is_empty() || allowed_object_ids.contains(&object.id.to_string())
        })
        .filter(|object| {
            minimum_trust_level
                .is_none_or(|minimum| memory_trust_level_satisfies(&object.trust_level, minimum))
        })
        .collect::<Vec<_>>();
    if let Some(max_objects) = memory_scope.get("max_objects").and_then(Value::as_u64) {
        filtered.truncate(max_objects as usize);
    }
    filtered
}

pub(crate) fn task_grant_memory_scope_mode(memory_scope: &Value) -> &str {
    memory_scope
        .get("mode")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("snapshot_only")
}

pub(crate) fn context_semantic_object_satisfies_memory_scope(
    object: &ContextPacketSemanticObject,
    memory_scope: &Value,
) -> bool {
    let allowed_object_types = memory_scope
        .get("allowed_object_types")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();
    let allowed_object_ids = memory_scope
        .get("allowed_object_ids")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();
    let minimum_trust_level = memory_scope
        .get("minimum_trust_level")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    (allowed_object_types.is_empty() || allowed_object_types.contains(object.object_type.as_str()))
        && (allowed_object_ids.is_empty()
            || allowed_object_ids.contains(object.id.to_string().as_str()))
        && minimum_trust_level
            .is_none_or(|minimum| memory_trust_level_satisfies(&object.trust_level, minimum))
}

pub(crate) fn memory_trust_level_satisfies(actual: &str, minimum: &str) -> bool {
    match (memory_trust_rank(actual), memory_trust_rank(minimum)) {
        (Some(actual), Some(minimum)) => actual >= minimum,
        _ => actual == minimum,
    }
}

pub(crate) fn memory_trust_rank(value: &str) -> Option<i32> {
    match value.trim().to_ascii_lowercase().as_str() {
        "none" | "unverified" => Some(0),
        "verified" | "source_attested" => Some(1),
        "human_verified" => Some(2),
        "system_verified" => Some(3),
        _ => None,
    }
}

pub(crate) fn build_context_policy_reminders(
    policy: &PolicyConfig,
    agent_version: &AgentVersion,
) -> Vec<String> {
    let tools = agent_version
        .tools
        .iter()
        .chain(agent_version.tool_names.iter())
        .filter(|tool| !tool.trim().is_empty())
        .cloned()
        .collect::<BTreeSet<_>>();
    if tools.is_empty() {
        return vec![format!(
            "agent version {} has no enabled tools; runtime actions should stay unavailable",
            agent_version.version
        )];
    }
    tools
        .into_iter()
        .map(|tool| {
            let decision = policy.evaluate_tool_for_agent_version(&tool, agent_version);
            format!(
                "{}: {} ({}) - {}",
                tool, decision.decision, decision.risk_level, decision.reason
            )
        })
        .collect()
}

pub(crate) fn build_context_freshness_warnings(
    agent: &Agent,
    agent_version: &AgentVersion,
    effective_semantic_scopes: &Value,
    effective_runtime_profile_id: Option<Uuid>,
    runtime_profile_lookup: Option<&(Uuid, Result<AgentRuntimeProfile, AppError>)>,
    last_user_message: Option<&str>,
) -> Vec<String> {
    let mut warnings = Vec::new();
    let missing_scopes = missing_semantic_scope_keys(effective_semantic_scopes);
    if !missing_scopes.is_empty() {
        warnings.push(format!(
            "semantic_scopes missing required keys: {}",
            missing_scopes.join(", ")
        ));
    }
    if value_is_empty_object(&agent_version.approval_policy) {
        warnings.push(
            "tool_policy is empty; runtime policy reminders are the only tool governance context"
                .to_string(),
        );
    }
    if agent_version.workflow_pack_ids.is_empty() {
        warnings
            .push("no workflow_pack_ids are bound; domain workflow context is generic".to_string());
    }
    if effective_runtime_profile_id.is_none() {
        warnings.push(
            "no runtime_profile_id is bound; execution may rely on provider or environment fallback"
                .to_string(),
        );
    }
    if let Some((profile_id, result)) = runtime_profile_lookup {
        match result {
            Ok(profile) if profile.status != "enabled" => warnings.push(format!(
                "runtime profile {} is {}; execution should fail closed until enabled",
                profile.name, profile.status
            )),
            Err(error) => warnings.push(format!(
                "runtime profile {profile_id} is unavailable: {}",
                error.message
            )),
            _ => {}
        }
    }
    if agent.release_state != "active" {
        warnings.push(format!(
            "agent release_state is {}; treat packet as non-production unless promoted",
            agent.release_state
        ));
    }
    if last_user_message.is_none() {
        warnings.push(
            "session has no user.message event; task context is based on the session title only"
                .to_string(),
        );
    }
    warnings
}

pub(crate) fn build_context_packet_source_refs(
    session: &Session,
    agent: &Agent,
    agent_version: &AgentVersion,
    runtime_profile: Option<&ContextPacketRuntimeProfile>,
    missing_runtime_profile_id: Option<Uuid>,
    runtime_profile_source: Option<&str>,
    event_count: usize,
    retrieved_objects: &[ContextPacketSemanticObject],
    handoff_assignment_context: Option<&AgentHandoffAssignment>,
    context_task_grant: Option<&TaskGrant>,
) -> Vec<ContextPacketSourceRef> {
    let mut source_refs = vec![
        context_source_ref("session", session.id, "current"),
        context_source_ref(
            "agent",
            agent.id,
            &format!("release_state:{}", agent.release_state),
        ),
        context_source_ref(
            "agent_version",
            agent_version.id,
            &format!("version:{}", agent_version.version),
        ),
        ContextPacketSourceRef {
            source_type: "session_events".to_string(),
            source_id: format!("{}:{event_count}", session.id),
            freshness: "current_snapshot".to_string(),
        },
        ContextPacketSourceRef {
            source_type: "policy".to_string(),
            source_id: "runtime_policy".to_string(),
            freshness: "current".to_string(),
        },
    ];
    if let Some(profile) = runtime_profile {
        source_refs.push(context_source_ref(
            "agent_runtime_profile",
            profile.id,
            &format!(
                "source:{}:status:{}",
                runtime_profile_source.unwrap_or("unknown"),
                profile.status
            ),
        ));
    }
    if let Some(profile_id) = missing_runtime_profile_id {
        source_refs.push(context_source_ref(
            "agent_runtime_profile",
            profile_id,
            &format!(
                "source:{}:unavailable",
                runtime_profile_source.unwrap_or("unknown")
            ),
        ));
    }
    if let Some(assignment) = handoff_assignment_context {
        source_refs.push(context_source_ref(
            "agent_handoff_assignment",
            assignment.id,
            &format!("status:{}", assignment.status),
        ));
        source_refs.push(context_source_ref(
            "agent_handoff_event",
            assignment.agent_handoff_event_id,
            "assignment_context",
        ));
    }
    if let Some(grant) = context_task_grant {
        source_refs.push(context_source_ref(
            "task_grant",
            grant.id,
            &format!("status:{}", grant.status),
        ));
    }
    for path in [
        "AGENTS.md",
        "README.md",
        "docs/mdn-agents-roadmap-v2.md",
        "tasks/todo.md",
    ] {
        if project_file_path(path).is_some() {
            source_refs.push(ContextPacketSourceRef {
                source_type: "repo_doc".to_string(),
                source_id: path.to_string(),
                freshness: "workspace_current".to_string(),
            });
        }
    }
    for object in retrieved_objects {
        source_refs.push(ContextPacketSourceRef {
            source_type: "semantic_object".to_string(),
            source_id: object.id.to_string(),
            freshness: format!("{}:{}", object.freshness, object.trust_level),
        });
        if let Some(source_id) = object.source_id {
            source_refs.push(ContextPacketSourceRef {
                source_type: "semantic_source".to_string(),
                source_id: source_id.to_string(),
                freshness: object.freshness.clone(),
            });
        }
    }
    source_refs
}

async fn context_packet_semantic_object_visible_to_session_agent(
    state: &AppState,
    object: &ContextPacketSemanticObject,
    source_scopes: &HashMap<Uuid, ResourceScope>,
    session_id: Uuid,
    agent_team_id: Option<Uuid>,
    agent_project_id: Option<Uuid>,
) -> Result<bool, AppError> {
    semantic_fields_visible_to_session_agent(
        state,
        object.source_id,
        &object.semantic_scopes,
        Some(source_scopes),
        session_id,
        agent_team_id,
        agent_project_id,
    )
    .await
}

pub(crate) async fn retrieve_context_packet_semantic_objects(
    state: &AppState,
    session_id: Uuid,
    agent: &Agent,
    semantic_scopes: &Value,
) -> Result<Vec<ContextPacketSemanticObject>, AppError> {
    let registry = semantic_retrieval_backend_registry_from_env();
    if registry.effective_backend != "scope_rank" {
        return Err(AppError::bad_request(format!(
            "semantic retrieval backend {} is not executable; object/link/context packet scope_rank remains required",
            registry.effective_backend
        )));
    }
    let source_scopes = semantic_source_scope_cache(state).await?;
    let mut objects = Vec::new();
    for object in state
        .list_semantic_objects()
        .await?
        .into_iter()
        .filter(|object| object.status == "active")
        .filter(|object| semantic_object_matches_scope(object, semantic_scopes))
    {
        if !semantic_fields_visible_to_session_agent(
            state,
            object.source_id,
            &object.semantic_scopes,
            Some(&source_scopes),
            session_id,
            agent.team_id,
            agent.project_id,
        )
        .await?
        {
            continue;
        }
        objects.push(context_packet_semantic_object_from_store_object(object));
    }
    objects.sort_by(|left, right| {
        semantic_object_rank(right)
            .cmp(&semantic_object_rank(left))
            .then_with(|| {
                semantic_object_scope_specificity(right, semantic_scopes)
                    .cmp(&semantic_object_scope_specificity(left, semantic_scopes))
            })
            .then_with(|| left.object_key.cmp(&right.object_key))
    });
    objects.truncate(12);
    Ok(objects)
}

pub(crate) fn context_packet_semantic_object_from_store_object(
    object: SemanticObject,
) -> ContextPacketSemanticObject {
    ContextPacketSemanticObject {
        id: object.id,
        object_type: object.object_type,
        object_key: object.object_key,
        title: object.title,
        summary: object.summary,
        source_id: object.source_id,
        source_uri: object.source_uri,
        trust_level: object.trust_level,
        freshness: object.freshness,
        semantic_scopes: object.semantic_scopes,
        provenance: object.provenance,
    }
}

pub(crate) fn semantic_retrieval_backend_registry_from_env() -> SemanticRetrievalBackendRegistry {
    semantic_retrieval_backend_registry_from_lookup(|key| std::env::var(key).ok())
}

pub(crate) fn semantic_retrieval_backend_registry_from_lookup<F>(
    lookup: F,
) -> SemanticRetrievalBackendRegistry
where
    F: Fn(&str) -> Option<String>,
{
    let selected_backend = lookup("MDN_AGENTS_SEMANTIC_RETRIEVAL_BACKEND")
        .map(|backend| backend.trim().to_ascii_lowercase())
        .filter(|backend| !backend.is_empty())
        .unwrap_or_else(|| "scope_rank".to_string());
    let specs = [
        (
            "scope_rank",
            "object_link_context_packet",
            Vec::<&str>::new(),
            "active",
        ),
        (
            "pgvector",
            "vector",
            vec!["MDN_AGENTS_PGVECTOR_DSN"],
            "reserved",
        ),
        (
            "qdrant",
            "vector",
            vec!["MDN_AGENTS_QDRANT_URL"],
            "reserved",
        ),
        (
            "weaviate",
            "vector",
            vec!["MDN_AGENTS_WEAVIATE_URL"],
            "reserved",
        ),
    ];
    let known_backends = specs
        .iter()
        .map(|(backend, _, _, _)| *backend)
        .collect::<BTreeSet<_>>();
    let mut fail_closed = !known_backends.contains(selected_backend.as_str());
    let mut backends = specs
        .iter()
        .map(|(backend, backend_type, required_env_vars, base_status)| {
            let missing_env_vars = required_env_vars
                .iter()
                .filter(|key| lookup(key).is_none())
                .map(|key| (*key).to_string())
                .collect::<Vec<_>>();
            let configured = missing_env_vars.is_empty();
            let selected = selected_backend == *backend;
            let effective = *backend == "scope_rank";
            let mut blocking_reasons = Vec::new();
            if *backend != "scope_rank" {
                blocking_reasons.push(
                    "optional retrieval backend is reserved; scope_rank remains the executable semantic layer".to_string(),
                );
                if !configured {
                    blocking_reasons.push(format!(
                        "missing required env vars: {}",
                        missing_env_vars.join(", ")
                    ));
                }
            }
            if selected && *backend != "scope_rank" {
                fail_closed = true;
                blocking_reasons.push(
                    "selected backend is not enabled for context packet execution".to_string(),
                );
            }
            let status = if *backend == "scope_rank" {
                "active"
            } else if configured {
                "configured_reserved"
            } else {
                base_status
            };
            SemanticRetrievalBackendStatus {
                backend: (*backend).to_string(),
                backend_type: (*backend_type).to_string(),
                status: status.to_string(),
                selected,
                effective,
                configured,
                required_env_vars: required_env_vars
                    .iter()
                    .map(|key| (*key).to_string())
                    .collect(),
                missing_env_vars,
                object_link_context_packet_required: true,
                blocking_reasons,
            }
        })
        .collect::<Vec<_>>();
    if !known_backends.contains(selected_backend.as_str()) {
        backends.push(SemanticRetrievalBackendStatus {
            backend: selected_backend.clone(),
            backend_type: "unknown".to_string(),
            status: "blocked".to_string(),
            selected: true,
            effective: false,
            configured: false,
            required_env_vars: Vec::new(),
            missing_env_vars: Vec::new(),
            object_link_context_packet_required: true,
            blocking_reasons: vec![
                "unknown semantic retrieval backend selection; falling back to scope_rank"
                    .to_string(),
            ],
        });
    }
    SemanticRetrievalBackendRegistry {
        selected_backend,
        effective_backend: "scope_rank".to_string(),
        fail_closed,
        object_model_required: true,
        backends,
    }
}

pub(crate) fn semantic_object_matches_agent_scope(object: &SemanticObject, agent: &Agent) -> bool {
    semantic_object_matches_scope(object, &agent.semantic_scopes)
}

pub(crate) fn semantic_object_matches_scope(
    object: &SemanticObject,
    semantic_scopes: &Value,
) -> bool {
    semantic_scopes_value_matches(&object.semantic_scopes, semantic_scopes)
}

pub(crate) fn semantic_scopes_value_matches(
    object_scopes_value: &Value,
    semantic_scopes: &Value,
) -> bool {
    let Some(object_scopes) = object_scopes_value.as_object() else {
        return false;
    };
    let Some(agent_scopes) = semantic_scopes.as_object() else {
        return false;
    };
    let mut matched_scope_count = 0usize;
    for (key, object_value) in object_scopes {
        let Some(object_scope) = object_value.as_str().map(str::trim) else {
            continue;
        };
        if object_scope.is_empty() {
            continue;
        }
        matched_scope_count += 1;
        let matches = agent_scopes
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|agent_scope| agent_scope.trim() == object_scope);
        if !matches {
            return false;
        }
    }
    matched_scope_count > 0
}

pub(crate) fn semantic_object_rank(object: &ContextPacketSemanticObject) -> i32 {
    let freshness_score = match object.freshness.as_str() {
        "current" => 30,
        "unknown" => 10,
        "stale" => 5,
        "expired" => 0,
        _ => 0,
    };
    let trust_score = match object.trust_level.as_str() {
        "system_verified" => 30,
        "human_verified" => 25,
        "source_attested" => 15,
        "unverified" => 5,
        _ => 0,
    };
    freshness_score + trust_score
}

pub(crate) fn semantic_object_scope_specificity(
    object: &ContextPacketSemanticObject,
    semantic_scopes: &Value,
) -> usize {
    let Some(object_scopes) = object.semantic_scopes.as_object() else {
        return 0;
    };
    let Some(context_scopes) = semantic_scopes.as_object() else {
        return 0;
    };
    object_scopes
        .iter()
        .filter(|(key, object_value)| {
            let Some(object_scope) = object_value.as_str().map(str::trim) else {
                return false;
            };
            if object_scope.is_empty() {
                return false;
            }
            context_scopes
                .get(*key)
                .and_then(Value::as_str)
                .is_some_and(|context_scope| context_scope.trim() == object_scope)
        })
        .count()
}

pub(crate) fn render_execution_context(
    packet: &ContextPacket,
    input: RenderContextPacketRequest,
) -> RenderedExecutionContext {
    let max_prompt_tokens = bounded_render_budget(input.max_prompt_tokens, 1_500, 256, 8_000);
    let max_objects = bounded_render_budget(input.max_objects, 5, 1, 20);
    let max_summary_chars = bounded_render_budget(input.max_summary_chars, 280, 32, 1_200);
    let max_policy_reminders = bounded_render_budget(input.max_policy_reminders, 3, 0, 12);
    let allow_on_demand_fetch = input.allow_on_demand_fetch.unwrap_or(true);
    let _allow_full_content = input.allow_full_content.unwrap_or(false);
    let task = rendered_context_task_projection(packet, max_summary_chars);
    let context_layers = packet
        .replay_summary
        .get("context_layers")
        .map(compact_rendered_context_layers)
        .unwrap_or_else(empty_json_object);

    let mut must_follow = packet
        .policy_reminders
        .iter()
        .take(max_policy_reminders)
        .cloned()
        .collect::<Vec<_>>();
    if must_follow.len() < max_policy_reminders {
        must_follow.extend(
            packet
                .freshness_warnings
                .iter()
                .take(max_policy_reminders - must_follow.len())
                .map(|warning| format!("Freshness warning: {warning}")),
        );
    }

    let mut omitted = RenderedContextOmissions {
        policy_reminders_omitted: packet
            .policy_reminders
            .len()
            .saturating_sub(max_policy_reminders),
        source_refs_not_rendered: packet.source_refs.len(),
        full_content_not_rendered: packet.retrieved_objects.len(),
        ..Default::default()
    };

    let mut estimated_tokens_used = estimate_rendered_context_base_tokens(packet, &must_follow)
        + estimate_tokens(&task.to_string())
        + estimate_tokens(&context_layers.to_string());
    let mut relevant_objects = Vec::new();
    for object in &packet.retrieved_objects {
        if relevant_objects.len() >= max_objects {
            omitted.object_limit_exceeded += 1;
            continue;
        }
        let rendered = RenderedSemanticObject {
            id: object.id,
            object_type: object.object_type.clone(),
            object_key: object.object_key.clone(),
            title: truncate_for_execution_context(&object.title, max_summary_chars),
            summary: truncate_for_execution_context(&object.summary, max_summary_chars),
            trust_level: object.trust_level.clone(),
            freshness: object.freshness.clone(),
            source_uri: object.source_uri.clone(),
        };
        let object_tokens = estimate_tokens(&format!(
            "{} {} {} {} {}",
            rendered.object_type,
            rendered.object_key,
            rendered.title,
            rendered.summary,
            rendered.source_uri.clone().unwrap_or_default()
        ));
        if estimated_tokens_used + object_tokens > max_prompt_tokens {
            omitted.token_budget_exceeded += 1;
            continue;
        }
        estimated_tokens_used += object_tokens;
        relevant_objects.push(rendered);
    }

    let available_tools = if allow_on_demand_fetch {
        vec![
            "semantic_object.fetch".to_string(),
            "semantic_object.search".to_string(),
            "semantic_link.expand".to_string(),
        ]
    } else {
        Vec::new()
    };
    let fetchable_object_ids = if allow_on_demand_fetch {
        packet
            .retrieved_objects
            .iter()
            .map(|object| object.id)
            .collect()
    } else {
        Vec::new()
    };

    RenderedExecutionContext {
        context_packet_id: packet.id,
        session_id: packet.session_id,
        agent_id: packet.agent_id,
        context_packet_version: packet.version,
        task,
        context_layers,
        semantic_scope: render_semantic_scope(&packet.semantic_scopes),
        role: packet.agent.agent_role.clone(),
        must_follow,
        relevant_objects,
        fetchable_object_ids,
        omitted,
        budget: RenderedContextBudget {
            max_prompt_tokens,
            estimated_tokens_used,
            max_objects,
            max_summary_chars,
            max_policy_reminders,
        },
        available_tools,
        full_content_included: false,
    }
}

pub(crate) fn rendered_context_task_projection(
    packet: &ContextPacket,
    max_summary_chars: usize,
) -> Value {
    let mut task = serde_json::Map::new();
    for key in ["title", "objective"] {
        if let Some(value) = packet.task.get(key).and_then(Value::as_str) {
            task.insert(
                key.to_string(),
                Value::String(truncate_for_execution_context(value, max_summary_chars)),
            );
        }
    }
    for key in ["status", "workflow_run_id", "workflow_step_run_id"] {
        if let Some(value) = packet.task.get(key).filter(|value| !value.is_null()) {
            task.insert(key.to_string(), value.clone());
        }
    }
    Value::Object(task)
}

pub(crate) fn compact_rendered_context_layers(layers: &Value) -> Value {
    let Some(layers) = layers.as_object() else {
        return empty_json_object();
    };
    Value::Object(
        layers
            .iter()
            .map(|(name, layer)| {
                let mut layer = compact_non_null_json(layer).unwrap_or_else(empty_json_object);
                if let Some(layer) = layer.as_object_mut() {
                    match name.as_str() {
                        "managed_runtime" => {
                            layer.remove("session_id");
                            layer.remove("agent_id");
                        }
                        "execution_substrate" => {
                            layer.remove("tools");
                        }
                        _ => {}
                    }
                }
                (name.clone(), layer)
            })
            .collect(),
    )
}

fn compact_non_null_json(value: &Value) -> Option<Value> {
    match value {
        Value::Null => None,
        Value::Object(object) => Some(Value::Object(
            object
                .iter()
                .filter_map(|(key, value)| {
                    compact_non_null_json(value).map(|value| (key.clone(), value))
                })
                .collect(),
        )),
        Value::Array(values) => Some(Value::Array(
            values.iter().filter_map(compact_non_null_json).collect(),
        )),
        _ => Some(value.clone()),
    }
}

pub(crate) async fn render_execution_context_for_packet(
    _state: &AppState,
    packet: &ContextPacket,
    input: RenderContextPacketRequest,
) -> Result<RenderedExecutionContext, AppError> {
    Ok(render_execution_context(packet, input))
}

pub(crate) fn bounded_render_budget(
    requested: Option<usize>,
    default: usize,
    minimum: usize,
    maximum: usize,
) -> usize {
    requested.unwrap_or(default).clamp(minimum, maximum)
}

pub(crate) fn render_semantic_scope(semantic_scopes: &Value) -> Value {
    let Some(scopes) = semantic_scopes.as_object() else {
        return json!({});
    };
    let rendered = scopes
        .iter()
        .filter(|(key, _)| key.ends_with("_scope"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<_, _>>();
    Value::Object(rendered)
}

pub(crate) fn truncate_for_execution_context(value: &str, max_chars: usize) -> String {
    let trimmed = value.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let keep = max_chars.saturating_sub(3);
    let mut output = trimmed.chars().take(keep).collect::<String>();
    output.push_str("...");
    output
}

pub(crate) fn estimate_rendered_context_base_tokens(
    packet: &ContextPacket,
    must_follow: &[String],
) -> usize {
    estimate_tokens(&format!(
        "{} {} {} {}",
        packet.id,
        packet.agent.agent_role,
        packet.semantic_scopes,
        must_follow.join(" ")
    ))
}

pub(crate) fn estimate_tokens(value: &str) -> usize {
    value.chars().count().div_ceil(4).max(1)
}

pub(crate) fn ensure_context_packet_allows_semantic_object(
    packet: &ContextPacket,
    object_id: Uuid,
) -> Result<(), AppError> {
    if packet
        .retrieved_objects
        .iter()
        .any(|object| object.id == object_id)
    {
        Ok(())
    } else {
        Err(AppError::forbidden(
            "semantic object is not available in this context packet",
        ))
    }
}

pub(crate) fn context_packet_semantic_object_ids(packet: &ContextPacket) -> HashSet<Uuid> {
    packet
        .retrieved_objects
        .iter()
        .map(|object| object.id)
        .collect()
}

pub(crate) async fn fetch_semantic_object_for_context(
    state: &AppState,
    packet: &ContextPacket,
    object_id: Uuid,
    include_content: bool,
) -> Result<FetchSemanticObjectResponse, AppError> {
    ensure_context_packet_allows_semantic_object(packet, object_id)?;
    let object = state.get_semantic_object(object_id).await?;
    let agent = state.get_agent(packet.agent_id).await?;
    if !semantic_fields_visible_to_session_agent(
        state,
        object.source_id,
        &object.semantic_scopes,
        None,
        packet.session_id,
        agent.team_id,
        agent.project_id,
    )
    .await?
    {
        return Err(AppError::forbidden(
            "semantic object is outside the session agent's team/project scope",
        ));
    }
    let response = FetchSemanticObjectResponse {
        context_packet_id: packet.id,
        object: FetchableSemanticObject {
            id: object.id,
            object_type: object.object_type,
            object_key: object.object_key,
            title: object.title,
            summary: object.summary,
            content: include_content.then_some(object.content),
            semantic_scopes: object.semantic_scopes,
            source_uri: object.source_uri,
            trust_level: object.trust_level,
            freshness: object.freshness,
        },
        content_included: include_content,
        fetch_policy: json!({
            "boundary": "context_packet",
            "context_packet_id": packet.id,
            "allowed_by_retrieved_objects": true,
            "full_content_requires_explicit_request": true,
        }),
    };
    record_semantic_object_fetch(state, packet, &response).await?;
    Ok(response)
}

pub(crate) async fn search_semantic_objects_for_context(
    state: &AppState,
    packet: &ContextPacket,
    grant: Option<&TaskGrant>,
    input: SearchSemanticObjectsRequest,
) -> Result<SearchSemanticObjectsResponse, AppError> {
    if input.context_packet_id != packet.id {
        return Err(AppError::forbidden(
            "semantic search context_packet_id does not match the verified context packet",
        ));
    }
    let max_results = input.max_results.unwrap_or(10).clamp(1, 25);
    let query = input
        .query
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let object_type = input
        .object_type
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let scoped_lookup_allowed = grant
        .map(|grant| task_grant_memory_scope_mode(&grant.memory_scope) == "scoped_lookup")
        .unwrap_or(false);
    let boundary = if scoped_lookup_allowed {
        "task_grant_memory_scope"
    } else {
        "context_packet"
    };
    let mut candidates = if scoped_lookup_allowed {
        let Some(grant) = grant else {
            return Err(AppError::forbidden(
                "semantic scoped lookup requires an active TaskGrant",
            ));
        };
        let agent = state.get_agent(packet.agent_id).await?;
        let source_scopes = semantic_source_scope_cache(state).await?;
        let mut objects = Vec::new();
        for object in state
            .list_semantic_objects()
            .await?
            .into_iter()
            .filter(|object| object.status == "active")
            .filter(|object| semantic_object_matches_scope(object, &packet.semantic_scopes))
        {
            if !semantic_fields_visible_to_session_agent(
                state,
                object.source_id,
                &object.semantic_scopes,
                Some(&source_scopes),
                packet.session_id,
                agent.team_id,
                agent.project_id,
            )
            .await?
            {
                continue;
            }
            let context_obj = context_packet_semantic_object_from_store_object(object);
            if context_semantic_object_satisfies_memory_scope(&context_obj, &grant.memory_scope) {
                objects.push(context_obj);
            }
        }
        objects.sort_by(|left, right| {
            semantic_object_rank(right)
                .cmp(&semantic_object_rank(left))
                .then_with(|| {
                    semantic_object_scope_specificity(right, &packet.semantic_scopes).cmp(
                        &semantic_object_scope_specificity(left, &packet.semantic_scopes),
                    )
                })
                .then_with(|| left.object_key.cmp(&right.object_key))
        });
        objects
    } else {
        packet.retrieved_objects.clone()
    };
    let before_filter_count = candidates.len();
    if let Some(object_type) = object_type.as_deref() {
        candidates.retain(|object| object.object_type == object_type);
    }
    if let Some(query) = query.as_deref() {
        let query = query.to_ascii_lowercase();
        candidates.retain(|object| {
            [
                object.object_type.as_str(),
                object.object_key.as_str(),
                object.title.as_str(),
                object.summary.as_str(),
            ]
            .into_iter()
            .any(|value| value.to_ascii_lowercase().contains(&query))
        });
    }
    let matched_before_limit = candidates.len();
    let results = candidates
        .into_iter()
        .take(max_results)
        .map(|object| RenderedSemanticObject {
            id: object.id,
            object_type: object.object_type,
            object_key: object.object_key,
            title: object.title,
            summary: truncate_for_execution_context(&object.summary, 280),
            trust_level: object.trust_level,
            freshness: object.freshness,
            source_uri: object.source_uri,
        })
        .collect::<Vec<_>>();
    let response = SearchSemanticObjectsResponse {
        context_packet_id: packet.id,
        boundary: boundary.to_string(),
        query,
        object_type,
        results,
        omitted: json!({
            "before_filter_count": before_filter_count,
            "matched_before_limit": matched_before_limit,
            "max_results": max_results,
            "scoped_lookup_allowed": scoped_lookup_allowed,
        }),
    };
    record_semantic_objects_searched(state, packet, &response).await?;
    Ok(response)
}

pub(crate) async fn expand_semantic_links_for_context(
    state: &AppState,
    packet: &ContextPacket,
    input: ExpandSemanticLinksRequest,
) -> Result<ExpandSemanticLinksResponse, AppError> {
    ensure_context_packet_allows_semantic_object(packet, input.object_id)?;
    let max_links = input.max_links.unwrap_or(10).clamp(1, 50);
    let allowed_object_ids = context_packet_semantic_object_ids(packet);
    let object_id = input.object_id.to_string();
    let relation_type = input
        .relation_type
        .as_deref()
        .map(normalize_semantic_token)
        .filter(|value| !value.is_empty());
    let mut outside_packet_count = 0usize;
    let mut relation_filtered_count = 0usize;
    let mut links = Vec::new();
    for link in state
        .list_semantic_links()
        .await?
        .into_iter()
        .filter(|link| link.status == "active")
        .filter(|link| {
            (link.from_entity_type == "semantic_object" && link.from_entity_id == object_id)
                || (link.to_entity_type == "semantic_object" && link.to_entity_id == object_id)
        })
    {
        if relation_type
            .as_ref()
            .is_some_and(|expected| normalize_semantic_token(&link.relation_type) != *expected)
        {
            relation_filtered_count += 1;
            continue;
        }
        let endpoints_allowed = [link.from_entity_id.as_str(), link.to_entity_id.as_str()]
            .into_iter()
            .filter_map(|value| Uuid::parse_str(value).ok())
            .all(|id| allowed_object_ids.contains(&id));
        if !endpoints_allowed {
            outside_packet_count += 1;
            continue;
        }
        if links.len() < max_links {
            links.push(link);
        }
    }
    let response = ExpandSemanticLinksResponse {
        context_packet_id: packet.id,
        object_id: input.object_id,
        links,
        omitted: json!({
            "outside_context_packet": outside_packet_count,
            "relation_type_filtered": relation_filtered_count,
            "max_links": max_links,
        }),
    };
    record_semantic_links_expanded(state, packet, &response).await?;
    Ok(response)
}

pub(crate) async fn record_semantic_object_fetch(
    state: &AppState,
    packet: &ContextPacket,
    response: &FetchSemanticObjectResponse,
) -> Result<(), AppError> {
    let details = json!({
        "context_packet_id": packet.id,
        "context_packet_version": packet.version,
        "semantic_object_id": response.object.id,
        "object_key": response.object.object_key,
        "content_included": response.content_included,
    });
    state
        .append_event(
            "tool",
            Some(response.object.id),
            packet.session_id,
            "semantic_object.fetched",
            details.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(packet.session_id),
            "tool",
            Some(response.object.id),
            "semantic_object.fetched",
            "semantic_object",
            Some(response.object.id),
            details,
        ))
        .await?;
    Ok(())
}

pub(crate) async fn record_semantic_objects_searched(
    state: &AppState,
    packet: &ContextPacket,
    response: &SearchSemanticObjectsResponse,
) -> Result<(), AppError> {
    let details = json!({
        "context_packet_id": packet.id,
        "context_packet_version": packet.version,
        "boundary": response.boundary,
        "query": response.query,
        "object_type": response.object_type,
        "result_count": response.results.len(),
        "result_ids": response.results.iter().map(|object| object.id).collect::<Vec<_>>(),
        "omitted": response.omitted,
    });
    state
        .append_event(
            "tool",
            Some(packet.id),
            packet.session_id,
            "semantic_objects.searched",
            details.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(packet.session_id),
            "tool",
            Some(packet.id),
            "semantic_objects.searched",
            "context_packet",
            Some(packet.id),
            details,
        ))
        .await?;
    Ok(())
}

pub(crate) async fn record_semantic_links_expanded(
    state: &AppState,
    packet: &ContextPacket,
    response: &ExpandSemanticLinksResponse,
) -> Result<(), AppError> {
    let details = json!({
        "context_packet_id": packet.id,
        "context_packet_version": packet.version,
        "semantic_object_id": response.object_id,
        "link_count": response.links.len(),
        "link_ids": response.links.iter().map(|link| link.id).collect::<Vec<_>>(),
        "omitted": response.omitted.clone(),
    });
    state
        .append_event(
            "tool",
            Some(response.object_id),
            packet.session_id,
            "semantic_links.expanded",
            details.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(packet.session_id),
            "tool",
            Some(response.object_id),
            "semantic_links.expanded",
            "semantic_object",
            Some(response.object_id),
            details,
        ))
        .await?;
    Ok(())
}

pub(crate) async fn evaluate_semantic_context_gate(
    state: &AppState,
    agent: &Agent,
    task_grant: Option<&TaskGrant>,
    input: &ExecuteTool,
    risk_level: &str,
    decision: &str,
) -> Result<Option<Value>, AppError> {
    if !is_high_risk(risk_level) || decision == "denied" {
        return Ok(None);
    }

    let mut evaluated_object_count = 0usize;
    let mut blockers = Vec::new();
    let referenced_object_ids = semantic_object_ref_ids_from_tool_args(&input.args);
    // Direct tools can run before the first provider turn binds a packet.
    // Until then, check live agent scope below. A defined workflow still
    // requires its packet, and a bound grant always uses that snapshot.
    if let Some(grant) = task_grant
        && (grant.context_packet_id.is_some()
            || state
                .get_workflow_run(grant.workflow_run_id)
                .await?
                .workflow_definition_id
                .is_some())
    {
        let Some(context_packet_id) = grant.context_packet_id else {
            return Ok(Some(json!({
                "status": "blocked",
                "risk_level": risk_level,
                "boundary": "task_grant_context_packet",
                "task_grant_id": grant.id,
                "context_packet_id": Value::Null,
                "referenced_object_count": referenced_object_ids.len(),
                "evaluated_object_count": 0,
                "blocked_object_count": 1,
                "required_freshness": "current",
                "blocked_trust_levels": ["unverified"],
                "blockers": [{
                    "id": grant.id,
                    "reasons": ["missing_context_packet"],
                }],
            })));
        };
        let packet = state.get_context_packet(context_packet_id).await?;
        let packet_objects = packet
            .retrieved_objects
            .iter()
            .map(|object| (object.id, object))
            .collect::<HashMap<_, _>>();
        let evaluated_objects = if referenced_object_ids.is_empty() {
            packet.retrieved_objects.iter().collect::<Vec<_>>()
        } else {
            let mut objects = Vec::new();
            for object_id in &referenced_object_ids {
                if let Some(object) = packet_objects.get(object_id) {
                    objects.push(*object);
                } else {
                    blockers.push(json!({
                        "id": object_id,
                        "reasons": ["outside_context_packet"],
                    }));
                }
            }
            objects
        };
        for object in evaluated_objects {
            evaluated_object_count += 1;
            append_semantic_context_gate_blocker(&mut blockers, object);
        }
        return Ok(Some(json!({
            "status": if blockers.is_empty() { "passed" } else { "blocked" },
            "risk_level": risk_level,
            "boundary": "task_grant_context_packet",
            "context_packet_id": packet.id,
            "context_packet_version": packet.version,
            "referenced_object_count": referenced_object_ids.len(),
            "evaluated_object_count": evaluated_object_count,
            "blocked_object_count": blockers.len(),
            "required_freshness": "current",
            "blocked_trust_levels": ["unverified"],
            "blockers": blockers,
        })));
    }

    let mut unseen = referenced_object_ids;
    let referenced_object_count = unseen.len();
    let source_scopes = semantic_source_scope_cache(state).await?;
    for object in state
        .list_semantic_objects()
        .await?
        .into_iter()
        .filter(|object| object.status == "active")
        .filter(|object| semantic_object_matches_agent_scope(object, agent))
    {
        if !semantic_fields_visible_to_session_agent(
            state,
            object.source_id,
            &object.semantic_scopes,
            Some(&source_scopes),
            input.session_id,
            agent.team_id,
            agent.project_id,
        )
        .await?
        {
            continue;
        }
        unseen.remove(&object.id);
        evaluated_object_count += 1;
        append_semantic_context_gate_blocker(&mut blockers, &object);
    }
    for id in unseen {
        blockers.push(json!({"id": id, "reasons": ["outside_agent_scope"]}));
    }

    Ok(Some(json!({
        "status": if blockers.is_empty() { "passed" } else { "blocked" },
        "risk_level": risk_level,
        "boundary": "agent_semantic_scope",
        "referenced_object_count": referenced_object_count,
        "evaluated_object_count": evaluated_object_count,
        "blocked_object_count": blockers.len(),
        "required_freshness": "current",
        "blocked_trust_levels": ["unverified"],
        "blockers": blockers,
    })))
}

pub(crate) fn effective_semantic_freshness<'a>(
    freshness: &'a str,
    provenance: &Value,
    now: DateTime<Utc>,
) -> (&'a str, Option<&'static str>) {
    match provenance.get("valid_until") {
        None | Some(Value::Null) => (freshness, None),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return (freshness, None);
            }
            match DateTime::parse_from_rfc3339(trimmed).map(|dt| dt.with_timezone(&Utc)) {
                Ok(valid_until) if valid_until <= now => ("stale", Some("freshness_ttl_expired")),
                Ok(_) => (freshness, None),
                Err(_) => ("stale", Some("freshness_ttl_expired")),
            }
        }
        Some(_) => ("stale", Some("freshness_ttl_expired")),
    }
}

pub(crate) fn apply_effective_semantic_object_freshness(
    mut object: SemanticObject,
    now: DateTime<Utc>,
) -> SemanticObject {
    let (effective, _) = effective_semantic_freshness(&object.freshness, &object.provenance, now);
    if object.freshness != effective {
        object.freshness = effective.to_string();
    }
    object
}

pub(crate) fn apply_effective_context_packet_freshness(
    mut packet: ContextPacket,
    now: DateTime<Utc>,
) -> ContextPacket {
    let mut expired_keys: Vec<String> = Vec::new();
    let mut degraded_ids: HashMap<String, (String, String)> = HashMap::new();
    for object in &mut packet.retrieved_objects {
        let (effective, ttl_reason) =
            effective_semantic_freshness(&object.freshness, &object.provenance, now);
        if object.freshness != effective {
            object.freshness = effective.to_string();
            degraded_ids.insert(
                object.id.to_string(),
                (object.freshness.clone(), object.trust_level.clone()),
            );
        }
        if ttl_reason == Some("freshness_ttl_expired") {
            expired_keys.push(object.object_key.clone());
        }
    }
    if !degraded_ids.is_empty() {
        for source_ref in &mut packet.source_refs {
            if source_ref.source_type == "semantic_object"
                && let Some((freshness, trust)) = degraded_ids.get(&source_ref.source_id)
            {
                source_ref.freshness = format!("{freshness}:{trust}");
            }
        }
    }
    if !expired_keys.is_empty() {
        let mut existing_warnings: HashSet<String> =
            packet.freshness_warnings.iter().cloned().collect();
        for key in expired_keys {
            let warning = format!("semantic object {key} exceeded provenance.valid_until TTL");
            if existing_warnings.insert(warning.clone()) {
                packet.freshness_warnings.push(warning);
            }
        }
    }
    packet
}

trait SemanticContextGateObject {
    fn semantic_id(&self) -> Uuid;
    fn semantic_object_type(&self) -> &str;
    fn semantic_object_key(&self) -> &str;
    fn semantic_title(&self) -> &str;
    fn semantic_trust_level(&self) -> &str;
    fn semantic_freshness(&self) -> &str;
    fn semantic_provenance(&self) -> Option<&Value>;
}

impl SemanticContextGateObject for SemanticObject {
    fn semantic_id(&self) -> Uuid {
        self.id
    }

    fn semantic_object_type(&self) -> &str {
        &self.object_type
    }

    fn semantic_object_key(&self) -> &str {
        &self.object_key
    }

    fn semantic_title(&self) -> &str {
        &self.title
    }

    fn semantic_trust_level(&self) -> &str {
        &self.trust_level
    }

    fn semantic_freshness(&self) -> &str {
        &self.freshness
    }

    fn semantic_provenance(&self) -> Option<&Value> {
        Some(&self.provenance)
    }
}

impl SemanticContextGateObject for ContextPacketSemanticObject {
    fn semantic_id(&self) -> Uuid {
        self.id
    }

    fn semantic_object_type(&self) -> &str {
        &self.object_type
    }

    fn semantic_object_key(&self) -> &str {
        &self.object_key
    }

    fn semantic_title(&self) -> &str {
        &self.title
    }

    fn semantic_trust_level(&self) -> &str {
        &self.trust_level
    }

    fn semantic_freshness(&self) -> &str {
        &self.freshness
    }

    fn semantic_provenance(&self) -> Option<&Value> {
        Some(&self.provenance)
    }
}

fn append_semantic_context_gate_blocker<T: SemanticContextGateObject + ?Sized>(
    blockers: &mut Vec<Value>,
    object: &T,
) {
    let now = Utc::now();
    let (effective_freshness, ttl_reason) = match object.semantic_provenance() {
        Some(provenance) => {
            effective_semantic_freshness(object.semantic_freshness(), provenance, now)
        }
        None => (object.semantic_freshness(), None),
    };
    let stale = effective_freshness != "current";
    let untrusted = object.semantic_trust_level() == "unverified";
    if stale || untrusted {
        let mut reasons = Vec::new();
        if stale {
            reasons.push("freshness_not_current");
        }
        if let Some(ttl_r) = ttl_reason
            && !reasons.contains(&ttl_r)
        {
            reasons.push(ttl_r);
        }
        if untrusted {
            reasons.push("trust_unverified");
        }
        let mut blocker = json!({
            "id": object.semantic_id(),
            "object_type": object.semantic_object_type(),
            "object_key": object.semantic_object_key(),
            "title": object.semantic_title(),
            "trust_level": object.semantic_trust_level(),
            "freshness": effective_freshness,
            "reasons": reasons,
        });
        if let Some(prov) = object.semantic_provenance() {
            if let Some(valid_until) = prov.get("valid_until").filter(|v| !v.is_null()) {
                blocker["valid_until"] = valid_until.clone();
            }
            if let Some(source_revision) = prov.get("source_revision").filter(|v| !v.is_null()) {
                blocker["source_revision"] = source_revision.clone();
            }
            if let Some(release_id) = prov.get("release_id").filter(|v| !v.is_null()) {
                blocker["release_id"] = release_id.clone();
            }
        }
        blockers.push(blocker);
    }
}

pub(crate) fn semantic_object_ref_ids_from_tool_args(args: &Value) -> BTreeSet<Uuid> {
    let mut ids = BTreeSet::new();
    collect_semantic_object_ref_ids(args, None, &mut ids);
    ids
}

pub(crate) fn collect_semantic_object_ref_ids(
    value: &Value,
    key_hint: Option<&str>,
    ids: &mut BTreeSet<Uuid>,
) {
    match value {
        Value::String(raw) if semantic_ref_key_hint(key_hint) => {
            if let Ok(id) = Uuid::parse_str(raw) {
                ids.insert(id);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_semantic_object_ref_ids(value, key_hint, ids);
            }
        }
        Value::Object(object) => {
            for (key, value) in object {
                collect_semantic_object_ref_ids(value, Some(key), ids);
            }
        }
        _ => {}
    }
}

pub(crate) fn semantic_ref_key_hint(key_hint: Option<&str>) -> bool {
    let Some(key) = key_hint else {
        return false;
    };
    let normalized = key.trim().to_ascii_lowercase();
    normalized.contains("semantic_object")
        || normalized == "object_id"
        || normalized == "object_ids"
        || normalized == "dependency_object_id"
        || normalized == "dependency_object_ids"
        || normalized == "semantic_ref"
        || normalized == "semantic_refs"
}

pub(crate) fn semantic_context_gate_block_reason(gate: &Value) -> String {
    let count = gate
        .get("blocked_object_count")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut reason_codes = BTreeSet::new();
    if let Some(blockers) = gate.get("blockers").and_then(Value::as_array) {
        for blocker in blockers {
            if let Some(reasons) = blocker.get("reasons").and_then(Value::as_array) {
                for reason in reasons.iter().filter_map(Value::as_str) {
                    reason_codes.insert(reason.to_string());
                }
            }
        }
    }
    if reason_codes.is_empty() {
        format!(
            "high-risk tool blocked by semantic context gate: {count} stale or untrusted semantic object(s)"
        )
    } else {
        let codes = reason_codes.into_iter().collect::<Vec<_>>().join(", ");
        format!(
            "high-risk tool blocked by semantic context gate: {count} stale, drifted, or untrusted semantic object(s) [{codes}]"
        )
    }
}

fn parse_optional_gate_uuid_field(obj: &Value, field: &str) -> Result<Option<Uuid>, AppError> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => Uuid::parse_str(raw.trim())
            .map(Some)
            .map_err(|_| AppError::bad_request(format!("{field} must be a UUID"))),
        Some(_) => Err(AppError::bad_request(format!("{field} must be a UUID"))),
    }
}

fn parse_optional_gate_uuid_array_field(obj: &Value, field: &str) -> Result<Vec<Uuid>, AppError> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => {
            let mut parsed = Vec::with_capacity(items.len());
            for item in items {
                let raw = item.as_str().ok_or_else(|| {
                    AppError::bad_request(format!("{field} entries must be UUID strings"))
                })?;
                let id = Uuid::parse_str(raw.trim()).map_err(|_| {
                    AppError::bad_request(format!("{field} entries must be UUID strings"))
                })?;
                if !parsed.contains(&id) {
                    parsed.push(id);
                }
            }
            Ok(parsed)
        }
        Some(_) => Err(AppError::bad_request(format!(
            "{field} must be an array of UUID strings"
        ))),
    }
}

// Before a direct session's first turn, the read route can have generated
// a snapshot but cannot bind a grant. Only that grant's own snapshots are
// usable in this window. A bound grant always identifies exactly one packet.
async fn verified_tool_packet(
    state: &AppState,
    session_id: Uuid,
    grant: Option<&TaskGrant>,
    packet_id: Uuid,
) -> Result<ContextPacket, AppError> {
    let outside =
        || AppError::forbidden("context_packet_id is outside the active TaskGrant boundary");
    let mut unbound = None;
    if let Some(grant) = grant {
        match grant.context_packet_id {
            Some(bound) if bound != packet_id => return Err(outside()),
            Some(_) => {}
            None => {
                if state
                    .get_workflow_run(grant.workflow_run_id)
                    .await?
                    .workflow_definition_id
                    .is_some()
                {
                    return Err(outside());
                }
                unbound = Some(grant.id);
            }
        }
    }
    let packet = state.get_context_packet(packet_id).await?;
    if packet.session_id != session_id {
        return Err(AppError::forbidden(
            "context_packet_id does not belong to this session",
        ));
    }
    if let Some(id) = unbound
        && packet.replay_summary["task_grant_authority"]["task_grant_id"] != json!(id)
    {
        return Err(outside());
    }
    Ok(packet)
}

async fn resolve_verified_context_packet_for_pre_action_gate(
    state: &AppState,
    session_id: Uuid,
    task_grant: Option<&TaskGrant>,
    explicit_packet_id: Option<Uuid>,
) -> Result<Option<ContextPacket>, AppError> {
    let Some(packet_id) =
        explicit_packet_id.or_else(|| task_grant.and_then(|g| g.context_packet_id))
    else {
        return Ok(None);
    };
    verified_tool_packet(state, session_id, task_grant, packet_id)
        .await
        .map(Some)
}

pub(crate) async fn evaluate_pre_action_dependency_gate_for_tool(
    state: &AppState,
    session_id: Uuid,
    agent: &Agent,
    task_grant: Option<&TaskGrant>,
    tool_name: &str,
    args: &Value,
) -> Result<Option<Value>, AppError> {
    if tool_name == "mcp.call" {
        let request = match serde_json::from_value::<McpCallRequest>(args.clone()) {
            Ok(req) => req,
            Err(err) => {
                let looks_gated =
                    args.get("tool").and_then(Value::as_str).is_some_and(|t| {
                        matches!(t, "apply_ontology_action" | "complete_with_action")
                    }) || args.get("dependency_object_ids").is_some()
                        || args.get("expected_source_revisions").is_some()
                        || args.get("expected_release_id").is_some()
                        || args.get("verify_live_foundry").is_some()
                        || args.get("context_packet_id").is_some();
                if looks_gated {
                    return Err(AppError::bad_request(format!(
                        "invalid mcp.call arguments: {err}"
                    )));
                }
                return Ok(None);
            }
        };
        let nested_packet_id = parse_optional_gate_uuid_field(&request.args, "context_packet_id")?;
        if let (Some(outer_id), Some(nested_id)) = (request.context_packet_id, nested_packet_id)
            && outer_id != nested_id
        {
            return Err(AppError::forbidden(
                "conflicting context_packet_id values in mcp.call arguments",
            ));
        }
        let explicit_packet_id = request.context_packet_id.or(nested_packet_id);
        if task_grant.is_some() && explicit_packet_id.is_some() {
            resolve_verified_context_packet_for_pre_action_gate(
                state,
                session_id,
                task_grant,
                explicit_packet_id,
            )
            .await?;
        }

        let is_foundry_side_effect_action = matches!(
            request.tool.as_str(),
            "apply_ontology_action" | "complete_with_action"
        );
        let nested_dep_ids =
            parse_optional_gate_uuid_array_field(&request.args, "dependency_object_ids")?;
        let nested_expected_revs = request.args.get("expected_source_revisions");
        let nested_expected_rel = request
            .args
            .get("expected_release_id")
            .and_then(Value::as_str);
        let has_explicit_gate_metadata = !request.dependency_object_ids.is_empty()
            || !nested_dep_ids.is_empty()
            || request.expected_source_revisions.is_some()
            || nested_expected_revs.is_some()
            || request.expected_release_id.is_some()
            || nested_expected_rel.is_some()
            || request.verify_live_foundry.is_some();
        if !is_foundry_side_effect_action && !has_explicit_gate_metadata {
            return Ok(None);
        }

        let mut combined_dep_ids = request.dependency_object_ids.clone();
        for id in nested_dep_ids {
            if !combined_dep_ids.contains(&id) {
                combined_dep_ids.push(id);
            }
        }
        let effective_expected_revs = request
            .expected_source_revisions
            .as_ref()
            .or(nested_expected_revs);
        let effective_expected_rel = request
            .expected_release_id
            .as_deref()
            .or(nested_expected_rel);

        let context_packet = resolve_verified_context_packet_for_pre_action_gate(
            state,
            session_id,
            task_grant,
            explicit_packet_id,
        )
        .await?;

        let scoped_server = state
            .mcp_server_for_session_tool(session_id, &request.server, &request.tool)
            .await
            .ok()
            .flatten();

        let receipt = crate::foundry_bridge::evaluate_foundry_pre_action_gate(
            state,
            Some(session_id),
            Some(agent),
            context_packet.as_ref(),
            scoped_server.as_ref(),
            Some(&request.tool),
            Some(&request.args),
            &combined_dep_ids,
            effective_expected_revs,
            effective_expected_rel,
            request.verify_live_foundry,
            crate::foundry_bridge::PreActionCaller::SessionTool,
        )
        .await?;
        return Ok(Some(serde_json::to_value(receipt)?));
    }

    let explicit_packet_id = parse_optional_gate_uuid_field(args, "context_packet_id")?;
    if task_grant.is_some() && explicit_packet_id.is_some() {
        resolve_verified_context_packet_for_pre_action_gate(
            state,
            session_id,
            task_grant,
            explicit_packet_id,
        )
        .await?;
    }
    let explicit_dep_ids = parse_optional_gate_uuid_array_field(args, "dependency_object_ids")?;
    let expected_revs = args.get("expected_source_revisions");
    let expected_rel = args.get("expected_release_id").and_then(Value::as_str);
    let verify_live = args.get("verify_live_foundry").and_then(Value::as_bool);
    if explicit_dep_ids.is_empty()
        && expected_revs.is_none()
        && expected_rel.is_none()
        && verify_live.is_none()
    {
        return Ok(None);
    }
    let context_packet = resolve_verified_context_packet_for_pre_action_gate(
        state,
        session_id,
        task_grant,
        explicit_packet_id,
    )
    .await?;
    let receipt = crate::foundry_bridge::evaluate_foundry_pre_action_gate(
        state,
        Some(session_id),
        Some(agent),
        context_packet.as_ref(),
        None,
        Some(tool_name),
        Some(args),
        &explicit_dep_ids,
        expected_revs,
        expected_rel,
        verify_live,
        crate::foundry_bridge::PreActionCaller::SessionTool,
    )
    .await?;
    Ok(Some(serde_json::to_value(receipt)?))
}

pub(crate) fn context_packet_replay_details(packet: &ContextPacket) -> Value {
    json!({
        "context_packet_id": packet.id,
        "version": packet.version,
        "agent_id": packet.agent_id,
        "agent_version_id": packet.agent_version_id,
        "runtime_profile_id": packet.runtime_profile.as_ref().map(|profile| profile.id),
        "semantic_scope_keys": semantic_scope_keys(&packet.semantic_scopes),
        "policy_reminder_count": packet.policy_reminders.len(),
        "freshness_warning_count": packet.freshness_warnings.len(),
        "source_ref_count": packet.source_refs.len(),
        "retrieved_object_count": packet.retrieved_objects.len(),
        "source_refs": packet.source_refs,
        "retrieved_objects": packet.retrieved_objects.iter().map(|object| {
            json!({
                "id": object.id,
                "object_type": object.object_type,
                "object_key": object.object_key,
                "title": object.title,
                "trust_level": object.trust_level,
                "freshness": object.freshness,
                "source_id": object.source_id,
                "source_uri": object.source_uri,
            })
        }).collect::<Vec<_>>(),
    })
}

pub(crate) fn context_source_ref(
    source_type: &str,
    source_id: Uuid,
    freshness: &str,
) -> ContextPacketSourceRef {
    ContextPacketSourceRef {
        source_type: source_type.to_string(),
        source_id: source_id.to_string(),
        freshness: freshness.to_string(),
    }
}

pub(crate) fn semantic_scope_keys(scopes: &Value) -> Vec<String> {
    scopes
        .as_object()
        .map(|object| object.keys().cloned().collect())
        .unwrap_or_default()
}

const REQUIRED_SEMANTIC_SCOPE_KEYS: [&str; 6] = [
    "project_scope",
    "repo_scope",
    "service_scope",
    "workflow_scope",
    "policy_scope",
    "memory_scope",
];

const REQUIRED_DOMAIN_SEMANTIC_SCOPE_KEYS: [&str; 3] =
    ["domain_scope", "workflow_scope", "share_policy"];

pub(crate) fn missing_semantic_scope_keys(scopes: &Value) -> Vec<String> {
    let required_keys: &[&str] =
        if scopes.get("domain_scope").is_some() || scopes.get("share_policy").is_some() {
            &REQUIRED_DOMAIN_SEMANTIC_SCOPE_KEYS
        } else {
            &REQUIRED_SEMANTIC_SCOPE_KEYS
        };
    required_keys
        .iter()
        .filter(|key| {
            scopes
                .get(*key)
                .and_then(Value::as_str)
                .map(|value| value.trim().is_empty())
                .unwrap_or(true)
        })
        .map(|key| (*key).to_string())
        .collect()
}

pub(crate) fn value_is_empty_object(value: &Value) -> bool {
    match value.as_object() {
        Some(object) => object.is_empty(),
        None => true,
    }
}

#[async_trait]
impl ToolExecutor for FileReadTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "file.read",
            risk: "low",
            description: "Read files inside the session workspace",
        }
    }

    async fn execute(
        &self,
        _state: &AppState,
        _input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        Ok(generic_file_read_summary())
    }
}

#[async_trait]
impl ToolExecutor for SqlSchemaTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "sql.get_schema",
            risk: "low",
            description: "Return generic demo SQL schema",
        }
    }

    async fn execute(
        &self,
        _state: &AppState,
        _input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        Ok(generic_schema())
    }
}

#[async_trait]
impl ToolExecutor for SqlQueryTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "sql.query",
            risk: "medium",
            description: "Execute read-only SQL against generic demo data",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let sql = input
            .args
            .get("sql")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let policy = state.policy_for_session(input.session_id).await?;
        ensure_read_only_sql_with_policy(sql, &policy.sql_policy)?;
        match &state.store {
            StoreBackend::Postgres(pool) => {
                execute_postgres_sql_query(pool, sql, policy.sql_policy.max_rows).await
            }
            StoreBackend::Memory(_) => Ok(json!({"rows": generic_diagnostics(), "row_count": 4})),
        }
    }
}

#[async_trait]
impl ToolExecutor for ShellExecTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "shell.exec",
            risk: "high",
            description: "Run a shell command after policy approval",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let command = input
            .args
            .get("command")
            .or_else(|| input.args.get("cmd"))
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::bad_request("shell.exec requires command"))?;
        let workspace = state.workspace_root.join(input.session_id.to_string());
        tokio::fs::create_dir_all(&workspace)
            .await
            .map_err(|error| {
                AppError::bad_request(format!("failed to prepare session workspace: {error}"))
            })?;
        if !inline_shell_exec_allowed_for_tool() {
            return Err(AppError::bad_request(
                "inline shell.exec is disabled; use approved execution jobs or set MDN_AGENTS_ALLOW_INLINE_SHELL_EXEC=1 for local development",
            ));
        }
        let runner = shell_runner();
        let output = run_shell_command(&runner, &workspace, command, Duration::from_secs(30))
            .await
            .map_err(|error| {
                AppError::bad_request(format!("failed to execute shell.exec: {error}"))
            })?
            .ok_or_else(|| AppError::bad_request("shell.exec timed out"))?;
        let stdout = truncate_output(&String::from_utf8_lossy(&output.stdout), 64 * 1024);
        let stderr = truncate_output(&String::from_utf8_lossy(&output.stderr), 64 * 1024);
        let result = json!({
            "command": command,
            "runner": runner,
            "workspace": workspace.display().to_string(),
            "exit_code": output.status.code(),
            "stdout": stdout.text,
            "stderr": stderr.text,
            "stdout_original_bytes": stdout.original_bytes,
            "stderr_original_bytes": stderr.original_bytes,
            "stdout_truncated": stdout.truncated,
            "stderr_truncated": stderr.truncated,
        });
        if output.status.success() {
            Ok(result)
        } else {
            Err(AppError::bad_request(format!(
                "shell.exec exited unsuccessfully: {:?}",
                result
            )))
        }
    }
}

#[async_trait]
impl ToolExecutor for ArtifactCreateTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "artifact.create",
            risk: "low",
            description: "Create a session artifact from normalized tool output",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let name = input
            .args
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("artifact.json")
            .to_string();
        let artifact_type = input
            .args
            .get("artifact_type")
            .or_else(|| input.args.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("json")
            .to_string();
        let path = input
            .args
            .get("path")
            .and_then(Value::as_str)
            .map(str::to_string);
        let content = input
            .args
            .get("content")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let artifact = Artifact {
            id: Uuid::new_v4(),
            session_id: input.session_id,
            artifact_type,
            name,
            path,
            content,
            created_at: Utc::now(),
        };
        let artifact = state.insert_artifact(artifact).await?;
        state
            .append_event(
                "system",
                Some(artifact.id),
                input.session_id,
                "artifact.created",
                json!({"artifact_id": artifact.id, "name": artifact.name, "path": artifact.path, "artifact_type": artifact.artifact_type, "tool_call_id": tool_call.id}),
            )
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(input.session_id),
                "tool",
                Some(tool_call.id),
                "artifact.created",
                "artifact",
                Some(artifact.id),
                json!({"name": artifact.name, "artifact_type": artifact.artifact_type}),
            ))
            .await?;
        Ok(
            json!({"artifact_id": artifact.id, "name": artifact.name, "path": artifact.path, "artifact_type": artifact.artifact_type}),
        )
    }
}

#[async_trait]
impl ToolExecutor for ApprovalRequestTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "approval.request",
            risk: "low",
            description: "Create an approval request linked to the current tool call",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let action = input
            .args
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("manual.approval")
            .to_string();
        let risk_level = input
            .args
            .get("risk_level")
            .or_else(|| input.args.get("risk"))
            .and_then(Value::as_str)
            .unwrap_or("medium")
            .to_string();
        let reason = input
            .args
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("Tool requested human approval.")
            .to_string();
        let mut evidence = input
            .args
            .get("evidence")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if let Some(approver_subject) = input
            .args
            .get("approver_subject")
            .or_else(|| input.args.get("delegated_approver"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
        {
            if let Value::Object(map) = &mut evidence {
                map.insert("approver_subject".to_string(), json!(approver_subject));
            } else {
                evidence = json!({
                    "details": evidence,
                    "approver_subject": approver_subject,
                });
            }
        }
        if let Some(group_id) = input
            .args
            .get("approver_group_id")
            .or_else(|| input.args.get("delegated_approver_group_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| AppError::bad_request("approver_group_id must be a UUID"))?
        {
            let group = state.get_approval_group(group_id).await?;
            if group.status != "active" {
                return Err(AppError::bad_request("approval group is not active"));
            }
            merge_approval_evidence(
                &mut evidence,
                json!({
                    "approver_group_id": group.id,
                    "approver_group_name": group.name
                }),
            );
        }
        let created_at = Utc::now();
        let approval = Approval {
            id: Uuid::new_v4(),
            session_id: input.session_id,
            tool_call_id: Some(tool_call.id),
            action,
            risk_level,
            reason,
            evidence,
            decision_payload: json!({}),
            status: "pending".to_string(),
            expires_at: approval_expires_at(created_at, input.args.get("expires_in_seconds")),
            created_at,
            decided_at: None,
        };
        let approval = state.insert_approval(approval).await?;
        state
            .append_event(
                "system",
                Some(approval.id),
                input.session_id,
                "approval.requested",
                json!({"approval_id": approval.id, "action": approval.action, "risk_level": approval.risk_level, "reason": approval.reason, "evidence": approval.evidence, "expires_at": approval.expires_at, "tool_call_id": tool_call.id}),
            )
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(input.session_id),
                "tool",
                Some(tool_call.id),
                "approval.requested",
                "approval",
                Some(approval.id),
                json!({"action": approval.action, "risk_level": approval.risk_level, "expires_at": approval.expires_at}),
            ))
            .await?;
        set_managed_session_status(
            state,
            input.session_id,
            SessionStatus::RequiresAction,
            "tool approval requested",
        )
        .await?;
        Ok(json!({"status": "approval_requested", "approval_id": approval.id}))
    }
}

#[async_trait]
impl ToolExecutor for McpCallTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "mcp.call",
            risk: "high",
            description: "Call an allowlisted MCP Gateway server tool through the audited Tool Router",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        if let Some(task_grant_id) = input.task_grant_id {
            let grant = state.get_task_grant(task_grant_id).await?;
            if task_grant_requires_approval_commit_token(&grant, "mcp.call") {
                return Err(AppError::forbidden(
                    "commit_write MCP calls require ApprovalCommitToken approved execution",
                ));
            }
        }
        let request: McpCallRequest = serde_json::from_value(input.args.clone())?;
        let scoped_server = state
            .mcp_server_for_session_tool(input.session_id, &request.server, &request.tool)
            .await?;
        if let Some(server) = scoped_server
            .as_ref()
            .filter(|server| is_streamable_http_transport(&server.transport))
        {
            let clearance = ModelClearance::for_call(
                state,
                input.session_id,
                tool_call.id,
                server,
                &request.tool,
            )
            .await?;
            let server_cfg = StreamableHttpMcpServerConfig::from_config(&server.config)?;
            let pinned_ontology = server_cfg.pinned_ontology.clone();
            let pinned_organization_id = server_cfg.pinned_organization_id.clone();
            let secrets = resolve_mcp_runtime_secrets(state, server).await?;
            let identity = Box::pin(crate::mcp_identity::McpIdentity::for_session(
                state,
                input.session_id,
                Some(tool_call.id),
                &server_cfg,
                &secrets,
            ))
            .await?;
            let trace = StreamableHttpMcpTraceContext {
                tenant_id: Some(state.current_tenant_id()),
                session_id: Some(input.session_id),
                tool_call_id: Some(tool_call.id),
            };
            let prepared = match prepare_streamable_http_mcp_call(
                server_cfg,
                &request.tool,
                &request.args,
                &identity,
                &trace,
            )
            .await
            {
                Ok(prepared) => prepared,
                Err(error) => return Err(clearance.admit_error(state, error).await),
            };
            let response =
                execute_prepared_streamable_http_mcp_call(prepared, &identity, &trace).await;
            let response = clearance.admit(state, response).await?;
            return Ok(response.into_tool_result(json!({
                "status": "called",
                "transport": MCP_TRANSPORT_STREAMABLE_HTTP,
                "pinned_ontology": pinned_ontology,
                "pinned_organization_id": pinned_organization_id,
                "secret_refs_resolved_count": secrets.resolved_count,
            })));
        }
        if let Some(server) = scoped_server.as_ref() {
            crate::validate_mcp_delegation_transport(&server.transport, &server.config)?;
        }
        let config = state
            .mcp_gateway_config
            .as_ref()
            .ok_or_else(|| AppError::bad_request("MCP gateway is not configured"))?;
        let secret_refs_resolved = if let Some(server) = scoped_server.as_ref() {
            resolve_mcp_runtime_secret_refs(state, server).await?
        } else {
            0
        };
        let response = state.mcp_gateway_client.call(config, request).await?;
        Ok(json!({
            "status": "called",
            "secret_refs_resolved_count": secret_refs_resolved,
            "result": response.result,
        }))
    }
}

#[async_trait]
impl ToolExecutor for SemanticObjectFetchTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "semantic_object.fetch",
            risk: "low",
            description: "Fetch a context-packet-visible semantic object",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let packet = context_packet_for_tool_invocation(state, input).await?;
        let object_id = uuid_tool_arg(
            &input.args,
            &["object_id", "semantic_object_id", "id"],
            "semantic_object.fetch requires object_id",
        )?;
        let include_content = input
            .args
            .get("include_content")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let response =
            fetch_semantic_object_for_context(state, &packet, object_id, include_content).await?;
        serde_json::to_value(response).map_err(|error| {
            AppError::bad_request(format!(
                "failed to serialize semantic object fetch: {error}"
            ))
        })
    }
}

#[async_trait]
impl ToolExecutor for SemanticObjectSearchTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "semantic_object.search",
            risk: "low",
            description: "Search semantic objects inside the current context packet or scoped TaskGrant memory",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let (packet, grant) = context_packet_and_grant_for_tool_invocation(state, input).await?;
        let request = SearchSemanticObjectsRequest {
            context_packet_id: packet.id,
            query: input
                .args
                .get("query")
                .and_then(Value::as_str)
                .map(str::to_string),
            object_type: input
                .args
                .get("object_type")
                .and_then(Value::as_str)
                .map(str::to_string),
            max_results: input
                .args
                .get("max_results")
                .and_then(Value::as_u64)
                .map(|value| value as usize),
        };
        let response =
            search_semantic_objects_for_context(state, &packet, grant.as_ref(), request).await?;
        serde_json::to_value(response).map_err(|error| {
            AppError::bad_request(format!(
                "failed to serialize semantic object search: {error}"
            ))
        })
    }
}

#[async_trait]
impl ToolExecutor for SemanticLinkExpandTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "semantic_link.expand",
            risk: "low",
            description: "Expand semantic links inside the current context packet",
        }
    }

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        _tool_call: &ToolCall,
    ) -> Result<Value, AppError> {
        let packet = context_packet_for_tool_invocation(state, input).await?;
        let object_id = uuid_tool_arg(
            &input.args,
            &["object_id", "semantic_object_id", "id"],
            "semantic_link.expand requires object_id",
        )?;
        let request = ExpandSemanticLinksRequest {
            context_packet_id: packet.id,
            object_id,
            relation_type: input
                .args
                .get("relation_type")
                .and_then(Value::as_str)
                .map(str::to_string),
            max_links: input
                .args
                .get("max_links")
                .and_then(Value::as_u64)
                .map(|value| value as usize),
        };
        let response = expand_semantic_links_for_context(state, &packet, request).await?;
        serde_json::to_value(response).map_err(|error| {
            AppError::bad_request(format!(
                "failed to serialize semantic link expansion: {error}"
            ))
        })
    }
}

pub(crate) async fn context_packet_for_tool_invocation(
    state: &AppState,
    input: &ExecuteTool,
) -> Result<ContextPacket, AppError> {
    context_packet_and_grant_for_tool_invocation(state, input)
        .await
        .map(|(packet, _)| packet)
}

pub(crate) async fn context_packet_and_grant_for_tool_invocation(
    state: &AppState,
    input: &ExecuteTool,
) -> Result<(ContextPacket, Option<TaskGrant>), AppError> {
    let context_packet_id = uuid_tool_arg(
        &input.args,
        &["context_packet_id"],
        "semantic tools require context_packet_id",
    )?;
    let grant = match input.task_grant_id {
        Some(id) => Some(state.get_task_grant(id).await?),
        None => None,
    };
    let packet =
        verified_tool_packet(state, input.session_id, grant.as_ref(), context_packet_id).await?;
    Ok((packet, grant))
}

pub(crate) fn uuid_tool_arg(
    args: &Value,
    keys: &[&str],
    missing_message: &str,
) -> Result<Uuid, AppError> {
    for key in keys {
        if let Some(value) = args.get(*key).and_then(Value::as_str) {
            return Uuid::parse_str(value)
                .map_err(|_| AppError::bad_request(format!("{key} must be a UUID")));
        }
    }
    Err(AppError::bad_request(missing_message))
}

pub(crate) fn tool_registry() -> HashMap<&'static str, Box<dyn ToolExecutor>> {
    let tools: Vec<Box<dyn ToolExecutor>> = vec![
        Box::new(ArtifactCreateTool),
        Box::new(ApprovalRequestTool),
        Box::new(FileReadTool),
        Box::new(McpCallTool),
        Box::new(SemanticLinkExpandTool),
        Box::new(SemanticObjectFetchTool),
        Box::new(SemanticObjectSearchTool),
        Box::new(ShellExecTool),
        Box::new(SqlSchemaTool),
        Box::new(SqlQueryTool),
    ];
    tools
        .into_iter()
        .map(|tool| (tool.descriptor().name, tool))
        .collect()
}

pub(crate) fn inline_shell_exec_allowed_for_tool() -> bool {
    std::env::var("MDN_AGENTS_ALLOW_INLINE_SHELL_EXEC")
        .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes" | "YES"))
        .unwrap_or(false)
}

pub(crate) fn tool_descriptors() -> Vec<ToolDescriptor> {
    let mut descriptors: Vec<_> = tool_registry()
        .into_values()
        .map(|tool| tool.descriptor())
        .collect();
    descriptors.extend([
        ToolDescriptor {
            name: "file.write",
            risk: "medium",
            description: "Write files inside the session workspace after approval",
        },
        ToolDescriptor {
            name: "codex.exec",
            risk: "high",
            description: "Run Codex CLI in a session workspace",
        },
        ToolDescriptor {
            name: "agent_cli.exec",
            risk: "high",
            description: "Run an allowlisted coding-agent CLI profile in a session workspace",
        },
        ToolDescriptor {
            name: "native.connector.call",
            risk: "high",
            description: "Commit a native connector side effect through scoped approval-token binding",
        },
    ]);
    descriptors.sort_by_key(|descriptor| descriptor.name);
    descriptors
}

/// Names of the tools that this server runs itself. Any other tool is an MCP tool.
pub(crate) fn built_in_tool_names() -> BTreeSet<String> {
    tool_descriptors()
        .into_iter()
        .map(|descriptor| descriptor.name.to_string())
        .chain(default_provider_tool_names())
        .collect()
}

pub(crate) async fn authorize_tool_execution(
    state: &AppState,
    headers: &HeaderMap,
    tool_name: &str,
) -> Result<(), AppError> {
    let principal = principal_from_request(state, headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::ToolsExecute,
        resource_type: format!("tool:{tool_name}"),
        resource_id: None,
    };
    state.authorizer.authorize(&principal, &request).await
}

pub(crate) fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let header = header_value(headers, "authorization")?.trim();
    let (scheme, token) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

/// The native ingress authenticates its peer; tenant memberships supply the user's roles.
pub(crate) fn trusted_ingress_token() -> Result<Option<String>, AppError> {
    let Some(raw) = std::env::var_os("MDN_AGENTS_TRUSTED_INGRESS_TOKEN") else {
        return Ok(None);
    };
    let token = raw
        .into_string()
        .map_err(|_| AppError::internal("invalid trusted ingress configuration"))?;
    if !trusted_subject_header_enabled()
        || insecure_dev_auth_enabled()
        || std::env::var("MDN_AGENTS_DEV_ADMIN_TOKEN").is_ok_and(|v| !v.trim().is_empty())
        || std::env::var("MDN_AGENTS_WORKER_TOKEN").is_ok_and(|v| v.trim() == token)
        || std::env::var("MDN_AGENTS_BUDGET_SERVICE_TOKEN").is_ok_and(|v| v.trim() == token)
        || std::env::var("MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN").is_ok_and(|v| v.trim() == token)
        || std::env::var("MDN_AGENTS_PLATFORM_ADMIN_TOKEN").is_ok_and(|v| v.trim() == token)
        || token.len() < 32
        || !token.bytes().all(|c| c.is_ascii_graphic())
    {
        return Err(AppError::internal(
            "trusted ingress requires a distinct strong bearer, trusted subject headers and disabled development authentication",
        ));
    }
    Ok(Some(token))
}

pub(crate) fn authenticate_ingress_peer(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), AppError> {
    use subtle::ConstantTimeEq;
    let denied = || AppError::unauthorized("trusted ingress authentication required");
    let token = extract_bearer_token(headers).ok_or_else(denied)?;
    let presented = Sha256::digest(token.as_bytes());
    let expected = Sha256::digest(expected.as_bytes());
    if !bool::from(presented.as_slice().ct_eq(expected.as_slice())) {
        return Err(denied());
    }
    Ok(())
}

fn verify_subject_ingress(headers: &HeaderMap) -> Result<(), AppError> {
    if let Some(secret) = trusted_ingress_token()? {
        authenticate_ingress_peer(headers, &secret)?;
    }
    Ok(())
}

pub(crate) async fn principal_from_request(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, AppError> {
    let principal = authenticated_principal(state, headers).await?;
    if principal.roles.contains(&Role::ReadonlyWake) {
        return Err(AppError::forbidden("wake service cannot access this route"));
    }
    if principal.roles.contains(&Role::RunStarter) {
        return Err(AppError::forbidden(
            "workflow starter cannot access this route",
        ));
    }
    Ok(principal)
}

pub(crate) async fn workflow_start_principal(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, AppError> {
    let principal = authenticated_principal(state, headers).await?;
    let permission = if principal.roles.contains(&Role::RunStarter) {
        if trusted_ingress_token()?.is_none() || principal.roles.as_slice() != [Role::RunStarter] {
            return Err(AppError::forbidden(
                "trusted ingress and an exclusive run_starter membership required",
            ));
        }
        Permission::StartWorkflowRun
    } else {
        Permission::SessionsWrite
    };
    state
        .authorizer
        .authorize(
            &principal,
            &AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission,
                resource_type: "workflow_runs".into(),
                resource_id: None,
            },
        )
        .await?;
    Ok(principal)
}

// This is the only route that can obtain a dedicated wake principal. Keep the
// ordinary writer permission for existing clients and never fall back on denial.
pub(crate) async fn session_event_principal(
    state: &AppState,
    headers: &HeaderMap,
    id: Uuid,
    only_foundry_wakes: bool,
) -> Result<Principal, AppError> {
    let principal = authenticated_principal(state, headers).await?;
    let permission = if principal.roles.contains(&Role::ReadonlyWake) {
        // authenticated_principal checked the ingress bearer before loading
        // native memberships. Header-only or dev authentication is insufficient.
        if trusted_ingress_token()?.is_none() || principal.roles.as_slice() != [Role::ReadonlyWake]
        {
            return Err(AppError::forbidden(
                "trusted ingress and an exclusive wake membership required",
            ));
        }
        crate::readonly_wake::require_bound_sender(&principal, id)?;
        Permission::DeliverBoundWake
    } else {
        Permission::SessionsWrite
    };
    let mut request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission,
        resource_type: "session".to_string(),
        resource_id: Some(id),
    };
    state.authorizer.authorize(&principal, &request).await?;
    if only_foundry_wakes {
        crate::authorize_foundry_change_wake_ingress(&principal)?;
        // An allowed writer need not be the creator, but must be a writer for this agent.
        // Dedicated wake senders keep their bound session and DeliverBoundWake check.
        if permission == Permission::SessionsWrite {
            request.resource_type = "agent".into();
            request.resource_id = Some(state.get_session(id).await?.agent_id);
        }
    }
    enforce_resource_scope(state, &principal, &request).await?;
    Ok(principal)
}

async fn authenticated_principal(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, AppError> {
    if extract_bearer_token(headers)
        .is_some_and(crate::store_runtime_bridge::is_runtime_bridge_token)
    {
        return Err(AppError::unauthorized(
            "runtime bridge token cannot access platform API routes",
        ));
    }
    if crate::budget_ledger_runtime::budget_service_token_authenticated(headers)
        || crate::budget_ledger_runtime::budget_settlement_token_authenticated(headers)
        || crate::budget_ledger_runtime::platform_admin_token_authenticated(headers)
    {
        return Err(AppError::unauthorized(
            "budget bearer token cannot access non-budget platform API routes",
        ));
    }
    let tenant_id = resolve_request_tenant_id(state, headers)?;
    if worker_token_authenticated(headers) {
        return Ok(Principal {
            tenant_id,
            subject_id: configured_worker_subject(),
            roles: vec![Role::Worker],
            roles_from_credentials: true,
        });
    }

    verify_subject_ingress(headers)?;
    let dev_token_authenticated = dev_admin_token_authenticated(headers);
    if dev_token_authenticated {
        return Ok(Principal {
            tenant_id,
            subject_id: header_value(headers, "x-mdn-agents-subject")
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or("dev-admin")
                .to_string(),
            roles: vec![Role::Admin],
            roles_from_credentials: true,
        });
    }

    let insecure_dev_auth = insecure_dev_auth_enabled();
    let trusted_subject_header = trusted_subject_header_enabled();
    let Some(explicit_subject) = header_value(headers, "x-mdn-agents-subject") else {
        if insecure_dev_auth {
            let roles = if let Some(value) = header_value(headers, "x-mdn-agents-roles") {
                parse_roles_header(value)?
            } else {
                vec![Role::Operator]
            };
            return Ok(Principal {
                tenant_id,
                subject_id: "demo-operator".to_string(),
                roles,
                roles_from_credentials: true,
            });
        }
        return Err(AppError::unauthorized(
            "x-mdn-agents-subject header is required",
        ));
    };
    if !insecure_dev_auth && !trusted_subject_header {
        return Err(AppError::unauthorized(
            "x-mdn-agents-subject is only accepted from trusted identity ingress",
        ));
    }
    let subject_id = explicit_subject.trim().to_string();
    if subject_id.is_empty() {
        return Err(AppError::bad_request(
            "x-mdn-agents-subject header cannot be empty",
        ));
    }
    let role_header = header_value(headers, "x-mdn-agents-roles");
    let roles = if insecure_dev_auth {
        if let Some(value) = role_header {
            parse_roles_header(value)?
        } else {
            state.membership_roles_for_subject(&subject_id).await?
        }
    } else if role_header.is_some() {
        return Err(AppError::forbidden(
            "x-mdn-agents-roles is only accepted in explicit insecure dev auth mode",
        ));
    } else if let Some(roles) = request_ingress_roles(tenant_id, &subject_id) {
        roles
    } else {
        state.membership_roles_for_subject(&subject_id).await?
    };
    if roles.is_empty() {
        return Err(AppError::forbidden("principal has no roles"));
    }

    Ok(Principal {
        tenant_id,
        subject_id,
        roles,
        roles_from_credentials: role_header.is_some(),
    })
}

pub(crate) fn dev_admin_token_authenticated(headers: &HeaderMap) -> bool {
    let Some(expected) = std::env::var("MDN_AGENTS_DEV_ADMIN_TOKEN")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    let Some(header) = header_value(headers, "authorization") else {
        return false;
    };
    let Some(token) = header.trim().strip_prefix("Bearer ") else {
        return false;
    };
    token.trim() == expected
}

pub(crate) fn worker_token_authenticated(headers: &HeaderMap) -> bool {
    let Some(expected) = std::env::var("MDN_AGENTS_WORKER_TOKEN")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    let Some(header) = header_value(headers, "authorization") else {
        return false;
    };
    let Some(token) = header.trim().strip_prefix("Bearer ") else {
        return false;
    };
    token.trim() == expected
}

pub(crate) fn insecure_dev_auth_enabled() -> bool {
    std::env::var("MDN_AGENTS_INSECURE_DEV_AUTH")
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

pub(crate) fn trusted_tenant_header_enabled() -> bool {
    std::env::var("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID")
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

pub(crate) fn trusted_subject_header_enabled() -> bool {
    std::env::var("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT")
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

#[allow(dead_code)]
pub(crate) async fn legacy_principal_from_request(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, AppError> {
    let tenant_id = resolve_request_tenant_id(state, headers)?;
    let explicit_subject = header_value(headers, "x-mdn-agents-subject");
    let subject_id = explicit_subject.unwrap_or("demo-operator").to_string();
    let roles = if let Some(value) = header_value(headers, "x-mdn-agents-roles") {
        parse_roles_header(value)?
    } else if explicit_subject.is_some() {
        state.membership_roles_for_subject(&subject_id).await?
    } else {
        vec![Role::Operator]
    };
    if roles.is_empty() {
        return Err(AppError::forbidden("principal has no roles"));
    }

    Ok(Principal {
        tenant_id,
        subject_id,
        roles,
        roles_from_credentials: explicit_subject.is_none()
            || header_value(headers, "x-mdn-agents-roles").is_some(),
    })
}

pub(crate) fn is_budget_api_path(path: &str) -> bool {
    path == "/v1/budgets" || path.starts_with("/v1/budgets/")
}

pub(crate) fn resolve_request_tenant_id(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Uuid, AppError> {
    resolve_request_tenant_id_inner(state, headers, false)
}

pub(crate) fn resolve_budget_request_tenant_id(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Uuid, AppError> {
    resolve_request_tenant_id_inner(state, headers, true)
}

pub(crate) fn resolve_request_tenant_id_for_path(
    state: &AppState,
    headers: &HeaderMap,
    path: &str,
) -> Result<Uuid, AppError> {
    resolve_request_tenant_id_inner(state, headers, is_budget_api_path(path))
}

fn resolve_request_tenant_id_inner(
    state: &AppState,
    headers: &HeaderMap,
    allow_budget_bearer_routing: bool,
) -> Result<Uuid, AppError> {
    let requested_tenant_id = header_value(headers, "x-mdn-agents-tenant-id")
        .map(|value| {
            Uuid::parse_str(value.trim())
                .map_err(|_| AppError::bad_request("x-mdn-agents-tenant-id must be a valid UUID"))
        })
        .transpose()?;

    let budget_bearer_authorized = allow_budget_bearer_routing
        && (crate::budget_ledger_runtime::budget_service_token_authenticated(headers)
            || crate::budget_ledger_runtime::budget_settlement_token_authenticated(headers)
            || crate::budget_ledger_runtime::platform_admin_token_authenticated(headers));

    match (state.tenant_runtime_mode, requested_tenant_id) {
        (TenantRuntimeMode::TenantRouted, Some(tenant_id))
            if insecure_dev_auth_enabled()
                || trusted_tenant_header_enabled()
                || budget_bearer_authorized
                || (worker_token_authenticated(headers)
                    && state.process_role == ProcessRole::Worker
                    && tenant_id == state.configured_tenant_id()) =>
        {
            Ok(tenant_id)
        }
        (TenantRuntimeMode::TenantRouted, Some(_)) => Err(AppError::forbidden(
            "x-mdn-agents-tenant-id is only accepted from trusted tenant-routing ingress",
        )),
        (TenantRuntimeMode::TenantRouted, None) => Err(AppError::forbidden(
            "tenant-routed runtime requires x-mdn-agents-tenant-id from trusted ingress",
        )),
        (TenantRuntimeMode::SingleRuntimeTenant, Some(tenant_id)) => {
            if tenant_id != state.configured_tenant_id() {
                return Err(AppError::forbidden(
                    "x-mdn-agents-tenant-id does not match this runtime tenant",
                ));
            }
            Ok(tenant_id)
        }
        (TenantRuntimeMode::SingleRuntimeTenant, None) => Ok(state.configured_tenant_id()),
    }
}

fn configured_worker_subject() -> String {
    std::env::var("MDN_AGENTS_WORKER_SUBJECT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            std::env::var("WORKER_SUBJECT")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
        .unwrap_or_else(|| "mdn-agents-worker".to_string())
}

pub(crate) fn subject_from_headers(headers: &HeaderMap) -> Result<String, AppError> {
    verify_subject_ingress(headers)?;
    let Some(subject) = header_value(headers, "x-mdn-agents-subject") else {
        return Err(AppError::bad_request(
            "x-mdn-agents-subject header is required",
        ));
    };
    let subject = subject.trim();
    if subject.is_empty() {
        return Err(AppError::bad_request(
            "x-mdn-agents-subject header cannot be empty",
        ));
    }
    Ok(subject.to_string())
}

pub(crate) fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

pub(crate) fn parse_roles_header(value: &str) -> Result<Vec<Role>, AppError> {
    value
        .split(',')
        .map(str::trim)
        .filter(|role| !role.is_empty())
        .map(|role| match role {
            "admin" => Ok(Role::Admin),
            "operator" => Ok(Role::Operator),
            "worker" => Ok(Role::Worker),
            "approver" => Ok(Role::Approver),
            "viewer" => Ok(Role::Viewer),
            other => Err(AppError::bad_request(format!(
                "unsupported x-mdn-agents-roles value: {other}"
            ))),
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolInvocationOrigin {
    ManualRoute,
    SessionLoop,
    DelegatedBridge,
}

pub(crate) fn task_grant_requires_approval_commit_token(
    grant: &TaskGrant,
    tool_name: &str,
) -> bool {
    grant.connector_scope.get("mode").and_then(Value::as_str) == Some("commit_write")
        && (tool_name == "mcp.call"
            || native_connector_tool_name(tool_name)
            || json_string_array_contains(grant.tool_scope.get("external_write"), tool_name))
}

pub(crate) async fn streamable_http_mcp_target_overlay_for_session_args(
    state: &AppState,
    session_id: Uuid,
    tool_name: &str,
    args: &Value,
) -> Result<Option<serde_json::Map<String, Value>>, AppError> {
    if tool_name != "mcp.call" {
        return Ok(None);
    }
    let Ok(request) = serde_json::from_value::<McpCallRequest>(args.clone()) else {
        return Ok(None);
    };
    let Ok(Some(server)) = state
        .mcp_server_for_session_tool(session_id, &request.server, &request.tool)
        .await
    else {
        return Ok(None);
    };
    if !is_streamable_http_transport(&server.transport) {
        return Ok(None);
    }
    let cfg = StreamableHttpMcpServerConfig::from_config(&server.config)?;
    let mut overlay = serde_json::Map::new();
    overlay.insert(
        "transport".to_string(),
        json!(MCP_TRANSPORT_STREAMABLE_HTTP),
    );
    overlay.insert("endpoint".to_string(), json!(cfg.endpoint));
    if let Some(ontology) = cfg.pinned_ontology {
        overlay.insert("pinned_ontology".to_string(), json!(ontology));
    }
    if let Some(org) = cfg.pinned_organization_id {
        overlay.insert("pinned_organization_id".to_string(), json!(org));
    }
    Ok(Some(overlay))
}

pub(crate) async fn approval_commit_binding_for_session_tool(
    state: &AppState,
    session_id: Uuid,
    tool_name: &str,
    args: &Value,
) -> Result<ApprovalCommitBinding, AppError> {
    let mut binding = approval_commit_binding_for_args(tool_name, args)?;
    if let Some(overlay) =
        streamable_http_mcp_target_overlay_for_session_args(state, session_id, tool_name, args)
            .await?
        && let Some(target_map) = binding.target_binding.as_object_mut()
    {
        for (key, value) in overlay {
            target_map.insert(key, value);
        }
    }
    Ok(binding)
}

pub(crate) async fn approval_commit_binding_for_session_invocation(
    state: &AppState,
    session_id: Uuid,
    tool_name: &str,
    args: &Value,
    grant: Option<&TaskGrant>,
) -> Result<Option<ApprovalCommitBinding>, AppError> {
    let Some(grant) = grant else {
        return Ok(None);
    };
    if !task_grant_requires_approval_commit_token(grant, tool_name) {
        return Ok(None);
    }
    Ok(Some(
        approval_commit_binding_for_session_tool(state, session_id, tool_name, args).await?,
    ))
}

pub(crate) fn approval_commit_binding_for_args(
    tool_name: &str,
    args: &Value,
) -> Result<ApprovalCommitBinding, AppError> {
    Ok(ApprovalCommitBinding {
        normalized_args_hash: normalized_json_sha256(args),
        target_binding: connector_target_binding(tool_name, args)?,
    })
}

pub(crate) fn normalized_json_sha256(value: &Value) -> String {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "null".to_string());
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    let digest = hasher.finalize();
    let hex = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("sha256:{hex}")
}

pub(crate) fn mcp_call_target_binding(args: &Value) -> Result<Value, AppError> {
    let request: McpCallRequest = serde_json::from_value(args.clone())?;
    let mut binding = serde_json::Map::new();
    binding.insert("server".to_string(), json!(request.server));
    binding.insert("tool".to_string(), json!(request.tool));
    if let Some(pkt_id) = request.context_packet_id {
        binding.insert("context_packet_id".to_string(), json!(pkt_id));
    }
    if !request.dependency_object_ids.is_empty() {
        binding.insert(
            "dependency_object_ids".to_string(),
            json!(request.dependency_object_ids),
        );
    }
    if let Some(ref revs) = request.expected_source_revisions {
        binding.insert("expected_source_revisions".to_string(), revs.clone());
    }
    if let Some(ref rel) = request.expected_release_id {
        binding.insert("expected_release_id".to_string(), json!(rel));
    }
    if let Some(object) = request.args.as_object() {
        binding.insert(
            "payload_digest".to_string(),
            json!(normalized_json_sha256(&request.args)),
        );
        for key in [
            "side_effect_class",
            "account",
            "channel",
            "recipient",
            "resource_id",
            "campaign_id",
            "ad_account_id",
            "amount",
            "amount_usd",
            "currency",
            "spend_limit",
            "spend_limit_usd",
            "context_packet_id",
        ] {
            if let Some(value) = object.get(key) {
                binding.insert(key.to_string(), value.clone());
            }
        }
        if let Some(content_digest) = object.get("content_digest") {
            binding.insert("content_digest".to_string(), content_digest.clone());
        } else if let Some(content) = [
            "content", "body", "text", "message", "post", "creative", "caption",
        ]
        .iter()
        .find_map(|key| object.get(*key))
        {
            binding.insert(
                "content_digest".to_string(),
                json!(normalized_json_sha256(content)),
            );
        }
    }
    Ok(Value::Object(binding))
}

pub(crate) fn connector_target_binding(tool_name: &str, args: &Value) -> Result<Value, AppError> {
    if tool_name == "mcp.call" {
        return mcp_call_target_binding(args);
    }
    native_connector_target_binding(tool_name, args)
}

pub(crate) fn native_connector_tool_name(tool_name: &str) -> bool {
    tool_name == "native.connector.call" || tool_name.starts_with("native.")
}

pub(crate) fn native_connector_target_binding(
    tool_name: &str,
    args: &Value,
) -> Result<Value, AppError> {
    let target = native_connector_call_target(args)?;
    let object = args
        .as_object()
        .ok_or_else(|| AppError::bad_request("native connector args must be a JSON object"))?;
    let payload = object.get("payload").unwrap_or(args);
    let mut binding = serde_json::Map::new();
    binding.insert("tool".to_string(), json!(tool_name));
    binding.insert("connector_id".to_string(), json!(target.connector_id));
    binding.insert("operation".to_string(), json!(target.operation));
    binding.insert(
        "side_effect_class".to_string(),
        json!(target.side_effect_class),
    );
    binding.insert(
        "payload_digest".to_string(),
        json!(normalized_json_sha256(payload)),
    );
    for key in [
        "account",
        "resource_id",
        "campaign_id",
        "ad_account_id",
        "amount",
        "amount_usd",
        "currency",
        "spend_limit",
        "spend_limit_usd",
        "context_packet_id",
    ] {
        if let Some(value) = object.get(key) {
            binding.insert(key.to_string(), value.clone());
        }
    }
    if let Some(content_digest) = object.get("content_digest") {
        binding.insert("content_digest".to_string(), content_digest.clone());
    } else if let Some(content) = payload.as_object().and_then(|payload| {
        [
            "content", "body", "text", "message", "post", "creative", "caption",
        ]
        .iter()
        .find_map(|key| payload.get(*key))
    }) {
        binding.insert(
            "content_digest".to_string(),
            json!(normalized_json_sha256(content)),
        );
    }
    Ok(Value::Object(binding))
}

pub(crate) async fn execute_tool_invocation(
    state: &AppState,
    name: &str,
    input: ExecuteTool,
    origin: ToolInvocationOrigin,
) -> Result<Value, AppError> {
    let (_, result) = execute_tool_invocation_with_id(state, name, input, origin).await?;
    Ok(result)
}

struct ToolPreflight {
    mcp_request: Option<McpCallRequest>,
    scoped_server: Option<McpServerRecord>,
    is_mutating_oag_mcp: bool,
    is_strict_oag_write: bool,
    tool_risk: String,
}

impl ToolPreflight {
    async fn load(
        state: &AppState,
        policy: &PolicyConfig,
        agent: &Agent,
        agent_version: &AgentVersion,
        name: &str,
        input: &ExecuteTool,
    ) -> Result<Self, AppError> {
        let oag_policy = policy.effective_oag_policy();
        let oag_lane = crate::oag_policy::execution_lane_for_agent(agent, Some(agent_version))?;
        let mcp_request = if name == "mcp.call" {
            serde_json::from_value::<McpCallRequest>(input.args.clone()).ok()
        } else {
            None
        };
        let scoped_server = if let Some(ref mcp_req) = mcp_request {
            state
                .mcp_server_for_session_tool(input.session_id, &mcp_req.server, &mcp_req.tool)
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        let fail_closed_write_classification = oag_policy.mode == crate::policy::OagMode::Strict
            && oag_policy.fail_closed_write_classification;
        let is_mutating_oag_mcp = mcp_request.as_ref().is_some_and(|mcp_req| {
            let discovered_ann = scoped_server.as_ref().and_then(|server| {
                crate::mcp_gateway::discovered_tool_annotations_from_server(server, &mcp_req.tool)
            });
            crate::mcp_gateway::is_ontology_mutating_mcp_tool(
                &mcp_req.tool,
                discovered_ann.as_ref(),
                fail_closed_write_classification,
            )
        });
        let is_strict_oag_write = oag_policy.mode == crate::policy::OagMode::Strict
            && oag_lane == crate::policy::ExecutionLane::Oag
            && is_mutating_oag_mcp;

        // An MCP rule can change the approval risk. The gate uses the risk of the tool.
        let tool_risk = policy
            .evaluate_tool_for_agent_version(name, agent_version)
            .risk_level;
        Ok(Self {
            mcp_request,
            scoped_server,
            is_mutating_oag_mcp,
            is_strict_oag_write,
            tool_risk,
        })
    }

    async fn semantic_gate(
        &self,
        state: &AppState,
        agent: &Agent,
        name: &str,
        grant: Option<&TaskGrant>,
        input: &ExecuteTool,
        decision: &str,
    ) -> Result<Option<Value>, AppError> {
        // A commit_write approval binds the exact arguments. Only strict OAG writes
        // also require the semantic gate.
        let risk = if self.is_strict_oag_write {
            "high"
        } else if grant.is_some_and(|g| task_grant_requires_approval_commit_token(g, name)) {
            return Ok(None);
        } else {
            &self.tool_risk
        };
        evaluate_semantic_context_gate(state, agent, grant, input, risk, decision).await
    }
}

async fn audit_semantic_gate_failure(
    state: &AppState,
    call: &ToolCall,
    gate: &Value,
) -> Result<(), AppError> {
    state
        .append_audit_log(new_audit_log(
            Some(call.session_id),
            "system",
            Some(call.id),
            "semantic_context.gate_failed",
            "tool_call",
            Some(call.id),
            json!({
                "tool": call.tool_name,
                "risk_level": call.risk_level,
                "status": "denied",
                "semantic_context_gate": gate,
            }),
        ))
        .await?;
    Ok(())
}

pub(crate) async fn check_modified_tool_args(
    state: &AppState,
    tool_call_id: Uuid,
    args: &Value,
) -> Result<(), AppError> {
    let call = state.get_tool_call(tool_call_id).await?;
    let version = state.agent_version_for_session(call.session_id).await?;
    let agent = state.get_agent(version.agent_id).await?;
    let policy = state.policy_for_session(call.session_id).await?;
    let grant = match call.task_grant_id {
        Some(id) => Some(state.get_task_grant(id).await?),
        None => None,
    };
    let input = ExecuteTool {
        session_id: call.session_id,
        task_grant_id: call.task_grant_id,
        args: args.clone(),
    };
    let preflight =
        ToolPreflight::load(state, &policy, &agent, &version, &call.tool_name, &input).await?;
    if let Some(gate) = preflight
        .semantic_gate(
            state,
            &agent,
            &call.tool_name,
            grant.as_ref(),
            &input,
            "requires_approval",
        )
        .await?
        && gate["status"] == "blocked"
    {
        audit_semantic_gate_failure(state, &call, &gate).await?;
        return Err(AppError::forbidden(semantic_context_gate_block_reason(
            &gate,
        )));
    }
    Ok(())
}

pub(crate) async fn execute_tool_invocation_with_id(
    state: &AppState,
    name: &str,
    mut input: ExecuteTool,
    origin: ToolInvocationOrigin,
) -> Result<(Uuid, Value), AppError> {
    let session = state.get_session(input.session_id).await?;
    if matches!(
        session.status,
        SessionStatus::Terminated | SessionStatus::Failed
    ) {
        return Err(AppError::bad_request(
            "terminal session cannot accept new tool calls",
        ));
    }
    state.ensure_session_runnable(session.id).await?;
    let agent_version = state.agent_version_for_session(input.session_id).await?;
    if crate::readonly_wake::configured(&agent_version) {
        return Err(AppError::forbidden(
            "read-only wake sessions cannot invoke tools",
        ));
    }
    let policy = state.policy_for_session(input.session_id).await?;
    let agent = state.get_agent(session.agent_id).await?;
    let preflight =
        ToolPreflight::load(state, &policy, &agent, &agent_version, name, &input).await?;
    crate::oag_policy::enforce_runtime_tool_invocation(
        state,
        &policy,
        input.session_id,
        &agent,
        Some(&agent_version),
        name,
        &input.args,
        preflight.scoped_server.as_ref(),
        "tool_execution",
        "agent",
        None,
    )
    .await?;

    let task_grant = preview_task_grant_for_tool_invocation(state, name, &input).await?;
    input.task_grant_id = task_grant.as_ref().map(|grant| grant.id);
    if task_grant.is_none() {
        let elapsed_seconds = Utc::now()
            .signed_duration_since(session.created_at)
            .num_seconds()
            .max(0);
        if elapsed_seconds >= i64::from(policy.defaults.max_runtime_seconds) {
            return Err(AppError::forbidden(
                "session runtime budget exceeded policy default",
            ));
        }
        let prior_tool_calls = state.list_tool_calls(Some(input.session_id)).await?.len();
        if prior_tool_calls >= policy.defaults.max_tool_calls as usize {
            return Err(AppError::forbidden(
                "session tool call budget exceeded policy default",
            ));
        }
    }

    let mut policy_decision =
        policy.evaluate_tool_for_agent_version_with_args(name, &input.args, &agent_version);
    let commit_binding = approval_commit_binding_for_session_invocation(
        state,
        input.session_id,
        name,
        &input.args,
        task_grant.as_ref(),
    )
    .await?;
    if commit_binding.is_some() && policy_decision.decision != "denied" {
        policy_decision.decision = "requires_approval";
        policy_decision.risk_level = "critical".to_string();
        policy_decision.reason =
            "commit_write connector calls require ApprovalCommitToken exact digest binding"
                .to_string();
    }
    let mut semantic_context_gate = preflight
        .semantic_gate(
            state,
            &agent,
            name,
            task_grant.as_ref(),
            &input,
            policy_decision.decision,
        )
        .await?;
    let pre_action_dependency_gate = if policy_decision.decision != "denied" {
        evaluate_pre_action_dependency_gate_for_tool(
            state,
            input.session_id,
            &agent,
            task_grant.as_ref(),
            name,
            &input.args,
        )
        .await?
    } else {
        None
    };
    if let Some(ref pre_gate) = pre_action_dependency_gate {
        let pre_blocked = pre_gate.get("status").and_then(Value::as_str) == Some("blocked");
        if pre_blocked {
            if let Some(mut existing_gate) = semantic_context_gate.take() {
                if existing_gate.get("status").and_then(Value::as_str) == Some("blocked") {
                    let mut combined_blockers = existing_gate
                        .get("blockers")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    if let Some(extra) = pre_gate.get("blockers").and_then(Value::as_array) {
                        for b in extra {
                            combined_blockers.push(b.clone());
                        }
                    }
                    existing_gate["blocked_object_count"] = json!(combined_blockers.len());
                    existing_gate["blockers"] = Value::Array(combined_blockers);
                    existing_gate["pre_action_dependency_gate"] = pre_gate.clone();
                    semantic_context_gate = Some(existing_gate);
                } else {
                    semantic_context_gate = Some(pre_gate.clone());
                }
            } else {
                semantic_context_gate = Some(pre_gate.clone());
            }
        } else if semantic_context_gate.is_none() {
            semantic_context_gate = Some(pre_gate.clone());
        }
    }
    let semantic_context_gate_blocked = semantic_context_gate
        .as_ref()
        .and_then(|gate| gate.get("status"))
        .and_then(Value::as_str)
        == Some("blocked");
    let ontology_read_guard_receipt = if policy_decision.decision != "denied"
        && !semantic_context_gate_blocked
        && name == "mcp.call"
    {
        if let Some(ref mcp_req) = preflight.mcp_request
            && preflight.is_mutating_oag_mcp
        {
            let scoped_server = state
                .mcp_server_for_session_tool(input.session_id, &mcp_req.server, &mcp_req.tool)
                .await?;
            crate::ontology_read_guard::evaluate_ontology_read_before_action_guard(
                state,
                input.session_id,
                &agent,
                Some(&agent_version),
                task_grant.as_ref(),
                None,
                scoped_server.as_ref(),
                mcp_req,
            )
            .await?
        } else {
            None
        }
    } else {
        None
    };
    let ontology_read_guard_blocked = ontology_read_guard_receipt
        .as_ref()
        .is_some_and(crate::ontology_read_guard::OntologyReadGuardReceipt::is_blocked);
    let mut policy_decision_payload = json!({
        "decision": policy_decision.decision,
        "reason": policy_decision.reason.clone(),
        "agent_version_id": agent_version.id,
        "agent_version": agent_version.version,
    });
    if let Some(gate) = semantic_context_gate.clone() {
        policy_decision_payload["semantic_context_gate"] = gate;
    }
    if let Some(pre_gate) = pre_action_dependency_gate {
        policy_decision_payload["pre_action_dependency_gate"] = pre_gate;
    }
    if let Some(ref read_guard) = ontology_read_guard_receipt {
        policy_decision_payload["ontology_read_guard"] = serde_json::to_value(read_guard)?;
    }
    if let Some(binding) = commit_binding.as_ref() {
        policy_decision_payload["approval_commit_binding"] = json!({
            "normalized_args_hash": binding.normalized_args_hash,
            "target_binding": binding.target_binding
        });
    }
    let tool_call = ToolCall {
        id: Uuid::new_v4(),
        session_id: input.session_id,
        event_id: Some(Uuid::new_v4()),
        tool_name: name.to_string(),
        args: input.args.clone(),
        task_grant_id: task_grant.as_ref().map(|grant| grant.id),
        normalized_args_hash: commit_binding
            .as_ref()
            .map(|binding| binding.normalized_args_hash.clone()),
        target_binding: commit_binding
            .as_ref()
            .map(|binding| binding.target_binding.clone())
            .unwrap_or_else(empty_json_object),
        status: if semantic_context_gate_blocked || ontology_read_guard_blocked {
            "denied"
        } else {
            match policy_decision.decision {
                "allowed" => "running",
                "requires_approval" => "waiting_approval",
                "denied" => "denied",
                _ => "denied",
            }
        }
        .to_string(),
        risk_level: policy_decision.risk_level.clone(),
        policy_decision: policy_decision_payload,
        result: None,
        error: None,
        started_at: if policy_decision.decision == "allowed"
            && !semantic_context_gate_blocked
            && !ontology_read_guard_blocked
        {
            Some(Utc::now())
        } else {
            None
        },
        completed_at: None,
        created_at: Utc::now(),
    };
    let (tool_call, task_grant) = match state
        .commit_tool_invocation_start(tool_call, agent_version.id, agent_version.version)
        .await
    {
        Ok(committed) => committed,
        Err(error) => {
            if error.message.starts_with("task grant")
                && let Some(grant) = task_grant.as_ref()
            {
                record_task_grant_denied(
                    state,
                    input.session_id,
                    Some(grant),
                    Some(grant.workflow_run_id),
                    name,
                    &error.message,
                )
                .await?;
            }
            return Err(error);
        }
    };

    if let Some(gate) = semantic_context_gate
        .as_ref()
        .filter(|gate| gate.get("status").and_then(Value::as_str) == Some("blocked"))
    {
        let reason = semantic_context_gate_block_reason(gate);
        let result = json!({
            "status": "denied",
            "reason": reason,
            "semantic_context_gate": gate,
        });
        state
            .append_event(
                "system",
                Some(tool_call.id),
                input.session_id,
                "semantic_context.gate_failed",
                json!({"tool_call_id": tool_call.id, "tool": name, "content": result}),
            )
            .await?;
        state
            .update_tool_call_status(tool_call.id, "denied", Some(result.clone()), None)
            .await?;
        audit_semantic_gate_failure(state, &tool_call, gate).await?;
        return Err(AppError::forbidden(reason));
    }

    if let Some(ref read_guard) = ontology_read_guard_receipt {
        if read_guard.is_blocked() {
            let result = json!({
                "status": "denied",
                "code": read_guard.code,
                "reason": read_guard.reason,
                "ontology_read_guard": read_guard,
            });
            crate::ontology_read_guard::record_ontology_read_guard_outcome(
                state,
                input.session_id,
                "system",
                Some(tool_call.id),
                None,
                "proposal_boundary",
                read_guard,
            )
            .await?;
            state
                .update_tool_call_status(tool_call.id, "denied", Some(result), None)
                .await?;
            return Err(AppError::forbidden(read_guard.reason.clone()));
        }
        if read_guard.is_overridden() {
            crate::ontology_read_guard::record_ontology_read_guard_outcome(
                state,
                input.session_id,
                "system",
                Some(tool_call.id),
                None,
                "proposal_boundary",
                read_guard,
            )
            .await?;
        }
    }

    if policy_decision.decision == "denied" {
        let result = json!({"status": "denied", "reason": policy_decision.reason.clone()});
        state
            .append_event(
                "system",
                Some(tool_call.id),
                input.session_id,
                "policy.denied",
                json!({"tool_call_id": tool_call.id, "tool": name, "content": result}),
            )
            .await?;
        state
            .update_tool_call_status(tool_call.id, "denied", Some(result.clone()), None)
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(input.session_id),
                "system",
                Some(tool_call.id),
                "policy.denied",
                "tool_call",
                Some(tool_call.id),
                json!({"tool": name, "risk_level": policy_decision.risk_level.clone(), "status": "denied"}),
            ))
            .await?;
        return Err(AppError::forbidden(
            result["reason"].as_str().unwrap_or("tool denied"),
        ));
    }

    if policy_decision.decision == "requires_approval" {
        let created_at = Utc::now();
        let approval = Approval {
            id: Uuid::new_v4(),
            session_id: input.session_id,
            tool_call_id: Some(tool_call.id),
            action: name.to_string(),
            risk_level: policy_decision.risk_level.clone(),
            reason: policy_decision.reason.clone(),
            evidence: json!({
                "tool": name,
                "args": input.args,
                "task_grant_id": task_grant.as_ref().map(|grant| grant.id),
                "approval_commit_binding": commit_binding.as_ref().map(|binding| json!({
                    "normalized_args_hash": binding.normalized_args_hash,
                    "target_binding": binding.target_binding
                }))
            }),
            decision_payload: json!({}),
            status: "pending".to_string(),
            expires_at: approval_expires_at(created_at, None),
            created_at,
            decided_at: None,
        };
        let approval = state.insert_approval(approval).await?;
        let result = json!({
            "status": "approval_required",
            "approval_id": approval.id,
            "reason": policy_decision.reason.clone()
        });
        state
            .append_event(
                "system",
                Some(tool_call.id),
                input.session_id,
                "policy.requires_approval",
                json!({"tool_call_id": tool_call.id, "tool": name, "approval_id": approval.id, "content": result}),
            )
            .await?;
        state
            .update_tool_call_status(tool_call.id, "waiting_approval", Some(result.clone()), None)
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(input.session_id),
                "system",
                Some(tool_call.id),
                "policy.requires_approval",
                "tool_call",
                Some(tool_call.id),
                json!({"tool": name, "risk_level": policy_decision.risk_level.clone(), "status": "waiting_approval", "approval_id": approval.id}),
            ))
            .await?;
        state
            .append_event(
                "system",
                Some(approval.id),
                input.session_id,
                "approval.requested",
                json!({"approval_id": approval.id, "action": approval.action, "risk_level": approval.risk_level, "reason": approval.reason, "evidence": approval.evidence, "expires_at": approval.expires_at}),
            )
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(input.session_id),
                "system",
                None,
                "approval.requested",
                "approval",
                Some(approval.id),
                json!({"tool_call_id": approval.tool_call_id, "action": approval.action, "risk_level": approval.risk_level, "expires_at": approval.expires_at}),
            ))
            .await?;
        set_managed_session_status(
            state,
            input.session_id,
            SessionStatus::RequiresAction,
            "tool approval required",
        )
        .await?;
        return Ok((tool_call.id, result));
    }

    state
        .append_event(
            "system",
            Some(tool_call.id),
            input.session_id,
            "policy.allowed",
            json!({"tool_call_id": tool_call.id, "tool": name, "risk_level": policy_decision.risk_level.clone()}),
        )
        .await?;

    let registry = tool_registry();
    let Some(executor) = registry.get(name) else {
        let error_payload = json!({"error": "unknown tool"});
        state
            .append_event(
                "tool",
                Some(tool_call.id),
                input.session_id,
                "tool.error",
                json!({"tool_call_id": tool_call.id, "tool": name, "content": error_payload}),
            )
            .await?;
        state
            .update_tool_call_status(tool_call.id, "failed", None, Some(error_payload.clone()))
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(input.session_id),
                "tool",
                Some(tool_call.id),
                "tool.failed",
                "tool_call",
                Some(tool_call.id),
                json!({"tool": name, "error": error_payload}),
            ))
            .await?;
        return Err(AppError::not_found("unknown tool"));
    };
    let result = match executor.execute(state, &input, &tool_call).await {
        Ok(result) => result,
        Err(error) => {
            let error_payload = error.to_tool_error_payload();
            state
                .append_event(
                    "tool",
                    Some(tool_call.id),
                    input.session_id,
                    "tool.error",
                    json!({"tool_call_id": tool_call.id, "tool": name, "content": error_payload}),
                )
                .await?;
            state
                .update_tool_call_status(tool_call.id, "failed", None, Some(error_payload.clone()))
                .await?;
            state
                .append_audit_log(new_audit_log(
                    Some(input.session_id),
                    "tool",
                    Some(tool_call.id),
                    "tool.failed",
                    "tool_call",
                    Some(tool_call.id),
                    json!({"tool": name, "error": error_payload}),
                ))
                .await?;
            return Err(error);
        }
    };
    let status = if result.get("status").and_then(Value::as_str) == Some("approval_required") {
        "waiting_approval"
    } else {
        "completed"
    };
    let result_origin = match origin {
        ToolInvocationOrigin::ManualRoute => "manual",
        ToolInvocationOrigin::SessionLoop => "session_loop",
        ToolInvocationOrigin::DelegatedBridge => "delegated_bridge",
    };
    let result_event = state
        .commit_tool_invocation_result(tool_call.id, status, result.clone(), result_origin)
        .await?;
    if status == "completed" && origin == ToolInvocationOrigin::ManualRoute {
        project_session_event_to_loop(state, &result_event).await?;
    }
    Ok((tool_call.id, result))
}
