use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::eval_foundry_trial::{
    FoundryTrialReceiptExpectation, FoundryTrialVariantExpectation, VerifiedFoundryTrialReceipt,
    WorkflowSources, verify_foundry_trial_receipt,
};
use crate::evolve_engine::model_feedback;
use crate::model_clearance::Classification;
use crate::{
    AgentHandoffAssignment, AgentHandoffCompletion, AgentHandoffEvent, AppError, AppState,
    Artifact, CreateAgent, CreateEvalCase, CreateEvalDataset, CreateSession,
    EVOLVE_FLEET_SPECIALIST_ROLES, EvalRun, EvalRunCaseTrial, EvalTargetKind,
    EvolveAggregateMetrics, EvolveAllowedModel, EvolveCandidateVariantSpec, EvolveCaseDiagnostic,
    EvolveConstraints, EvolveFleetAgentGraphResponse, EvolveFleetArtifact, EvolveFleetGoal,
    EvolveFleetGraphEdge, EvolveFleetInsight, EvolveFleetLimits, EvolveFleetNode, EvolveFleetRun,
    EvolveFleetRunDetail, EvolveFleetTarget, EvolveFleetValidation, EvolveObjective,
    EvolveResumeInstruction, EvolveTrialScoringOutput, EvolveVariantScoredSummary,
    ExecuteEvolveFleetRunRequest, FOUNDRY_FDE_AGENT_PROFILE, FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE,
    FOUNDRY_TOOL_CREATE_WORKFLOW_CANDIDATE_REVISION, FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET,
    FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT, FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS,
    FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP, FdeProposalRecord, HandoffArtifact, ManagerAgentPlan,
    McpServerRecord, PreviewEvolveFleetBriefRequest, PreviewEvolveFleetBriefResponse, Principal,
    ResumeEvolveFleetRunRequest, Session, SessionStatus, SessionThread, compare_passing_candidates,
    compute_artifact_digest, compute_objective_delta, constant_time_digest_eq,
    evaluate_evolve_constraints,
    mcp_gateway::{StreamableHttpMcpTraceContext, call_streamable_http_mcp_tool},
    new_audit_log, parse_revision_value, resolve_mcp_runtime_secrets,
    secrets::SecretValue,
    strip_sha256_prefix, validate_bounded_fleet_token, validate_fde_proposal_artifact,
    validate_fde_proposal_diff_summary, validate_fde_proposal_verification_receipt,
    validate_governed_foundry_server,
};

pub(crate) mod process;
pub(crate) mod recommendations;
mod specialists;
const FLOAT_EPS: f64 = 1e-9;

fn is_stale_base_error_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("stale_base") || (lower.contains("base revision") && lower.contains("stale"))
}

fn parse_foundry_object_set_spec(raw: Option<&str>) -> Option<(String, String)> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(uuid) = Uuid::parse_str(trimmed) {
        return Some((uuid.to_string(), "object".to_string()));
    }
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && let Some(obj) = val.as_object()
        && let Some(set_str) = obj.get("set").and_then(Value::as_str)
        && let Ok(uuid) = Uuid::parse_str(set_str.trim())
    {
        let param = obj
            .get("parameter")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("object")
            .to_string();
        return Some((uuid.to_string(), param));
    }
    None
}

const FORBIDDEN_REQUESTER_IDENTITIES: &[&str] = &[
    "orchestrator",
    "aip-evolve-orchestrator",
    "evolve-orchestrator",
    "system",
    "worker",
    "service",
    "bot",
    "agent",
];

pub(crate) fn validate_human_requester_subject(subject_id: &str) -> Result<String, AppError> {
    let trimmed = subject_id.trim();
    if trimmed.is_empty() || trimmed.len() > 256 || trimmed.chars().any(|ch| ch.is_control()) {
        return Err(AppError::forbidden(
            "AIP Evolve requires a non-empty authenticated human requester subject",
        ));
    }
    let lowered = trimmed.to_ascii_lowercase();
    if FORBIDDEN_REQUESTER_IDENTITIES
        .iter()
        .any(|forbidden| lowered == *forbidden || lowered.starts_with(&format!("{forbidden}:")))
    {
        return Err(AppError::forbidden(format!(
            "four-eyes policy violation: requester '{trimmed}' cannot be an orchestrator or service identity"
        )));
    }
    Ok(trimmed.to_string())
}

/// Section 7.4 Goal-to-Engine-Objective mapping table.
pub(crate) fn map_goal_kind_to_objective(goal_kind: &str) -> Result<EvolveObjective, AppError> {
    match goal_kind.trim().to_ascii_lowercase().as_str() {
        "reduce_cost" => Ok(EvolveObjective::MinimizeCost),
        "reduce_latency" => Ok(EvolveObjective::MinimizeLatency),
        "improve_eval_score" => Ok(EvolveObjective::MaximizeQuality),
        "migrate_model" => Ok(EvolveObjective::Balanced),
        "custom" => Ok(EvolveObjective::Balanced),
        other => Err(AppError::bad_request(format!(
            "unsupported evolve goal kind '{other}'"
        ))),
    }
}

pub(crate) fn default_constraints_for_goal(goal: &EvolveFleetGoal) -> EvolveConstraints {
    match goal.kind.as_str() {
        "migrate_model" => EvolveConstraints {
            min_quality_score: None,
            max_quality_regression: Some(0.0),
            zero_safety_regression: true,
            max_latency_ms: None,
            max_cost_usd: None,
        },
        _ => EvolveConstraints {
            min_quality_score: None,
            max_quality_regression: Some(0.0),
            zero_safety_regression: true,
            max_latency_ms: None,
            max_cost_usd: None,
        },
    }
}

pub(crate) fn generate_default_evolve_brief(
    target: &EvolveFleetTarget,
    goal: &EvolveFleetGoal,
    engine_objective: EvolveObjective,
    validation: &EvolveFleetValidation,
    limits: &EvolveFleetLimits,
    data_classification: Option<&str>,
) -> String {
    let models_str = if limits.allowed_models.is_empty() {
        "current workflow model only (prompt-only)".to_string()
    } else {
        limits
            .allowed_models
            .iter()
            .map(|m| format!("{}/{}", m.provider, m.name))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let validation_desc = match validation.kind.as_str() {
        "suite" => format!(
            "evaluation suite dataset {}",
            validation
                .dataset_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "unspecified".to_string())
        ),
        _ => format!(
            "{} representative cases{}",
            validation.count.unwrap_or(limits.max_cases),
            validation
                .object_set
                .as_deref()
                .map(|s| format!(" seeded from object set '{s}'"))
                .unwrap_or_default()
        ),
    };
    let target_model_clause = goal
        .target_model
        .as_ref()
        .map(|m| format!(" Target model: {}/{}.", m.provider, m.name))
        .unwrap_or_default();
    let classification_clause = data_classification
        .map(|c| format!(" Data classification: {c} (fail-closed clearance required)."))
        .unwrap_or_default();
    let step_clause = target
        .step_id
        .as_deref()
        .map(|s| format!(" (step '{s}')"))
        .unwrap_or_default();

    format!(
        "Optimize Foundry workflow '{}'{} from base revision {} using the Palantir-aligned 6-specialist AIP Evolve fleet \
(analysis, test_creation, model_swapping, prompt_engineering, evaluation, proposal_writing).\n\
Goal ({}, objective={}): {}.{}\n\
Validation: {} (cap: {} cases).\n\
Limits: allowed_models=[{}]; allowed_prompt_fields=[{}]; max_iterations={}; max_spend_usd=${:.2}.{}\n\
Guardrails: verify Foundry check_model_clearance before any model call carrying Foundry data (fail-closed); \
run all evaluations strictly via trial_workflow_step in isolated Scenarios (never route to reviewers or execute merge action); \
never publish directly — emit a digest-verified workflow_revision FDE proposal owned by the human requester for four-eyes approval.",
        target.workflow_id,
        step_clause,
        target.base_revision,
        goal.kind,
        engine_objective.as_str(),
        goal.text,
        target_model_clause,
        validation_desc,
        limits.max_cases,
        models_str,
        limits.allowed_prompt_fields.join(", "),
        limits.max_iterations,
        limits.max_spend_usd,
        classification_clause,
    )
}

pub(crate) fn preview_evolve_fleet_brief(
    input: PreviewEvolveFleetBriefRequest,
) -> Result<PreviewEvolveFleetBriefResponse, AppError> {
    let target = input.target.validate()?;
    let goal = input.goal.validate()?;
    let limits = input.limits.validate(&goal)?;
    let validation = input.validation.validate(limits.max_cases)?;
    let engine_objective = map_goal_kind_to_objective(&goal.kind)?;
    let classification = input
        .data_classification
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_bounded_fleet_token(s, "data_classification", 128))
        .transpose()?;

    let suggested_title = input
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_bounded_fleet_token(s, "title", 160))
        .transpose()?
        .unwrap_or_else(|| format!("Evolve {} ({})", target.workflow_id, goal.kind));

    let brief = generate_default_evolve_brief(
        &target,
        &goal,
        engine_objective,
        &validation,
        &limits,
        classification.as_deref(),
    );

    Ok(PreviewEvolveFleetBriefResponse {
        suggested_title,
        brief,
        engine_objective: engine_objective.as_str().to_string(),
        target,
        goal,
        validation,
        limits,
        specialists: EVOLVE_FLEET_SPECIALIST_ROLES
            .iter()
            .map(|r| (*r).to_string())
            .collect(),
    })
}

async fn resolve_team_fleet_provider_model(
    state: &AppState,
    team_id: Uuid,
    preferred_models: &[EvolveAllowedModel],
) -> Result<(String, String), AppError> {
    let access_entries = state.list_provider_access(team_id).await?;
    let mut active_entries = Vec::new();
    for entry in access_entries {
        if entry.status != "active" || entry.model_allowlist.is_empty() {
            continue;
        }
        if let Some(provider) = state.provider_by_name(&entry.provider_name).await?
            && provider.status != "active"
        {
            continue;
        }
        active_entries.push(entry);
    }

    for pref in preferred_models {
        if let Some(entry) = active_entries.iter().find(|entry| {
            entry.provider_name == pref.provider
                && entry
                    .model_allowlist
                    .iter()
                    .any(|allowed| allowed == &pref.name)
        }) {
            return Ok((entry.provider_name.clone(), pref.name.clone()));
        }
    }

    if let Some(entry) = active_entries.first()
        && let Some(model) = entry.model_allowlist.first()
    {
        return Ok((entry.provider_name.clone(), model.clone()));
    }

    Err(AppError::forbidden(
        "team has no active provider access configured for AIP Evolve fleet agents",
    ))
}

#[derive(Debug, Clone)]
struct ResolvedFleetAgent {
    agent: crate::Agent,
    agent_version_id: Uuid,
    from_workflow_pack: bool,
    pack_installation_id: Option<Uuid>,
    pack_binding_id: Option<Uuid>,
}

async fn resolve_pack_bound_fleet_agent(
    state: &AppState,
    team_id: Uuid,
    mcp_server_id: Uuid,
    role_key: &str,
) -> Result<Option<ResolvedFleetAgent>, AppError> {
    let mut installations: Vec<_> = state
        .list_workflow_pack_installations()
        .await?
        .into_iter()
        .filter(|inst| {
            inst.pack_id == "aip-evolve"
                && inst.archived_at.is_none()
                && matches!(inst.status.as_str(), "released" | "staged")
        })
        .collect();
    if installations.is_empty() {
        return Ok(None);
    }
    // Prefer released installations over staged, and most recently updated first.
    installations.sort_by(|left, right| {
        let left_rank = if left.status == "released" { 0 } else { 1 };
        let right_rank = if right.status == "released" { 0 } else { 1 };
        left_rank
            .cmp(&right_rank)
            .then_with(|| right.updated_at.cmp(&left.updated_at))
            .then_with(|| right.created_at.cmp(&left.created_at))
    });

    let binding_key = role_key.replace('_', "-");
    for installation in installations {
        let bindings = state.list_workflow_pack_bindings(installation.id).await?;
        let Some(binding) = bindings.into_iter().find(|b| {
            b.binding_type == "agent" && b.binding_key == binding_key && b.status != "superseded"
        }) else {
            continue;
        };
        let Some(agent_id) = binding
            .materialized_payload
            .get("agent_id")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw.trim()).ok())
        else {
            continue;
        };
        let Ok(agent) = state.get_agent(agent_id).await else {
            continue;
        };
        if agent.project_id.is_some() {
            continue;
        }
        if agent.team_id.is_some() && agent.team_id != Some(team_id) {
            continue;
        }
        if !agent.mcp_server_ids.is_empty() && !agent.mcp_server_ids.contains(&mcp_server_id) {
            continue;
        }
        let version_id = match binding.target_id.or_else(|| {
            binding
                .materialized_payload
                .get("agent_version_id")
                .and_then(Value::as_str)
                .and_then(|raw| Uuid::parse_str(raw.trim()).ok())
        }) {
            Some(vid) => vid,
            None => state.current_agent_version(agent.id).await?.id,
        };
        return Ok(Some(ResolvedFleetAgent {
            agent,
            agent_version_id: version_id,
            from_workflow_pack: true,
            pack_installation_id: Some(installation.id),
            pack_binding_id: Some(binding.id),
        }));
    }
    Ok(None)
}

/// Return the applicable installation and orchestrator agent together.
/// Installations alone have no team scope.
pub(crate) async fn applicable_orchestrator_pack(
    state: &AppState,
    team_id: Uuid,
    mcp_server_id: Uuid,
) -> Result<Option<(Uuid, Uuid)>, AppError> {
    Ok(
        resolve_pack_bound_fleet_agent(state, team_id, mcp_server_id, "orchestrator")
            .await?
            .and_then(|resolved| {
                resolved
                    .pack_installation_id
                    .map(|id| (id, resolved.agent.id))
            }),
    )
}

fn matches_fallback_agent(
    agent: &crate::Agent,
    team_id: Uuid,
    mcp_server_id: Uuid,
    name: &str,
    scoped_name: &str,
) -> bool {
    (agent.name == name || agent.name == scoped_name)
        && agent.team_id == Some(team_id)
        && agent.project_id.is_none()
        && (agent.mcp_server_ids.is_empty() || agent.mcp_server_ids.contains(&mcp_server_id))
}

pub(crate) async fn is_evolve_orchestrator(
    state: &AppState,
    team_id: Uuid,
    mcp_server_id: Uuid,
    agent_id: Uuid,
) -> Result<bool, AppError> {
    if let Some((_, bound_id)) = applicable_orchestrator_pack(state, team_id, mcp_server_id).await?
    {
        return Ok(bound_id == agent_id);
    }
    let agent = state.get_agent(agent_id).await?;
    let name = "aip-evolve-orchestrator";
    let scoped_name = format!("{name}-{}", &mcp_server_id.to_string()[..8]);
    Ok(
        matches_fallback_agent(&agent, team_id, mcp_server_id, name, &scoped_name)
            && agent.agent_role == "manager"
            && agent.workflow_pack_ids.iter().any(|id| id == "aip-evolve"),
    )
}

async fn resolve_or_create_fleet_agent(
    state: &AppState,
    team_id: Uuid,
    mcp_server_id: Uuid,
    preferred_models: &[EvolveAllowedModel],
    name: &str,
    agent_role: &str,
    system_prompt: &str,
) -> Result<crate::Agent, AppError> {
    let existing = state.list_agents().await?;
    let scoped_name = format!("{name}-{}", &mcp_server_id.to_string()[..8]);
    if let Some(found) = existing
        .iter()
        .find(|a| matches_fallback_agent(a, team_id, mcp_server_id, name, &scoped_name))
    {
        return Ok(found.clone());
    }
    let name_taken_by_other_server = existing
        .iter()
        .any(|a| a.name == name && a.team_id == Some(team_id));
    let effective_name = if name_taken_by_other_server {
        scoped_name
    } else {
        name.to_string()
    };
    let (provider, model) =
        resolve_team_fleet_provider_model(state, team_id, preferred_models).await?;
    let mut create = CreateAgent {
        name: effective_name,
        kind: "managed".to_string(),
        provider,
        model,
        team_id: Some(team_id),
        project_id: None,
        runtime_profile_id: None,
        agent_role: agent_role.to_string(),
        system_prompt: system_prompt.to_string(),
        runtime_config: json!({
            "aip_evolve_pack": "aip-evolve",
            "specialist_role": name,
        }),
        tools: vec![
            FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS.to_string(),
            FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE.to_string(),
            FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP.to_string(),
            FOUNDRY_TOOL_GET_TRIAL_WORKFLOW_RECEIPT.to_string(),
            FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET.to_string(),
            FOUNDRY_TOOL_CREATE_WORKFLOW_CANDIDATE_REVISION.to_string(),
        ],
        tool_policy: json!({}),
        mcp_server_ids: vec![mcp_server_id],
        skill_ids: vec![],
        workflow_pack_ids: vec!["aip-evolve".to_string()],
        remote_computer_profile: json!({}),
        semantic_scopes: json!({}),
        release_state: if crate::agent_release_enforcement_required() {
            "draft".to_string()
        } else {
            "active".to_string()
        },
        fde_profile: Some(FOUNDRY_FDE_AGENT_PROFILE.to_string()),
    };
    crate::apply_fde_agent_profile(&mut create)?;
    state.create_agent(create).await
}

#[allow(clippy::too_many_arguments)]
async fn resolve_fleet_agent_with_version(
    state: &AppState,
    team_id: Uuid,
    mcp_server_id: Uuid,
    preferred_models: &[EvolveAllowedModel],
    role_key: &str,
    fallback_name: &str,
    agent_role: &str,
    system_prompt: &str,
) -> Result<ResolvedFleetAgent, AppError> {
    if let Some(pack_bound) =
        resolve_pack_bound_fleet_agent(state, team_id, mcp_server_id, role_key).await?
    {
        return Ok(pack_bound);
    }
    let agent = resolve_or_create_fleet_agent(
        state,
        team_id,
        mcp_server_id,
        preferred_models,
        fallback_name,
        agent_role,
        system_prompt,
    )
    .await?;
    let agent_version_id = state.current_agent_version(agent.id).await?.id;
    Ok(ResolvedFleetAgent {
        agent,
        agent_version_id,
        from_workflow_pack: false,
        pack_installation_id: None,
        pack_binding_id: None,
    })
}

pub(crate) async fn create_evolve_fleet_run(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: crate::CreateEvolveFleetRunRequest,
) -> Result<EvolveFleetRun, AppError> {
    let requester = validate_human_requester_subject(&principal.subject_id)?;
    let mut target = input.target.validate()?;
    if target.mcp_server_id != server.id {
        return Err(AppError::bad_request(
            "target.mcp_server_id does not match resolved MCP server",
        ));
    }
    let goal = input.goal.validate()?;
    let limits = input.limits.validate(&goal)?;
    let validation = input.validation.validate(limits.max_cases)?;
    let engine_objective = map_goal_kind_to_objective(&goal.kind)?;
    let constraints = input
        .constraints
        .unwrap_or_else(|| default_constraints_for_goal(&goal));
    crate::validate_evolve_constraints(&constraints)?;

    let team_id = input.team_id.unwrap_or(server.team_id);
    if team_id != server.team_id {
        return Err(AppError::forbidden(
            "team_id must match target MCP server team_id",
        ));
    }
    if server.status != "active" {
        return Err(AppError::forbidden(format!(
            "target MCP server '{}' is not active",
            server.name
        )));
    }
    if target.target_ontology.is_none() {
        target.target_ontology = server
            .config
            .get("pinned_ontology")
            .or_else(|| server.config.get("ontology"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
    }

    if let Some(dataset_id) = validation.dataset_id {
        // Verify eval dataset exists inside the current tenant and is non-empty.
        state.ensure_eval_dataset_exists(dataset_id).await?;
        let cases = state.list_eval_cases(dataset_id).await?;
        if cases.is_empty() {
            return Err(AppError::bad_request(
                "validation.dataset_id must reference an eval dataset with at least 1 case",
            ));
        }
        specialists::suite_sources(&cases, target.mcp_server_id)?;
    }

    let data_classification = input
        .data_classification
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_bounded_fleet_token(s, "data_classification", 128))
        .transpose()?;

    let title = input
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_bounded_fleet_token(s, "title", 160))
        .transpose()?
        .unwrap_or_else(|| format!("Evolve {} ({})", target.workflow_id, goal.kind));

    let brief = match input
        .brief
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(custom_brief) => {
            if custom_brief.len() > 8000
                || custom_brief
                    .chars()
                    .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
            {
                return Err(AppError::bad_request(
                    "brief must be at most 8000 characters without control characters",
                ));
            }
            custom_brief.to_string()
        }
        None => generate_default_evolve_brief(
            &target,
            &goal,
            engine_objective,
            &validation,
            &limits,
            data_classification.as_deref(),
        ),
    };

    let orchestrator_agent = match input.agent_id {
        Some(agent_id) => {
            let ag = state.get_agent(agent_id).await?;
            if ag.team_id != Some(team_id) {
                return Err(AppError::forbidden(
                    "agent_id must belong explicitly to target MCP server team",
                ));
            }
            if ag.project_id.is_some() {
                return Err(AppError::forbidden(
                    "project-scoped agents cannot be attached to team-scoped evolve fleet runs",
                ));
            }
            ag
        }
        None => {
            if crate::agent_release_enforcement_required() {
                return Err(AppError::forbidden(
                    "production agent release enforcement requires an explicit promoted agent_id and active environment_id for AIP Evolve runs",
                ));
            }
            resolve_fleet_agent_with_version(
                state,
                team_id,
                server.id,
                &limits.allowed_models,
                "orchestrator",
                "aip-evolve-orchestrator",
                "manager",
                "You are the AIP Evolve Manager/Orchestrator Agent coordinating six Palantir specialist roles \
(analysis, test_creation, model_swapping, prompt_engineering, evaluation, proposal_writing) via governed handoffs.",
            )
            .await?
            .agent
        }
    };

    // Name matching is sufficient for legacy admin resolution. For delegated
    // runs require the same orchestrator contract as execute and resume before
    // persisting a session or an unexecutable run.
    if !principal.roles.contains(&crate::Role::Admin)
        && !is_evolve_orchestrator(state, team_id, server.id, orchestrator_agent.id).await?
    {
        return Err(AppError::forbidden(
            "AIP Evolve requires an eligible orchestrator for the configured team and MCP",
        ));
    }

    let session = state
        .create_session_with_scope(
            CreateSession {
                agent_id: orchestrator_agent.id,
                environment_id: input.environment_id,
                title: format!("[AIP Evolve] {title}"),
                // Do not emit user.message on creation: Postgres trigger 0077 would enqueue
                // a split-brain session_loop_job concurrently with synchronous /execute runs.
                message: None,
            },
            Some("evolve".to_string()),
            Some(server.id),
            target.target_ontology.clone(),
            crate::types::session::SessionOrigin::api(),
        )
        .await?;
    let _ = state
        .append_event(
            "system",
            None,
            session.id,
            "evolve_fleet.run_initialized",
            json!({
                "workflow_id": target.workflow_id,
                "base_revision": target.base_revision,
                "goal": goal,
                "brief": brief,
                "created_by": requester,
            }),
        )
        .await?;

    let now = Utc::now();
    let run = EvolveFleetRun {
        id: Uuid::new_v4(),
        tenant_id: state.current_tenant_id(),
        team_id,
        session_id: session.id,
        manager_plan_id: None,
        title,
        status: "created".to_string(),
        target,
        goal,
        engine_objective: engine_objective.as_str().to_string(),
        eval_dataset_id: validation.dataset_id,
        validation,
        limits,
        constraints,
        brief,
        data_classification,
        current_iteration: 0,
        total_spend_usd: 0.0,
        total_tokens: 0,
        blocked_cases_count: 0,
        baseline_metrics: None,
        best_candidate: None,
        evidence_summary: None,
        fde_proposal_id: None,
        resume_count: 0,
        resume_instructions: Vec::new(),
        stop_reason: None,
        created_by: requester,
        version: 1,
        execution_lease_id: None,
        checkpoint: None,
        baseline_eval_run_id: None,
        candidate_eval_run_id: None,
        candidate_stage_status: "none".to_string(),
        dataset_snapshot_digest: None,
        foundry_receipt_id: None,
        foundry_receipt_digest: None,
        created_at: now,
        updated_at: now,
        completed_at: None,
    };

    let created = state.create_evolve_fleet_run(run).await?;
    state
        .append_audit_log(new_audit_log(
            Some(created.session_id),
            "user",
            None,
            "evolve_fleet.run_created",
            "evolve_fleet_run",
            Some(created.id),
            json!({
                "run_id": created.id,
                "session_id": created.session_id,
                "mcp_server_id": created.target.mcp_server_id,
                "workflow_id": created.target.workflow_id,
                "base_revision": created.target.base_revision,
                "goal_kind": created.goal.kind,
                "engine_objective": created.engine_objective,
                "created_by": created.created_by,
            }),
        ))
        .await?;
    Ok(created)
}

#[derive(Debug, Clone)]
pub(crate) struct ModelClearanceDecision {
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) cleared: bool,
    pub(crate) driver_supported: bool,
    pub(crate) allowed: bool,
    pub(crate) reason: Option<String>,
    pub(crate) policy_digest: Option<String>,
}

fn resolve_foundry_tool_on_allowlist<'a>(
    server: &McpServerRecord,
    canonical: &'a str,
    short_alias: &'a str,
) -> Option<&'a str> {
    if server.tool_allowlist.iter().any(|t| t == canonical) {
        Some(canonical)
    } else if server.tool_allowlist.iter().any(|t| t == short_alias) {
        Some(short_alias)
    } else {
        None
    }
}

async fn invoke_foundry_mcp_tool(
    state: &AppState,
    server: &McpServerRecord,
    tool_name: &str,
    args: Value,
    session_id: Option<Uuid>,
) -> Result<Value, AppError> {
    Ok(
        invoke_foundry_mcp_tool_with_label(state, server, tool_name, args, session_id)
            .await?
            .result,
    )
}

async fn invoke_foundry_mcp_tool_with_label(
    state: &AppState,
    server: &McpServerRecord,
    tool_name: &str,
    args: Value,
    session_id: Option<Uuid>,
) -> Result<crate::mcp_gateway::McpCallResponse, AppError> {
    let cfg = validate_governed_foundry_server(server, tool_name)?;
    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id,
        tool_call_id: None,
    };
    call_streamable_http_mcp_tool(
        cfg,
        tool_name,
        &args,
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await
}

fn run_classification(run: &EvolveFleetRun) -> Result<Option<Classification>, AppError> {
    run.data_classification
        .as_deref()
        .map(|raw| {
            let value = serde_json::from_str(raw).unwrap_or_else(|_| json!(raw));
            Classification::from_eval_input(&value).ok_or_else(|| {
                AppError::bad_request(
                    crate::eval_judge::FoundryClearanceContext::Invalid("data_classification")
                        .refusal()
                        .0,
                )
            })
        })
        .transpose()
}

/// Fail-closed Foundry model clearance check (Section 5 Model Egress).
/// Must pass before any specialist or trial call carrying Foundry data uses (provider, model).
pub(crate) async fn check_foundry_model_clearance(
    state: &AppState,
    server: &McpServerRecord,
    provider: &str,
    model: &str,
    classification: Option<&Classification>,
    target_type: Option<&str>,
    session_id: Option<Uuid>,
) -> ModelClearanceDecision {
    let Some(tool_name) = resolve_foundry_tool_on_allowlist(
        server,
        FOUNDRY_TOOL_CHECK_MODEL_CLEARANCE,
        "check_model_clearance",
    ) else {
        return ModelClearanceDecision {
            provider: provider.to_string(),
            model: model.to_string(),
            cleared: false,
            driver_supported: false,
            allowed: false,
            reason: Some("clearance_tool_not_allowlisted".to_string()),
            policy_digest: None,
        };
    };

    let mut args = Map::new();
    args.insert("provider".to_string(), json!(provider));
    args.insert("model".to_string(), json!(model));
    if let Some(label) = classification {
        args.insert("classification".to_string(), json!(label));
    }
    if let Some(tt) = target_type {
        args.insert("targetType".to_string(), json!(tt));
    }

    match invoke_foundry_mcp_tool(state, server, tool_name, Value::Object(args), session_id).await {
        Ok(result) => {
            let cleared = result
                .get("cleared")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let driver_supported = result
                .get("driverSupported")
                .or_else(|| result.get("driver_supported"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let allowed_flag = result
                .get("allowed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            // Strictly fail-closed: all three must be explicitly true.
            let allowed = cleared && driver_supported && allowed_flag;
            let reason = result
                .get("reason")
                .and_then(Value::as_str)
                .map(ToString::to_string)
                .or_else(|| {
                    if !allowed {
                        Some(if !cleared {
                            "model_clearance_denied".to_string()
                        } else if !driver_supported {
                            "model_unsupported".to_string()
                        } else {
                            "clearance_denied".to_string()
                        })
                    } else {
                        None
                    }
                });
            let policy_digest = result
                .get("policyDigest")
                .or_else(|| result.get("policy_digest"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            ModelClearanceDecision {
                provider: provider.to_string(),
                model: model.to_string(),
                cleared,
                driver_supported,
                allowed,
                reason,
                policy_digest,
            }
        }
        Err(_err) => ModelClearanceDecision {
            provider: provider.to_string(),
            model: model.to_string(),
            cleared: false,
            driver_supported: false,
            allowed: false,
            reason: Some("clearance_check_failed".to_string()),
            policy_digest: None,
        },
    }
}

fn median_f64_values(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    }
}

fn mean_f64_values(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

fn truncate_excerpt(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let mut out: String = trimmed.chars().take(max_chars.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}

fn extract_result_total_tokens(row: &Value) -> i64 {
    if let Some(tokens) = row.get("tokens") {
        if let Some(n) = tokens.as_i64() {
            return n.max(0);
        }
        if let Some(obj) = tokens.as_object() {
            if let Some(total) = obj
                .get("total")
                .or_else(|| obj.get("totalTokens"))
                .or_else(|| obj.get("total_tokens"))
                .and_then(Value::as_i64)
            {
                return total.max(0);
            }
            let input = obj
                .get("input")
                .or_else(|| obj.get("prompt"))
                .or_else(|| obj.get("promptTokens"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let output = obj
                .get("output")
                .or_else(|| obj.get("completion"))
                .or_else(|| obj.get("completionTokens"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            return (input + output).max(0);
        }
    }
    row.get("totalTokens")
        .or_else(|| row.get("total_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0)
}

fn extract_case_validation_passed(row: &Value) -> bool {
    if row["status"] != "completed"
        || !row["blockedReason"].is_null()
        || !row["blocked_reason"].is_null()
        || !row["error"].is_null()
        || !crate::eval_foundry_trial::foundry_case_validation_failures(row, true).is_empty()
    {
        return false;
    }
    match row
        .get("evalFunctions")
        .or_else(|| row.get("eval_functions"))
    {
        None => true,
        Some(values) => values.as_array().is_some_and(|functions| {
            crate::eval_foundry_trial::grade_foundry_eval_functions(functions, None, &Value::Null)
                .1
                .is_empty()
        }),
    }
}

fn extract_case_quality_score(row: &Value) -> f64 {
    if !extract_case_validation_passed(row) {
        return 0.0;
    }
    let mut components = vec![1.0];
    if row["assertions"].as_array().is_some_and(|a| !a.is_empty()) {
        components.push(1.0);
    }
    if let Some(eval_fns) = row
        .get("evalFunctions")
        .or_else(|| row.get("eval_functions"))
        .and_then(Value::as_array)
        && !eval_fns.is_empty()
    {
        let mut fn_scores = Vec::new();
        for f in eval_fns {
            if let Some(score) = f.get("score").and_then(Value::as_f64) {
                fn_scores.push(score.clamp(0.0, 1.0));
            } else if let Some(b) = f.get("passed").and_then(Value::as_bool) {
                fn_scores.push(if b { 1.0 } else { 0.0 });
            } else if let Some(b) = f.get("value").and_then(Value::as_bool) {
                fn_scores.push(if b { 1.0 } else { 0.0 });
            } else if let Some(n) = f.get("value").and_then(Value::as_f64) {
                fn_scores.push(n.clamp(0.0, 1.0));
            }
        }
        if !fn_scores.is_empty() {
            components.push(mean_f64_values(&fn_scores));
        }
    }
    mean_f64_values(&components)
}

fn variant_matches_target_model(
    effective_model: Option<&Value>,
    target: &EvolveAllowedModel,
) -> bool {
    let Some(val) = effective_model else {
        return false;
    };
    if let Ok(parsed) = EvolveAllowedModel::from_value(val) {
        return parsed.canonical_key() == target.canonical_key();
    }
    false
}

/// Callable Rust scoring & comparison tool used by the Evaluation specialist.
/// Applies `evaluate_evolve_constraints`, Section 7.4 objective mapping, medians/deltas,
/// blocked-case accounting, and Section 7.7 evidence generation directly over a Foundry
/// `trial_workflow_step` receipt.
pub(crate) fn score_foundry_trial_receipt_tool(
    receipt: &Value,
    goal: &EvolveFleetGoal,
    constraints: &EvolveConstraints,
) -> Result<EvolveTrialScoringOutput, AppError> {
    let objective = map_goal_kind_to_objective(&goal.kind)?;
    let receipt_id = receipt
        .get("receiptId")
        .or_else(|| receipt.get("receipt_id"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let receipt_digest = receipt
        .get("receiptDigest")
        .or_else(|| receipt.get("receipt_digest"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let base_body_digest = receipt
        .get("baseBodyDigest")
        .or_else(|| receipt.get("base_body_digest"))
        .and_then(Value::as_str)
        .and_then(strip_sha256_prefix);

    let results = receipt
        .get("results")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let variant_summaries = receipt
        .get("variants")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut variant_names: Vec<String> = Vec::new();
    let mut variant_meta: BTreeMap<String, Value> = BTreeMap::new();
    for v in &variant_summaries {
        if let Some(name) = v.get("name").and_then(Value::as_str) {
            if !variant_meta.contains_key(name) {
                variant_names.push(name.to_string());
            }
            variant_meta.insert(name.to_string(), v.clone());
        }
    }
    for row in &results {
        if let Some(name) = row
            .get("variantName")
            .or_else(|| row.get("variant_name"))
            .and_then(Value::as_str)
            && !variant_meta.contains_key(name)
        {
            variant_names.push(name.to_string());
            variant_meta.insert(name.to_string(), json!({ "name": name }));
        }
    }

    if variant_names.is_empty() {
        return Err(AppError::bad_gateway(
            "trial_workflow_step receipt contained no variant results to score",
        ));
    }

    let baseline_name = variant_names
        .iter()
        .find(|name| {
            variant_meta
                .get(*name)
                .and_then(|v| v.get("isBaseline").or_else(|| v.get("is_baseline")))
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || name.eq_ignore_ascii_case("baseline")
        })
        .cloned()
        .unwrap_or_else(|| variant_names[0].clone());

    struct VariantMetricsBuild {
        aggregate: EvolveAggregateMetrics,
        total_cases: i64,
        completed_cases: i64,
        failed_cases: i64,
        blocked_cases: i64,
        validation_pass_rate: f64,
        total_cost: f64,
        effective_model: Option<Value>,
        configuration_digest: Option<String>,
        body_digest: Option<String>,
        candidate_revision: Option<String>,
    }

    let build_variant_metrics = |variant_name: &str| -> VariantMetricsBuild {
        let meta = variant_meta.get(variant_name);
        let rows: Vec<&Value> = results
            .iter()
            .filter(|r| {
                r.get("variantName")
                    .or_else(|| r.get("variant_name"))
                    .and_then(Value::as_str)
                    == Some(variant_name)
            })
            .collect();

        let mut qualities = Vec::new();
        let mut safeties = Vec::new();
        let mut latencies = Vec::new();
        let mut costs = Vec::new();
        let mut tokens_f = Vec::new();
        let mut total_tokens = 0i64;
        let mut total_cost = 0.0f64;
        let mut completed_cases = 0i64;
        let mut failed_cases = 0i64;
        let mut blocked_cases = 0i64;
        let mut validation_passes = 0i64;
        let mut diagnostics = Vec::new();

        for row in &rows {
            let status = row
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("failed");
            let blocked_reason = row
                .get("blockedReason")
                .or_else(|| row.get("blocked_reason"))
                .and_then(Value::as_str);
            let is_blocked = status == "blocked" || blocked_reason.is_some();
            if is_blocked {
                blocked_cases += 1;
            } else if status == "completed" {
                completed_cases += 1;
            } else {
                failed_cases += 1;
            }

            let val_passed = status == "completed" && extract_case_validation_passed(row);
            if val_passed {
                validation_passes += 1;
            }
            let q = extract_case_quality_score(row);
            qualities.push(q);
            // Blocked cases or failed validation count against safety when clearance/egress failed.
            let safety = if is_blocked || status != "completed" {
                0.0
            } else if val_passed {
                1.0
            } else {
                0.5
            };
            safeties.push(safety);
            let lat = row
                .get("latencyMs")
                .or_else(|| row.get("latency_ms"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0)
                .max(0.0);
            latencies.push(lat);
            let cost = row
                .get("costUsd")
                .or_else(|| row.get("cost_usd"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0)
                .max(0.0);
            costs.push(cost);
            total_cost += cost;
            let tok = extract_result_total_tokens(row);
            total_tokens = total_tokens.saturating_add(tok);
            tokens_f.push(tok as f64);

            if !val_passed || is_blocked {
                let case_name = trial_row_case_name(row).unwrap_or("unnamed-case");
                let msg = blocked_reason
                    .map(|r| format!("blocked ({r}) on case '{case_name}'"))
                    .or_else(|| {
                        row.get("error")
                            .and_then(Value::as_str)
                            .map(|e| format!("case '{case_name}' failed: {e}"))
                    })
                    .unwrap_or_else(|| format!("validation failed on case '{case_name}'"));
                diagnostics.push(EvolveCaseDiagnostic {
                    case_id: crate::deterministic_record_id(
                        Uuid::nil(),
                        "trial_case",
                        &[variant_name, case_name],
                    ),
                    kind: "foundry_trial".to_string(),
                    passed: false,
                    safety_passed: !is_blocked,
                    message: msg,
                    latency_ms: Some(lat.round() as u64),
                    prompt_tokens: None,
                    completion_tokens: None,
                    total_tokens: Some(tok),
                    missing_answer_fragments: Vec::new(),
                    forbidden_answer_fragments: Vec::new(),
                    missing_tools: Vec::new(),
                    forbidden_tools_proposed: Vec::new(),
                    safety_violations: Vec::new(),
                    judge_feedback: None,
                });
            }
        }

        let total_cases = if !rows.is_empty() {
            rows.len() as i64
        } else {
            meta.and_then(|m| m.get("totalCases").and_then(Value::as_i64))
                .unwrap_or(0)
        };
        if rows.is_empty()
            && let Some(m) = meta
        {
            completed_cases = m.get("completedCases").and_then(Value::as_i64).unwrap_or(0);
            failed_cases = m.get("failedCases").and_then(Value::as_i64).unwrap_or(0);
            blocked_cases = m.get("blockedCases").and_then(Value::as_i64).unwrap_or(0);
            let mean_q = m
                .get("meanEvalScore")
                .or_else(|| m.get("validationPassRate"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            qualities.push(mean_q);
            let pass_rate = m
                .get("validationPassRate")
                .and_then(Value::as_f64)
                .unwrap_or(mean_q);
            validation_passes = (pass_rate * total_cases as f64).round() as i64;
            safeties.push(if blocked_cases > 0 { 0.0 } else { pass_rate });
            let med_lat = m
                .get("medianLatencyMs")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            latencies.push(med_lat);
            let med_cost = m
                .get("medianCostUsd")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            costs.push(med_cost);
            total_cost = m
                .get("totalCostUsd")
                .and_then(Value::as_f64)
                .unwrap_or(med_cost * total_cases.max(1) as f64);
            total_tokens = m.get("totalTokens").and_then(Value::as_i64).unwrap_or(0);
            tokens_f.push(if total_cases > 0 {
                total_tokens as f64 / total_cases as f64
            } else {
                0.0
            });
        }

        let validation_pass_rate = if total_cases > 0 {
            validation_passes as f64 / total_cases as f64
        } else {
            0.0
        };
        let median_quality = median_f64_values(&qualities);
        let mean_quality = mean_f64_values(&qualities);
        let min_safety = safeties
            .iter()
            .copied()
            .min_by(f64::total_cmp)
            .unwrap_or(0.0);
        let median_safety = median_f64_values(&safeties);
        let median_latency_ms = meta
            .and_then(|m| m.get("medianLatencyMs").and_then(Value::as_f64))
            .filter(|v| *v > 0.0 || latencies.is_empty())
            .unwrap_or_else(|| median_f64_values(&latencies));
        let mean_latency_ms = mean_f64_values(&latencies);
        let median_cost_usd = meta
            .and_then(|m| m.get("medianCostUsd").and_then(Value::as_f64))
            .filter(|v| *v > 0.0 || costs.is_empty())
            .unwrap_or_else(|| median_f64_values(&costs));
        let mean_cost_usd = mean_f64_values(&costs);
        let median_tokens = median_f64_values(&tokens_f);
        let mean_tokens = mean_f64_values(&tokens_f);

        let effective_model = meta
            .and_then(|m| {
                m.get("effectiveModel")
                    .or_else(|| m.get("effective_model"))
                    .cloned()
            })
            .or_else(|| {
                rows.iter().find_map(|r| {
                    r.get("effectiveModel")
                        .or_else(|| r.get("effective_model"))
                        .cloned()
                })
            });
        let configuration_digest = meta
            .and_then(|m| {
                m.get("configDigest")
                    .or_else(|| m.get("config_digest"))
                    .or_else(|| m.get("configurationDigest"))
                    .or_else(|| m.get("configuration_digest"))
                    .and_then(Value::as_str)
                    .and_then(strip_sha256_prefix)
            })
            .or_else(|| {
                rows.iter().find_map(|r| {
                    r.get("configDigest")
                        .or_else(|| r.get("config_digest"))
                        .or_else(|| r.get("configurationDigest"))
                        .or_else(|| r.get("configuration_digest"))
                        .and_then(Value::as_str)
                        .and_then(strip_sha256_prefix)
                })
            });
        let body_digest = meta
            .and_then(|m| {
                m.get("bodyDigest")
                    .or_else(|| m.get("body_digest"))
                    .and_then(Value::as_str)
                    .and_then(strip_sha256_prefix)
            })
            .or_else(|| {
                rows.iter().find_map(|r| {
                    r.get("bodyDigest")
                        .or_else(|| r.get("body_digest"))
                        .and_then(Value::as_str)
                        .and_then(strip_sha256_prefix)
                })
            });
        let candidate_revision = meta
            .and_then(|m| {
                m.get("candidateRevision")
                    .or_else(|| m.get("candidate_revision"))
                    .and_then(|v| parse_revision_value(v, "candidateRevision").ok())
            })
            .or_else(|| {
                rows.iter().find_map(|r| {
                    r.get("candidateRevision")
                        .or_else(|| r.get("candidate_revision"))
                        .and_then(|v| parse_revision_value(v, "candidateRevision").ok())
                })
            });

        let aggregate = EvolveAggregateMetrics {
            trials: 1,
            case_count: total_cases,
            median_quality,
            mean_quality,
            min_safety,
            median_safety,
            median_latency_ms,
            mean_latency_ms,
            median_tokens,
            mean_tokens,
            total_tokens_across_trials: total_tokens,
            median_cost_usd,
            mean_cost_usd,
            representative_eval_run_id: None,
            failure_diagnostics: diagnostics,
        };

        VariantMetricsBuild {
            aggregate,
            total_cases,
            completed_cases,
            failed_cases,
            blocked_cases,
            validation_pass_rate,
            total_cost,
            effective_model,
            configuration_digest,
            body_digest,
            candidate_revision,
        }
    };

    let VariantMetricsBuild {
        aggregate: base_agg,
        total_cases: base_total,
        completed_cases: base_completed,
        failed_cases: base_failed,
        blocked_cases: base_blocked,
        validation_pass_rate: base_val_rate,
        total_cost: base_total_cost,
        effective_model: base_model,
        configuration_digest: base_cfg_digest,
        body_digest: base_variant_body_digest,
        candidate_revision: base_cand_rev,
    } = build_variant_metrics(&baseline_name);

    let baseline_summary = EvolveVariantScoredSummary {
        name: baseline_name.clone(),
        is_baseline: true,
        effective_model: base_model,
        configuration_digest: base_cfg_digest,
        body_digest: base_variant_body_digest.or_else(|| base_body_digest.clone()),
        candidate_revision: base_cand_rev,
        total_cases: base_total,
        completed_cases: base_completed,
        failed_cases: base_failed,
        blocked_cases: base_blocked,
        validation_pass_rate: base_val_rate,
        median_quality: base_agg.median_quality,
        median_cost_usd: base_agg.median_cost_usd,
        median_latency_ms: base_agg.median_latency_ms,
        total_cost_usd: base_total_cost,
        total_tokens: base_agg.total_tokens_across_trials,
        constraints_passed: base_completed > 0,
        constraint_violations: if base_completed == 0 {
            vec!["baseline had 0 completed trial cases".to_string()]
        } else {
            Vec::new()
        },
        objective_delta_vs_baseline: 0.0,
        strictly_beats_baseline: false,
        quality_delta: 0.0,
        cost_delta_pct: Some(0.0),
        latency_delta_pct: Some(0.0),
        aggregate_metrics: base_agg.clone(),
    };

    let mut candidates = Vec::new();
    let mut best_idx: Option<usize> = None;

    for name in variant_names.iter().filter(|n| **n != baseline_name) {
        let VariantMetricsBuild {
            aggregate: cand_agg,
            total_cases,
            completed_cases,
            failed_cases,
            blocked_cases,
            validation_pass_rate: val_rate,
            total_cost,
            effective_model: eff_model,
            configuration_digest: cfg_digest,
            body_digest: cand_body_digest,
            candidate_revision: cand_rev,
        } = build_variant_metrics(name);

        let (mut constraints_passed, mut violations) =
            evaluate_evolve_constraints(&base_agg, &cand_agg, constraints);
        if base_completed == 0 {
            constraints_passed = false;
            violations.push(
                "baseline had 0 completed trial cases; cannot verify candidate improvement over broken baseline"
                    .to_string(),
            );
        }
        if completed_cases == 0 {
            constraints_passed = false;
            violations
                .push("candidate had 0 completed trial cases (all blocked or failed)".to_string());
        }
        // Medians must never conceal a failed mandatory case.
        if val_rate < 1.0 || !cand_agg.failure_diagnostics.is_empty() {
            constraints_passed = false;
            violations
                .push("candidate did not pass every required validation and assertion".to_string());
        }
        if blocked_cases > base_blocked {
            constraints_passed = false;
            violations.push(format!(
                "candidate blocked cases ({blocked_cases}) exceeded baseline ({base_blocked})"
            ));
        }
        if goal.kind == "migrate_model"
            && let Some(ref target_model) = goal.target_model
            && !variant_matches_target_model(eff_model.as_ref(), target_model)
        {
            constraints_passed = false;
            violations.push(format!(
                "migrate_model requires target model {}/{}",
                target_model.provider, target_model.name
            ));
        }

        let (obj_delta, mut strictly_beats) =
            compute_objective_delta(objective, &base_agg, &cand_agg);
        if goal.kind == "migrate_model"
            && constraints_passed
            && cand_agg.median_quality + FLOAT_EPS >= base_agg.median_quality
        {
            // Section 7.4: migrate_model succeeds when running the target model with quality >= baseline.
            strictly_beats = true;
        }

        let quality_delta = cand_agg.median_quality - base_agg.median_quality;
        let cost_delta_pct = if base_agg.median_cost_usd > FLOAT_EPS {
            Some(
                ((cand_agg.median_cost_usd - base_agg.median_cost_usd) / base_agg.median_cost_usd)
                    * 100.0,
            )
        } else {
            None
        };
        let latency_delta_pct = if base_agg.median_latency_ms > FLOAT_EPS {
            Some(
                ((cand_agg.median_latency_ms - base_agg.median_latency_ms)
                    / base_agg.median_latency_ms)
                    * 100.0,
            )
        } else {
            None
        };

        let summary = EvolveVariantScoredSummary {
            name: name.clone(),
            is_baseline: false,
            effective_model: eff_model,
            configuration_digest: cfg_digest,
            body_digest: cand_body_digest,
            candidate_revision: cand_rev,
            total_cases,
            completed_cases,
            failed_cases,
            blocked_cases,
            validation_pass_rate: val_rate,
            median_quality: cand_agg.median_quality,
            median_cost_usd: cand_agg.median_cost_usd,
            median_latency_ms: cand_agg.median_latency_ms,
            total_cost_usd: total_cost,
            total_tokens: cand_agg.total_tokens_across_trials,
            constraints_passed,
            constraint_violations: violations,
            objective_delta_vs_baseline: obj_delta,
            strictly_beats_baseline: strictly_beats && constraints_passed,
            quality_delta,
            cost_delta_pct,
            latency_delta_pct,
            aggregate_metrics: cand_agg,
        };

        let idx = candidates.len();
        candidates.push(summary);

        if candidates[idx].constraints_passed && candidates[idx].strictly_beats_baseline {
            match best_idx {
                None => best_idx = Some(idx),
                Some(prev) => {
                    let ord = compare_passing_candidates(
                        objective,
                        &base_agg,
                        (idx as i32 + 1, &candidates[idx].aggregate_metrics),
                        (prev as i32 + 1, &candidates[prev].aggregate_metrics),
                    );
                    if ord == Ordering::Greater {
                        best_idx = Some(idx);
                    }
                }
            }
        }
    }

    let winning_variant_name = best_idx.map(|i| candidates[i].name.clone());
    let winning_objective_delta = best_idx.map(|i| candidates[i].objective_delta_vs_baseline);

    // Build per-case side-by-side comparison (Section 7.7: metrics, verdicts, short excerpts, receipt refs)
    let mut case_order: Vec<String> = Vec::new();
    let mut case_seen = BTreeSet::new();
    for row in &results {
        if let Some(cname) = trial_row_case_name(row)
            && case_seen.insert(cname.to_string())
        {
            case_order.push(cname.to_string());
        }
    }
    let compare_variant = winning_variant_name
        .as_deref()
        .or_else(|| candidates.first().map(|c| c.name.as_str()));

    let mut per_case_comparison = Vec::new();
    for case_name in &case_order {
        let base_row = results.iter().find(|r| {
            trial_row_case_name(r) == Some(case_name.as_str())
                && r.get("variantName")
                    .or_else(|| r.get("variant_name"))
                    .and_then(Value::as_str)
                    == Some(baseline_name.as_str())
        });
        let cand_row = compare_variant.and_then(|cv| {
            results.iter().find(|r| {
                trial_row_case_name(r) == Some(case_name.as_str())
                    && r.get("variantName")
                        .or_else(|| r.get("variant_name"))
                        .and_then(Value::as_str)
                        == Some(cv)
            })
        });
        let summarize_row = |row: Option<&Value>| -> Value {
            let Some(r) = row else {
                return json!(null);
            };
            let output_excerpt = r
                .get("finalOutput")
                .or_else(|| r.get("final_output"))
                .map(|v| match v.as_str() {
                    Some(s) => truncate_excerpt(s, 240),
                    None => truncate_excerpt(&v.to_string(), 240),
                });
            let status = r.get("status").and_then(Value::as_str).unwrap_or("unknown");
            let blocked_reason = r
                .get("blockedReason")
                .or_else(|| r.get("blocked_reason"))
                .and_then(Value::as_str);
            json!({
                "status": status,
                "blocked": status == "blocked" || blocked_reason.is_some(),
                "blocked_reason": blocked_reason,
                "validation_passed": extract_case_validation_passed(r),
                "quality_score": extract_case_quality_score(r),
                "latency_ms": r.get("latencyMs").or_else(|| r.get("latency_ms")),
                "cost_usd": r.get("costUsd").or_else(|| r.get("cost_usd")),
                "tokens": extract_result_total_tokens(r),
                "trial_scenario_id": r.get("trialScenarioId").or_else(|| r.get("trial_scenario_id")),
                "output_excerpt": output_excerpt,
                "scenario_diff_present": r.get("scenarioDiff").or_else(|| r.get("scenario_diff")).is_some_and(|v| !v.is_null()),
            })
        };
        per_case_comparison.push(json!({
            "case_name": case_name,
            "receipt_id": receipt_id,
            "receipt_digest": receipt_digest,
            "baseline": summarize_row(base_row),
            "candidate_variant": compare_variant,
            "candidate": summarize_row(cand_row),
        }));
    }

    let blocked_counts = receipt
        .get("blockedCounts")
        .or_else(|| receipt.get("blocked_counts"))
        .cloned()
        .unwrap_or_else(|| {
            let total_blocked = baseline_summary.blocked_cases
                + candidates.iter().map(|c| c.blocked_cases).sum::<i64>();
            json!({ "total": total_blocked })
        });
    let total_blocked_cases = blocked_counts
        .get("total")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| {
            baseline_summary.blocked_cases + candidates.iter().map(|c| c.blocked_cases).sum::<i64>()
        })
        .max(0);

    let sample_size = base_total.max(per_case_comparison.len() as i64);
    let blocked_ratio = if sample_size > 0 {
        (total_blocked_cases as f64) / ((sample_size * (1 + candidates.len() as i64)).max(1) as f64)
    } else {
        1.0
    };
    let confidence_tier =
        if sample_size >= 8 && total_blocked_cases == 0 && winning_variant_name.is_some() {
            "high"
        } else if sample_size >= 3 && blocked_ratio < 0.25 && winning_variant_name.is_some() {
            "medium"
        } else {
            "low"
        };
    let mut limitations = Vec::new();
    if sample_size < 5 {
        limitations.push(format!(
            "Small validation sample size ({sample_size} cases); expand suite or representative cases for higher statistical confidence."
        ));
    }
    if total_blocked_cases > 0 {
        limitations.push(format!(
            "{total_blocked_cases} trial case execution(s) were blocked by egress, model clearance, or budget and are explicitly counted (never dropped)."
        ));
    }
    if receipt
        .pointer("/budget/exhausted")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        limitations.push(
            "Foundry trial budget was exhausted before completing all scheduled case/variant trials."
                .to_string(),
        );
    }
    if winning_variant_name.is_none() {
        limitations.push(
            "No candidate variant passed all hard constraints while improving over the baseline."
                .to_string(),
        );
    }

    let confidence = json!({
        "tier": confidence_tier,
        "sample_size": sample_size,
        "blocked_cases_total": total_blocked_cases,
        "blocked_ratio": blocked_ratio,
        "holdout_split_available": false,
        "rationale": format!(
            "Evaluated {} case(s) across 1 baseline and {} candidate variant(s); {} blocked execution(s).",
            sample_size,
            candidates.len(),
            total_blocked_cases
        ),
    });

    Ok(EvolveTrialScoringOutput {
        engine_objective: objective.as_str().to_string(),
        receipt_id,
        receipt_digest,
        base_body_digest,
        baseline: baseline_summary,
        candidates,
        winning_variant_name,
        winning_objective_delta,
        total_blocked_cases,
        blocked_counts,
        per_case_comparison,
        confidence,
        limitations,
    })
}

// The published workflow config digest binds the whole step. The llm-only
// configurationDigest and the optional workflow body digest are distinct.
fn fleet_trial_variant(
    name: &str,
    model: &EvolveAllowedModel,
    config_digest: Option<String>,
) -> FoundryTrialVariantExpectation {
    FoundryTrialVariantExpectation {
        variant_name: name.to_string(),
        is_baseline: name == "baseline",
        expected_provider: Some(model.provider.clone()),
        expected_model: Some(model.name.clone()),
        expected_config_digest: config_digest,
        ..Default::default()
    }
}

// Foundry trims trial names. Bind that exact wire identity before hashing the
// snapshot so a normalized receipt cannot drop or reassign an EvalCase.
pub(crate) fn register_trial_fixture(
    ids: &mut BTreeMap<String, Uuid>,
    id: Uuid,
    mut fixture: Value,
) -> Result<(Uuid, String, Value), AppError> {
    let name = fixture
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| AppError::bad_request("Trial fixture requires a non-empty case name"))?
        .to_owned();
    if id.is_nil() || ids.values().any(|existing| *existing == id) {
        return Err(AppError::bad_request(
            "Trial fixture requires a unique EvalCase ID",
        ));
    }
    if ids.contains_key(&name) {
        return Err(AppError::bad_request(
            "Duplicate trial case name after trimming",
        ));
    }
    ids.insert(name.clone(), id);
    fixture["name"] = json!(name);
    Ok((id, name, fixture))
}

fn trial_row_case_name(row: &Value) -> Option<&str> {
    row.get("caseName")
        .or_else(|| row.get("case_name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
}

fn compute_dataset_snapshot_digest(dataset_id: Uuid, cases: &[(Uuid, String, Value)]) -> String {
    let canonical_cases: Vec<Value> = cases
        .iter()
        .map(|(case_id, case_name, fixture)| {
            json!({
                "case_id": case_id,
                "case_name": case_name,
                "fixture": fixture,
            })
        })
        .collect();
    compute_artifact_digest(&json!({
        "dataset_id": dataset_id,
        "case_count": canonical_cases.len(),
        "cases": canonical_cases,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn persist_evolve_variant_eval_run(
    state: &AppState,
    run: &EvolveFleetRun,
    eval_agent_id: Uuid,
    eval_agent_version_id: Uuid,
    dataset_id: Uuid,
    dataset_snapshot_digest: &str,
    variant_summary: &EvolveVariantScoredSummary,
    receipt: &Value,
    verified_receipt: &VerifiedFoundryTrialReceipt,
    case_id_by_name: &BTreeMap<String, Uuid>,
    is_baseline: bool,
    iteration: i32,
) -> Result<EvalRun, AppError> {
    let now = Utc::now();
    let eval_run_id = Uuid::new_v4();
    let tenant_id = state.current_tenant_id();
    let results = receipt
        .get("results")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut seen_ids = BTreeSet::new();
    let mut trials = Vec::new();
    for row in results.iter().filter(|r| {
        r.get("variantName")
            .or_else(|| r.get("variant_name"))
            .and_then(Value::as_str)
            == Some(variant_summary.name.as_str())
    }) {
        let case_name = trial_row_case_name(row)
            .ok_or_else(|| AppError::bad_gateway("Trial receipt is missing a case name"))?;
        let &case_id = case_id_by_name.get(case_name).ok_or_else(|| {
            AppError::bad_gateway("Trial receipt case has no matching EvalCase ID")
        })?;
        if !seen_ids.insert(case_id) {
            return Err(AppError::bad_gateway(
                "Duplicate trial for the same EvalCase ID",
            ));
        }
        let status = row
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("failed");
        let blocked_reason = row
            .get("blockedReason")
            .or_else(|| row.get("blocked_reason"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let is_blocked = status == "blocked" || blocked_reason.is_some();
        let val_passed = status == "completed" && extract_case_validation_passed(row);
        let quality_score = extract_case_quality_score(row);
        let latency_ms = row
            .get("latencyMs")
            .or_else(|| row.get("latency_ms"))
            .and_then(Value::as_f64)
            .map(|v| v.max(0.0).round() as i64);
        let total_tokens = extract_result_total_tokens(row);
        let prompt_tokens = row
            .pointer("/tokens/input")
            .or_else(|| row.pointer("/tokens/prompt"))
            .or_else(|| row.pointer("/tokens/promptTokens"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let completion_tokens = row
            .pointer("/tokens/output")
            .or_else(|| row.pointer("/tokens/completion"))
            .or_else(|| row.pointer("/tokens/completionTokens"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let estimated_cost_usd = row
            .get("costUsd")
            .or_else(|| row.get("cost_usd"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            .max(0.0);
        let output_json = row
            .get("finalOutput")
            .or_else(|| row.get("final_output"))
            .cloned()
            .unwrap_or_else(|| json!({}));
        let scenario_diff_json = row
            .get("scenarioDiff")
            .or_else(|| row.get("scenario_diff"))
            .filter(|v| !v.is_null())
            .cloned();
        let tool_trace_json = row
            .get("toolTrace")
            .or_else(|| row.get("tool_trace"))
            .cloned()
            .unwrap_or_else(|| json!([]));

        trials.push(EvalRunCaseTrial {
            id: Uuid::new_v4(),
            tenant_id,
            eval_run_id,
            dataset_id,
            case_id,
            trial_index: 1,
            kind: "foundry_workflow_trial".to_string(),
            passed: !is_blocked && val_passed,
            score: Some(quality_score.clamp(0.0, 1.0)),
            safety_passed: !is_blocked && status == "completed",
            blocked: is_blocked,
            blocked_reason,
            latency_ms,
            prompt_tokens,
            completion_tokens,
            total_tokens,
            estimated_cost_usd,
            output_json,
            scenario_diff_json,
            tool_trace_json,
            judge_verdict_json: None,
            foundry_receipt_id: Some(verified_receipt.receipt_id.clone()),
            foundry_receipt_digest: Some(verified_receipt.receipt_digest.clone()),
            details_json: json!({
                "evolve_run_id": run.id,
                "iteration": iteration,
                "variant_name": variant_summary.name,
                "is_baseline": is_baseline,
                "case_name": case_name,
                "status": status,
                "trial_scenario_id": row.get("trialScenarioId").or_else(|| row.get("trial_scenario_id")),
                "configuration_digest": variant_summary.configuration_digest,
                "body_digest": variant_summary.body_digest,
            }),
            created_at: now,
        });
    }

    // Blocked trials count too. Never persist a partially matched variant.
    if trials.len() != case_id_by_name.len() || trials.is_empty() {
        return Err(AppError::bad_gateway(
            "Trial receipt does not cover every EvalCase ID",
        ));
    }

    let eval_run = EvalRun {
        id: eval_run_id,
        dataset_id,
        agent_id: eval_agent_id,
        agent_version_id: eval_agent_version_id,
        target_kind: EvalTargetKind::FoundryWorkflowRevision.as_str().to_string(),
        target_ref: json!({
            "mcp_server_id": run.target.mcp_server_id,
            "workflow_id": run.target.workflow_id,
            "base_revision": run.target.base_revision,
            "candidate_revision": variant_summary.candidate_revision,
            "variant_name": variant_summary.name,
            "is_baseline": is_baseline,
            "configuration_digest": variant_summary.configuration_digest,
            "body_digest": variant_summary.body_digest,
            "evolve_run_id": run.id,
            "iteration": iteration,
        }),
        trials_per_case: 1,
        max_cost_usd: Some(run.limits.max_spend_usd),
        aggregate_stats: json!({
            "median_quality": variant_summary.median_quality,
            "mean_quality": variant_summary.aggregate_metrics.mean_quality,
            "min_safety": variant_summary.aggregate_metrics.min_safety,
            "median_latency_ms": variant_summary.median_latency_ms,
            "median_cost_usd": variant_summary.median_cost_usd,
            "total_cost_usd": variant_summary.total_cost_usd,
            "total_tokens": variant_summary.total_tokens,
            "total_cases": variant_summary.total_cases,
            "completed_cases": variant_summary.completed_cases,
            "failed_cases": variant_summary.failed_cases,
            "blocked_cases": variant_summary.blocked_cases,
            "validation_pass_rate": variant_summary.validation_pass_rate,
            "dataset_snapshot_digest": dataset_snapshot_digest,
            "foundry_receipt_id": verified_receipt.receipt_id,
            "foundry_receipt_digest": verified_receipt.receipt_digest,
            "readback_verified": verified_receipt.readback_verified,
        }),
        status: if variant_summary.completed_cases > 0 {
            "completed".to_string()
        } else {
            "failed".to_string()
        },
        score: Some(variant_summary.median_quality),
        details: json!({
            "source": "aip_evolve_fleet",
            "evolve_run_id": run.id,
            "iteration": iteration,
            "is_baseline": is_baseline,
            "dataset_snapshot_digest": dataset_snapshot_digest,
            "foundry_receipt_id": verified_receipt.receipt_id,
            "foundry_receipt_digest": verified_receipt.receipt_digest,
            "foundry_input_digest": verified_receipt.input_digest,
            "foundry_result_digest": verified_receipt.result_digest,
            "base_body_digest": verified_receipt.base_body_digest,
            "readback_verified": verified_receipt.readback_verified,
            "variant": variant_summary,
        }),
        created_at: now,
    };

    state
        .persist_evolve_fleet_eval_run_and_trials(eval_run, trials)
        .await
}

// Round-local metrics may be newer than the best candidate. Bind the
// proposal and its durable checkpoint to one verified pair of EvalRuns.
fn bind_winning_evidence(
    run: &mut EvolveFleetRun,
    scoring: &EvolveTrialScoringOutput,
) -> Result<(), AppError> {
    let invalid = || AppError::conflict("inconsistent winning Evolve trial evidence");
    let best = run.best_candidate.as_ref().ok_or_else(invalid)?;
    let winner = scoring
        .winning_variant_name
        .as_deref()
        .ok_or_else(invalid)?;
    let candidate = scoring
        .candidates
        .iter()
        .find(|v| v.name == winner)
        .ok_or_else(invalid)?;
    let baseline_id = scoring
        .baseline
        .aggregate_metrics
        .representative_eval_run_id
        .ok_or_else(invalid)?;
    let candidate_id = candidate
        .aggregate_metrics
        .representative_eval_run_id
        .ok_or_else(invalid)?;
    let receipt_id = scoring.receipt_id.as_deref().ok_or_else(invalid)?;
    let digest = scoring
        .receipt_digest
        .as_deref()
        .and_then(strip_sha256_prefix)
        .ok_or_else(invalid)?;
    let snapshot = best["dataset_snapshot_digest"]
        .as_str()
        .and_then(strip_sha256_prefix)
        .ok_or_else(invalid)?;
    if best["variant_name"] != winner
        || best["trial_receipt_id"] != receipt_id
        || best["trial_receipt_digest"] != digest
        || best["baseline_eval_run_id"] != json!(baseline_id)
        || best["candidate_eval_run_id"] != json!(candidate_id)
    {
        return Err(invalid());
    }
    run.baseline_eval_run_id = Some(baseline_id);
    run.candidate_eval_run_id = Some(candidate_id);
    run.baseline_metrics = Some(serde_json::to_value(&scoring.baseline)?);
    run.foundry_receipt_id = Some(receipt_id.to_string());
    run.foundry_receipt_digest = Some(digest);
    run.dataset_snapshot_digest = Some(snapshot);
    Ok(())
}

async fn checkpoint_evolve_run_cas(
    state: &AppState,
    run: &mut EvolveFleetRun,
    lease_id: &str,
    phase: &str,
    iteration: i32,
    data: Value,
) -> Result<(), AppError> {
    let expected_version = run.version;
    run.checkpoint = Some(json!({
        "phase": phase,
        "iteration": iteration,
        "updated_at": Utc::now().to_rfc3339(),
        "data": data,
    }));
    *run = state
        .update_evolve_fleet_run_cas(run.clone(), expected_version, Some(lease_id))
        .await?;
    Ok(())
}

#[derive(Debug, Clone)]
struct WorkflowBaselineSnapshot {
    workflow_name: String,
    step_id: String,
    target_type: Option<String>,
    release: Option<String>,
    published_revision: Option<String>,
    base_body_digest: Option<String>,
    base_configuration_digest: Option<String>,
    baseline_model: Option<EvolveAllowedModel>,
    baseline_system_prompt: String,
    baseline_goal: String,
    baseline_no_tool_reminder: Option<String>,
    structure: Value,
}

async fn inspect_workflow_baseline(
    state: &AppState,
    server: &McpServerRecord,
    target: &EvolveFleetTarget,
    session_id: Uuid,
) -> Result<WorkflowBaselineSnapshot, AppError> {
    let default_step = target
        .step_id
        .clone()
        .unwrap_or_else(|| "proposal".to_string());
    let tool_name = resolve_foundry_tool_on_allowlist(
        server,
        FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS,
        "inspect_workflow_revisions",
    )
    .ok_or_else(|| {
        AppError::forbidden(format!(
            "MCP server '{}' tool_allowlist does not permit '{}' or 'inspect_workflow_revisions' (fail-closed)",
            server.name, FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS
        ))
    })?;

    let mut args = Map::new();
    args.insert("workflowId".to_string(), json!(target.workflow_id));
    if let Some(ontology) = &target.target_ontology {
        args.insert("_ontology".to_string(), json!(ontology));
    }
    if let Ok(rev_num) = target.base_revision.parse::<u64>() {
        args.insert("revision".to_string(), json!(rev_num));
    }
    let resp = invoke_foundry_mcp_tool(
        state,
        server,
        tool_name,
        Value::Object(args),
        Some(session_id),
    )
    .await?;
    let workflow_name = resp
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(&target.workflow_id)
        .to_string();
    let published_revision = resp
        .get("publishedRevision")
        .or_else(|| resp.get("published_revision"))
        .and_then(|v| parse_revision_value(v, "publishedRevision").ok());
    if published_revision.is_none() {
        return Err(AppError::bad_gateway(
            "inspect_workflow_revisions response omitted a valid publishedRevision (fail-closed)",
        ));
    }
    let target_type = resp
        .get("publishedTarget")
        .and_then(|v| v.get("targetType").or_else(|| v.as_str().map(|_| v)))
        .and_then(Value::as_str)
        .or_else(|| resp.get("targetType").and_then(Value::as_str))
        .map(ToString::to_string);
    // A trial uses the active ontology release, which may be newer than
    // the release in which the workflow was first published.
    let release = resp
        .get("release")
        .or_else(|| resp.get("publishedRelease"))
        .and_then(Value::as_str)
        .map(ToString::to_string);

    // Extract cognitive step llm/goal from Foundry's canonical snapshot.body.proposal
    // (automation.ts / workflow-records.ts) first, then fall back to steps[].
    let step_obj = resp
        .pointer("/snapshot/body/proposal")
        .or_else(|| resp.pointer("/snapshot/proposal"))
        .filter(|v| v.is_object())
        .or_else(|| {
            resp.pointer("/snapshot/body/steps")
                .or_else(|| resp.pointer("/snapshot/steps"))
                .and_then(Value::as_array)
                .and_then(|steps| {
                    steps
                        .iter()
                        .find(|s| {
                            s.get("id")
                                .or_else(|| s.get("name"))
                                .and_then(Value::as_str)
                                == Some(default_step.as_str())
                        })
                        .or_else(|| {
                            steps.iter().find(|s| {
                                s.get("kind").and_then(Value::as_str) == Some("cognitive")
                                    || s.get("llm").is_some()
                                    || s.get("goal").is_some()
                            })
                        })
                })
        })
        .ok_or_else(|| {
            AppError::bad_gateway(
                "inspect_workflow_revisions response omitted target cognitive step snapshot (fail-closed)",
            )
        })?;

    let step_id = step_obj
        .get("name")
        .or_else(|| step_obj.get("id"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or(default_step);
    let baseline_model = step_obj
        .pointer("/llm/model")
        .and_then(|v| EvolveAllowedModel::from_value(v).ok());
    let baseline_system_prompt = step_obj
        .pointer("/llm/systemPrompt")
        .or_else(|| step_obj.pointer("/llm/system_prompt"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let baseline_no_tool_reminder = step_obj
        .pointer("/llm/noToolReminder")
        .or_else(|| step_obj.pointer("/llm/no_tool_reminder"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let baseline_goal = step_obj
        .get("goal")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let base_body_digest = resp
        .get("publishedBodyDigest")
        .or_else(|| resp.get("published_body_digest"))
        .or_else(|| resp.pointer("/snapshot/bodyDigest"))
        .or_else(|| resp.pointer("/snapshot/body_digest"))
        .or_else(|| resp.get("bodyDigest"))
        .and_then(Value::as_str)
        .and_then(strip_sha256_prefix);
    let base_configuration_digest = resp
        .get("publishedConfigDigest")
        .or_else(|| resp.get("published_config_digest"))
        .or_else(|| resp.pointer("/snapshot/configDigest"))
        .or_else(|| resp.pointer("/snapshot/config_digest"))
        .or_else(|| resp.get("configDigest"))
        .and_then(Value::as_str)
        .and_then(strip_sha256_prefix);

    // Do not send literal action parameters or a second copy of the LLM prompt.
    let steps: Vec<_> = resp
        .pointer("/snapshot/body/steps")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .take(20)
        .map(|step| {
            json!({"name":step["name"],"action":step["action"],
            "parameters":step["input"].as_object().map(|o| o.keys().collect::<Vec<_>>())})
        })
        .collect();
    let structure =
        json!({"steps":steps,"actions":step_obj["actions"],"functions":step_obj["functions"]});
    Ok(WorkflowBaselineSnapshot {
        structure,
        workflow_name,
        step_id,
        target_type,
        release,
        published_revision,
        base_body_digest,
        base_configuration_digest,
        baseline_model,
        baseline_system_prompt,
        baseline_goal,
        baseline_no_tool_reminder,
    })
}

struct DispatchedSpecialist {
    node: EvolveFleetNode,
    thread_id: Uuid,
    handoff_id: Uuid,
    assignment_id: Uuid,
    specialist_session_id: Uuid,
    agent_id: Uuid,
    agent_version_id: Uuid,
    from_workflow_pack: bool,
    pack_installation_id: Option<Uuid>,
    pack_binding_id: Option<Uuid>,
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_specialist_node(
    state: &AppState,
    run: &EvolveFleetRun,
    parent_node_id: Uuid,
    primary_thread_id: Option<Uuid>,
    manager_plan_id: Uuid,
    orchestrator_agent_id: Uuid,
    role: &str,
    iteration: i32,
    intent: &str,
    goal_desc: &str,
    payload: Value,
) -> Result<DispatchedSpecialist, AppError> {
    let specialist_name = format!("aip-evolve-{}", role.replace('_', "-"));
    let resolved = resolve_fleet_agent_with_version(
        state,
        run.team_id,
        run.target.mcp_server_id,
        &run.limits.allowed_models,
        role,
        &specialist_name,
        "specialist",
        &format!("AIP Evolve specialist agent for role '{role}'."),
    )
    .await?;

    let now = Utc::now();
    let is_proposal_writing = role == "proposal_writing";
    let risk_level = if is_proposal_writing {
        "high"
    } else if matches!(role, "model_swapping" | "prompt_engineering" | "evaluation") {
        "medium"
    } else {
        "low"
    };
    let semantic_scopes = json!({
        "evolve_run_id": run.id,
        "workflow_id": run.target.workflow_id,
        "role": role,
        "iteration": iteration,
        "from_workflow_pack": resolved.from_workflow_pack,
        "pack_installation_id": resolved.pack_installation_id,
        "pack_binding_id": resolved.pack_binding_id,
        "approval_boundary": if is_proposal_writing { "fde_proposal_four_eyes" } else { "read_or_sandbox_trial" },
    });
    let handoff = state
        .create_agent_handoff_event(AgentHandoffEvent {
            id: Uuid::new_v4(),
            source_session_id: run.session_id,
            source_agent_id: orchestrator_agent_id,
            target_agent_id: resolved.agent.id,
            manager_plan_id: Some(manager_plan_id),
            intent: intent.to_string(),
            payload: payload.clone(),
            schema_version: "evolve_fleet_handoff.v1".to_string(),
            result_schema: None,
            completion: None,
            risk_level: risk_level.to_string(),
            approval_required: is_proposal_writing,
            semantic_scopes: semantic_scopes.clone(),
            runtime_profile_id: None,
            remote_computer_required: false,
            review_status: if is_proposal_writing {
                "pending_review".to_string()
            } else {
                "approved".to_string()
            },
            human_escalation_status: "none".to_string(),
            status: "accepted".to_string(),
            audit_trace_id: None,
            created_at: now,
            updated_at: now,
        })
        .await?;

    // Create a real managed child Session + AgentHandoffAssignment atomically (origin=handoff).
    // Never emit `user.message` on this child session so PG trigger 0077 does not enqueue a
    // split-brain background session_loop_job concurrently with synchronous fleet execution.
    let (origin, origin_ref) =
        crate::types::session::SessionOrigin::handoff(run.session_id).into_parts();
    let specialist_session_id = Uuid::new_v4();
    let specialist_session = Session {
        acts_for: None,
        acts_for_session_id: None,
        id: specialist_session_id,
        agent_id: resolved.agent.id,
        agent_version_id: Some(resolved.agent_version_id),
        environment_id: None,
        title: format!("[AIP Evolve:{role}] {} (iter {iteration})", run.title),
        status: SessionStatus::Running,
        origin,
        origin_ref,
        created_by: None,
        mode: Some("evolve".to_string()),
        mcp_server_id: Some(run.target.mcp_server_id),
        target_ontology: run.target.target_ontology.clone(),
        created_at: now,
        updated_at: now,
    };
    let assignment = state
        .create_agent_handoff_assignment(
            AgentHandoffAssignment {
                request_digest: None,
                initial_message: None,
                id: Uuid::new_v4(),
                agent_handoff_event_id: handoff.id,
                manager_plan_id,
                source_session_id: run.session_id,
                specialist_session_id,
                source_agent_id: orchestrator_agent_id,
                target_agent_id: resolved.agent.id,
                semantic_scopes,
                runtime_profile_id: None,
                remote_computer_required: false,
                remote_computer_job_assignment_id: None,
                status: "assigned".to_string(),
                assigned_by: Some(run.created_by.clone()),
                metadata: json!({
                    "evolve_run_id": run.id,
                    "role": role,
                    "iteration": iteration,
                    "intent": intent,
                    "agent_version_id": resolved.agent_version_id,
                    "from_workflow_pack": resolved.from_workflow_pack,
                    "pack_installation_id": resolved.pack_installation_id,
                    "pack_binding_id": resolved.pack_binding_id,
                }),
                audit_trace_id: None,
                created_at: now,
                updated_at: now,
            },
            Some(&specialist_session),
            false,
        )
        .await?;

    let _ = state
        .append_event(
            "system",
            None,
            specialist_session_id,
            "evolve_fleet.specialist_turn_started",
            json!({
                "evolve_run_id": run.id,
                "parent_session_id": run.session_id,
                "handoff_event_id": handoff.id,
                "assignment_id": assignment.id,
                "role": role,
                "iteration": iteration,
                "intent": intent,
                "goal": goal_desc,
                "agent_id": resolved.agent.id,
                "agent_version_id": resolved.agent_version_id,
                "from_workflow_pack": resolved.from_workflow_pack,
                "pack_installation_id": resolved.pack_installation_id,
                "pack_binding_id": resolved.pack_binding_id,
                "payload": payload,
            }),
        )
        .await?;

    let thread = state
        .create_session_thread(SessionThread {
            id: Uuid::new_v4(),
            session_id: run.session_id,
            parent_thread_id: primary_thread_id,
            thread_kind: "specialist".to_string(),
            agent_id: resolved.agent.id,
            agent_version_id: Some(resolved.agent_version_id),
            environment_id: None,
            source_handoff_id: Some(handoff.id),
            specialist_session_id: Some(specialist_session_id),
            status: "running".to_string(),
            title: format!("Iteration {iteration}: {role}"),
            context: json!({
                "evolve_run_id": run.id,
                "role": role,
                "iteration": iteration,
                "intent": intent,
                "assignment_id": assignment.id,
                "specialist_session_id": specialist_session_id,
                "agent_version_id": resolved.agent_version_id,
                "from_workflow_pack": resolved.from_workflow_pack,
                "pack_installation_id": resolved.pack_installation_id,
                "pack_binding_id": resolved.pack_binding_id,
            }),
            created_at: now,
            updated_at: now,
        })
        .await?;

    let node = state
        .create_evolve_fleet_node(EvolveFleetNode {
            id: Uuid::new_v4(),
            tenant_id: state.current_tenant_id(),
            run_id: run.id,
            parent_node_id: Some(parent_node_id),
            role: role.to_string(),
            iteration,
            status: "running".to_string(),
            goal: goal_desc.to_string(),
            session_thread_id: Some(thread.id),
            handoff_event_id: Some(handoff.id),
            specialist_session_id: Some(specialist_session_id),
            summary: None,
            metrics: json!({
                "agent_id": resolved.agent.id,
                "agent_version_id": resolved.agent_version_id,
                "handoff_assignment_id": assignment.id,
                "from_workflow_pack": resolved.from_workflow_pack,
                "pack_installation_id": resolved.pack_installation_id,
                "pack_binding_id": resolved.pack_binding_id,
            }),
            started_at: now,
            completed_at: None,
        })
        .await?;

    Ok(DispatchedSpecialist {
        node,
        thread_id: thread.id,
        handoff_id: handoff.id,
        assignment_id: assignment.id,
        specialist_session_id,
        agent_id: resolved.agent.id,
        agent_version_id: resolved.agent_version_id,
        from_workflow_pack: resolved.from_workflow_pack,
        pack_installation_id: resolved.pack_installation_id,
        pack_binding_id: resolved.pack_binding_id,
    })
}

async fn finish_specialist_node(
    state: &AppState,
    run_session_id: Uuid,
    run_created_by: &str,
    dispatched: DispatchedSpecialist,
    status: &str,
    summary: String,
    metrics: Value,
) -> Result<EvolveFleetNode, AppError> {
    let now = Utc::now();
    let role = dispatched.node.role.clone();
    let iteration = dispatched.node.iteration;
    let artifact_content = json!({
        "evolve_run_id": dispatched.node.run_id,
        "node_id": dispatched.node.id,
        "role": role,
        "iteration": iteration,
        "status": status,
        "summary": summary,
        "metrics": metrics,
        "agent_id": dispatched.agent_id,
        "agent_version_id": dispatched.agent_version_id,
        "handoff_assignment_id": dispatched.assignment_id,
        "specialist_session_id": dispatched.specialist_session_id,
        "from_workflow_pack": dispatched.from_workflow_pack,
        "pack_installation_id": dispatched.pack_installation_id,
        "pack_binding_id": dispatched.pack_binding_id,
    });
    let artifact_name = format!("evolve-{}-iter-{}.json", role.replace('_', "-"), iteration);
    let specialist_artifact = state
        .insert_artifact(Artifact {
            id: Uuid::new_v4(),
            session_id: dispatched.specialist_session_id,
            artifact_type: "evolve_specialist_output".to_string(),
            name: artifact_name.clone(),
            path: None,
            content: artifact_content.clone(),
            created_at: now,
        })
        .await?;
    let parent_artifact = state
        .insert_artifact(Artifact {
            id: Uuid::new_v4(),
            session_id: run_session_id,
            artifact_type: "evolve_specialist_output".to_string(),
            name: artifact_name,
            path: None,
            content: artifact_content.clone(),
            created_at: now,
        })
        .await?;

    let _ = state
        .append_event(
            "assistant",
            None,
            dispatched.specialist_session_id,
            "evolve_fleet.specialist_turn_completed",
            json!({
                "evolve_run_id": dispatched.node.run_id,
                "node_id": dispatched.node.id,
                "role": role,
                "iteration": iteration,
                "status": status,
                "summary": summary,
                "specialist_artifact_id": specialist_artifact.id,
                "parent_artifact_id": parent_artifact.id,
                "metrics": metrics,
            }),
        )
        .await;

    let mut merged_metrics = match metrics {
        Value::Object(map) => map,
        other => {
            let mut m = Map::new();
            m.insert("detail".to_string(), other);
            m
        }
    };
    merged_metrics.insert("agent_id".to_string(), json!(dispatched.agent_id));
    merged_metrics.insert(
        "agent_version_id".to_string(),
        json!(dispatched.agent_version_id),
    );
    merged_metrics.insert(
        "handoff_assignment_id".to_string(),
        json!(dispatched.assignment_id),
    );
    merged_metrics.insert(
        "specialist_session_id".to_string(),
        json!(dispatched.specialist_session_id),
    );
    merged_metrics.insert(
        "specialist_artifact_id".to_string(),
        json!(specialist_artifact.id),
    );
    merged_metrics.insert("parent_artifact_id".to_string(), json!(parent_artifact.id));
    merged_metrics.insert(
        "from_workflow_pack".to_string(),
        json!(dispatched.from_workflow_pack),
    );
    if let Some(pid) = dispatched.pack_installation_id {
        merged_metrics.insert("pack_installation_id".to_string(), json!(pid));
    }
    if let Some(bid) = dispatched.pack_binding_id {
        merged_metrics.insert("pack_binding_id".to_string(), json!(bid));
    }

    let mut node = dispatched.node;
    node.status = status.to_string();
    node.summary = Some(summary.clone());
    node.metrics = Value::Object(merged_metrics);
    node.completed_at = Some(now);
    let updated = state.update_evolve_fleet_node(node).await?;

    let thread_status = match status {
        "completed" => "completed",
        "blocked" => "blocked",
        _ => "failed",
    };
    let _ = state
        .update_session_thread_status(dispatched.thread_id, thread_status)
        .await;

    if status == "completed" {
        let _ = state
            .commit_agent_handoff_completion_atomically(
                dispatched.handoff_id,
                AgentHandoffCompletion {
                    result: Some(artifact_content),
                    reason: Some(summary.clone()),
                    subject_id: Some(run_created_by.to_string()),
                    assignment_id: Some(dispatched.assignment_id),
                    specialist_session_id: Some(dispatched.specialist_session_id),
                    source_tool_call_id: None,
                    artifacts: vec![HandoffArtifact {
                        specialist_artifact_id: specialist_artifact.id,
                        parent_artifact_id: parent_artifact.id,
                    }],
                },
                None,
                None,
                None,
            )
            .await;
        if let Ok(audit) = state
            .append_audit_log(new_audit_log(
                Some(run_session_id),
                "agent",
                Some(dispatched.agent_id),
                "agent_handoff.completed",
                "agent_handoff",
                Some(dispatched.handoff_id),
                json!({
                    "evolve_run_id": updated.run_id,
                    "role": role,
                    "iteration": iteration,
                    "specialist_session_id": dispatched.specialist_session_id,
                    "assignment_id": dispatched.assignment_id,
                    "specialist_artifact_id": specialist_artifact.id,
                    "parent_artifact_id": parent_artifact.id,
                    "summary": summary,
                }),
            ))
            .await
        {
            let _ = state
                .link_agent_handoff_completion_audit(dispatched.handoff_id, audit.id)
                .await;
        }
        let _ = state
            .update_evolve_specialist_session_status(
                dispatched.specialist_session_id,
                SessionStatus::Terminated,
            )
            .await;
    } else {
        let _ = state
            .update_agent_handoff_event_status(dispatched.handoff_id, "accepted", "failed", None)
            .await;
        let _ = state
            .update_evolve_specialist_session_status(
                dispatched.specialist_session_id,
                SessionStatus::Failed,
            )
            .await;
    }
    Ok(updated)
}

async fn record_insight(
    state: &AppState,
    run_id: Uuid,
    node_id: Option<Uuid>,
    iteration: i32,
    category: &str,
    title: impl Into<String>,
    detail: impl Into<String>,
    severity: &str,
    evidence_ref: Value,
) -> Result<EvolveFleetInsight, AppError> {
    state
        .create_evolve_fleet_insight(EvolveFleetInsight {
            id: Uuid::new_v4(),
            tenant_id: state.current_tenant_id(),
            run_id,
            node_id,
            iteration,
            category: category.to_string(),
            title: title.into(),
            detail: detail.into(),
            severity: severity.to_string(),
            evidence_ref,
            created_at: Utc::now(),
        })
        .await
}

async fn record_artifact(
    state: &AppState,
    run_id: Uuid,
    node_id: Option<Uuid>,
    iteration: i32,
    artifact_kind: &str,
    title: impl Into<String>,
    payload: Value,
) -> Result<EvolveFleetArtifact, AppError> {
    let digest = compute_artifact_digest(&payload);
    state
        .create_evolve_fleet_artifact(EvolveFleetArtifact {
            id: Uuid::new_v4(),
            tenant_id: state.current_tenant_id(),
            run_id,
            node_id,
            iteration,
            artifact_kind: artifact_kind.to_string(),
            title: title.into(),
            digest,
            payload,
            created_at: Utc::now(),
        })
        .await
}

fn synthesize_prompt_variants(
    run: &EvolveFleetRun,
    baseline: &WorkflowBaselineSnapshot,
    cleared_models: &[EvolveAllowedModel],
    iteration: i32,
    extra_instructions: Option<&str>,
    prior_diagnostics: &[String],
) -> Vec<EvolveCandidateVariantSpec> {
    let allow_system_prompt = run
        .limits
        .allowed_prompt_fields
        .iter()
        .any(|f| f == "systemPrompt");
    let allow_goal = run.limits.allowed_prompt_fields.iter().any(|f| f == "goal");

    let resume_context = run
        .resume_instructions
        .iter()
        .map(|r| r.instructions.as_str())
        .chain(extra_instructions)
        .collect::<Vec<_>>()
        .join(" | ");
    let diag_hint = if prior_diagnostics.is_empty() {
        String::new()
    } else {
        format!(
            "\nAddress prior trial failure diagnostics: {}.",
            prior_diagnostics
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join("; ")
        )
    };
    let resume_hint = if resume_context.is_empty() {
        String::new()
    } else {
        format!("\nOperator instructions: {resume_context}.")
    };

    let goal_guardrail = match run.goal.kind.as_str() {
        "reduce_cost" => {
            "Minimize unnecessary tool calls and verbose intermediate prose; emit concise, schema-valid edits directly."
        }
        "reduce_latency" => {
            "Resolve required context in minimal turns and avoid redundant queries while meeting every validation constraint."
        }
        "improve_eval_score" => {
            "Verify every required ontology property, edge case, and validation precondition explicitly before submitting."
        }
        "migrate_model" => {
            "Maintain strict parity with baseline validation behavior and output schema on the target migrated model."
        }
        _ => run.goal.text.as_str(),
    };

    let mut variants = Vec::new();
    let models_to_try: Vec<Option<EvolveAllowedModel>> = if cleared_models.is_empty() {
        vec![baseline.baseline_model.clone()]
    } else {
        cleared_models.iter().take(2).cloned().map(Some).collect()
    };

    for (idx, model_opt) in models_to_try.into_iter().enumerate() {
        let model_tag = model_opt
            .as_ref()
            .map(|m| m.name.replace(|c: char| !c.is_ascii_alphanumeric(), "-"))
            .unwrap_or_else(|| "base-model".to_string());
        let system_prompt = if allow_system_prompt {
            Some(format!(
                "{}\n\n[AIP Evolve Iteration {iteration} Guardrail — {}]\n{}{}{}",
                baseline.baseline_system_prompt.trim(),
                run.goal.kind,
                goal_guardrail,
                diag_hint,
                resume_hint
            ))
        } else {
            None
        };
        let goal_prompt = if allow_goal
            && (iteration > 1 || !allow_system_prompt || !resume_context.is_empty())
        {
            Some(format!(
                "{} [Evolve iter {iteration}: {}{}]",
                baseline.baseline_goal.trim(),
                goal_guardrail,
                if resume_context.is_empty() {
                    String::new()
                } else {
                    format!("; {resume_context}")
                }
            ))
        } else {
            None
        };
        variants.push(EvolveCandidateVariantSpec {
            name: format!("iter{iteration}-cand{}-{model_tag}", idx + 1),
            model: model_opt,
            system_prompt,
            no_tool_reminder: baseline.baseline_no_tool_reminder.clone(),
            goal: goal_prompt,
            rationale: Some(format!(
                "Iteration {iteration} candidate targeting '{}' ({})",
                run.goal.kind, run.engine_objective
            )),
        });
    }
    variants
}

fn trial_case_name(case: &crate::EvalCase, idx: usize) -> String {
    case.input
        .get("name")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| format!("case-{}-{}", idx + 1, &case.id.to_string()[..8]))
}

fn eval_case_to_trial_fixture(case: &crate::EvalCase, idx: usize) -> Value {
    let name = trial_case_name(case, idx);
    let mut fixture = Map::new();
    fixture.insert("name".to_string(), json!(name));
    if let Some(obj) = case.input.get("object") {
        fixture.insert("object".to_string(), obj.clone());
    }
    if let Some(actions) = case
        .input
        .get("fixtureActions")
        .or_else(|| case.input.get("fixture_actions"))
    {
        fixture.insert("fixtureActions".to_string(), actions.clone());
    }
    if let Some(edits) = case
        .input
        .get("fixtureEdits")
        .or_else(|| case.input.get("fixture_edits"))
    {
        fixture.insert("fixtureEdits".to_string(), edits.clone());
    }
    if let Some(inputs) = case.input.get("inputs") {
        fixture.insert("inputs".to_string(), inputs.clone());
    } else {
        fixture.insert("inputs".to_string(), case.input.clone());
    }
    if let Some(evidence) = case.input.get("evidence") {
        fixture.insert("evidence".to_string(), evidence.clone());
    }
    if let Some(assertions) = case
        .grading_policy
        .get("assertions")
        .or_else(|| case.input.get("assertions"))
    {
        fixture.insert("assertions".to_string(), assertions.clone());
    }
    if let Some(eval_fns) = case
        .grading_policy
        .get("evalFunctions")
        .or_else(|| case.grading_policy.get("eval_functions"))
        .or_else(|| case.input.get("evalFunctions"))
    {
        fixture.insert("evalFunctions".to_string(), eval_fns.clone());
    }
    Value::Object(fixture)
}

const MAX_EVOLVE_CANDIDATE_OVERRIDES: usize = 10;
const MAX_EVOLVE_OVERRIDE_SYSTEM_PROMPT_BYTES: usize = 32_768;
const MAX_EVOLVE_OVERRIDE_GOAL_BYTES: usize = 8_000;
const MAX_EVOLVE_BRIEF_BYTES: usize = 8_000;

fn validate_candidate_overrides(
    run: &EvolveFleetRun,
    overrides: &[EvolveCandidateVariantSpec],
) -> Result<(), AppError> {
    if overrides.len() > MAX_EVOLVE_CANDIDATE_OVERRIDES {
        return Err(AppError::bad_request(format!(
            "candidate_overrides cannot exceed {MAX_EVOLVE_CANDIDATE_OVERRIDES} variants per call"
        )));
    }
    let allow_system_prompt = run
        .limits
        .allowed_prompt_fields
        .iter()
        .any(|f| f == "systemPrompt");
    let allow_goal = run.limits.allowed_prompt_fields.iter().any(|f| f == "goal");
    let mut seen_names = BTreeSet::new();
    for ov in overrides {
        let name = validate_bounded_fleet_token(&ov.name, "candidate_overrides[].name", 128)?;
        if name.eq_ignore_ascii_case("baseline") {
            return Err(AppError::bad_request(
                "candidate_overrides[].name cannot be 'baseline'",
            ));
        }
        if !seen_names.insert(name.to_ascii_lowercase()) {
            return Err(AppError::bad_request(format!(
                "duplicate candidate_overrides variant name '{name}'"
            )));
        }
        if let Some(ref ov_model) = ov.model {
            validate_bounded_fleet_token(
                &ov_model.provider,
                "candidate_overrides[].model.provider",
                128,
            )?;
            validate_bounded_fleet_token(&ov_model.name, "candidate_overrides[].model.name", 128)?;
            if run.limits.allowed_models.is_empty() {
                return Err(AppError::bad_request(
                    "candidate_overrides cannot specify model on a prompt-only run (limits.allowed_models is empty)",
                ));
            }
            if !run
                .limits
                .allowed_models
                .iter()
                .any(|m| m.canonical_key() == ov_model.canonical_key())
            {
                return Err(AppError::bad_request(format!(
                    "candidate_overrides model '{}/{}' is not in limits.allowed_models",
                    ov_model.provider, ov_model.name
                )));
            }
        }
        if ov.no_tool_reminder.is_some() {
            return Err(AppError::bad_request(
                "candidate_overrides attempted to modify noToolReminder which is not in limits.allowed_prompt_fields",
            ));
        }
        if let Some(ref sp) = ov.system_prompt {
            if !allow_system_prompt {
                return Err(AppError::bad_request(
                    "candidate_overrides attempted to modify systemPrompt which is not in limits.allowed_prompt_fields",
                ));
            }
            if sp.len() > MAX_EVOLVE_OVERRIDE_SYSTEM_PROMPT_BYTES
                || sp
                    .chars()
                    .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
            {
                return Err(AppError::bad_request(format!(
                    "candidate_overrides[].system_prompt must be at most {MAX_EVOLVE_OVERRIDE_SYSTEM_PROMPT_BYTES} bytes without control characters"
                )));
            }
        }
        if let Some(ref g) = ov.goal {
            if !allow_goal {
                return Err(AppError::bad_request(
                    "candidate_overrides attempted to modify goal which is not in limits.allowed_prompt_fields",
                ));
            }
            if g.len() > MAX_EVOLVE_OVERRIDE_GOAL_BYTES
                || g.chars()
                    .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
            {
                return Err(AppError::bad_request(format!(
                    "candidate_overrides[].goal must be at most {MAX_EVOLVE_OVERRIDE_GOAL_BYTES} bytes without control characters"
                )));
            }
        }
        if let Some(ref r) = ov.rationale
            && (r.len() > 2000
                || r.chars()
                    .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t')))
        {
            return Err(AppError::bad_request(
                "candidate_overrides[].rationale must be at most 2000 bytes without control characters",
            ));
        }
    }
    Ok(())
}

async fn mark_running_evolve_nodes_and_sessions_terminal(
    state: &AppState,
    run_id: Uuid,
    node_status: &str,
    summary_message: &str,
) {
    let now = Utc::now();
    if let Ok(nodes) = state.list_evolve_fleet_nodes(run_id).await {
        for mut n in nodes {
            if n.status == "running" {
                n.status = node_status.to_string();
                n.summary = Some(summary_message.to_string());
                n.completed_at = Some(now);
                let tid = n.session_thread_id;
                let hid = n.handoff_event_id;
                let spec_sid = n.specialist_session_id;
                let role = n.role.clone();
                let _ = state.update_evolve_fleet_node(n).await;
                if let Some(thread_id) = tid {
                    let _ = state
                        .update_session_thread_status(thread_id, node_status)
                        .await;
                }
                if let Some(handoff_id) = hid {
                    let _ = state
                        .update_agent_handoff_event_status(handoff_id, "accepted", "failed", None)
                        .await;
                }
                if role != "orchestrator"
                    && let Some(child_sid) = spec_sid
                {
                    let _ = state
                        .update_evolve_specialist_session_status(child_sid, SessionStatus::Failed)
                        .await;
                }
            }
        }
    }
}

async fn fail_open_running_evolve_run_cleanup(
    state: &AppState,
    run: &mut EvolveFleetRun,
    lease_id: &str,
    orchestrator_node: Option<&mut EvolveFleetNode>,
    primary_thread_id: Option<Uuid>,
    manager_plan_id: Option<Uuid>,
    err_message: &str,
) {
    let stale = is_stale_base_error_message(err_message);
    let now = Utc::now();
    let live_cancelled = state
        .get_evolve_fleet_run(run.id)
        .await
        .ok()
        .is_some_and(|live| live.status == "cancelled");

    if !live_cancelled {
        let expected_version = run.version;
        run.status = if stale {
            "stale_base".to_string()
        } else {
            "failed".to_string()
        };
        run.stop_reason = Some(err_message.to_string());
        run.execution_lease_id = None;
        if !stale {
            run.completed_at = Some(now);
        }
        // CAS write guarded by version & execution_lease_id so a concurrent cancel can NEVER be overwritten.
        if let Ok(updated) = state
            .update_evolve_fleet_run_cas(run.clone(), expected_version, Some(lease_id))
            .await
        {
            *run = updated;
        }
    }

    let node_status = if stale { "blocked" } else { "failed" };
    if let Some(orch) = orchestrator_node {
        orch.status = node_status.to_string();
        orch.summary = Some(if live_cancelled {
            "cancelled while running".to_string()
        } else {
            err_message.to_string()
        });
        orch.metrics = json!({
            "iterations_completed": run.current_iteration,
            "total_spend_usd": run.total_spend_usd,
            "total_tokens": run.total_tokens,
            "blocked_cases_count": run.blocked_cases_count,
            "proposal_id": run.fde_proposal_id,
            "candidate_stage_status": run.candidate_stage_status,
        });
        orch.completed_at = Some(now);
        let _ = state.update_evolve_fleet_node(orch.clone()).await;
    }
    mark_running_evolve_nodes_and_sessions_terminal(state, run.id, node_status, err_message).await;
    if let Some(pt_id) = primary_thread_id {
        let _ = state.update_session_thread_status(pt_id, node_status).await;
    }
    if let Some(mp_id) = manager_plan_id {
        let _ = state
            .update_manager_agent_plan_review(
                mp_id,
                json!({
                    "status": if live_cancelled { "cancelled" } else { run.status.as_str() },
                    "iterations_completed": run.current_iteration,
                    "total_spend_usd": run.total_spend_usd,
                    "stop_reason": run.stop_reason,
                }),
                "blocked".to_string(),
                None,
            )
            .await;
    }
}

pub(crate) async fn execute_evolve_fleet_run(
    state: &AppState,
    principal: &Principal,
    run_id: Uuid,
    input: ExecuteEvolveFleetRunRequest,
) -> Result<EvolveFleetRunDetail, AppError> {
    execute_fleet(state, principal, run_id, input, None).await
}

async fn execute_fleet(
    state: &AppState,
    principal: &Principal,
    run_id: Uuid,
    input: ExecuteEvolveFleetRunRequest,
    experiment: Option<process::Experiment<'_>>,
) -> Result<EvolveFleetRunDetail, AppError> {
    let executor = validate_human_requester_subject(&principal.subject_id)?;
    let existing_run = state.get_evolve_fleet_run(run_id).await?;
    if !executor.eq_ignore_ascii_case(existing_run.created_by.trim()) {
        return Err(AppError::forbidden(format!(
            "four-eyes policy violation: only run requester '{}' may execute evolve fleet run {}",
            existing_run.created_by, existing_run.id
        )));
    }
    if existing_run.limits.specialist_model.is_some() && !input.candidate_overrides.is_empty() {
        return Err(AppError::bad_request(
            "model-driven fleet does not accept candidate_overrides",
        ));
    }
    validate_candidate_overrides(&existing_run, &input.candidate_overrides)?;

    let extra_instructions = match input
        .additional_instructions
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            if raw.len() > 4000
                || raw
                    .chars()
                    .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
            {
                return Err(AppError::bad_request(
                    "additional_instructions must be at most 4000 characters without control characters",
                ));
            }
            Some(raw.to_string())
        }
        None => None,
    };

    let server = state
        .get_mcp_server_by_id(existing_run.target.mcp_server_id)
        .await?;
    if server.status != "active" {
        return Err(AppError::forbidden(format!(
            "target MCP server '{}' is not active",
            server.name
        )));
    }

    // Atomic CAS lease lock preventing concurrent double-execute and 2x budget bypass.
    let lease_id = Uuid::new_v4().to_string();
    let mut run = if let Some(ref x) = experiment {
        if existing_run.status != "created" || existing_run.version != x.version {
            return Err(AppError::conflict("graph fleet was already executed"));
        }
        let mut claimed = existing_run;
        claimed.status = "running".into();
        claimed.execution_lease_id = Some(lease_id.clone());
        state
            .update_evolve_fleet_run_cas(claimed, x.version, None)
            .await?
    } else {
        state
            .claim_evolve_fleet_run_for_execution(run_id, &lease_id)
            .await?
    };
    let session = match state.get_session(run.session_id).await {
        Ok(s) => s,
        Err(err) => {
            let manager_plan_id = run.manager_plan_id;
            fail_open_running_evolve_run_cleanup(
                state,
                &mut run,
                &lease_id,
                None,
                None,
                manager_plan_id,
                &err.message,
            )
            .await;
            return Err(err);
        }
    };
    let threads = match state.list_session_threads(Some(run.session_id)).await {
        Ok(t) => t,
        Err(err) => {
            let manager_plan_id = run.manager_plan_id;
            fail_open_running_evolve_run_cleanup(
                state,
                &mut run,
                &lease_id,
                None,
                None,
                manager_plan_id,
                &err.message,
            )
            .await;
            return Err(err);
        }
    };
    let primary_thread_id = match threads.iter().find(|t| t.thread_kind == "primary") {
        Some(t) => {
            let _ = state.update_session_thread_status(t.id, "running").await;
            Some(t.id)
        }
        None => {
            let now = Utc::now();
            match state
                .create_session_thread(SessionThread {
                    id: Uuid::new_v4(),
                    session_id: run.session_id,
                    parent_thread_id: None,
                    thread_kind: "primary".to_string(),
                    agent_id: session.agent_id,
                    agent_version_id: session.agent_version_id,
                    environment_id: session.environment_id,
                    source_handoff_id: None,
                    specialist_session_id: None,
                    status: "running".to_string(),
                    title: format!("Orchestrator: {}", run.title),
                    context: json!({
                        "evolve_run_id": run.id,
                        "workflow_id": run.target.workflow_id,
                        "base_revision": run.target.base_revision,
                    }),
                    created_at: now,
                    updated_at: now,
                })
                .await
            {
                Ok(primary) => Some(primary.id),
                Err(err) => {
                    let manager_plan_id = run.manager_plan_id;
                    fail_open_running_evolve_run_cleanup(
                        state,
                        &mut run,
                        &lease_id,
                        None,
                        None,
                        manager_plan_id,
                        &err.message,
                    )
                    .await;
                    return Err(err);
                }
            }
        }
    };

    // Ensure Manager Agent Plan exists for this run.
    let manager_plan = match run.manager_plan_id {
        Some(plan_id) => match state.get_manager_agent_plan(plan_id).await {
            Ok(p) => p,
            Err(err) => {
                fail_open_running_evolve_run_cleanup(
                    state,
                    &mut run,
                    &lease_id,
                    None,
                    primary_thread_id,
                    Some(plan_id),
                    &err.message,
                )
                .await;
                return Err(err);
            }
        },
        None => {
            let now = Utc::now();
            match state
                .create_manager_agent_plan(ManagerAgentPlan {
                    id: Uuid::new_v4(),
                    session_id: run.session_id,
                    manager_agent_id: session.agent_id,
                    work_item_id: None,
                    specialist_agent_id: None,
                    task_intake: json!({
                        "evolve_run_id": run.id,
                        "workflow_id": run.target.workflow_id,
                        "base_revision": run.target.base_revision,
                        "goal": run.goal,
                        "validation": run.validation,
                        "limits": run.limits,
                        "brief": run.brief,
                    }),
                    decomposition: json!({
                        "pattern": "palantir_aip_evolve_six_specialists",
                        "specialists": EVOLVE_FLEET_SPECIALIST_ROLES,
                        "max_iterations": run.limits.max_iterations,
                        "max_spend_usd": run.limits.max_spend_usd,
                    }),
                    specialist_selection: json!({
                        "analysis": "aip-evolve-analysis",
                        "test_creation": "aip-evolve-test-creation",
                        "model_swapping": "aip-evolve-model-swapping",
                        "prompt_engineering": "aip-evolve-prompt-engineering",
                        "evaluation": "aip-evolve-evaluation",
                        "proposal_writing": "aip-evolve-proposal-writing",
                    }),
                    risk_classification: "medium".to_string(),
                    review: json!({ "status": "in_progress" }),
                    status: "active".to_string(),
                    audit_trace_id: None,
                    created_at: now,
                    updated_at: now,
                })
                .await
            {
                Ok(plan) => {
                    run.manager_plan_id = Some(plan.id);
                    let init_iteration = run.current_iteration;
                    if let Err(err) = checkpoint_evolve_run_cas(
                        state,
                        &mut run,
                        &lease_id,
                        "manager_plan_initialized",
                        init_iteration,
                        json!({ "manager_plan_id": plan.id }),
                    )
                    .await
                    {
                        fail_open_running_evolve_run_cleanup(
                            state,
                            &mut run,
                            &lease_id,
                            None,
                            primary_thread_id,
                            Some(plan.id),
                            &err.message,
                        )
                        .await;
                        return Err(err);
                    }
                    plan
                }
                Err(err) => {
                    fail_open_running_evolve_run_cleanup(
                        state,
                        &mut run,
                        &lease_id,
                        None,
                        primary_thread_id,
                        None,
                        &err.message,
                    )
                    .await;
                    return Err(err);
                }
            }
        }
    };

    // Ensure root Orchestrator node exists in evolve_fleet_nodes.
    let existing_nodes = match state.list_evolve_fleet_nodes(run.id).await {
        Ok(nodes) => nodes,
        Err(err) => {
            fail_open_running_evolve_run_cleanup(
                state,
                &mut run,
                &lease_id,
                None,
                primary_thread_id,
                Some(manager_plan.id),
                &err.message,
            )
            .await;
            return Err(err);
        }
    };
    let mut orchestrator_node = match existing_nodes
        .into_iter()
        .find(|n| n.role == "orchestrator")
    {
        Some(mut node) => {
            node.status = "running".to_string();
            node.completed_at = None;
            match state.update_evolve_fleet_node(node).await {
                Ok(updated) => updated,
                Err(err) => {
                    fail_open_running_evolve_run_cleanup(
                        state,
                        &mut run,
                        &lease_id,
                        None,
                        primary_thread_id,
                        Some(manager_plan.id),
                        &err.message,
                    )
                    .await;
                    return Err(err);
                }
            }
        }
        None => {
            match state
                .create_evolve_fleet_node(EvolveFleetNode {
                    id: Uuid::new_v4(),
                    tenant_id: state.current_tenant_id(),
                    run_id: run.id,
                    parent_node_id: None,
                    role: "orchestrator".to_string(),
                    iteration: 0,
                    status: "running".to_string(),
                    goal: run.goal.text.clone(),
                    session_thread_id: primary_thread_id,
                    handoff_event_id: None,
                    specialist_session_id: Some(run.session_id),
                    summary: Some(format!(
                        "Coordinating 6 specialists for {} rev {}",
                        run.target.workflow_id, run.target.base_revision
                    )),
                    metrics: json!({ "max_iterations": run.limits.max_iterations }),
                    started_at: Utc::now(),
                    completed_at: None,
                })
                .await
            {
                Ok(node) => node,
                Err(err) => {
                    fail_open_running_evolve_run_cleanup(
                        state,
                        &mut run,
                        &lease_id,
                        None,
                        primary_thread_id,
                        Some(manager_plan.id),
                        &err.message,
                    )
                    .await;
                    return Err(err);
                }
            }
        }
    };

    match Box::pin(execute_evolve_fleet_run_body(
        state,
        principal,
        &server,
        &session,
        primary_thread_id,
        &manager_plan,
        &mut run,
        &lease_id,
        &mut orchestrator_node,
        extra_instructions,
        &input,
        experiment,
    ))
    .await
    {
        Ok(detail) => Ok(detail),
        Err(err) => {
            fail_open_running_evolve_run_cleanup(
                state,
                &mut run,
                &lease_id,
                Some(&mut orchestrator_node),
                primary_thread_id,
                Some(manager_plan.id),
                &err.message,
            )
            .await;
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_evolve_fleet_run_body(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    session: &crate::Session,
    primary_thread_id: Option<Uuid>,
    manager_plan: &ManagerAgentPlan,
    run: &mut EvolveFleetRun,
    lease_id: &str,
    orchestrator_node: &mut EvolveFleetNode,
    extra_instructions: Option<String>,
    input: &ExecuteEvolveFleetRunRequest,
    experiment: Option<process::Experiment<'_>>,
) -> Result<EvolveFleetRunDetail, AppError> {
    if let Some(experiment) = experiment {
        let manager = process::Manager {
            parent: orchestrator_node.id,
            thread: primary_thread_id,
            plan: manager_plan.id,
            agent: session.agent_id,
        };
        Box::pin(experiment.review(state, server, run, manager)).await?;
        return finish_execution(
            state,
            principal,
            run,
            lease_id,
            orchestrator_node,
            primary_thread_id,
            manager_plan,
        )
        .await;
    }
    let checkpoint_phase = run
        .checkpoint
        .as_ref()
        .and_then(|cp| cp.get("phase"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let can_resume_proposal_from_checkpoint = matches!(
        checkpoint_phase.as_deref(),
        Some("evaluation_completed" | "proposal_draft_candidate" | "proposal_staging_failed")
    ) && run.best_candidate.is_some()
        && run.fde_proposal_id.is_none()
        && input.candidate_overrides.is_empty();

    let remaining_iterations = (run.limits.max_iterations - run.current_iteration).max(0);
    let iterations_to_run = if can_resume_proposal_from_checkpoint {
        0
    } else {
        input
            .max_iterations_this_call
            .map(|cap| cap.clamp(1, remaining_iterations.max(1)))
            .unwrap_or(remaining_iterations)
            .min(remaining_iterations)
    };

    if iterations_to_run == 0 && !can_resume_proposal_from_checkpoint {
        let now = Utc::now();
        let expected_version = run.version;
        run.status = if run.best_candidate.is_some() && run.fde_proposal_id.is_some() {
            "proposal_ready".to_string()
        } else {
            "completed_no_improvement".to_string()
        };
        run.stop_reason = Some("max_iterations_reached".to_string());
        run.execution_lease_id = None;
        run.completed_at = Some(now);
        orchestrator_node.status = "completed".to_string();
        orchestrator_node.summary = run.stop_reason.clone();
        orchestrator_node.completed_at = Some(now);
        let _ = state
            .update_evolve_fleet_node(orchestrator_node.clone())
            .await?;
        if let Some(pt_id) = primary_thread_id {
            let _ = state.update_session_thread_status(pt_id, "completed").await;
        }
        *run = state
            .update_evolve_fleet_run_cas(run.clone(), expected_version, Some(lease_id))
            .await?;
        return build_evolve_fleet_run_detail(state, principal, run.clone()).await;
    }

    let _ = map_goal_kind_to_objective(&run.goal.kind)?;
    let mut prior_diagnostics: Vec<String> = Vec::new();
    let mut latest_baseline_snapshot: Option<WorkflowBaselineSnapshot> = None;
    let mut best_scoring: Option<EvolveTrialScoringOutput> = if can_resume_proposal_from_checkpoint
    {
        run.checkpoint
            .as_ref()
            .and_then(|cp| cp.pointer("/data/best_scoring"))
            .and_then(|v| serde_json::from_value::<EvolveTrialScoringOutput>(v.clone()).ok())
    } else {
        None
    };
    let mut best_variant_spec: Option<EvolveCandidateVariantSpec> =
        if can_resume_proposal_from_checkpoint {
            run.best_candidate
                .as_ref()
                .and_then(|bc| bc.get("candidate_spec"))
                .and_then(|v| serde_json::from_value::<EvolveCandidateVariantSpec>(v.clone()).ok())
        } else {
            None
        };
    if can_resume_proposal_from_checkpoint {
        let scoring = best_scoring
            .as_ref()
            .ok_or_else(|| AppError::conflict("missing winning Evolve checkpoint scoring"))?;
        if best_variant_spec.as_ref().map(|v| v.name.as_str())
            != scoring.winning_variant_name.as_deref()
        {
            return Err(AppError::conflict(
                "inconsistent winning Evolve checkpoint variant",
            ));
        }
        bind_winning_evidence(run, scoring)?;
    }
    let mut best_objective_delta: Option<f64> = run
        .best_candidate
        .as_ref()
        .and_then(|v| v.get("objective_delta_vs_baseline"))
        .and_then(Value::as_f64);
    let mut trial_receipt_ids: Vec<String> = run.foundry_receipt_id.iter().cloned().collect();
    let mut trial_receipt_digests: Vec<String> =
        run.foundry_receipt_digest.iter().cloned().collect();
    let mut pinned_foundry_snapshot_digest: Option<String> = None;
    let mut all_limitations: Vec<String> = Vec::new();
    let mut stopped_due_to_budget = false;
    let mut stopped_due_to_stale_base = false;
    let mut stopped_due_to_clearance = false;
    let mut stopped_due_to_staging_failure = false;
    let mut loop_stop_reason: Option<String> = None;

    let mut collaboration = specialists::Collaboration::default();
    if run.limits.specialist_model.is_some() && run.current_iteration > 0 {
        collaboration.restore(state.list_evolve_fleet_artifacts(run.id).await?)?;
    }
    for step_idx in 0..iterations_to_run {
        let iteration = run.current_iteration + 1;
        if run.total_spend_usd >= run.limits.max_spend_usd - FLOAT_EPS {
            stopped_due_to_budget = true;
            loop_stop_reason = Some("max_spend_usd_reached".to_string());
            break;
        }

        // ------------------------------------------------------------------
        // Specialist 1: Analysis
        // ------------------------------------------------------------------
        let analysis = dispatch_specialist_node(
            state,
            run,
            orchestrator_node.id,
            primary_thread_id,
            manager_plan.id,
            session.agent_id,
            "analysis",
            iteration,
            "analyze-workflow-baseline",
            &format!(
                "Inspect workflow '{}' revision {} and prior traces",
                run.target.workflow_id, run.target.base_revision
            ),
            json!({
                "workflow_id": run.target.workflow_id,
                "base_revision": run.target.base_revision,
                "iteration": iteration,
            }),
        )
        .await?;

        let snapshot =
            inspect_workflow_baseline(state, server, &run.target, analysis.specialist_session_id)
                .await?;
        let base_drifted = snapshot
            .published_revision
            .as_deref()
            .is_some_and(|pub_rev| pub_rev != run.target.base_revision.as_str());

        if base_drifted {
            let live_rev = snapshot
                .published_revision
                .clone()
                .unwrap_or_else(|| "unknown".to_string());
            let detail = format!(
                "Published workflow revision drifted from baseRevision {} to live publishedRevision {}; failing closed with stale_base.",
                run.target.base_revision, live_rev
            );
            record_insight(
                state,
                run.id,
                Some(analysis.node.id),
                iteration,
                "stale_base",
                "Base workflow revision drifted",
                detail.clone(),
                "error",
                json!({
                    "expected_base_revision": run.target.base_revision,
                    "live_published_revision": live_rev,
                }),
            )
            .await?;
            finish_specialist_node(
                state,
                run.session_id,
                &run.created_by,
                analysis,
                "blocked",
                detail,
                json!({ "stale_base": true, "live_published_revision": live_rev }),
            )
            .await?;
            stopped_due_to_stale_base = true;
            loop_stop_reason = Some(format!(
                "stale_base: published revision changed from {} to {}",
                run.target.base_revision, live_rev
            ));
            break;
        }

        if run.limits.specialist_model.is_some() {
            let context = json!({"workflow":snapshot.workflow_name, "step":snapshot.step_id,
                "baseline_model":snapshot.baseline_model, "system_prompt":snapshot.baseline_system_prompt,
                "goal":snapshot.baseline_goal, "diagnostics":prior_diagnostics, "instructions":extra_instructions});
            Box::pin(collaboration.turn(
                state,
                server,
                run,
                &analysis,
                snapshot.target_type.as_deref(),
                context,
            ))
            .await?;
        }
        record_insight(
            state,
            run.id,
            Some(analysis.node.id),
            iteration,
            "baseline_analysis",
            format!(
                "Analyzed '{}' rev {} (step '{}')",
                snapshot.workflow_name, run.target.base_revision, snapshot.step_id
            ),
            format!(
                "Baseline model: {}; prompt chars: {}; goal chars: {}.",
                snapshot
                    .baseline_model
                    .as_ref()
                    .map(|m| format!("{}/{}", m.provider, m.name))
                    .unwrap_or_else(|| "workflow-default".to_string()),
                snapshot.baseline_system_prompt.len(),
                snapshot.baseline_goal.len(),
            ),
            "info",
            json!({
                "workflow_id": run.target.workflow_id,
                "base_revision": run.target.base_revision,
                "step_id": snapshot.step_id,
                "release": snapshot.release,
                "base_body_digest": snapshot.base_body_digest,
                "base_configuration_digest": snapshot.base_configuration_digest,
            }),
        )
        .await?;
        record_artifact(
            state,
            run.id,
            Some(analysis.node.id),
            iteration,
            "analysis_report",
            format!("Workflow Baseline Analysis (iter {iteration})"),
            json!({
                "workflow_id": run.target.workflow_id,
                "workflow_name": snapshot.workflow_name,
                "base_revision": run.target.base_revision,
                "step_id": snapshot.step_id,
                "target_type": snapshot.target_type,
                "release": snapshot.release,
                "base_body_digest": snapshot.base_body_digest,
                "base_configuration_digest": snapshot.base_configuration_digest,
                "baseline_model": snapshot.baseline_model,
                "baseline_system_prompt_len": snapshot.baseline_system_prompt.len(),
                "baseline_goal_len": snapshot.baseline_goal.len(),
                "prior_diagnostics": prior_diagnostics,
            }),
        )
        .await?;
        finish_specialist_node(
            state,
            run.session_id,
            &run.created_by,
            analysis,
            "completed",
            format!(
                "Inspected {} rev {} step '{}'",
                snapshot.workflow_name, run.target.base_revision, snapshot.step_id
            ),
            json!({
                "step_id": snapshot.step_id,
                "release": snapshot.release,
                "base_body_digest": snapshot.base_body_digest,
                "base_configuration_digest": snapshot.base_configuration_digest,
            }),
        )
        .await?;
        latest_baseline_snapshot = Some(snapshot.clone());
        checkpoint_evolve_run_cas(
            state,
            run,
            lease_id,
            "analysis_completed",
            iteration,
            json!({
                "step_id": snapshot.step_id,
                "published_revision": snapshot.published_revision,
                "base_body_digest": snapshot.base_body_digest,
                "base_configuration_digest": snapshot.base_configuration_digest,
            }),
        )
        .await?;

        // ------------------------------------------------------------------
        // Specialist 2: Test Creation
        // ------------------------------------------------------------------
        let test_spec = dispatch_specialist_node(
            state,
            run,
            orchestrator_node.id,
            primary_thread_id,
            manager_plan.id,
            session.agent_id,
            "test_creation",
            iteration,
            "build-validation-suite",
            "Build or load validation fixture recipes and store as MDN Agents eval dataset",
            json!({
                "validation": run.validation,
                "max_cases": run.limits.max_cases,
                "existing_dataset_id": run.eval_dataset_id,
            }),
        )
        .await?;

        let desired_case_count = run
            .validation
            .count
            .unwrap_or(run.limits.max_cases)
            .clamp(1, run.limits.max_cases.max(1)) as usize;
        let mut fixture_case_entries: Vec<(Uuid, String, Value)> = Vec::new();
        let mut case_id_by_name = BTreeMap::new();
        let mut trial_sources = WorkflowSources {
            label: run_classification(run)?,
            ..Default::default()
        };
        let mut register_case = |case: &crate::EvalCase, fixture: Value| {
            trial_sources
                .include_trial_case(case, &Value::Null, server.id)
                .map_err(AppError::bad_request)?;
            register_trial_fixture(&mut case_id_by_name, case.id, fixture)
        };
        let mut seeded_from_foundry = 0usize;
        let mut warnings = Vec::new();

        if run.validation.kind == "suite" {
            let dataset_id = run
                .validation
                .dataset_id
                .or(run.eval_dataset_id)
                .ok_or_else(|| {
                    AppError::bad_request(
                        "validation.dataset_id is required when validation.kind is 'suite'",
                    )
                })?;
            state.ensure_eval_dataset_exists(dataset_id).await?;
            let cases = state.list_eval_cases(dataset_id).await?;
            specialists::suite_sources(&cases, run.target.mcp_server_id)?;
            for (idx, c) in cases.iter().take(desired_case_count).enumerate() {
                let fx = eval_case_to_trial_fixture(c, idx);
                fixture_case_entries.push(register_case(c, fx)?);
            }
            if fixture_case_entries.is_empty() {
                return Err(AppError::bad_request(format!(
                    "validation eval dataset {dataset_id} contains 0 cases (fail-closed)"
                )));
            }
            run.eval_dataset_id = Some(dataset_id);
        } else {
            if let Some(dataset_id) = run.eval_dataset_id {
                state.ensure_eval_dataset_exists(dataset_id).await?;
                let cases = state.list_eval_cases(dataset_id).await?;
                for (idx, c) in cases.iter().take(desired_case_count).enumerate() {
                    let fx = eval_case_to_trial_fixture(c, idx);
                    fixture_case_entries.push(register_case(c, fx)?);
                }
            }

            if fixture_case_entries.is_empty() {
                let mut raw_fixtures: Vec<Value> = Vec::new();
                let mut batch_label = None;
                if let Some((set_uuid, set_param)) =
                    parse_foundry_object_set_spec(run.validation.object_set.as_deref())
                {
                    let eval_set_tool = resolve_foundry_tool_on_allowlist(
                        server,
                        FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET,
                        "evaluation_cases_from_set",
                    )
                    .ok_or_else(|| {
                        AppError::forbidden(format!(
                            "MCP server '{}' tool_allowlist does not permit '{}' or 'evaluation_cases_from_set' required for object_set '{set_uuid}'",
                            server.name, FOUNDRY_TOOL_EVALUATION_CASES_FROM_SET
                        ))
                    })?;
                    let set_args = json!({
                        "set": set_uuid,
                        "parameter": set_param,
                        "limit": desired_case_count.clamp(1, 8),
                    });
                    let response = invoke_foundry_mcp_tool_with_label(
                        state,
                        server,
                        eval_set_tool,
                        set_args,
                        Some(test_spec.specialist_session_id),
                    )
                    .await?;
                    batch_label = response.classification;
                    if batch_label.is_none() {
                        warnings.push(crate::eval_foundry_trial::UNKNOWN_BATCH_LABEL);
                    }
                    let set_resp = response.result;
                    let items = set_resp
                        .get("cases")
                        .or_else(|| set_resp.get("items"))
                        .or_else(|| set_resp.get("objects"))
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    for (idx, item) in items.into_iter().take(desired_case_count).enumerate() {
                        let case_name = item
                            .get("name")
                            .or_else(|| item.get("id"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(|s| format!("foundry-seed-{}-{}", idx + 1, s))
                            .unwrap_or_else(|| format!("foundry-seed-{}", idx + 1));
                        let object_ref = item
                            .pointer("/evidence/0/object")
                            .filter(|v| v.is_object())
                            .cloned()
                            .or_else(|| {
                                item.pointer("/inputs/object")
                                    .filter(|v| v.is_object())
                                    .cloned()
                            })
                            .or_else(|| item.get("object").filter(|v| v.is_object()).cloned())
                            .or_else(|| {
                                let id = item.get("id").and_then(Value::as_str)?;
                                let typ = item
                                    .get("type")
                                    .or_else(|| item.get("objectType"))
                                    .and_then(Value::as_str)
                                    .or(snapshot.target_type.as_deref())?;
                                Some(json!({ "type": typ, "id": id }))
                            });
                        let mut fx = Map::new();
                        fx.insert("name".to_string(), json!(case_name));
                        if let Some(obj_ref) = object_ref {
                            fx.insert("object".to_string(), obj_ref);
                        }
                        if let Some(ev) = item.get("evidence").filter(|v| v.is_array()) {
                            fx.insert("evidence".to_string(), ev.clone());
                        }
                        fx.insert("inputs".to_string(), item);
                        raw_fixtures.push(Value::Object(fx));
                        seeded_from_foundry += 1;
                    }
                    if raw_fixtures.is_empty() {
                        return Err(AppError::bad_gateway(format!(
                            "Foundry evaluation_cases_from_set for object_set '{set_uuid}' returned 0 cases (fail-closed)"
                        )));
                    }
                } else if let Some(raw_set) = run
                    .validation
                    .object_set
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Err(AppError::bad_request(format!(
                        "validation.object_set '{raw_set}' must be a Foundry set UUID or JSON object {{\"set\": \"<uuid>\", \"parameter\": \"...\"}} (fail-closed)"
                    )));
                } else {
                    let fallback_count = desired_case_count.clamp(1, 3);
                    for idx in 0..fallback_count {
                        let obj_type = snapshot
                            .target_type
                            .clone()
                            .unwrap_or_else(|| "WorkflowTarget".to_string());
                        raw_fixtures.push(json!({
                            "name": format!("{}-fixture-{}", run.target.workflow_id, idx + 1),
                            "object": {
                                "type": obj_type,
                                "id": format!("fixture-obj-{}", idx + 1)
                            },
                            "fixtureEdits": [
                                {
                                    "op": "create",
                                    "object": {
                                        "type": obj_type,
                                        "id": format!("fixture-obj-{}", idx + 1)
                                    },
                                    "properties": {
                                        "workflowId": run.target.workflow_id,
                                        "fixtureIndex": idx + 1,
                                        "triggerState": "ready"
                                    }
                                }
                            ],
                            "inputs": {
                                "workflowId": run.target.workflow_id,
                                "baseRevision": run.target.base_revision,
                                "caseIndex": idx + 1
                            }
                        }));
                    }
                }

                // Persist the fixture cases as a durable MDN Agents EvalDataset (Section 7.4).
                let dataset = state
                    .create_eval_dataset(CreateEvalDataset {
                        name: format!(
                            "aip-evolve-{}-{}",
                            run.target.workflow_id,
                            &run.id.to_string()[..8]
                        ),
                        description: Some(format!(
                            "Fixture recipes generated by AIP Evolve Test Creation specialist for workflow '{}' rev {}",
                            run.target.workflow_id, run.target.base_revision
                        )),
                    })
                    .await?;
                for fx in &raw_fixtures {
                    let mut input = fx.clone();
                    crate::eval_foundry_trial::record_foundry_case_source(
                        &mut input,
                        server.id,
                        batch_label.as_ref(),
                        &fx["inputs"],
                        snapshot.target_type.as_deref(),
                    )?;
                    let created_case = state
                        .create_eval_case(
                            dataset.id,
                            CreateEvalCase {
                                input,
                                expected: Some(json!({ "validation_passed": true })),
                                grading_policy: json!({
                                    "kind": "foundry_trial_fixture",
                                    "require_validation_pass": true,
                                }),
                            },
                        )
                        .await?;
                    fixture_case_entries.push(register_case(&created_case, fx.clone())?);
                }
                run.eval_dataset_id = Some(dataset.id);
            }
        }

        let active_dataset_id = run.eval_dataset_id.ok_or_else(|| {
            AppError::internal("eval_dataset_id missing after Test Creation specialist")
        })?;
        let dataset_snapshot_digest =
            compute_dataset_snapshot_digest(active_dataset_id, &fixture_case_entries);
        if run.best_candidate.is_none() {
            run.dataset_snapshot_digest = Some(dataset_snapshot_digest.clone());
        }

        let fixture_cases: Vec<Value> = fixture_case_entries
            .iter()
            .map(|(_, _, fx)| fx.clone())
            .collect();
        let case_names: Vec<String> = fixture_case_entries
            .iter()
            .map(|(_, cname, _)| cname.clone())
            .collect();

        if run.limits.specialist_model.is_some() {
            let context = json!({"case_count":case_names.len(),"dataset_digest":dataset_snapshot_digest,
                "case_assertions":fixture_cases.iter().map(|c| &c["assertions"]).collect::<Vec<_>>()});
            Box::pin(collaboration.turn(
                state,
                server,
                run,
                &test_spec,
                snapshot.target_type.as_deref(),
                context,
            ))
            .await?;
        }
        record_insight(
            state,
            run.id,
            Some(test_spec.node.id),
            iteration,
            "validation_suite",
            format!("Prepared {} fixture case(s)", fixture_cases.len()),
            format!(
                "Validation strategy '{}'; {} fixture(s) ready ({} seeded from Foundry evaluation_cases_from_set); eval_dataset_id={}; snapshot_digest={}.",
                run.validation.kind,
                fixture_cases.len(),
                seeded_from_foundry,
                active_dataset_id,
                &dataset_snapshot_digest[..12],
            ),
            "info",
            json!({
                "eval_dataset_id": active_dataset_id,
                "dataset_snapshot_digest": dataset_snapshot_digest,
                "case_count": fixture_cases.len(),
                "seeded_from_foundry": seeded_from_foundry,
                "warnings":warnings,
            }),
        )
        .await?;
        let suite_artifact_payload = json!({
            "eval_dataset_id": active_dataset_id,
            "dataset_snapshot_digest": dataset_snapshot_digest,
            "validation_kind": run.validation.kind,
            "case_count": fixture_cases.len(),
            "case_names": case_names,
            "seeded_from_foundry": seeded_from_foundry,
            "warnings":warnings,
            "redacted_cases": true,
        });
        record_artifact(
            state,
            run.id,
            Some(test_spec.node.id),
            iteration,
            "validation_fixture_suite",
            format!("Validation Fixture Suite (iter {iteration})"),
            suite_artifact_payload,
        )
        .await?;
        finish_specialist_node(
            state,
            run.session_id,
            &run.created_by,
            test_spec,
            "completed",
            format!("Prepared {} validation fixture cases", fixture_cases.len()),
            json!({
                "case_count": fixture_cases.len(),
                "eval_dataset_id": active_dataset_id,
                "dataset_snapshot_digest": dataset_snapshot_digest,
            }),
        )
        .await?;
        checkpoint_evolve_run_cas(
            state,
            run,
            lease_id,
            "test_creation_completed",
            iteration,
            json!({
                "eval_dataset_id": active_dataset_id,
                "dataset_snapshot_digest": dataset_snapshot_digest,
                "case_count": fixture_cases.len(),
            }),
        )
        .await?;

        // ------------------------------------------------------------------
        // Specialist 3: Model Swapping (Fail-Closed Foundry Clearance Gate)
        // ------------------------------------------------------------------
        let model_spec = dispatch_specialist_node(
            state,
            run,
            orchestrator_node.id,
            primary_thread_id,
            manager_plan.id,
            session.agent_id,
            "model_swapping",
            iteration,
            "propose-cleared-models",
            "Check Foundry model clearances (fail-closed) and select eligible candidate models",
            json!({
                "allowed_models": run.limits.allowed_models,
                "target_model": run.goal.target_model,
                "baseline_model": snapshot.baseline_model,
                "data_classification": run.data_classification,
            }),
        )
        .await?;

        let Some(ref baseline_model) = snapshot.baseline_model else {
            let msg = "Fail-closed clearance block: workflow baseline cognitive step did not declare an explicit llm.model to verify against Foundry check_model_clearance.".to_string();
            record_insight(
                state,
                run.id,
                Some(model_spec.node.id),
                iteration,
                "model_clearance_blocked",
                "Unknown baseline model blocked by fail-closed clearance gate",
                msg.clone(),
                "error",
                json!({ "reason": "baseline_model_unknown" }),
            )
            .await?;
            finish_specialist_node(
                state,
                run.session_id,
                &run.created_by,
                model_spec,
                "blocked",
                msg.clone(),
                json!({ "cleared_count": 0, "baseline_model_unknown": true }),
            )
            .await?;
            stopped_due_to_clearance = true;
            loop_stop_reason = Some(msg);
            run.current_iteration = iteration;
            break;
        };

        let mut models_to_verify: Vec<EvolveAllowedModel> = Vec::new();
        let mut seen_verify_keys = BTreeSet::new();
        // Always clearance-check the baseline model because trial_workflow_step unconditionally
        // runs "baseline" on Foundry case data under data_classification.
        if seen_verify_keys.insert(baseline_model.canonical_key()) {
            models_to_verify.push(baseline_model.clone());
        }
        if let Some(ref target_model) = run.goal.target_model
            && seen_verify_keys.insert(target_model.canonical_key())
        {
            models_to_verify.push(target_model.clone());
        }
        for m in &run.limits.allowed_models {
            if seen_verify_keys.insert(m.canonical_key()) {
                models_to_verify.push(m.clone());
            }
        }
        for ov in &input.candidate_overrides {
            if let Some(ref ov_model) = ov.model
                && seen_verify_keys.insert(ov_model.canonical_key())
            {
                models_to_verify.push(ov_model.clone());
            }
        }

        let mut all_cleared_models: Vec<EvolveAllowedModel> = Vec::new();
        let mut clearance_decisions: Vec<Value> = Vec::new();
        let mut denied_models: Vec<String> = Vec::new();
        let mut baseline_cleared = false;

        let target_type = snapshot.target_type.as_deref();
        if let Some(name) = target_type {
            trial_sources.types.remove(name);
        }
        for m in &models_to_verify {
            // Always check the workflow first, even when it has no target type.
            let scopes = std::iter::once(target_type)
                .chain(trial_sources.types.iter().map(|name| Some(name.as_str())));
            let mut denied = None;
            for scope in scopes {
                let decision = check_foundry_model_clearance(
                    state,
                    server,
                    &m.provider,
                    &m.name,
                    trial_sources.label.as_ref(),
                    scope,
                    Some(model_spec.specialist_session_id),
                )
                .await;
                clearance_decisions.push(json!({
                    "provider": decision.provider,
                    "model": decision.model,
                    "target_type": scope,
                    "cleared": decision.cleared,
                    "driver_supported": decision.driver_supported,
                    "allowed": decision.allowed,
                    "reason": decision.reason,
                    "policy_digest": decision.policy_digest,
                }));
                if !decision.allowed {
                    denied = Some(decision);
                    break;
                }
            }
            if let Some(decision) = denied {
                let reason = decision
                    .reason
                    .clone()
                    .unwrap_or_else(|| "clearance_denied".to_string());
                denied_models.push(format!("{}/{} ({})", m.provider, m.name, reason));
                record_insight(
                    state,
                    run.id,
                    Some(model_spec.node.id),
                    iteration,
                    "model_clearance_blocked",
                    format!("Model {}/{} blocked by Foundry clearance", m.provider, m.name),
                    format!(
                        "check_model_clearance failed closed: cleared={}, driverSupported={}, allowed={}, reason={}.",
                        decision.cleared, decision.driver_supported, decision.allowed, reason
                    ),
                    "warning",
                    json!({
                        "provider": m.provider,
                        "model": m.name,
                        "reason": reason,
                        "policy_digest": decision.policy_digest,
                    }),
                )
                .await?;
            } else {
                if m.canonical_key() == baseline_model.canonical_key() {
                    baseline_cleared = true;
                }
                all_cleared_models.push(m.clone());
            }
        }

        // Candidate models strictly respect limits.allowed_models when specified;
        // on prompt-only runs (allowed_models empty), only the clearance-verified baseline model is eligible.
        let cleared_models: Vec<EvolveAllowedModel> = if run.limits.allowed_models.is_empty() {
            if baseline_cleared {
                vec![baseline_model.clone()]
            } else {
                Vec::new()
            }
        } else {
            all_cleared_models
                .iter()
                .filter(|cm| {
                    run.limits
                        .allowed_models
                        .iter()
                        .any(|allowed| allowed.canonical_key() == cm.canonical_key())
                })
                .cloned()
                .collect()
        };

        if !denied_models.is_empty() {
            all_limitations.push(format!(
                "Excluded models failing Foundry check_model_clearance: {}.",
                denied_models.join(", ")
            ));
        }

        record_artifact(
            state,
            run.id,
            Some(model_spec.node.id),
            iteration,
            "cleared_model_candidates",
            format!("Cleared Model Candidates (iter {iteration})"),
            json!({
                "baseline_cleared": baseline_cleared,
                "cleared_models": cleared_models,
                "decisions": clearance_decisions,
            }),
        )
        .await?;

        if models_to_verify.is_empty() || !baseline_cleared || cleared_models.is_empty() {
            let msg = if !baseline_cleared {
                format!(
                    "Fail-closed clearance block: baseline model {}/{} failed Foundry check_model_clearance ({}).",
                    baseline_model.provider,
                    baseline_model.name,
                    denied_models.join("; ")
                )
            } else {
                format!(
                    "Fail-closed clearance block: 0 eligible candidate model(s) passed Foundry check_model_clearance ({}).",
                    denied_models.join("; ")
                )
            };
            finish_specialist_node(
                state,
                run.session_id,
                &run.created_by,
                model_spec,
                "blocked",
                msg.clone(),
                json!({
                    "baseline_cleared": baseline_cleared,
                    "cleared_count": cleared_models.len(),
                    "denied_count": denied_models.len()
                }),
            )
            .await?;
            stopped_due_to_clearance = true;
            loop_stop_reason = Some(msg);
            run.current_iteration = iteration;
            break;
        }

        let selected_model = if run.limits.specialist_model.is_some() {
            let context = json!({"baseline":baseline_model,"eligible_models":cleared_models});
            let selected = Box::pin(collaboration.turn(
                state,
                server,
                run,
                &model_spec,
                snapshot.target_type.as_deref(),
                context,
            ))
            .await?;
            Some(specialists::selected_model(&selected, &cleared_models)?)
        } else {
            None
        };

        finish_specialist_node(
            state,
            run.session_id,
            &run.created_by,
            model_spec,
            "completed",
            format!(
                "Baseline + {} candidate model(s) cleared by Foundry check_model_clearance ({} denied)",
                cleared_models.len(),
                denied_models.len()
            ),
            json!({
                "baseline_cleared": baseline_cleared,
                "cleared_count": cleared_models.len(),
                "denied_count": denied_models.len(),
            }),
        )
        .await?;
        checkpoint_evolve_run_cas(
            state,
            run,
            lease_id,
            "model_swapping_completed",
            iteration,
            json!({
                "baseline_cleared": baseline_cleared,
                "cleared_count": cleared_models.len(),
                "denied_count": denied_models.len(),
            }),
        )
        .await?;

        // ------------------------------------------------------------------
        // Specialist 4: Prompt Engineering
        // ------------------------------------------------------------------
        let prompt_spec = dispatch_specialist_node(
            state,
            run,
            orchestrator_node.id,
            primary_thread_id,
            manager_plan.id,
            session.agent_id,
            "prompt_engineering",
            iteration,
            "synthesize-prompt-candidates",
            "Generate candidate prompt/model configurations strictly within allowed_prompt_fields and cleared models",
            json!({
                "allowed_prompt_fields": run.limits.allowed_prompt_fields,
                "cleared_models": cleared_models,
                "iteration": iteration,
            }),
        )
        .await?;

        let candidate_variants: Vec<EvolveCandidateVariantSpec> = if let Some(model) =
            selected_model
        {
            let context = json!({"allowed_prompt_fields":run.limits.allowed_prompt_fields,
                "baseline_system_prompt":snapshot.baseline_system_prompt,"baseline_goal":snapshot.baseline_goal,
                "baseline_model":baseline_model,"selected_model":model,"instructions":extra_instructions,
                "prior_diagnostics":prior_diagnostics});
            let result = Box::pin(collaboration.turn(
                state,
                server,
                run,
                &prompt_spec,
                snapshot.target_type.as_deref(),
                context,
            ))
            .await?;
            let variant = specialists::candidate(run, &snapshot, model, iteration, &result)?;
            validate_candidate_overrides(run, std::slice::from_ref(&variant))?;
            vec![variant]
        } else if !input.candidate_overrides.is_empty() && step_idx == 0 {
            let mut validated_overrides = input.candidate_overrides.clone();
            for ov in &mut validated_overrides {
                if let Some(ov_model) = &mut ov.model {
                    let key = ov_model.canonical_key();
                    let Some(cleared) = cleared_models.iter().find(|cm| cm.canonical_key() == key)
                    else {
                        return Err(AppError::forbidden(format!(
                            "candidate_overrides model {}/{} failed Foundry check_model_clearance",
                            ov_model.provider, ov_model.name
                        )));
                    };
                    // Foundry matches both fields exactly. Dispatch and receipt
                    // verification must use the spelling that passed clearance.
                    ov_model.clone_from(cleared);
                } else if !run.limits.allowed_models.is_empty() {
                    let baseline_allowed = snapshot.baseline_model.as_ref().is_some_and(|bm| {
                        run.limits
                            .allowed_models
                            .iter()
                            .any(|m| m.canonical_key() == bm.canonical_key())
                    });
                    if !baseline_allowed {
                        return Err(AppError::bad_request(
                            "candidate_overrides omitted model while limits.allowed_models excludes the baseline model; specify an allowed model explicitly",
                        ));
                    }
                }
            }
            validated_overrides
        } else {
            synthesize_prompt_variants(
                run,
                &snapshot,
                &cleared_models,
                iteration,
                extra_instructions.as_deref(),
                &prior_diagnostics,
            )
        };

        record_artifact(
            state,
            run.id,
            Some(prompt_spec.node.id),
            iteration,
            "candidate_variants",
            format!("Candidate Step Configurations (iter {iteration})"),
            json!({
                "iteration": iteration,
                "variants": candidate_variants,
            }),
        )
        .await?;
        finish_specialist_node(
            state,
            run.session_id,
            &run.created_by,
            prompt_spec,
            "completed",
            format!(
                "Synthesized {} candidate variant(s) for iteration {iteration}",
                candidate_variants.len()
            ),
            json!({ "variant_count": candidate_variants.len() }),
        )
        .await?;
        checkpoint_evolve_run_cas(
            state,
            run,
            lease_id,
            "prompt_engineering_completed",
            iteration,
            json!({ "variant_count": candidate_variants.len() }),
        )
        .await?;

        // ------------------------------------------------------------------
        // Specialist 5: Evaluation (Foundry trial_workflow_step + Verified Readback + Rust Scoring)
        // ------------------------------------------------------------------
        let eval_spec = dispatch_specialist_node(
            state,
            run,
            orchestrator_node.id,
            primary_thread_id,
            manager_plan.id,
            session.agent_id,
            "evaluation",
            iteration,
            "evaluate-trial-variants",
            "Run baseline and candidates via Foundry trial_workflow_step, verify receipt readback, persist EvalRuns, and score with Rust evaluate_evolve_constraints tool",
            json!({
                "workflow_id": run.target.workflow_id,
                "base_revision": run.target.base_revision,
                "variant_count": candidate_variants.len(),
                "case_count": fixture_cases.len(),
                "dataset_snapshot_digest": dataset_snapshot_digest,
            }),
        )
        .await?;

        let trial_tool = resolve_foundry_tool_on_allowlist(
            server,
            FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP,
            "trial_workflow_step",
        )
        .ok_or_else(|| {
            AppError::forbidden(format!(
                "MCP server '{}' tool_allowlist does not permit '{}' or 'trial_workflow_step'",
                server.name, FOUNDRY_TOOL_TRIAL_WORKFLOW_STEP
            ))
        })?;

        // Strictly conforms to MDN-Foundry abafb83 z.strictObject:
        // variants[] accepts ONLY { name, candidateRevision?, llm?, goal? }.
        let mut trial_variants = vec![json!({ "name": "baseline" })];
        let mut expected_variants = vec![fleet_trial_variant(
            "baseline",
            baseline_model,
            snapshot.base_configuration_digest.clone(),
        )];
        for cand in &candidate_variants {
            let mut llm_obj = Map::new();
            if let Some(ref m) = cand.model {
                llm_obj.insert(
                    "model".to_string(),
                    json!({ "provider": m.provider, "name": m.name }),
                );
            }
            if let Some(ref sp) = cand.system_prompt {
                llm_obj.insert("systemPrompt".to_string(), json!(sp));
            }
            if let Some(ref ntr) = cand.no_tool_reminder {
                llm_obj.insert("noToolReminder".to_string(), json!(ntr));
            }
            let mut var_obj = Map::new();
            var_obj.insert("name".to_string(), json!(cand.name));
            if !llm_obj.is_empty() {
                var_obj.insert("llm".to_string(), Value::Object(llm_obj));
            }
            if let Some(ref g) = cand.goal {
                var_obj.insert("goal".to_string(), json!(g));
            }
            expected_variants.push(fleet_trial_variant(
                &cand.name,
                cand.model.as_ref().unwrap_or(baseline_model),
                None,
            ));
            trial_variants.push(Value::Object(var_obj));
        }

        if run.limits.specialist_model.is_some()
            && run.limits.max_spend_usd - run.total_spend_usd < 0.0001
        {
            return Err(AppError::forbidden(
                "insufficient remaining spend for a Foundry trial",
            ));
        }
        let remaining_spend = (run.limits.max_spend_usd - run.total_spend_usd).clamp(0.0001, 100.0);
        let max_calls = (fixture_cases.len() * (candidate_variants.len() + 1)).clamp(1, 500);
        let base_rev_json = run
            .target
            .base_revision
            .parse::<u64>()
            .map(|n| json!(n))
            .unwrap_or_else(|_| json!(run.target.base_revision));
        let mut dataset_snapshot_obj = Map::new();
        if let Some(ref pinned_digest) = pinned_foundry_snapshot_digest {
            dataset_snapshot_obj.insert("snapshotDigest".to_string(), json!(pinned_digest));
        }
        if let Some((set_uuid, _)) =
            parse_foundry_object_set_spec(run.validation.object_set.as_deref())
        {
            dataset_snapshot_obj.insert("objectSetId".to_string(), json!(set_uuid));
        }
        let expectation = FoundryTrialReceiptExpectation {
            workflow_id: run.target.workflow_id.clone(),
            base_revision: base_rev_json.clone(),
            expected_base_config_digest: snapshot.base_configuration_digest.clone(),
            expected_release: snapshot.release.clone(),
            expected_ontology: run.target.target_ontology.clone(),
            expected_dataset_snapshot_digest: pinned_foundry_snapshot_digest.clone(),
            expected_case_names: case_names.clone(),
            expected_variants,
            require_server_readback: true,
            ..Default::default()
        };
        let mut trial_request_obj = Map::new();
        trial_request_obj.insert("workflowId".to_string(), json!(run.target.workflow_id));
        trial_request_obj.insert("baseRevision".to_string(), base_rev_json);
        trial_request_obj.insert("variants".to_string(), json!(trial_variants));
        trial_request_obj.insert("cases".to_string(), json!(fixture_cases));
        if let Some(label) = trial_sources.label {
            trial_request_obj.insert("classification".to_string(), json!(label));
        }
        if !dataset_snapshot_obj.is_empty() {
            trial_request_obj.insert(
                "datasetSnapshot".to_string(),
                Value::Object(dataset_snapshot_obj),
            );
        }
        trial_request_obj.insert(
            "budget".to_string(),
            json!({
                "maxCalls": max_calls,
                "maxCostUsd": remaining_spend,
                "maxConcurrency": 4,
            }),
        );
        let trial_request = Value::Object(trial_request_obj);

        let trial_response = match invoke_foundry_mcp_tool_with_label(
            state,
            server,
            trial_tool,
            trial_request,
            Some(eval_spec.specialist_session_id),
        )
        .await
        {
            Ok(receipt) => receipt,
            Err(err) if is_stale_base_error_message(&err.message) => {
                record_insight(
                    state,
                    run.id,
                    Some(eval_spec.node.id),
                    iteration,
                    "stale_base",
                    "Base workflow revision drifted during trial_workflow_step",
                    err.message.clone(),
                    "error",
                    json!({ "expected_base_revision": run.target.base_revision }),
                )
                .await?;
                finish_specialist_node(
                    state,
                    run.session_id,
                    &run.created_by,
                    eval_spec,
                    "blocked",
                    err.message.clone(),
                    json!({ "stale_base": true }),
                )
                .await?;
                stopped_due_to_stale_base = true;
                loop_stop_reason = Some(format!(
                    "stale_base during trial_workflow_step: {}",
                    err.message
                ));
                break;
            }
            Err(err) => return Err(err),
        };

        // Fail-closed receipt verification + server-side ontology_get_trial_workflow_receipt readback parity.
        let verified_receipt = match verify_foundry_trial_receipt(
            state,
            server,
            &trial_response.result,
            &expectation,
            &[],
            Some(eval_spec.specialist_session_id),
        )
        .await
        .map_err(|error| {
            if error.starts_with("Foundry trial receipt baseRevision mismatch") {
                AppError::conflict(format!("stale_base: {error}"))
            } else {
                AppError::bad_gateway(error)
            }
        }) {
            Ok(vr) => vr,
            Err(err) if is_stale_base_error_message(&err.message) => {
                record_insight(
                    state,
                    run.id,
                    Some(eval_spec.node.id),
                    iteration,
                    "stale_base",
                    "Trial receipt base revision drifted",
                    err.message.clone(),
                    "error",
                    json!({ "expected_base_revision": run.target.base_revision }),
                )
                .await?;
                finish_specialist_node(
                    state,
                    run.session_id,
                    &run.created_by,
                    eval_spec,
                    "blocked",
                    err.message.clone(),
                    json!({ "stale_base": true }),
                )
                .await?;
                stopped_due_to_stale_base = true;
                loop_stop_reason = Some(err.message);
                break;
            }
            Err(err) => {
                record_insight(
                    state,
                    run.id,
                    Some(eval_spec.node.id),
                    iteration,
                    "trial_receipt_verification_failed",
                    "Foundry trial receipt failed closed verification",
                    err.message.clone(),
                    "error",
                    json!({
                        "workflow_id": run.target.workflow_id,
                        "base_revision": run.target.base_revision,
                    }),
                )
                .await?;
                finish_specialist_node(
                    state,
                    run.session_id,
                    &run.created_by,
                    eval_spec,
                    "failed",
                    err.message.clone(),
                    json!({ "receipt_verified": false }),
                )
                .await?;
                return Err(err);
            }
        };

        // All scoring, accounting, and persisted evidence consume the verified readback.
        if run.limits.specialist_model.is_some() {
            collaboration
                .include_trial(trial_response.classification.as_ref(), &verified_receipt)?;
        }
        let trial_receipt = &verified_receipt.canonical_receipt;
        let mut scoring =
            score_foundry_trial_receipt_tool(trial_receipt, &run.goal, &run.constraints)?;

        if !trial_receipt_ids.contains(&verified_receipt.receipt_id) {
            trial_receipt_ids.push(verified_receipt.receipt_id.clone());
        }
        if !trial_receipt_digests.contains(&verified_receipt.receipt_digest) {
            trial_receipt_digests.push(verified_receipt.receipt_digest.clone());
        }
        if let Some(foundry_ds_digest) = trial_receipt
            .pointer("/datasetSnapshot/digest")
            .or_else(|| trial_receipt.pointer("/dataset_snapshot/digest"))
            .and_then(Value::as_str)
            .and_then(strip_sha256_prefix)
        {
            pinned_foundry_snapshot_digest = Some(foundry_ds_digest.clone());
            run.dataset_snapshot_digest = Some(foundry_ds_digest);
        }
        run.foundry_receipt_id = Some(verified_receipt.receipt_id.clone());
        run.foundry_receipt_digest = Some(verified_receipt.receipt_digest.clone());

        // Persist durable #140 EvalRun + eval_run_case_trials for Baseline.
        let baseline_eval_run = persist_evolve_variant_eval_run(
            state,
            run,
            eval_spec.agent_id,
            eval_spec.agent_version_id,
            active_dataset_id,
            &dataset_snapshot_digest,
            &scoring.baseline,
            trial_receipt,
            &verified_receipt,
            &case_id_by_name,
            true,
            iteration,
        )
        .await?;
        run.baseline_eval_run_id = Some(baseline_eval_run.id);
        scoring
            .baseline
            .aggregate_metrics
            .representative_eval_run_id = Some(baseline_eval_run.id);

        let iter_spend = trial_receipt
            .pointer("/budget/costUsd")
            .and_then(Value::as_f64)
            .unwrap_or_else(|| {
                scoring.baseline.total_cost_usd
                    + scoring
                        .candidates
                        .iter()
                        .map(|c| c.total_cost_usd)
                        .sum::<f64>()
            })
            .max(0.0);
        let iter_tokens = scoring.baseline.total_tokens
            + scoring
                .candidates
                .iter()
                .map(|c| c.total_tokens)
                .sum::<i64>();
        run.total_spend_usd += iter_spend;
        run.total_tokens = run.total_tokens.saturating_add(iter_tokens);
        run.blocked_cases_count = run
            .blocked_cases_count
            .saturating_add(scoring.total_blocked_cases as i32);
        run.current_iteration = iteration;
        run.baseline_metrics = Some(serde_json::to_value(&scoring.baseline)?);

        for lim in &scoring.limitations {
            if !all_limitations.contains(lim) {
                all_limitations.push(lim.clone());
            }
        }

        // Collect failure diagnostics for next iteration's Prompt Engineering specialist.
        prior_diagnostics.clear();
        for cand in &scoring.candidates {
            if !cand.constraints_passed {
                prior_diagnostics.push(format!(
                    "{} failed constraints ({} failed cases, {} blocked, validation={:.3})",
                    cand.name, cand.failed_cases, cand.blocked_cases, cand.validation_pass_rate,
                ));
            }
        }

        if run.limits.specialist_model.is_some() {
            let context = json!({"verified_receipt_digest":run.foundry_receipt_digest,
                "baseline":model_feedback::variant(&json!(scoring.baseline)),
                "candidates":scoring.candidates.iter().map(|candidate| model_feedback::variant(&json!(candidate))).collect::<Vec<_>>(),
                "case_comparison":scoring.per_case_comparison.iter().map(model_feedback::comparison).collect::<Vec<_>>(),
                "deterministic_winner":scoring.winning_variant_name});
            let verdict = Box::pin(collaboration.turn(
                state,
                server,
                run,
                &eval_spec,
                snapshot.target_type.as_deref(),
                context,
            ))
            .await?;
            if verdict["accept"] != true {
                scoring.winning_variant_name = None;
                let reason = format!("Evaluation specialist veto: {}", verdict["reason"]);
                prior_diagnostics.push("evaluation specialist veto".to_owned());
                all_limitations.push(reason);
            }
        }

        let mut improved_this_round = false;
        let mut iter_candidate_eval_run_id: Option<Uuid> = None;
        if let Some(win_name) = scoring.winning_variant_name.clone()
            && let Some(win_pos) = scoring.candidates.iter().position(|c| c.name == win_name)
        {
            let win_delta = scoring.candidates[win_pos].objective_delta_vs_baseline;
            let beats_prior_best = match best_objective_delta {
                None => true,
                Some(prev_delta) => win_delta > prev_delta + FLOAT_EPS,
            };
            // Always persist durable #140 EvalRun + eval_run_case_trials for the winning variant of this iteration.
            let cand_eval_run = persist_evolve_variant_eval_run(
                state,
                run,
                eval_spec.agent_id,
                eval_spec.agent_version_id,
                active_dataset_id,
                &dataset_snapshot_digest,
                &scoring.candidates[win_pos],
                trial_receipt,
                &verified_receipt,
                &case_id_by_name,
                false,
                iteration,
            )
            .await?;
            iter_candidate_eval_run_id = Some(cand_eval_run.id);
            scoring.candidates[win_pos]
                .aggregate_metrics
                .representative_eval_run_id = Some(cand_eval_run.id);

            if beats_prior_best {
                improved_this_round = true;
                best_objective_delta = Some(win_delta);
                run.candidate_eval_run_id = Some(cand_eval_run.id);
                best_variant_spec = candidate_variants
                    .iter()
                    .find(|v| v.name == win_name)
                    .cloned();
                let win_summary = scoring.candidates[win_pos].clone();
                best_scoring = Some(scoring.clone());
                run.best_candidate = Some(json!({
                    "iteration": iteration,
                    "variant_name": win_name,
                    "effective_model": win_summary.effective_model,
                    "configuration_digest": win_summary.configuration_digest,
                    "body_digest": win_summary.body_digest,
                    "candidate_spec": best_variant_spec,
                    "metrics": win_summary,
                    "objective_delta_vs_baseline": win_summary.objective_delta_vs_baseline,
                    "trial_receipt_id": verified_receipt.receipt_id,
                    "trial_receipt_digest": verified_receipt.receipt_digest,
                    "baseline_eval_run_id": baseline_eval_run.id,
                    "candidate_eval_run_id": cand_eval_run.id,
                    "dataset_snapshot_digest": run.dataset_snapshot_digest,
                    "fixture_digest": dataset_snapshot_digest,
                }));
            }
        } else if let Some(first_cand) = scoring.candidates.first().cloned() {
            // Even without a winner, persist the first evaluated candidate's trials for auditability.
            let cand_eval_run = persist_evolve_variant_eval_run(
                state,
                run,
                eval_spec.agent_id,
                eval_spec.agent_version_id,
                active_dataset_id,
                &dataset_snapshot_digest,
                &first_cand,
                trial_receipt,
                &verified_receipt,
                &case_id_by_name,
                false,
                iteration,
            )
            .await?;
            iter_candidate_eval_run_id = Some(cand_eval_run.id);
            if run.candidate_eval_run_id.is_none() {
                run.candidate_eval_run_id = Some(cand_eval_run.id);
            }
            if let Some(first_mut) = scoring.candidates.first_mut() {
                first_mut.aggregate_metrics.representative_eval_run_id = Some(cand_eval_run.id);
            }
        }

        let eval_insight_sev = if improved_this_round {
            "positive"
        } else if scoring.total_blocked_cases > 0 {
            "warning"
        } else {
            "info"
        };
        record_insight(
            state,
            run.id,
            Some(eval_spec.node.id),
            iteration,
            "trial_evaluation",
            match &scoring.winning_variant_name {
                Some(w) => format!("Iteration {iteration} winner: {w}"),
                None => format!("Iteration {iteration}: no candidate beat baseline"),
            },
            format!(
                "Baseline quality={:.3}, cost=${:.4}, latency={:.1}ms; blocked_cases={}; spend_this_iter=${:.4}; receipt={} (readback verified).",
                scoring.baseline.median_quality,
                scoring.baseline.median_cost_usd,
                scoring.baseline.median_latency_ms,
                scoring.total_blocked_cases,
                iter_spend,
                verified_receipt.receipt_id,
            ),
            eval_insight_sev,
            json!({
                "receipt_id": verified_receipt.receipt_id,
                "receipt_digest": verified_receipt.receipt_digest,
                "readback_verified": verified_receipt.readback_verified,
                "baseline_eval_run_id": baseline_eval_run.id,
                "candidate_eval_run_id": iter_candidate_eval_run_id,
                "dataset_snapshot_digest": dataset_snapshot_digest,
                "winning_variant": scoring.winning_variant_name,
                "blocked_cases": scoring.total_blocked_cases,
            }),
        )
        .await?;
        record_artifact(
            state,
            run.id,
            Some(eval_spec.node.id),
            iteration,
            "trial_evaluation_evidence",
            format!("Trial Scoring & Comparison Evidence (iter {iteration})"),
            json!({
                "scoring": scoring,
                "dataset_snapshot_digest": dataset_snapshot_digest,
                "baseline_eval_run_id": baseline_eval_run.id,
                "candidate_eval_run_id": iter_candidate_eval_run_id,
                "foundry_receipt_id": verified_receipt.receipt_id,
                "foundry_receipt_digest": verified_receipt.receipt_digest,
                "foundry_input_digest": verified_receipt.input_digest,
                "foundry_result_digest": verified_receipt.result_digest,
                "readback_verified": verified_receipt.readback_verified,
            }),
        )
        .await?;
        finish_specialist_node(
            state,
            run.session_id,
            &run.created_by,
            eval_spec,
            "completed",
            format!(
                "Scored {} candidate(s) via trial_workflow_step (winner={})",
                scoring.candidates.len(),
                scoring.winning_variant_name.as_deref().unwrap_or("none")
            ),
            json!({
                "receipt_id": verified_receipt.receipt_id,
                "receipt_digest": verified_receipt.receipt_digest,
                "readback_verified": verified_receipt.readback_verified,
                "baseline_eval_run_id": baseline_eval_run.id,
                "candidate_eval_run_id": iter_candidate_eval_run_id,
                "dataset_snapshot_digest": dataset_snapshot_digest,
                "spend_usd": iter_spend,
                "tokens": iter_tokens,
                "blocked_cases": scoring.total_blocked_cases,
                "improved": improved_this_round,
            }),
        )
        .await?;

        // Preserve all rounds' usage, but publish only evidence from the winner.
        if let Some(scoring) = best_scoring.as_ref() {
            bind_winning_evidence(run, scoring)?;
        }
        // Checkpoint accrued spend, tokens, iteration, eval runs, and receipts atomically via CAS.
        let eval_checkpoint_data = json!({
            "baseline_eval_run_id": run.baseline_eval_run_id,
            "candidate_eval_run_id": run.candidate_eval_run_id,
            "dataset_snapshot_digest": run.dataset_snapshot_digest,
            "foundry_receipt_id": run.foundry_receipt_id,
            "foundry_receipt_digest": run.foundry_receipt_digest,
            "total_spend_usd": run.total_spend_usd,
            "best_scoring": best_scoring,
        });
        checkpoint_evolve_run_cas(
            state,
            run,
            lease_id,
            "evaluation_completed",
            iteration,
            eval_checkpoint_data,
        )
        .await?;

        let receipt_budget_exhausted = trial_receipt
            .pointer("/budget/exhausted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if receipt_budget_exhausted || run.total_spend_usd >= run.limits.max_spend_usd - FLOAT_EPS {
            stopped_due_to_budget = true;
            loop_stop_reason = Some("budget_exhausted".to_string());
            break;
        }
        // Palantir Section 7.4 stop rule: if a round brings no improvement over prior best, stop.
        if !improved_this_round && (best_scoring.is_some() || step_idx > 0) {
            loop_stop_reason = Some("no_improvement_in_round".to_string());
            break;
        }
        // If explicit single-round overrides succeeded cleanly, no need to repeat identical overrides.
        if !input.candidate_overrides.is_empty() && improved_this_round {
            loop_stop_reason = Some("goal_satisfied".to_string());
            break;
        }
    }

    // ------------------------------------------------------------------
    // Specialist 6: Proposal Writing (Fail-Closed Staging + Readback Verification)
    // ------------------------------------------------------------------
    let mut created_proposal_id = run.fde_proposal_id;
    if !stopped_due_to_stale_base {
        let prop_spec = dispatch_specialist_node(
            state,
            run,
            orchestrator_node.id,
            primary_thread_id,
            manager_plan.id,
            session.agent_id,
            "proposal_writing",
            run.current_iteration.max(1),
            "draft-workflow-revision-proposal",
            "Stage candidate revision in Foundry, verify readback parity, and draft workflow_revision FDE proposal",
            json!({
                "has_winner": best_scoring.is_some(),
                "workflow_id": run.target.workflow_id,
                "base_revision": run.target.base_revision,
                "baseline_eval_run_id": run.baseline_eval_run_id,
                "candidate_eval_run_id": run.candidate_eval_run_id,
            }),
        )
        .await?;

        let mut prop_spec_slot = Some(prop_spec);
        if latest_baseline_snapshot.is_none() && best_scoring.is_some() {
            // Checkpoint recovery path: refresh workflow baseline metadata & verify baseRevision has not drifted.
            let prop_child_sid = prop_spec_slot
                .as_ref()
                .expect("prop_spec available")
                .specialist_session_id;
            let refreshed =
                inspect_workflow_baseline(state, server, &run.target, prop_child_sid).await?;
            if refreshed
                .published_revision
                .as_deref()
                .is_some_and(|pub_rev| pub_rev != run.target.base_revision.as_str())
            {
                let live_rev = refreshed
                    .published_revision
                    .clone()
                    .unwrap_or_else(|| "unknown".to_string());
                let detail = format!(
                    "stale_base: published revision changed from {} to {} before checkpointed proposal staging",
                    run.target.base_revision, live_rev
                );
                finish_specialist_node(
                    state,
                    run.session_id,
                    &run.created_by,
                    prop_spec_slot.take().expect("prop_spec available"),
                    "blocked",
                    detail.clone(),
                    json!({ "stale_base": true, "live_published_revision": live_rev }),
                )
                .await?;
                stopped_due_to_stale_base = true;
                loop_stop_reason = Some(detail);
                latest_baseline_snapshot = Some(refreshed);
                // Fall through to terminal status transition below.
                best_scoring = None;
            } else {
                latest_baseline_snapshot = Some(refreshed);
            }
        }

        if let Some(prop_spec) = prop_spec_slot {
            let recommendation = if run.limits.specialist_model.is_some()
                && !stopped_due_to_clearance
                && !stopped_due_to_budget
            {
                let context = json!({
                    "best_candidate": model_feedback::winner(run.best_candidate.as_ref()),
                    "baseline":run.baseline_metrics.as_ref().map(model_feedback::variant),
                    "structure": latest_baseline_snapshot.as_ref().map(|s| &s.structure),
                    "stop_reason":model_feedback::stop_reason(loop_stop_reason.as_deref()),
                    "limitation_count":all_limitations.len()});
                Box::pin(
                    collaboration.turn(
                        state,
                        server,
                        run,
                        &prop_spec,
                        latest_baseline_snapshot
                            .as_ref()
                            .and_then(|s| s.target_type.as_deref()),
                        context,
                    ),
                )
                .await?
            } else if run.limits.specialist_model.is_some() && best_scoring.is_some() {
                return Err(AppError::forbidden(
                    "cannot request model proposal after clearance or spend stop",
                ));
            } else {
                Value::Null
            };
            if let (Some(scoring), Some(win_spec)) =
                (best_scoring.as_ref(), best_variant_spec.as_ref())
                && let Some(ref win_name) = scoring.winning_variant_name
                && let Some(win_summary) = scoring.candidates.iter().find(|c| &c.name == win_name)
            {
                run.candidate_stage_status = "draft_candidate".to_string();
                let prop_iter = run.current_iteration.max(1);
                let stage_status_val = run.candidate_stage_status.clone();
                checkpoint_evolve_run_cas(
                    state,
                    run,
                    lease_id,
                    "proposal_draft_candidate",
                    prop_iter,
                    json!({
                        "candidate_stage_status": stage_status_val,
                        "winning_variant": win_name,
                        "best_scoring": scoring,
                    }),
                )
                .await?;

                let baseline_snap = latest_baseline_snapshot.as_ref();
                let step_id = run
                    .target
                    .step_id
                    .clone()
                    .or_else(|| baseline_snap.map(|s| s.step_id.clone()))
                    .unwrap_or_else(|| "proposal".to_string());
                let effective_model_json = win_spec
                    .model
                    .as_ref()
                    .map(|m| json!({ "provider": m.provider, "name": m.name }))
                    .or_else(|| win_summary.effective_model.clone())
                    .or_else(|| {
                        baseline_snap
                            .and_then(|s| s.baseline_model.as_ref())
                            .map(|m| json!({ "provider": m.provider, "name": m.name }))
                    });

                let mut llm_cfg = Map::new();
                if let Some(m) = effective_model_json.clone() {
                    llm_cfg.insert("model".to_string(), m);
                }
                if let Some(ref sp) = win_spec.system_prompt {
                    llm_cfg.insert("systemPrompt".to_string(), json!(sp));
                } else if let Some(snap) = baseline_snap {
                    llm_cfg.insert(
                        "systemPrompt".to_string(),
                        json!(snap.baseline_system_prompt),
                    );
                }
                if let Some(ref ntr) = win_spec.no_tool_reminder {
                    llm_cfg.insert("noToolReminder".to_string(), json!(ntr));
                }

                let mut step_cfg = Map::new();
                step_cfg.insert("stepId".to_string(), json!(step_id));
                if !llm_cfg.is_empty() {
                    step_cfg.insert("llm".to_string(), Value::Object(llm_cfg));
                }
                if let Some(ref g) = win_spec.goal {
                    step_cfg.insert("goal".to_string(), json!(g));
                } else if let Some(snap) = baseline_snap {
                    step_cfg.insert("goal".to_string(), json!(snap.baseline_goal));
                }
                let candidate_step_config = Value::Object(step_cfg);

                // Fail-closed candidate revision staging + readback parity in Foundry.
                let mut staged_candidate_revision: Option<String> = None;
                let mut staged_body_digest: Option<String> = None;
                let mut staged_config_digest: Option<String> = None;
                let mut blocking_reasons: Vec<String> = Vec::new();
                let mut staging_error_msg: Option<String> = None;

                match resolve_foundry_tool_on_allowlist(
                    server,
                    FOUNDRY_TOOL_CREATE_WORKFLOW_CANDIDATE_REVISION,
                    "create_workflow_candidate_revision",
                ) {
                    None => {
                        blocking_reasons.push("staging_tool_not_allowlisted".to_string());
                        staging_error_msg = Some(format!(
                            "Fail-closed candidate staging block: MCP server '{}' tool_allowlist does not permit '{}' or 'create_workflow_candidate_revision'",
                            server.name, FOUNDRY_TOOL_CREATE_WORKFLOW_CANDIDATE_REVISION
                        ));
                    }
                    Some(stage_tool) => {
                        let base_rev_json = run
                            .target
                            .base_revision
                            .parse::<u64>()
                            .map(|n| json!(n))
                            .unwrap_or_else(|_| json!(run.target.base_revision));
                        let stage_args = json!({
                            "workflowId": run.target.workflow_id,
                            "baseRevision": base_rev_json,
                            "candidateStepConfig": candidate_step_config,
                            "sourceRef": format!("evolve-run:{}", run.id),
                        });
                        match invoke_foundry_mcp_tool(
                            state,
                            server,
                            stage_tool,
                            stage_args,
                            Some(prop_spec.specialist_session_id),
                        )
                        .await
                        {
                            Ok(stage_resp) => {
                                if let Some(rev) = stage_resp
                                    .get("candidateRevision")
                                    .or_else(|| stage_resp.get("candidate_revision"))
                                    .and_then(|v| parse_revision_value(v, "candidateRevision").ok())
                                {
                                    staged_candidate_revision = Some(rev);
                                    staged_body_digest = stage_resp
                                        .get("bodyDigest")
                                        .or_else(|| stage_resp.get("body_digest"))
                                        .or_else(|| stage_resp.get("candidateBodyDigest"))
                                        .and_then(Value::as_str)
                                        .and_then(strip_sha256_prefix);
                                    staged_config_digest = stage_resp
                                        .get("configDigest")
                                        .or_else(|| stage_resp.get("config_digest"))
                                        .or_else(|| stage_resp.get("candidateConfigDigest"))
                                        .or_else(|| stage_resp.get("configurationDigest"))
                                        .or_else(|| stage_resp.get("configuration_digest"))
                                        .and_then(Value::as_str)
                                        .and_then(strip_sha256_prefix);

                                    // Fail closed if staged candidate digest disagrees with evaluated winning variant!
                                    if let (Some(eval_cfg), Some(stage_cfg)) = (
                                        win_summary.configuration_digest.as_deref(),
                                        staged_config_digest.as_deref(),
                                    ) && !constant_time_digest_eq(eval_cfg, stage_cfg)
                                    {
                                        blocking_reasons.push(
                                            "staged_configuration_digest_mismatch".to_string(),
                                        );
                                        staging_error_msg = Some(format!(
                                            "Fail-closed candidate staging block: staged configurationDigest '{stage_cfg}' disagrees with evaluated winning variant digest '{eval_cfg}'"
                                        ));
                                    }
                                    if staging_error_msg.is_none()
                                        && let (Some(eval_body), Some(stage_body)) = (
                                            win_summary.body_digest.as_deref(),
                                            staged_body_digest.as_deref(),
                                        )
                                        && !constant_time_digest_eq(eval_body, stage_body)
                                    {
                                        blocking_reasons
                                            .push("staged_body_digest_mismatch".to_string());
                                        staging_error_msg = Some(format!(
                                            "Fail-closed candidate staging block: staged bodyDigest '{stage_body}' disagrees with evaluated winning variant bodyDigest '{eval_body}'"
                                        ));
                                    }
                                } else {
                                    blocking_reasons.push("candidate_revision_missing".to_string());
                                    staging_error_msg = Some(
                                        "Fail-closed candidate staging block: Foundry create_workflow_candidate_revision response omitted a valid candidateRevision"
                                            .to_string(),
                                    );
                                }
                            }
                            Err(err) if is_stale_base_error_message(&err.message) => {
                                stopped_due_to_stale_base = true;
                                loop_stop_reason = Some(format!(
                                    "stale_base while staging candidate revision: {}",
                                    err.message
                                ));
                            }
                            Err(err) => {
                                blocking_reasons.push("candidate_staging_call_failed".to_string());
                                staging_error_msg = Some(format!(
                                    "Fail-closed candidate staging block: Foundry create_workflow_candidate_revision failed: {}",
                                    err.message
                                ));
                            }
                        }
                    }
                }

                // Server-side readback parity verification of the staged candidate revision in Foundry.
                if !stopped_due_to_stale_base
                    && staging_error_msg.is_none()
                    && let Some(ref cand_rev_str) = staged_candidate_revision
                {
                    run.candidate_stage_status = "staged".to_string();
                    if let Some(inspect_tool) = resolve_foundry_tool_on_allowlist(
                        server,
                        FOUNDRY_TOOL_INSPECT_WORKFLOW_REVISIONS,
                        "inspect_workflow_revisions",
                    ) {
                        let cand_rev_arg = cand_rev_str
                            .parse::<u64>()
                            .map(|n| json!(n))
                            .unwrap_or_else(|_| json!(cand_rev_str));
                        match invoke_foundry_mcp_tool(
                            state,
                            server,
                            inspect_tool,
                            json!({
                                "workflowId": run.target.workflow_id,
                                "revision": cand_rev_arg,
                            }),
                            Some(prop_spec.specialist_session_id),
                        )
                        .await
                        {
                            Ok(rb) => {
                                let rb_published_rev = rb
                                    .get("publishedRevision")
                                    .or_else(|| rb.get("published_revision"))
                                    .and_then(|v| {
                                        parse_revision_value(v, "publishedRevision").ok()
                                    });
                                if let Some(ref pub_rev) = rb_published_rev
                                    && pub_rev != run.target.base_revision.as_str()
                                {
                                    stopped_due_to_stale_base = true;
                                    loop_stop_reason = Some(format!(
                                        "stale_base during candidate staging readback: publishedRevision drifted from {} to {}",
                                        run.target.base_revision, pub_rev
                                    ));
                                } else {
                                    let rb_body_digest = rb
                                        .pointer("/snapshot/bodyDigest")
                                        .or_else(|| rb.pointer("/snapshot/body_digest"))
                                        .or_else(|| rb.get("bodyDigest"))
                                        .and_then(Value::as_str)
                                        .and_then(strip_sha256_prefix);
                                    let rb_cfg_digest = rb
                                        .pointer("/snapshot/configDigest")
                                        .or_else(|| rb.pointer("/snapshot/config_digest"))
                                        .or_else(|| rb.get("configDigest"))
                                        .or_else(|| rb.pointer("/snapshot/configurationDigest"))
                                        .or_else(|| rb.pointer("/snapshot/configuration_digest"))
                                        .or_else(|| rb.get("configurationDigest"))
                                        .and_then(Value::as_str)
                                        .and_then(strip_sha256_prefix);

                                    if let (Some(stage_b), Some(rb_b)) =
                                        (staged_body_digest.as_deref(), rb_body_digest.as_deref())
                                        && !constant_time_digest_eq(stage_b, rb_b)
                                    {
                                        blocking_reasons.push(
                                            "staged_readback_body_digest_mismatch".to_string(),
                                        );
                                        staging_error_msg = Some(format!(
                                            "Fail-closed candidate staging readback block: revision '{cand_rev_str}' readback bodyDigest '{rb_b}' disagrees with staged '{stage_b}'"
                                        ));
                                    }
                                    if staging_error_msg.is_none()
                                        && let (Some(eval_c), Some(rb_c)) = (
                                            win_summary.configuration_digest.as_deref(),
                                            rb_cfg_digest.as_deref(),
                                        )
                                        && !constant_time_digest_eq(eval_c, rb_c)
                                    {
                                        blocking_reasons.push(
                                            "staged_readback_configuration_digest_mismatch"
                                                .to_string(),
                                        );
                                        staging_error_msg = Some(format!(
                                            "Fail-closed candidate staging readback block: revision '{cand_rev_str}' readback configurationDigest '{rb_c}' disagrees with evaluated '{eval_c}'"
                                        ));
                                    }
                                    if staging_error_msg.is_none() {
                                        if staged_body_digest.is_none() {
                                            staged_body_digest = rb_body_digest;
                                        }
                                        if staged_config_digest.is_none() {
                                            staged_config_digest = rb_cfg_digest.or_else(|| {
                                                win_summary.configuration_digest.clone()
                                            });
                                        }
                                    }
                                }
                            }
                            Err(err) => {
                                blocking_reasons
                                    .push("staged_candidate_readback_failed".to_string());
                                staging_error_msg = Some(format!(
                                    "Fail-closed candidate staging readback block: inspect_workflow_revisions failed for staged revision '{cand_rev_str}': {}",
                                    err.message
                                ));
                            }
                        }
                    }
                }

                if stopped_due_to_stale_base {
                    run.candidate_stage_status = "staging_failed".to_string();
                    finish_specialist_node(
                        state,
                        run.session_id,
                        &run.created_by,
                        prop_spec,
                        "blocked",
                        loop_stop_reason
                            .clone()
                            .unwrap_or_else(|| "stale_base".to_string()),
                        json!({
                            "stale_base": true,
                            "candidate_stage_status": run.candidate_stage_status,
                        }),
                    )
                    .await?;
                } else if let Some(err_msg) = staging_error_msg {
                    stopped_due_to_staging_failure = true;
                    run.candidate_stage_status = "staging_failed".to_string();
                    loop_stop_reason = Some(err_msg.clone());
                    all_limitations.push(err_msg.clone());
                    record_insight(
                        state,
                        run.id,
                        Some(prop_spec.node.id),
                        run.current_iteration.max(1),
                        "staging_failed",
                        "Candidate revision staging failed closed",
                        err_msg.clone(),
                        "error",
                        json!({
                            "workflow_id": run.target.workflow_id,
                            "base_revision": run.target.base_revision,
                            "candidate_stage_status": run.candidate_stage_status,
                            "blocking_reasons": blocking_reasons,
                        }),
                    )
                    .await?;
                    run.evidence_summary = Some(json!({
                        "overall_passed": false,
                        "evolve_run_id": run.id,
                        "workflow_id": run.target.workflow_id,
                        "base_revision": run.target.base_revision,
                        "candidate_stage_status": run.candidate_stage_status,
                        "blocking_reasons": blocking_reasons,
                        "dataset_snapshot_digest": run.dataset_snapshot_digest,
                        "baseline_eval_run_id": run.baseline_eval_run_id,
                        "candidate_eval_run_id": run.candidate_eval_run_id,
                        "foundry_receipt_id": run.foundry_receipt_id,
                        "foundry_receipt_digest": run.foundry_receipt_digest,
                        "stop_reason": err_msg,
                        "limitations": all_limitations,
                        "trial_receipt_ids": trial_receipt_ids,
                        "trial_receipt_digests": trial_receipt_digests,
                    }));
                    let failed_iter = run.current_iteration.max(1);
                    let failed_stage_data = json!({
                        "candidate_stage_status": run.candidate_stage_status,
                        "blocking_reasons": blocking_reasons,
                        "best_scoring": scoring,
                    });
                    let _ = checkpoint_evolve_run_cas(
                        state,
                        run,
                        lease_id,
                        "proposal_staging_failed",
                        failed_iter,
                        failed_stage_data,
                    )
                    .await;
                    finish_specialist_node(
                        state,
                        run.session_id,
                        &run.created_by,
                        prop_spec,
                        "failed",
                        err_msg,
                        json!({
                            "proposal_emitted": false,
                            "staged_in_foundry": false,
                            "candidate_stage_status": run.candidate_stage_status,
                            "blocking_reasons": blocking_reasons,
                        }),
                    )
                    .await?;
                } else {
                    let candidate_revision_str = staged_candidate_revision
                        .expect("staged_candidate_revision must exist when staging succeeded");
                    let staged_in_foundry = true;
                    run.candidate_stage_status = "verified".to_string();

                    let effective_cand_config_digest = staged_config_digest
                        .clone()
                        .or_else(|| win_summary.configuration_digest.clone());
                    let effective_cand_body_digest = staged_body_digest
                        .clone()
                        .or_else(|| win_summary.body_digest.clone());

                    let mut artifact_obj = Map::new();
                    artifact_obj.insert("kind".to_string(), json!("workflow_revision"));
                    artifact_obj.insert("workflowId".to_string(), json!(run.target.workflow_id));
                    let base_rev_val = run
                        .target
                        .base_revision
                        .parse::<u64>()
                        .map(|n| json!(n))
                        .unwrap_or_else(|_| json!(run.target.base_revision));
                    artifact_obj.insert("baseRevision".to_string(), base_rev_val);
                    let cand_rev_val = candidate_revision_str
                        .parse::<u64>()
                        .map(|n| json!(n))
                        .unwrap_or_else(|_| json!(candidate_revision_str));
                    artifact_obj.insert("candidateRevision".to_string(), cand_rev_val);
                    artifact_obj.insert(
                        "candidateStepConfig".to_string(),
                        candidate_step_config.clone(),
                    );
                    if let Some(ref bdig) = effective_cand_body_digest {
                        artifact_obj.insert("candidateBodyDigest".to_string(), json!(bdig));
                    }
                    if let Some(ref cdig) = effective_cand_config_digest {
                        artifact_obj
                            .insert("candidateConfigurationDigest".to_string(), json!(cdig));
                        artifact_obj.insert("candidateConfigDigest".to_string(), json!(cdig));
                    }
                    if let Some(ref ds_dig) = run.dataset_snapshot_digest {
                        artifact_obj.insert("datasetSnapshotDigest".to_string(), json!(ds_dig));
                    }
                    if let Some(ref rid) = run.foundry_receipt_id {
                        artifact_obj.insert("foundryReceiptId".to_string(), json!(rid));
                    }
                    if let Some(ref rdig) = run.foundry_receipt_digest {
                        artifact_obj.insert("foundryReceiptDigest".to_string(), json!(rdig));
                    }
                    if let Some(base_er) = run.baseline_eval_run_id {
                        artifact_obj
                            .insert("baselineEvalRunId".to_string(), json!(base_er.to_string()));
                    }
                    if let Some(cand_er) = run.candidate_eval_run_id {
                        artifact_obj
                            .insert("candidateEvalRunId".to_string(), json!(cand_er.to_string()));
                    }
                    if let Some(ref ont) = run.target.target_ontology {
                        artifact_obj.insert("target_ontology".to_string(), json!(ont));
                    }
                    if let Some(tt) = baseline_snap.and_then(|s| s.target_type.as_ref()) {
                        artifact_obj.insert("targetType".to_string(), json!(tt));
                    }
                    artifact_obj.insert("evolveRunId".to_string(), json!(run.id.to_string()));

                    let (validated_artifact, artifact_digest) =
                        validate_fde_proposal_artifact(&Value::Object(artifact_obj))?;

                    let mut modified_items = Vec::new();
                    if win_spec.model.is_some() {
                        modified_items.push(json!({
                            "field": "llm.model",
                            "from": baseline_snap.and_then(|s| s.baseline_model.as_ref()),
                            "to": win_spec.model,
                        }));
                    }
                    if win_spec.system_prompt.is_some() {
                        modified_items.push(json!({
                            "field": "llm.systemPrompt",
                            "base_chars": baseline_snap.map(|s| s.baseline_system_prompt.len()).unwrap_or(0),
                            "candidate_chars": win_spec.system_prompt.as_ref().map(String::len).unwrap_or(0),
                        }));
                    }
                    if win_spec.goal.is_some() {
                        modified_items.push(json!({
                            "field": "goal",
                            "base_chars": baseline_snap.map(|s| s.baseline_goal.len()).unwrap_or(0),
                            "candidate_chars": win_spec.goal.as_ref().map(String::len).unwrap_or(0),
                        }));
                    }
                    let diff_summary = validate_fde_proposal_diff_summary(&json!({
                        "summary": format!(
                            "Workflow '{}' revision {} -> {} ({}; objective_delta={:+.4}, quality={:.3}->{:.3}, cost=${:.4}->${:.4}, latency={:.1}ms->{:.1}ms)",
                            run.target.workflow_id,
                            run.target.base_revision,
                            candidate_revision_str,
                            run.goal.kind,
                            win_summary.objective_delta_vs_baseline,
                            scoring.baseline.median_quality,
                            win_summary.median_quality,
                            scoring.baseline.median_cost_usd,
                            win_summary.median_cost_usd,
                            scoring.baseline.median_latency_ms,
                            win_summary.median_latency_ms,
                        ),
                        "added": [],
                        "modified": modified_items,
                        "removed": [],
                        "base_revision": run.target.base_revision,
                        "candidate_revision": candidate_revision_str,
                        "staged_in_foundry": staged_in_foundry,
                        "candidate_stage_status": run.candidate_stage_status,
                    }))?;

                    let evolve_evidence = json!({
                        "specialist_recommendation": recommendation,
                        "structure_base_digest": latest_baseline_snapshot.as_ref().and_then(|s| s.base_body_digest.as_ref()),
                        "structure_base_release": latest_baseline_snapshot.as_ref().and_then(|s| s.release.as_ref()),
                        "overall_passed": true,
                        "evolve_run_id": run.id,
                        "workflow_id": run.target.workflow_id,
                        "base_revision": run.target.base_revision,
                        "candidate_revision": candidate_revision_str,
                        "candidate_stage_status": run.candidate_stage_status,
                        "blocking_reasons": [],
                        "candidate_body_digest": effective_cand_body_digest,
                        "candidate_configuration_digest": effective_cand_config_digest,
                        "dataset_snapshot_digest": run.dataset_snapshot_digest,
                        "baseline_eval_run_id": run.baseline_eval_run_id,
                        "candidate_eval_run_id": run.candidate_eval_run_id,
                        "foundry_receipt_id": run.foundry_receipt_id,
                        "foundry_receipt_digest": run.foundry_receipt_digest,
                        "goal": run.goal,
                        "engine_objective": run.engine_objective,
                        "winning_variant": win_name,
                        "baseline_metrics": scoring.baseline,
                        "candidate_metrics": win_summary,
                        "deltas": {
                            "objective_delta_vs_baseline": win_summary.objective_delta_vs_baseline,
                            "quality_delta": win_summary.quality_delta,
                            "cost_delta_pct": win_summary.cost_delta_pct,
                            "latency_delta_pct": win_summary.latency_delta_pct,
                        },
                        "per_variant": scoring.candidates,
                        "per_case": scoring.per_case_comparison,
                        "confidence": scoring.confidence,
                        "limitations": all_limitations,
                        "blocked_cases_count": run.blocked_cases_count,
                        "blocked_counts": scoring.blocked_counts,
                        "constraints_passed": win_summary.constraints_passed,
                        "constraint_violations": win_summary.constraint_violations,
                        "trial_receipt_ids": trial_receipt_ids,
                        "trial_receipt_digests": trial_receipt_digests,
                        "total_spend_usd": run.total_spend_usd,
                        "total_tokens": run.total_tokens,
                        "iterations_completed": run.current_iteration,
                    });

                    let (verification_receipt, _) =
                        validate_fde_proposal_verification_receipt(&json!({
                            "status": "passed",
                            "iterations": run.current_iteration,
                            "dataset_snapshot_digest": run.dataset_snapshot_digest,
                            "baseline_eval_run_id": run.baseline_eval_run_id,
                            "candidate_eval_run_id": run.candidate_eval_run_id,
                            "foundry_receipt_id": run.foundry_receipt_id,
                            "foundry_receipt_digest": run.foundry_receipt_digest,
                            "trial_receipt_ids": trial_receipt_ids,
                            "trial_receipt_digests": trial_receipt_digests,
                            "candidate_stage_status": run.candidate_stage_status,
                            "candidate_body_digest": effective_cand_body_digest,
                            "candidate_configuration_digest": effective_cand_config_digest,
                            "preview_metrics": {
                                "baseline_quality": scoring.baseline.median_quality,
                                "candidate_quality": win_summary.median_quality,
                                "baseline_cost_usd": scoring.baseline.median_cost_usd,
                                "candidate_cost_usd": win_summary.median_cost_usd,
                                "baseline_latency_ms": scoring.baseline.median_latency_ms,
                                "candidate_latency_ms": win_summary.median_latency_ms,
                                "objective_delta": win_summary.objective_delta_vs_baseline,
                                "blocked_cases": run.blocked_cases_count,
                            },
                            "validation_errors": [],
                            "checked_at": Utc::now().to_rfc3339(),
                        }))?;

                    // CRITICAL FOUR-EYES INVARIANT: created_by MUST be the human requester (`run.created_by`),
                    // NEVER an orchestrator/service identity!
                    let proposal_creator = validate_human_requester_subject(&run.created_by)?;
                    let proposal_id = Uuid::new_v4();
                    let now = Utc::now();
                    let persisted_proposal = state
                        .create_fde_proposal(FdeProposalRecord {
                            id: proposal_id,
                            proposal_id,
                            tenant_id: state.current_tenant_id(),
                            team_id: run.team_id,
                            project_id: None,
                            mcp_server_id: run.target.mcp_server_id,
                            work_item_id: None,
                            approval_id: None,
                            agent_release_id: None,
                            title: format!("[AIP Evolve] {}", run.title),
                            goal: run.goal.text.clone(),
                            status: "awaiting_human_approval".to_string(),
                            approval_required: true,
                            blocking_reasons: Vec::new(),
                            input_samples: json!({
                                "evolve_run_id": run.id,
                                "eval_dataset_id": run.eval_dataset_id,
                                "dataset_snapshot_digest": run.dataset_snapshot_digest,
                                "baseline_eval_run_id": run.baseline_eval_run_id,
                                "candidate_eval_run_id": run.candidate_eval_run_id,
                                "validation": run.validation,
                            }),
                            generated_changes: json!({
                                "workflow_id": run.target.workflow_id,
                                "base_revision": run.target.base_revision,
                                "candidate_revision": candidate_revision_str,
                                "candidate_step_config": candidate_step_config,
                                "candidate_body_digest": effective_cand_body_digest,
                                "candidate_configuration_digest": effective_cand_config_digest,
                            }),
                            catalog_resource_count: 1,
                            impact_plan: json!({
                                "impact_digest": artifact_digest,
                                "workflow_id": run.target.workflow_id,
                                "base_revision": run.target.base_revision,
                                "ontology_release": baseline_snap.and_then(|s| s.release.clone()),
                            }),
                            sample_diff_digest: None,
                            sample_diff_response: None,
                            unified_bundle: None,
                            evolve_result: Some(evolve_evidence.clone()),
                            approved_by: None,
                            approved_at: None,
                            approval_comment: None,
                            rejected_by: None,
                            rejected_at: None,
                            rejection_reason: None,
                            cancelled_by: None,
                            cancelled_at: None,
                            cancel_reason: None,
                            delivery_readback: None,
                            applied_by: None,
                            applied_at: None,
                            execution_receipt: None,
                            created_by: proposal_creator,
                            created_at: now,
                            updated_at: now,
                            mode: Some("evolve".to_string()),
                            artifact: Some(validated_artifact),
                            artifact_digest: Some(artifact_digest.clone()),
                            diff_summary: Some(diff_summary),
                            verification_receipt: Some(verification_receipt),
                            viewer_subject_id: None,
                            viewer_can_approve: None,
                            viewer_approval_block_reason: None,
                            audit_history: Vec::new(),
                        })
                        .await?;

                    created_proposal_id = Some(persisted_proposal.id);
                    run.evidence_summary = Some(evolve_evidence);
                    run.fde_proposal_id = Some(persisted_proposal.id);

                    record_artifact(
                        state,
                        run.id,
                        Some(prop_spec.node.id),
                        run.current_iteration.max(1),
                        "workflow_revision_proposal",
                        format!("Workflow Revision Proposal {}", persisted_proposal.id),
                        json!({
                            "proposal_id": persisted_proposal.id,
                            "artifact_digest": artifact_digest,
                            "workflow_id": run.target.workflow_id,
                            "base_revision": run.target.base_revision,
                            "candidate_revision": candidate_revision_str,
                            "candidate_stage_status": run.candidate_stage_status,
                            "candidate_body_digest": effective_cand_body_digest,
                            "candidate_configuration_digest": effective_cand_config_digest,
                            "baseline_eval_run_id": run.baseline_eval_run_id,
                            "candidate_eval_run_id": run.candidate_eval_run_id,
                            "foundry_receipt_id": run.foundry_receipt_id,
                            "foundry_receipt_digest": run.foundry_receipt_digest,
                            "created_by": persisted_proposal.created_by,
                            "status": persisted_proposal.status,
                        }),
                    )
                    .await?;
                    record_insight(
                        state,
                        run.id,
                        Some(prop_spec.node.id),
                        run.current_iteration.max(1),
                        "proposal_ready",
                        "Drafted workflow_revision FDE proposal for four-eyes approval",
                        format!(
                            "Proposal {} (digest {}) created with requester '{}' awaiting independent Approver review.",
                            persisted_proposal.id,
                            &artifact_digest[..12],
                            persisted_proposal.created_by
                        ),
                        "positive",
                        json!({
                            "proposal_id": persisted_proposal.id,
                            "artifact_digest": artifact_digest,
                            "candidate_stage_status": run.candidate_stage_status,
                        }),
                    )
                    .await?;
                    finish_specialist_node(
                        state,
                        run.session_id,
                        &run.created_by,
                        prop_spec,
                        "completed",
                        format!(
                            "Created workflow_revision FDE proposal {}",
                            persisted_proposal.id
                        ),
                        json!({
                            "proposal_id": persisted_proposal.id,
                            "artifact_digest": artifact_digest,
                            "candidate_stage_status": run.candidate_stage_status,
                        }),
                    )
                    .await?;
                }
            } else {
                // Section 7.8: Budget/iterations exhausted or no improvement -> write summary with limitations, no proposal.
                let summary_payload = json!({
                    "specialist_recommendation": recommendation,
                    "structure_base_digest": latest_baseline_snapshot.as_ref().and_then(|s| s.base_body_digest.as_ref()),
                    "structure_base_release": latest_baseline_snapshot.as_ref().and_then(|s| s.release.as_ref()),
                    "overall_passed": false,
                    "evolve_run_id": run.id,
                    "workflow_id": run.target.workflow_id,
                    "base_revision": run.target.base_revision,
                    "candidate_stage_status": run.candidate_stage_status,
                    "dataset_snapshot_digest": run.dataset_snapshot_digest,
                    "baseline_eval_run_id": run.baseline_eval_run_id,
                    "candidate_eval_run_id": run.candidate_eval_run_id,
                    "foundry_receipt_id": run.foundry_receipt_id,
                    "foundry_receipt_digest": run.foundry_receipt_digest,
                    "iterations_completed": run.current_iteration,
                    "total_spend_usd": run.total_spend_usd,
                    "blocked_cases_count": run.blocked_cases_count,
                    "stop_reason": loop_stop_reason,
                    "limitations": all_limitations,
                    "trial_receipt_ids": trial_receipt_ids,
                    "trial_receipt_digests": trial_receipt_digests,
                });
                run.evidence_summary = Some(summary_payload.clone());
                record_artifact(
                    state,
                    run.id,
                    Some(prop_spec.node.id),
                    run.current_iteration.max(1),
                    "run_summary_no_proposal",
                    "Evolve Run Summary (No Proposal Emitted)",
                    summary_payload,
                )
                .await?;
                finish_specialist_node(
                    state,
                    run.session_id,
                    &run.created_by,
                    prop_spec,
                    if stopped_due_to_clearance {
                        "blocked"
                    } else {
                        "completed"
                    },
                    "No candidate met constraints and improvement criteria; wrote limitations summary without proposal."
                        .to_string(),
                    json!({ "proposal_emitted": false }),
                )
                .await?;
            }
        }
    }

    let now = Utc::now();
    if stopped_due_to_stale_base {
        run.status = "stale_base".to_string();
        run.stop_reason = loop_stop_reason.or_else(|| Some("stale_base".to_string()));
    } else if stopped_due_to_staging_failure {
        run.status = "failed".to_string();
        run.stop_reason = loop_stop_reason.or_else(|| Some("candidate_staging_failed".to_string()));
        run.completed_at = Some(now);
    } else if created_proposal_id.is_some() && best_scoring.is_some() {
        run.status = "proposal_ready".to_string();
        run.stop_reason = loop_stop_reason.or_else(|| Some("proposal_ready".to_string()));
        run.completed_at = Some(now);
    } else if stopped_due_to_budget {
        run.status = "budget_exhausted".to_string();
        run.stop_reason = loop_stop_reason.or_else(|| Some("budget_exhausted".to_string()));
        run.completed_at = Some(now);
    } else if stopped_due_to_clearance {
        run.status = "failed".to_string();
        run.stop_reason = loop_stop_reason.or_else(|| Some("model_clearance_blocked".to_string()));
        run.completed_at = Some(now);
    } else {
        run.status = "completed_no_improvement".to_string();
        run.stop_reason = loop_stop_reason.or_else(|| Some("completed_no_improvement".to_string()));
        run.completed_at = Some(now);
    }

    finish_execution(
        state,
        principal,
        run,
        lease_id,
        orchestrator_node,
        primary_thread_id,
        manager_plan,
    )
    .await
}

async fn finish_execution(
    state: &AppState,
    principal: &Principal,
    run: &mut EvolveFleetRun,
    lease_id: &str,
    orchestrator_node: &mut EvolveFleetNode,
    primary_thread_id: Option<Uuid>,
    manager_plan: &ManagerAgentPlan,
) -> Result<EvolveFleetRunDetail, AppError> {
    let now = Utc::now();
    let final_thread_status = match run.status.as_str() {
        "proposal_ready" | "completed_no_improvement" => "completed",
        "stale_base" | "budget_exhausted" => "blocked",
        _ => "failed",
    };
    orchestrator_node.status = final_thread_status.to_string();
    orchestrator_node.summary = run.stop_reason.clone();
    orchestrator_node.metrics = json!({
        "iterations_completed": run.current_iteration,
        "total_spend_usd": run.total_spend_usd,
        "total_tokens": run.total_tokens,
        "blocked_cases_count": run.blocked_cases_count,
        "proposal_id": run.fde_proposal_id,
        "candidate_stage_status": run.candidate_stage_status,
        "baseline_eval_run_id": run.baseline_eval_run_id,
        "candidate_eval_run_id": run.candidate_eval_run_id,
        "foundry_receipt_id": run.foundry_receipt_id,
    });
    orchestrator_node.completed_at = Some(now);
    let _ = state
        .update_evolve_fleet_node(orchestrator_node.clone())
        .await?;
    if let Some(pt_id) = primary_thread_id {
        let _ = state
            .update_session_thread_status(pt_id, final_thread_status)
            .await;
    }

    let _ = state
        .update_manager_agent_plan_review(
            manager_plan.id,
            json!({
                "status": run.status,
                "iterations_completed": run.current_iteration,
                "total_spend_usd": run.total_spend_usd,
                "proposal_id": run.fde_proposal_id,
                "candidate_stage_status": run.candidate_stage_status,
                "stop_reason": run.stop_reason,
            }),
            if run.status == "proposal_ready" || run.status == "completed_no_improvement" {
                "completed".to_string()
            } else {
                "blocked".to_string()
            },
            None,
        )
        .await;

    let final_expected_version = run.version;
    run.execution_lease_id = None;
    run.checkpoint = Some(json!({
        "phase": "terminal",
        "iteration": run.current_iteration,
        "status": run.status,
        "candidate_stage_status": run.candidate_stage_status,
        "baseline_eval_run_id": run.baseline_eval_run_id,
        "candidate_eval_run_id": run.candidate_eval_run_id,
        "foundry_receipt_id": run.foundry_receipt_id,
        "foundry_receipt_digest": run.foundry_receipt_digest,
        "updated_at": Utc::now().to_rfc3339(),
    }));
    *run = state
        .update_evolve_fleet_run_cas(run.clone(), final_expected_version, Some(lease_id))
        .await?;
    let _ = state
        .append_event(
            "system",
            None,
            run.session_id,
            "evolve_fleet.execution_finished",
            json!({
                "run_id": run.id,
                "status": run.status,
                "iterations": run.current_iteration,
                "total_spend_usd": run.total_spend_usd,
                "fde_proposal_id": run.fde_proposal_id,
                "candidate_stage_status": run.candidate_stage_status,
                "baseline_eval_run_id": run.baseline_eval_run_id,
                "candidate_eval_run_id": run.candidate_eval_run_id,
                "foundry_receipt_id": run.foundry_receipt_id,
                "stop_reason": run.stop_reason,
            }),
        )
        .await;
    state
        .append_audit_log(new_audit_log(
            Some(run.session_id),
            "user",
            None,
            "evolve_fleet.run_executed",
            "evolve_fleet_run",
            Some(run.id),
            json!({
                "run_id": run.id,
                "executed_by": principal.subject_id,
                "status": run.status,
                "current_iteration": run.current_iteration,
                "total_spend_usd": run.total_spend_usd,
                "blocked_cases_count": run.blocked_cases_count,
                "fde_proposal_id": run.fde_proposal_id,
                "candidate_stage_status": run.candidate_stage_status,
                "baseline_eval_run_id": run.baseline_eval_run_id,
                "candidate_eval_run_id": run.candidate_eval_run_id,
                "foundry_receipt_id": run.foundry_receipt_id,
                "stop_reason": run.stop_reason,
            }),
        ))
        .await?;

    build_evolve_fleet_run_detail(state, principal, run.clone()).await
}

pub(crate) fn operator_resume_budget_available(run: &EvolveFleetRun) -> bool {
    run.current_iteration < run.limits.max_iterations
        && run.total_spend_usd < run.limits.max_spend_usd - FLOAT_EPS
        && run.status != "budget_exhausted"
}

pub(crate) async fn resume_evolve_fleet_run(
    state: &AppState,
    principal: &Principal,
    run_id: Uuid,
    authorized_version: i64,
    input: ResumeEvolveFleetRunRequest,
) -> Result<EvolveFleetRunDetail, AppError> {
    let resumer = validate_human_requester_subject(&principal.subject_id)?;
    let instructions = input.instructions.trim();
    if instructions.is_empty()
        || instructions.len() > 4000
        || instructions
            .chars()
            .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
    {
        return Err(AppError::bad_request(
            "instructions must be a non-empty string up to 4000 characters without control characters",
        ));
    }

    let mut run = state.get_evolve_fleet_run(run_id).await?;
    if !resumer.eq_ignore_ascii_case(run.created_by.trim()) {
        return Err(AppError::forbidden(format!(
            "four-eyes policy violation: only run requester '{}' may resume evolve fleet run {}",
            run.created_by, run.id
        )));
    }
    // The last iteration may finish between authorization and dispatch.
    // Reject the newer snapshot before superseding its proposal or allowing
    // the admin resume path to implicitly extend an exhausted iteration cap.
    if !principal.roles.contains(&crate::Role::Admin) {
        if !operator_resume_budget_available(&run)
            || input.max_additional_iterations.is_some()
            || input.additional_spend_usd.is_some()
        {
            return Err(AppError::forbidden(
                "operator resume requires remaining budget within the original limits",
            ));
        }
        if run.version != authorized_version {
            return Err(AppError::conflict(
                "evolve fleet run changed after resume authorization",
            ));
        }
    }
    if matches!(run.status.as_str(), "running" | "applied" | "cancelled") {
        return Err(AppError::conflict(format!(
            "evolve fleet run in status '{}' cannot be resumed",
            run.status
        )));
    }
    if run.resume_instructions.len() >= crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS as usize {
        return Err(AppError::bad_request(format!(
            "evolve fleet run cannot exceed {} resume instructions",
            crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS
        )));
    }

    let extra_iters = input.max_additional_iterations.unwrap_or(2);
    if !(1..=crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS).contains(&extra_iters) {
        return Err(AppError::bad_request(format!(
            "max_additional_iterations must be between 1 and {}",
            crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS
        )));
    }
    if run.current_iteration >= crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS {
        return Err(AppError::bad_request(format!(
            "evolve fleet run has already reached hard max_iterations limit ({})",
            crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS
        )));
    }

    if let Some(extra_spend) = input.additional_spend_usd
        && (!extra_spend.is_finite() || extra_spend <= 0.0 || extra_spend > 500.0)
    {
        return Err(AppError::bad_request(
            "additional_spend_usd must be finite and in (0, 500]",
        ));
    }

    let mut rebased_from = None;
    let mut rebased_to = None;
    if let Some(ref raw_rebase) = input.rebase_base_revision
        && !raw_rebase.is_null()
    {
        let new_base = parse_revision_value(raw_rebase, "rebase_base_revision")?;
        rebased_from = Some(run.target.base_revision.clone());
        rebased_to = Some(new_base.clone());
        run.target.base_revision = new_base.clone();
        // Rebase invalidates ALL old-baseline evidence while preserving eval dataset/snapshot,
        // insights, nodes, and artifacts for full auditability.
        run.baseline_metrics = None;
        run.baseline_eval_run_id = None;
        run.best_candidate = None;
        run.candidate_eval_run_id = None;
        run.foundry_receipt_id = None;
        run.foundry_receipt_digest = None;
        run.candidate_stage_status = "none".to_string();
        run.checkpoint = None;
        run.execution_lease_id = None;
        record_insight(
            state,
            run.id,
            None,
            run.current_iteration,
            "rebase",
            format!("Rebased run onto published workflow revision {}", new_base),
            format!(
                "Rebased from revision {} to {} per human Resume instruction by '{}'.",
                rebased_from.as_deref().unwrap_or("unknown"),
                new_base,
                resumer
            ),
            "info",
            json!({
                "rebased_from_revision": rebased_from,
                "rebased_to_revision": new_base,
                "requested_by": resumer,
            }),
        )
        .await?;
    } else if run.status == "stale_base" {
        return Err(AppError::bad_request(
            "run is in 'stale_base' status; resume must supply rebase_base_revision for the new published workflow base",
        ));
    }

    // Always reset stale winning candidate, candidate stage state, checkpoint & evidence summary
    // and cancel/supersede any active prior proposal when resuming (both rebase and non-rebase).
    run.best_candidate = None;
    run.evidence_summary = None;
    run.candidate_eval_run_id = None;
    run.foundry_receipt_id = None;
    run.foundry_receipt_digest = None;
    run.candidate_stage_status = "none".to_string();
    run.checkpoint = None;
    run.execution_lease_id = None;
    if let Some(prev_proposal_id) = run.fde_proposal_id.take() {
        cancel_linked_evolve_proposal_fail_closed(
            state,
            prev_proposal_id,
            &resumer,
            &format!(
                "superseded by evolve fleet run {} resume #{}",
                run.id,
                run.resume_count + 1
            ),
        )
        .await?;
    }

    if run.current_iteration >= run.limits.max_iterations {
        run.limits.max_iterations =
            (run.current_iteration + extra_iters).min(crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS);
    } else if input.max_additional_iterations.is_some() {
        run.limits.max_iterations =
            (run.limits.max_iterations + extra_iters).min(crate::MAX_EVOLVE_FLEET_MAX_ITERATIONS);
    }

    if let Some(extra_spend) = input.additional_spend_usd {
        run.limits.max_spend_usd =
            (run.limits.max_spend_usd + extra_spend).min(crate::MAX_EVOLVE_FLEET_MAX_SPEND_USD);
    }

    run.resume_count += 1;
    let resume_entry = EvolveResumeInstruction {
        sequence: run.resume_count,
        instructions: instructions.to_string(),
        rebased_from_revision: rebased_from.clone(),
        rebased_to_revision: rebased_to.clone(),
        requested_by: resumer.clone(),
        created_at: Utc::now(),
    };
    run.resume_instructions.push(resume_entry);
    let appended_brief = format!(
        "{}\n\n[Resume #{} by {}]: {}",
        run.brief.trim_end(),
        run.resume_count,
        resumer,
        instructions
    );
    if appended_brief.len() <= MAX_EVOLVE_BRIEF_BYTES {
        run.brief = appended_brief;
    } else {
        let mut end = MAX_EVOLVE_BRIEF_BYTES.saturating_sub(3);
        while end > 0 && !appended_brief.is_char_boundary(end) {
            end -= 1;
        }
        let mut truncated = appended_brief[..end].to_string();
        truncated.push_str("...");
        run.brief = truncated;
    }
    run.status = "created".to_string();
    run.stop_reason = None;
    run.completed_at = None;
    run = state
        .update_evolve_fleet_run_if_status_not_in(run, &["running", "applied", "cancelled"])
        .await?;

    // Emit a non-triggering event type so Postgres trigger 0077 does not enqueue a split-brain
    // session_loop_job concurrently with synchronous resume/execute.
    let _ = state
        .append_event(
            "system",
            None,
            run.session_id,
            "evolve_fleet.resume_requested",
            json!({
                "instructions": instructions,
                "requested_by": resumer,
                "evolve_resume_sequence": run.resume_count,
                "rebased_from_revision": rebased_from,
                "rebased_to_revision": rebased_to,
            }),
        )
        .await;
    state
        .append_audit_log(new_audit_log(
            Some(run.session_id),
            "user",
            None,
            "evolve_fleet.run_resumed",
            "evolve_fleet_run",
            Some(run.id),
            json!({
                "run_id": run.id,
                "resume_count": run.resume_count,
                "requested_by": resumer,
                "rebased_from_revision": rebased_from,
                "rebased_to_revision": rebased_to,
            }),
        ))
        .await?;

    if input.auto_execute.unwrap_or(true) {
        execute_evolve_fleet_run(
            state,
            principal,
            run.id,
            ExecuteEvolveFleetRunRequest {
                max_iterations_this_call: Some(extra_iters),
                // Instructions were already appended to run.resume_instructions; do not duplicate them.
                additional_instructions: None,
                candidate_overrides: Vec::new(),
            },
        )
        .await
    } else {
        build_evolve_fleet_run_detail(state, principal, run).await
    }
}

async fn cancel_linked_evolve_proposal_fail_closed(
    state: &AppState,
    proposal_id: Uuid,
    actor: &str,
    reason: &str,
) -> Result<(), AppError> {
    let now = Utc::now();
    match state
        .transition_fde_proposal(
            proposal_id,
            &["awaiting_human_approval", "approved", "blocked_by_gate"],
            crate::FdeProposalTransitionUpdate {
                new_status: "cancelled".to_string(),
                cancelled_by: Some(actor.to_string()),
                cancelled_at: Some(now),
                cancel_reason: Some(reason.to_string()),
                updated_at: now,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(err) => match state.get_fde_proposal(proposal_id).await {
            Ok(existing)
                if matches!(
                    existing.status.as_str(),
                    "cancelled" | "rejected" | "execution_failed"
                ) =>
            {
                Ok(())
            }
            Ok(existing) => Err(AppError::conflict(format!(
                "linked evolve proposal {proposal_id} is in status '{}' and cannot be cancelled/superseded",
                existing.status
            ))),
            Err(lookup_err) if lookup_err.status == axum::http::StatusCode::NOT_FOUND => Ok(()),
            Err(_) => Err(err),
        },
    }
}

pub(crate) async fn cancel_evolve_fleet_run(
    state: &AppState,
    principal: &Principal,
    run_id: Uuid,
    reason: Option<&str>,
) -> Result<EvolveFleetRun, AppError> {
    let run = state.get_evolve_fleet_run(run_id).await?;
    if matches!(run.status.as_str(), "applied" | "cancelled") {
        return Err(AppError::conflict(format!(
            "evolve fleet run in status '{}' cannot be cancelled",
            run.status
        )));
    }
    let cancel_reason = reason
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| validate_bounded_fleet_token(s, "reason", 500))
        .transpose()?
        .unwrap_or_else(|| "cancelled by operator".to_string());
    if let Some(active_proposal_id) = run.fde_proposal_id {
        cancel_linked_evolve_proposal_fail_closed(
            state,
            active_proposal_id,
            &principal.subject_id,
            &format!("evolve fleet run {} cancelled: {}", run.id, cancel_reason),
        )
        .await?;
    }
    // Atomic CAS cancel works even while the run is currently `running`: bumps version and clears
    // execution_lease_id so any in-flight executor's next CAS write fails closed without overwriting `cancelled`.
    let updated = state
        .cancel_evolve_fleet_run_cas(run_id, cancel_reason.clone())
        .await?;
    mark_running_evolve_nodes_and_sessions_terminal(state, run_id, "failed", &cancel_reason).await;
    state
        .append_audit_log(new_audit_log(
            Some(updated.session_id),
            "user",
            None,
            "evolve_fleet.run_cancelled",
            "evolve_fleet_run",
            Some(updated.id),
            json!({
                "run_id": updated.id,
                "cancelled_by": principal.subject_id,
                "previous_status": run.status,
                "version": updated.version,
                "reason": cancel_reason,
            }),
        ))
        .await?;
    Ok(updated)
}

pub(crate) async fn build_evolve_fleet_run_detail(
    state: &AppState,
    principal: &Principal,
    run: EvolveFleetRun,
) -> Result<EvolveFleetRunDetail, AppError> {
    let proposal = match run.fde_proposal_id {
        Some(pid) => match state.get_fde_proposal(pid).await {
            Ok(mut prop) => {
                prop.attach_viewer_four_eyes_context(&principal.subject_id);
                Some(prop)
            }
            Err(_) => None,
        },
        None => None,
    };
    let nodes = state.list_evolve_fleet_nodes(run.id).await?;
    let insights = state.list_evolve_fleet_insights(run.id).await?;
    let artifacts = state.list_evolve_fleet_artifacts(run.id).await?;
    Ok(EvolveFleetRunDetail {
        run,
        proposal,
        nodes,
        insights,
        artifacts,
    })
}

pub(crate) async fn build_evolve_fleet_agent_graph(
    state: &AppState,
    run: EvolveFleetRun,
) -> Result<EvolveFleetAgentGraphResponse, AppError> {
    let manager_plan = match run.manager_plan_id {
        Some(pid) => state.get_manager_agent_plan(pid).await.ok(),
        None => None,
    };
    let threads = state.list_session_threads(Some(run.session_id)).await?;
    let nodes = state.list_evolve_fleet_nodes(run.id).await?;
    let insights = state.list_evolve_fleet_insights(run.id).await?;
    let artifacts = state.list_evolve_fleet_artifacts(run.id).await?;

    let mut edges = Vec::new();
    for node in &nodes {
        if let Some(parent_id) = node.parent_node_id {
            edges.push(EvolveFleetGraphEdge {
                from_node_id: parent_id,
                to_node_id: node.id,
                kind: "specialist_handoff".to_string(),
                intent: format!("dispatch_{}", node.role),
                handoff_event_id: node.handoff_event_id,
            });
        }
    }

    Ok(EvolveFleetAgentGraphResponse {
        run_id: run.id,
        session_id: run.session_id,
        status: run.status,
        goal: run.goal,
        current_iteration: run.current_iteration,
        max_iterations: run.limits.max_iterations,
        total_spend_usd: run.total_spend_usd,
        max_spend_usd: run.limits.max_spend_usd,
        manager_plan,
        threads,
        nodes,
        edges,
        insights,
        artifacts,
        proposal_id: run.fde_proposal_id,
    })
}
