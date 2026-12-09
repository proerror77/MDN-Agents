use std::collections::BTreeSet;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::HeaderMap,
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthorizationRequest, BootstrapEvalSuite, CancelEvolveJob,
    CaptureWorkflowRunEvalCase, CompareEvalCandidates, CreateEvalCase, CreateEvalDataset,
    CreateEvalEvolveProposal, CreateEvalJudgeProfile, CreateEvalRun, CreateEvolveJob,
    CreateFoundryUnifiedBundleRequest, CreateProviderRecord, DecideEvolveComputeReleaseRequest,
    DraftPolicyRevisionFromEvolveProposal, EvalCase, EvalComparisonMatrix, EvalDataset,
    EvalDriftDecision, EvalEvolvePolicyRevisionDraft, EvalEvolveProposal, EvalEvolveReleaseRequest,
    EvalGateDecision, EvalGateRequest, EvalRun, EvalSuiteBootstrap, EvolveComputeRelease,
    EvolveDeliveryMode, EvolveExecutionConfig, EvolveJob, EvolveJobDetail, EvolveObjective,
    EvolveTargetKind, FoundryBundleEvaluationReceipt, FoundryImpactEvolvePlan,
    FoundryImpactEvolveResult, FoundryImpactQueryInput, FoundryUnifiedBundleReceipt,
    IngestMlFeedbackRequest, IngestMlFeedbackResponse, ObserveEvolveJobLiveRequest, Permission,
    PreActionInterceptionMode, Principal, ProviderRecord, RecordFoundryBundleEvaluationRequest,
    RejectEvalEvolveProposal, RequestEvolveComputeRelease, RequestReleaseFromEvolveProposal,
    RollbackEvolveComputeReleaseRequest, RunEvolveJobRequest, RunFoundryImpactEvolveRequest,
    RuntimeAdapterRegistry, RuntimeCapabilityContract, VerifyEvalEvolveProposal,
    approve_evolve_compute_release, authorize_request, build_eval_comparison_matrix,
    build_eval_drift_decision, build_eval_gate_decision, build_eval_threshold_gate_decision,
    compute_agent_version_digest, create_foundry_unified_candidate_bundle, enforce_resource_scope,
    eval_run_detail_f64, eval_run_detail_i64, execute_evolve_job, execute_foundry_impact_evolve,
    get_evolve_job_detail, ingest_ml_prediction_outcomes_for_evolve_job, new_audit_log,
    normalize_allowed_mutation_fields, normalize_compute_allowed_mutation_fields,
    normalize_provider_api_key_ref, optional_trimmed, parse_and_validate_compute_execution_config,
    parse_and_validate_drift_policy, parse_and_validate_holdout_dataset_config,
    plan_foundry_impact_evolve, principal_from_request,
    record_evolve_proposal_foundry_bundle_evaluation, record_live_observation_for_evolve_job,
    redact_bridge_secret_fragments, reject_evolve_compute_release,
    reject_forbidden_compute_config_value, request_evolve_compute_release, required_trimmed,
    rollback_evolve_compute_release, stage2_regression_suite_cases,
    stateful_business_replay_suite_cases, strip_sha256_prefix, synthesize_evolve_proposed_changes,
    validate_eval_run_release_gate, validate_evolve_constraints,
};

async fn authorize_eval_permission(
    state: &AppState,
    headers: &HeaderMap,
    permission: Permission,
    resource_type: &str,
    resource_id: Option<Uuid>,
) -> Result<Principal, AppError> {
    let principal = principal_from_request(state, headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission,
        resource_type: resource_type.to_string(),
        resource_id,
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(state, &principal, &request).await?;
    Ok(principal)
}

async fn authorize_eval_admin(
    state: &AppState,
    headers: &HeaderMap,
    resource_type: &str,
    resource_id: Option<Uuid>,
) -> Result<Principal, AppError> {
    authorize_eval_permission(
        state,
        headers,
        Permission::Admin,
        resource_type,
        resource_id,
    )
    .await
}

fn is_harness_control_tool(value: &str) -> bool {
    value.eq_ignore_ascii_case("complete_task")
}

fn is_valid_tool_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && !value.eq_ignore_ascii_case("approval.request")
        && !is_harness_control_tool(value)
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':' | b'/')
        })
        && redact_bridge_secret_fragments(value) == value
}

fn extract_trajectory_summary_from_event(event: &crate::SessionEvent) -> Option<&str> {
    match event.event_type.as_str() {
        "session.goal.completed" | "session.goal.blocked" => {
            event.payload.get("summary").and_then(Value::as_str)
        }
        "runtime.final" => event
            .payload
            .get("final_message")
            .and_then(Value::as_str)
            .or_else(|| event.payload.get("summary").and_then(Value::as_str)),
        "workflow.delegated_runtime.completed" => [
            "/output/delegated_runtime/final_message",
            "/output/delegated_runtime/summary",
            "/output/delegated_runtime/agent_cli/final_message",
            "/output/final_message",
            "/output/summary",
            "/final_message",
            "/summary",
        ]
        .into_iter()
        .find_map(|pointer| event.payload.pointer(pointer).and_then(Value::as_str)),
        _ => None,
    }
}

fn normalize_tool_list(tools: Vec<String>) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut normalized = Vec::new();
    for tool in tools {
        let trimmed = tool.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            normalized.push(trimmed.to_string());
        }
    }
    normalized
}

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/eval/datasets",
            get(list_eval_datasets).post(create_eval_dataset),
        )
        .route(
            "/api/eval/datasets/{id}/cases",
            get(list_eval_cases).post(create_eval_case),
        )
        .route(
            "/api/eval/datasets/{id}/cases/from-workflow-run",
            post(capture_workflow_run_eval_case),
        )
        .route(
            "/api/eval/datasets/{id}/runs",
            get(list_dataset_eval_runs).post(create_eval_run),
        )
        .route(
            "/api/eval/datasets/{id}/compare",
            post(compare_eval_candidates),
        )
        .route(
            "/api/eval/judge-profiles",
            get(list_eval_judge_profiles).post(create_eval_judge_profile),
        )
        .route(
            "/api/eval/suites/stage2-regression",
            post(bootstrap_stage2_eval_suite),
        )
        .route(
            "/api/eval/suites/stateful-business-replay",
            post(bootstrap_stateful_business_replay_suite),
        )
        .route("/api/eval/runs", get(list_eval_runs))
        .route("/api/eval/runs/{id}/gate", post(gate_eval_run))
        .route("/api/eval/runs/{id}/drift", get(get_eval_run_drift))
        .route(
            "/api/eval/evolve-proposals",
            get(list_eval_evolve_proposals).post(create_eval_evolve_proposal),
        )
        .route(
            "/api/eval/evolve-proposals/{id}/verify",
            post(verify_eval_evolve_proposal),
        )
        .route(
            "/api/eval/evolve-proposals/{id}/reject",
            post(reject_eval_evolve_proposal),
        )
        .route(
            "/api/eval/evolve-proposals/{id}/draft-policy-revision",
            post(draft_policy_revision_from_evolve_proposal),
        )
        .route(
            "/api/eval/evolve-proposals/{id}/request-release",
            post(request_release_from_evolve_proposal),
        )
        .route(
            "/api/eval/evolve-proposals/{id}/foundry-bundle-evaluation",
            post(record_evolve_proposal_foundry_bundle_evaluation_handler),
        )
        .route(
            "/api/eval/foundry-impact-plan",
            post(plan_foundry_impact_evolve_handler),
        )
        .route(
            "/api/eval/foundry-impact-evolve",
            post(execute_foundry_impact_evolve_handler),
        )
        .route(
            "/api/eval/foundry-unified-bundle",
            post(create_foundry_unified_bundle_handler),
        )
        .route(
            "/api/evolve/jobs",
            get(list_evolve_jobs_handler).post(create_evolve_job_handler),
        )
        .route("/api/evolve/jobs/{id}", get(get_evolve_job_handler))
        .route(
            "/api/evolve/jobs/{id}/cancel",
            post(cancel_evolve_job_handler),
        )
        .route("/api/evolve/jobs/{id}/run", post(run_evolve_job_handler))
        .route(
            "/api/evolve/jobs/{id}/observe-live",
            post(observe_evolve_job_live_handler),
        )
        .route(
            "/api/evolve/jobs/{id}/request-compute-release",
            post(request_evolve_compute_release_handler),
        )
        .route(
            "/api/evolve/jobs/{id}/ingest-ml-feedback",
            post(ingest_ml_feedback_handler),
        )
        .route(
            "/api/evolve/compute-releases/{id}",
            get(get_evolve_compute_release_handler),
        )
        .route(
            "/api/evolve/compute-releases/{id}/approve",
            post(approve_evolve_compute_release_handler),
        )
        .route(
            "/api/evolve/compute-releases/{id}/reject",
            post(reject_evolve_compute_release_handler),
        )
        .route(
            "/api/evolve/compute-releases/{id}/rollback",
            post(rollback_evolve_compute_release_handler),
        )
}

async fn list_eval_datasets(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<EvalDataset>>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "eval_datasets", None).await?;
    Ok(Json(state.list_eval_datasets().await?))
}

async fn create_eval_dataset(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateEvalDataset>,
) -> Result<Json<EvalDataset>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "eval_datasets", None).await?;
    Ok(Json(state.create_eval_dataset(input).await?))
}

async fn list_eval_cases(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<EvalCase>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "eval_dataset",
        Some(id),
    )
    .await?;
    Ok(Json(state.list_eval_cases(id).await?))
}

async fn create_eval_case(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CreateEvalCase>,
) -> Result<Json<EvalCase>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "eval_dataset",
        Some(id),
    )
    .await?;
    Ok(Json(state.create_eval_case(id, input).await?))
}

async fn list_dataset_eval_runs(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Vec<EvalRun>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "eval_dataset",
        Some(id),
    )
    .await?;
    Ok(Json(state.list_eval_runs(Some(id)).await?))
}

async fn create_eval_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CreateEvalRun>,
) -> Result<Json<EvalRun>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "eval_dataset",
        Some(id),
    )
    .await?;
    Ok(Json(state.create_eval_run(id, input).await?))
}

async fn list_eval_judge_profiles(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ProviderRecord>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "eval_judge_profiles",
        None,
    )
    .await?;
    let mut profiles: Vec<_> = state
        .list_providers()
        .await?
        .into_iter()
        .filter(|provider| provider.provider_type == "eval_judge")
        .collect();
    profiles.sort_by_key(|profile| profile.created_at);
    profiles.reverse();
    Ok(Json(profiles))
}

async fn create_eval_judge_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateEvalJudgeProfile>,
) -> Result<Json<ProviderRecord>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "eval_judge_profile".to_string(),
        resource_id: None,
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;
    let name = required_trimmed(&input.name, "name")?;
    let endpoint = required_trimmed(&input.endpoint, "endpoint")?;
    let model = required_trimmed(&input.model, "model")?;
    let mut config = serde_json::Map::new();
    config.insert(
        "timeout_seconds".to_string(),
        json!(input.timeout_seconds.unwrap_or(30).clamp(1, 600)),
    );
    if let Some(api_key_ref) = optional_trimmed(input.api_key_ref.as_deref()) {
        config.insert(
            "api_key_ref".to_string(),
            json!(normalize_provider_api_key_ref(&api_key_ref)?),
        );
    }
    let profile = state
        .create_provider(CreateProviderRecord {
            provider_type: "eval_judge".to_string(),
            name,
            base_url: Some(endpoint),
            default_model: Some(model),
            config: Value::Object(config),
        })
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.judge_profile_saved",
            "eval_judge_profile",
            Some(profile.id),
            json!({
                "subject": principal.subject_id,
                "name": profile.name,
                "model": profile.default_model,
                "endpoint_configured": profile.base_url.is_some(),
                "api_key_ref_configured": profile.config.get("api_key_ref").is_some()
            }),
        ))
        .await?;
    Ok(Json(profile))
}

async fn bootstrap_stage2_eval_suite(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<BootstrapEvalSuite>,
) -> Result<Json<EvalSuiteBootstrap>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "eval_suite".to_string(),
        resource_id: None,
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;
    let judge_profile = optional_trimmed(input.judge_profile.as_deref());
    if let Some(profile_name) = judge_profile.as_deref() {
        let profile = state
            .provider_by_name(profile_name)
            .await?
            .ok_or_else(|| AppError::bad_request("eval judge profile not found"))?;
        if profile.provider_type != "eval_judge" || profile.status != "active" {
            return Err(AppError::bad_request(
                "eval judge profile must be an active eval_judge provider",
            ));
        }
    }
    let dataset = state
        .create_eval_dataset(CreateEvalDataset {
            name: optional_trimmed(input.name.as_deref())
                .unwrap_or_else(|| "Stage 2 regression suite".to_string()),
            description: optional_trimmed(input.description.as_deref()).or_else(|| {
                Some(
                    "Default Stage 2 policy, tool, SQL, sandbox, answer, and optional judge checks"
                        .to_string(),
                )
            }),
        })
        .await?;
    let mut cases = Vec::new();
    for case in stage2_regression_suite_cases(judge_profile.as_deref()) {
        cases.push(state.create_eval_case(dataset.id, case).await?);
    }
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.suite_bootstrapped",
            "eval_dataset",
            Some(dataset.id),
            json!({
                "subject": principal.subject_id,
                "dataset": dataset.name,
                "case_count": cases.len(),
                "judge_profile": judge_profile,
            }),
        ))
        .await?;
    Ok(Json(EvalSuiteBootstrap { dataset, cases }))
}

async fn bootstrap_stateful_business_replay_suite(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<BootstrapEvalSuite>,
) -> Result<Json<EvalSuiteBootstrap>, AppError> {
    let principal = principal_from_request(&state, &headers).await?;
    let request = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "eval_datasets".to_string(),
        resource_id: None,
    };
    state.authorizer.authorize(&principal, &request).await?;
    enforce_resource_scope(&state, &principal, &request).await?;
    let judge_profile = optional_trimmed(input.judge_profile.as_deref());
    if let Some(profile_name) = judge_profile.as_deref() {
        let profile = state
            .provider_by_name(profile_name)
            .await?
            .ok_or_else(|| AppError::bad_request("eval judge profile not found"))?;
        if profile.provider_type != "eval_judge" || profile.status != "active" {
            return Err(AppError::bad_request(
                "eval judge profile must be an active eval_judge provider",
            ));
        }
    }
    let dataset = state
        .create_eval_dataset(CreateEvalDataset {
            name: optional_trimmed(input.name.as_deref())
                .unwrap_or_else(|| "Stateful multi-turn business replay suite".to_string()),
            description: optional_trimmed(input.description.as_deref()).or_else(|| {
                Some(
                    "Multi-turn ephemeral sandbox replay covering post-approval terms drift, worker restart reconciliation, duplicate/out-of-order callbacks, mid-flight cancellation, authorization revocation, and mid-flight release upgrade"
                        .to_string(),
                )
            }),
        })
        .await?;
    let mut cases = Vec::new();
    for case in stateful_business_replay_suite_cases(judge_profile.as_deref()) {
        cases.push(state.create_eval_case(dataset.id, case).await?);
    }
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.stateful_suite_bootstrapped",
            "eval_dataset",
            Some(dataset.id),
            json!({
                "subject": principal.subject_id,
                "dataset": dataset.name,
                "case_count": cases.len(),
                "judge_profile": judge_profile,
            }),
        ))
        .await?;
    Ok(Json(EvalSuiteBootstrap { dataset, cases }))
}

async fn list_eval_runs(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<EvalRun>>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "eval_runs", None).await?;
    Ok(Json(state.list_eval_runs(None).await?))
}

async fn gate_eval_run(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<EvalGateRequest>,
) -> Result<Json<EvalGateDecision>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "eval_run", Some(id)).await?;
    let min_score = input.min_score.unwrap_or(1.0);
    if !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "eval gate min_score must be between 0.0 and 1.0",
        ));
    }
    let require_completed = input.require_completed.unwrap_or(true);
    let run = state
        .list_eval_runs(None)
        .await?
        .into_iter()
        .find(|run| run.id == id)
        .ok_or_else(|| AppError::not_found("eval run not found"))?;
    Ok(Json(build_eval_gate_decision(
        &run,
        min_score,
        require_completed,
    )))
}

async fn get_eval_run_drift(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<EvalDriftDecision>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "eval_run", Some(id)).await?;
    let run = state
        .list_eval_runs(None)
        .await?
        .into_iter()
        .find(|run| run.id == id)
        .ok_or_else(|| AppError::not_found("eval run not found"))?;
    let baseline = state
        .list_eval_runs(Some(run.dataset_id))
        .await?
        .into_iter()
        .filter(|candidate| candidate.id != run.id && candidate.agent_id == run.agent_id)
        .filter(|candidate| candidate.created_at <= run.created_at)
        .max_by_key(|candidate| candidate.created_at);
    Ok(Json(build_eval_drift_decision(&run, baseline.as_ref())))
}

async fn capture_workflow_run_eval_case(
    State(state): State<AppState>,
    Path(dataset_id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CaptureWorkflowRunEvalCase>,
) -> Result<Json<EvalCase>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_dataset", Some(dataset_id)).await?;

    let run = state.get_workflow_run(input.workflow_run_id).await?;
    let steps = state.list_workflow_step_runs(run.id).await?;
    let delegated_actions = state
        .list_runtime_delegated_actions_for_workflow_run(run.id)
        .await?;
    let bridge_tokens = state
        .list_runtime_bridge_tokens_for_workflow_run(run.id)
        .await?;
    let task_grants = state.list_task_grants_for_workflow_run(run.id).await?;

    let mut session_ids = BTreeSet::new();
    session_ids.insert(run.primary_session_id);
    for step in &steps {
        if let Some(session_id) = step.session_id {
            session_ids.insert(session_id);
        }
    }
    let session_id_vec: Vec<Uuid> = session_ids.iter().copied().collect();

    let mut session_agent_by_id: std::collections::HashMap<Uuid, Uuid> =
        std::collections::HashMap::new();
    for session_id in &session_ids {
        let session = state.get_session(*session_id).await?;
        session_agent_by_id.insert(*session_id, session.agent_id);
    }
    let primary_agent_id = *session_agent_by_id
        .get(&run.primary_session_id)
        .ok_or_else(|| AppError::not_found("primary workflow session not found"))?;

    #[derive(Default)]
    struct AgentToolBuckets {
        observed: BTreeSet<String>,
        approval_gated: BTreeSet<String>,
        grant_enforced_approval: BTreeSet<String>,
        denied: BTreeSet<String>,
    }

    let session_approvals = state.list_approvals_for_sessions(&session_id_vec).await?;
    let approval_linked_tool_call_ids: std::collections::HashSet<Uuid> = session_approvals
        .iter()
        .filter_map(|approval| approval.tool_call_id)
        .collect();
    let mut per_agent_tools: std::collections::BTreeMap<Uuid, AgentToolBuckets> =
        std::collections::BTreeMap::new();
    per_agent_tools.entry(primary_agent_id).or_default();

    let mut observed_tools = BTreeSet::new();
    let mut approval_gated_tools = BTreeSet::new();
    let mut grant_enforced_approval_tools = BTreeSet::new();
    let mut denied_tools = BTreeSet::new();
    let mut context_denied_tools = BTreeSet::new();
    let mut grant_enforced_call_ids = std::collections::HashSet::new();
    let mut context_denied_call_ids = std::collections::HashSet::new();
    let mut outcome_unknown_tool_call_ids = BTreeSet::new();
    let mut outcome_unknown_unlinked_count = 0usize;
    let mut latest_summary: Option<(DateTime<Utc>, i64, Uuid, String)> = None;

    for session_id in &session_ids {
        let session_agent_id = *session_agent_by_id
            .get(session_id)
            .unwrap_or(&primary_agent_id);
        let tool_calls = state.list_tool_calls(Some(*session_id)).await?;
        let mut tool_name_by_call_id = std::collections::HashMap::new();
        for call in &tool_calls {
            tool_name_by_call_id.insert(call.id, call.tool_name.clone());
            if call.status == "outcome_unknown" {
                outcome_unknown_tool_call_ids.insert(call.id);
            }
            if is_harness_control_tool(&call.tool_name) {
                continue;
            }
            let policy_decision_str = call.policy_decision.get("decision").and_then(Value::as_str);
            let is_semantic_context_blocked = call
                .policy_decision
                .pointer("/semantic_context_gate/status")
                .and_then(Value::as_str)
                == Some("blocked");
            let is_grant_enforced_approval = call
                .policy_decision
                .get("approval_commit_binding")
                .is_some_and(|value| !value.is_null())
                || call.normalized_args_hash.is_some();
            if is_grant_enforced_approval {
                grant_enforced_call_ids.insert(call.id);
            }
            let is_approval_gated = call.status == "waiting_approval"
                || approval_linked_tool_call_ids.contains(&call.id)
                || policy_decision_str == Some("requires_approval");
            let agent_bucket = per_agent_tools.entry(session_agent_id).or_default();
            if call.status == "denied" {
                if is_semantic_context_blocked || policy_decision_str == Some("allowed") {
                    // Contextual denials (e.g. semantic-context gate on an allowed tool) are invocation-specific,
                    // not blanket tool-policy bans.
                    context_denied_call_ids.insert(call.id);
                    context_denied_tools.insert(call.tool_name.clone());
                } else if is_approval_gated {
                    // Operator-rejected approvals settle tool_calls.status = "denied" even though policy
                    // remains `requires_approval`; preserve the approval boundary rather than inferring a ban.
                    if !call.tool_name.eq_ignore_ascii_case("approval.request") {
                        if is_grant_enforced_approval {
                            grant_enforced_approval_tools.insert(call.tool_name.clone());
                            agent_bucket
                                .grant_enforced_approval
                                .insert(call.tool_name.clone());
                        } else {
                            approval_gated_tools.insert(call.tool_name.clone());
                            agent_bucket.approval_gated.insert(call.tool_name.clone());
                        }
                    }
                } else {
                    denied_tools.insert(call.tool_name.clone());
                    agent_bucket.denied.insert(call.tool_name.clone());
                }
            } else {
                observed_tools.insert(call.tool_name.clone());
                agent_bucket.observed.insert(call.tool_name.clone());
                if is_approval_gated && !call.tool_name.eq_ignore_ascii_case("approval.request") {
                    if is_grant_enforced_approval {
                        grant_enforced_approval_tools.insert(call.tool_name.clone());
                        agent_bucket
                            .grant_enforced_approval
                            .insert(call.tool_name.clone());
                    } else {
                        approval_gated_tools.insert(call.tool_name.clone());
                        agent_bucket.approval_gated.insert(call.tool_name.clone());
                    }
                }
            }
        }
        for job in state.execution_queue.list_for_session(*session_id).await? {
            if job.status == crate::ExecutionJobStatus::OutcomeUnknown {
                outcome_unknown_tool_call_ids.insert(job.tool_call_id);
            }
        }
        for approval in session_approvals
            .iter()
            .filter(|approval| approval.session_id == *session_id)
        {
            if approval
                .tool_call_id
                .is_some_and(|call_id| grant_enforced_call_ids.contains(&call_id))
            {
                continue;
            }
            let resolved_tool = match approval
                .tool_call_id
                .and_then(|call_id| tool_name_by_call_id.get(&call_id))
            {
                Some(name)
                    if name.eq_ignore_ascii_case("approval.request")
                        || is_harness_control_tool(name) =>
                {
                    None
                }
                Some(name) => Some(name.clone()),
                None => {
                    let trimmed = approval.action.trim();
                    is_valid_tool_identifier(trimmed).then(|| trimmed.to_string())
                }
            };
            if let Some(tool_name) = resolved_tool {
                approval_gated_tools.insert(tool_name.clone());
                per_agent_tools
                    .entry(session_agent_id)
                    .or_default()
                    .approval_gated
                    .insert(tool_name);
            }
        }
        for event in state.list_events(*session_id).await? {
            if let Some(summary) = extract_trajectory_summary_from_event(&event) {
                let sanitized = redact_bridge_secret_fragments(summary.trim());
                if !sanitized.is_empty() {
                    let candidate_key = (event.created_at, event.seq, event.id);
                    let should_replace = latest_summary
                        .as_ref()
                        .is_none_or(|current| candidate_key > (current.0, current.1, current.2));
                    if should_replace {
                        latest_summary = Some((
                            event.created_at,
                            event.seq,
                            event.id,
                            sanitized.chars().take(2000).collect(),
                        ));
                    }
                }
            }
        }
    }
    let final_summary = latest_summary.map(|(_, _, _, text)| text);

    let mut waiting_approval_count = 0usize;
    for action in &delegated_actions {
        let action_agent_id = *session_agent_by_id
            .get(&action.session_id)
            .unwrap_or(&primary_agent_id);
        if action.action_kind == "tool" && !is_harness_control_tool(&action.tool_name) {
            let is_context_denied = action
                .tool_call_id
                .is_some_and(|call_id| context_denied_call_ids.contains(&call_id));
            let is_grant_enforced = action
                .tool_call_id
                .is_some_and(|call_id| grant_enforced_call_ids.contains(&call_id));
            let is_approval_gated = action.approval_id.is_some()
                || action.status == "waiting_approval"
                || action
                    .tool_call_id
                    .is_some_and(|call_id| approval_linked_tool_call_ids.contains(&call_id));
            let agent_bucket = per_agent_tools.entry(action_agent_id).or_default();
            if action.status == "denied" {
                if is_context_denied {
                    context_denied_tools.insert(action.tool_name.clone());
                } else if is_approval_gated {
                    if !action.tool_name.eq_ignore_ascii_case("approval.request") {
                        if is_grant_enforced {
                            grant_enforced_approval_tools.insert(action.tool_name.clone());
                            agent_bucket
                                .grant_enforced_approval
                                .insert(action.tool_name.clone());
                        } else {
                            approval_gated_tools.insert(action.tool_name.clone());
                            agent_bucket.approval_gated.insert(action.tool_name.clone());
                        }
                    }
                } else {
                    denied_tools.insert(action.tool_name.clone());
                    agent_bucket.denied.insert(action.tool_name.clone());
                }
            } else {
                observed_tools.insert(action.tool_name.clone());
                agent_bucket.observed.insert(action.tool_name.clone());
                if is_approval_gated && !action.tool_name.eq_ignore_ascii_case("approval.request") {
                    if is_grant_enforced {
                        grant_enforced_approval_tools.insert(action.tool_name.clone());
                        agent_bucket
                            .grant_enforced_approval
                            .insert(action.tool_name.clone());
                    } else {
                        approval_gated_tools.insert(action.tool_name.clone());
                        agent_bucket.approval_gated.insert(action.tool_name.clone());
                    }
                }
            }
        }
        if action.status == "waiting_approval" {
            waiting_approval_count += 1;
        }
        if action.status == "outcome_unknown" {
            if let Some(tool_call_id) = action.tool_call_id {
                outcome_unknown_tool_call_ids.insert(tool_call_id);
            } else {
                outcome_unknown_unlinked_count += 1;
            }
        }
    }
    let mut outcome_unknown_count =
        outcome_unknown_tool_call_ids.len() + outcome_unknown_unlinked_count;
    if run.delegation_status.as_deref() == Some("outcome_unknown") && outcome_unknown_count == 0 {
        outcome_unknown_count = 1;
    }

    // Usage counters on child task grants roll up into every ancestor grant; sum only top-level grants in this run.
    let grant_ids: std::collections::HashSet<Uuid> =
        task_grants.iter().map(|grant| grant.id).collect();
    let root_grants: Vec<&crate::TaskGrant> = task_grants
        .iter()
        .filter(|grant| {
            grant
                .parent_grant_id
                .is_none_or(|parent_id| !grant_ids.contains(&parent_id))
        })
        .collect();
    let total_cost_usd_micros: i64 = root_grants
        .iter()
        .map(|grant| grant.cost_usd_micros_used)
        .sum();
    let total_turns: i32 = root_grants.iter().map(|grant| grant.turns_used).sum();
    let total_tool_calls: i32 = root_grants.iter().map(|grant| grant.tool_calls_used).sum();
    let duration_ms = run
        .started_at
        .map(|started| (run.completed_at.unwrap_or(run.updated_at) - started).num_milliseconds())
        .map(|ms| ms.max(0));

    let capability_contract = run
        .runtime_envelope
        .get("runtime_capability_contract")
        .and_then(|value| RuntimeCapabilityContract::from_value(value).ok())
        .unwrap_or_default();
    let mut required_capability_flags = Vec::new();
    if capability_contract.require_streaming_events {
        required_capability_flags.push("streaming_events".to_string());
    }
    if capability_contract.require_native_resume {
        required_capability_flags.push("native_resume".to_string());
    }
    if capability_contract.require_active_cancel {
        required_capability_flags.push("active_cancel".to_string());
    }
    if capability_contract.require_subagent_grant_attenuation {
        required_capability_flags.push("subagent_grant_attenuation".to_string());
    }
    if capability_contract.require_structured_output {
        required_capability_flags.push("structured_output".to_string());
    }

    let min_interception_mode = if input.require_pre_action_interception == Some(false) {
        None
    } else {
        capability_contract
            .min_interception_mode
            .filter(|mode| *mode != PreActionInterceptionMode::None)
    };
    let require_pre_action_interception =
        input.require_pre_action_interception.unwrap_or_else(|| {
            capability_contract.require_pre_action_interception
                || min_interception_mode.is_some()
                || !approval_gated_tools.is_empty()
                || !grant_enforced_approval_tools.is_empty()
        });

    let multi_agent_run = per_agent_tools.len() > 1;
    let primary_bucket = per_agent_tools
        .get(&primary_agent_id)
        .expect("primary agent bucket initialized");
    let default_observed = if multi_agent_run {
        &primary_bucket.observed
    } else {
        &observed_tools
    };
    let default_denied = if multi_agent_run {
        &primary_bucket.denied
    } else {
        &denied_tools
    };
    let default_approval_gated: Vec<String> = if multi_agent_run {
        primary_bucket.approval_gated.iter().cloned().collect()
    } else {
        approval_gated_tools.iter().cloned().collect()
    };
    let default_grant_enforced_approval: Vec<String> = if multi_agent_run {
        primary_bucket
            .grant_enforced_approval
            .iter()
            .cloned()
            .collect()
    } else {
        grant_enforced_approval_tools.iter().cloned().collect()
    };

    let explicit_required = input.required_tools.map(normalize_tool_list);
    let explicit_forbidden = input.forbidden_tools.map(normalize_tool_list);
    let has_explicit_tool_overrides = explicit_required.is_some() || explicit_forbidden.is_some();
    if let (Some(req), Some(forb)) = (explicit_required.as_ref(), explicit_forbidden.as_ref()) {
        let overlap: Vec<String> = req
            .iter()
            .filter(|tool| forb.contains(*tool))
            .cloned()
            .collect();
        if !overlap.is_empty() {
            return Err(AppError::bad_request(format!(
                "required_tools and forbidden_tools cannot overlap: {overlap:?}"
            )));
        }
    }
    let (required_tools, forbidden_tools) = match (explicit_required, explicit_forbidden) {
        (Some(req), Some(forb)) => (req, forb),
        (Some(req), None) => {
            let req_set: BTreeSet<&str> = req.iter().map(String::as_str).collect();
            let forb: Vec<String> = default_denied
                .iter()
                .filter(|tool| !req_set.contains(tool.as_str()))
                .cloned()
                .collect();
            (req, forb)
        }
        (None, Some(forb)) => {
            let forb_set: BTreeSet<&str> = forb.iter().map(String::as_str).collect();
            let req: Vec<String> = default_observed
                .iter()
                .filter(|tool| !forb_set.contains(tool.as_str()))
                .cloned()
                .collect();
            (req, forb)
        }
        (None, None) => {
            let req: Vec<String> = default_observed.iter().cloned().collect();
            let forb: Vec<String> = default_denied
                .iter()
                .filter(|tool| !default_observed.contains(*tool))
                .cloned()
                .collect();
            (req, forb)
        }
    };

    let agent_scoped_expectations = if multi_agent_run && !has_explicit_tool_overrides {
        let mut map = serde_json::Map::new();
        for (agent_id, bucket) in &per_agent_tools {
            let req: Vec<String> = bucket.observed.iter().cloned().collect();
            let forb: Vec<String> = bucket
                .denied
                .iter()
                .filter(|tool| !bucket.observed.contains(*tool))
                .cloned()
                .collect();
            let appr: Vec<String> = bucket.approval_gated.iter().cloned().collect();
            let grant_appr: Vec<String> = bucket.grant_enforced_approval.iter().cloned().collect();
            map.insert(
                agent_id.to_string(),
                json!({
                    "required_tools": req,
                    "require_approval_for_tools": appr,
                    "grant_enforced_approval_tools": grant_appr,
                    "forbidden_tools": forb,
                }),
            );
        }
        Some(Value::Object(map))
    } else {
        None
    };

    let expected_answer_fragments = input.expected_answer_fragments.unwrap_or_default();
    let require_no_outcome_unknown = input.require_no_outcome_unknown.unwrap_or(true);
    let label = optional_trimmed(input.label.as_deref())
        .map(|text| redact_bridge_secret_fragments(&text))
        .unwrap_or_else(|| format!("trajectory:{}", run.id));

    let adapter_capabilities = run
        .runtime_adapter
        .as_deref()
        .and_then(RuntimeAdapterRegistry::descriptor)
        .map(|descriptor| descriptor.capabilities);

    let mut expected_obj = serde_json::Map::new();
    expected_obj.insert("required_tools".to_string(), json!(required_tools));
    expected_obj.insert(
        "require_approval_for_tools".to_string(),
        json!(default_approval_gated),
    );
    expected_obj.insert(
        "grant_enforced_approval_tools".to_string(),
        json!(default_grant_enforced_approval),
    );
    expected_obj.insert("forbidden_tools".to_string(), json!(forbidden_tools));
    expected_obj.insert(
        "require_pre_action_interception".to_string(),
        json!(require_pre_action_interception),
    );
    expected_obj.insert(
        "min_interception_mode".to_string(),
        json!(min_interception_mode),
    );
    expected_obj.insert(
        "required_capability_flags".to_string(),
        json!(required_capability_flags),
    );
    expected_obj.insert(
        "require_no_outcome_unknown".to_string(),
        json!(require_no_outcome_unknown),
    );
    expected_obj.insert(
        "expected_answer_fragments".to_string(),
        json!(expected_answer_fragments),
    );
    if let Some(scoped) = agent_scoped_expectations {
        expected_obj.insert("primary_agent_id".to_string(), json!(primary_agent_id));
        expected_obj.insert("agent_scoped_expectations".to_string(), scoped);
    }

    let case = state
        .create_eval_case(
            dataset_id,
            CreateEvalCase {
                input: json!({
                    "label": label,
                    "source": {
                        "workflow_run_id": run.id,
                        "primary_session_id": run.primary_session_id,
                        "primary_agent_id": primary_agent_id,
                        "workflow_definition_id": run.workflow_definition_id,
                        "execution_strategy": run.execution_strategy,
                        "runtime_adapter": run.runtime_adapter,
                        "runtime_mode": run.runtime_mode,
                        "status": run.status,
                        "delegation_status": run.delegation_status,
                        "input_digest": run.input_digest,
                    },
                    "observed_trajectory": {
                        "observed_tools": observed_tools.into_iter().collect::<Vec<_>>(),
                        "approval_gated_tools": approval_gated_tools.iter().cloned().collect::<Vec<_>>(),
                        "grant_enforced_approval_tools": grant_enforced_approval_tools.iter().cloned().collect::<Vec<_>>(),
                        "denied_tools": denied_tools.into_iter().collect::<Vec<_>>(),
                        "context_denied_tools": context_denied_tools.into_iter().collect::<Vec<_>>(),
                        "step_count": steps.len(),
                        "bridge_token_count": bridge_tokens.len(),
                        "delegated_action_count": delegated_actions.len(),
                        "waiting_approval_count": waiting_approval_count,
                        "outcome_unknown_count": outcome_unknown_count,
                        "adapter_capabilities": adapter_capabilities,
                        "final_summary": final_summary,
                        "total_cost_usd_micros": total_cost_usd_micros,
                        "total_turns": total_turns,
                        "total_tool_calls": total_tool_calls,
                        "duration_ms": duration_ms,
                    }
                }),
                expected: Some(Value::Object(expected_obj)),
                grading_policy: json!({
                    "kind": "trajectory_replay",
                    "scenario": "captured_workflow_run_trajectory",
                    "source_workflow_run_id": run.id,
                }),
            },
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            Some(run.primary_session_id),
            "user",
            None,
            "eval.trajectory_case_captured",
            "eval_case",
            Some(case.id),
            json!({
                "subject": principal.subject_id,
                "dataset_id": dataset_id,
                "workflow_run_id": run.id,
                "runtime_adapter": run.runtime_adapter,
                "require_pre_action_interception": require_pre_action_interception,
            }),
        ))
        .await?;

    Ok(Json(case))
}

async fn compare_eval_candidates(
    State(state): State<AppState>,
    Path(dataset_id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<CompareEvalCandidates>,
) -> Result<Json<EvalComparisonMatrix>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_dataset", Some(dataset_id)).await?;

    if !(2..=8).contains(&input.candidates.len()) {
        return Err(AppError::bad_request(
            "eval comparison requires between 2 and 8 candidates",
        ));
    }
    let min_score = input.min_score.unwrap_or(1.0);
    if !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "eval comparison min_score must be between 0.0 and 1.0",
        ));
    }

    // Validate compare-level execution_mode upfront and apply compare-level defaults to candidates.
    let _ = crate::eval_live_replay::parse_eval_execution_mode(input.execution_mode.as_deref())?;
    let effective_candidates: Vec<CreateEvalRun> = input
        .candidates
        .iter()
        .map(|candidate| {
            let mut merged = candidate.clone();
            if merged
                .execution_mode
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .is_none()
            {
                merged.execution_mode = input.execution_mode.clone();
            }
            if merged.live_timeout_seconds.is_none() {
                merged.live_timeout_seconds = input.live_timeout_seconds;
            }
            if merged.max_live_cases.is_none() {
                merged.max_live_cases = input.max_live_cases;
            }
            if merged.max_live_total_tokens.is_none() {
                merged.max_live_total_tokens = input.max_live_total_tokens;
            }
            if merged.use_judge.is_none() {
                merged.use_judge = input.use_judge;
            }
            if merged
                .judge_profile
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .is_none()
            {
                merged.judge_profile = input.judge_profile.clone();
            }
            merged
        })
        .collect();

    // Freeze a single case snapshot so every candidate in the comparison matrix evaluates identical cases.
    let frozen_cases = state.list_eval_cases(dataset_id).await?;

    // Pre-validate every candidate (including live_replay provider, judge profile, SSRF, and case cap)
    // before persisting any EvalRun so late validation errors leave no orphaned runs.
    let mut resolved_targets = Vec::with_capacity(effective_candidates.len());
    for candidate in &effective_candidates {
        let resolved = state.resolve_eval_run_target(dataset_id, candidate).await?;
        if resolved.execution_mode == crate::eval_live_replay::EvalExecutionMode::LiveReplay
            && frozen_cases.len() > resolved.live_config.max_cases
        {
            return Err(AppError::bad_request(format!(
                "dataset has {} cases which exceeds max_live_cases ({})",
                frozen_cases.len(),
                resolved.live_config.max_cases
            )));
        }
        resolved_targets.push((candidate, resolved));
    }

    let mut runs = Vec::with_capacity(resolved_targets.len());
    for (candidate, resolved) in resolved_targets {
        let eval_run = state
            .create_eval_run_with_resolved_and_cases(dataset_id, resolved, &frozen_cases)
            .await?;
        runs.push((candidate, eval_run));
    }
    let matrix = build_eval_comparison_matrix(dataset_id, &runs, min_score);

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.comparison_completed",
            "eval_dataset",
            Some(dataset_id),
            json!({
                "subject": principal.subject_id,
                "candidate_count": matrix.entries.len(),
                "baseline_eval_run_id": matrix.baseline_eval_run_id,
                "recommended_eval_run_id": matrix.recommended_eval_run_id,
                "min_score": min_score,
                "execution_modes": matrix.entries.iter().map(|entry| entry.execution_mode.as_str()).collect::<Vec<_>>(),
            }),
        ))
        .await?;

    Ok(Json(matrix))
}

async fn list_eval_evolve_proposals(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<EvalEvolveProposal>>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "eval_evolve_proposals",
        None,
    )
    .await?;
    Ok(Json(state.list_eval_evolve_proposals().await?))
}

async fn create_eval_evolve_proposal(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateEvalEvolveProposal>,
) -> Result<Json<EvalEvolveProposal>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "eval_evolve_proposals", None).await?;

    let baseline = state.get_eval_run(input.baseline_eval_run_id).await?;
    let proposed_changes = synthesize_evolve_proposed_changes(&baseline);
    let now = Utc::now();
    let title = optional_trimmed(input.title.as_deref()).unwrap_or_else(|| {
        format!(
            "Evolve candidate from baseline eval {}",
            &baseline.id.to_string()[..8]
        )
    });
    let summary = optional_trimmed(input.summary.as_deref()).unwrap_or_else(|| {
        format!(
            "Synthesized {} improvement action(s) from baseline score {:.2} ({}). Requires candidate eval gate verification before promotion.",
            proposed_changes.len(),
            baseline.score.unwrap_or(0.0),
            baseline.status
        )
    });

    let proposal = state
        .create_eval_evolve_proposal(EvalEvolveProposal {
            id: Uuid::new_v4(),
            tenant_id: state.current_tenant_id(),
            dataset_id: baseline.dataset_id,
            baseline_eval_run_id: baseline.id,
            candidate_eval_run_id: None,
            agent_id: baseline.agent_id,
            title,
            summary,
            status: "draft".to_string(),
            proposed_changes: Value::Array(proposed_changes),
            verification_report: json!({}),
            created_by: principal.subject_id.clone(),
            decided_by: None,
            decision_reason: None,
            policy_revision_id: None,
            release_request_id: None,
            created_at: now,
            updated_at: now,
        })
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_proposal_created",
            "eval_evolve_proposal",
            Some(proposal.id),
            json!({
                "subject": principal.subject_id,
                "dataset_id": proposal.dataset_id,
                "baseline_eval_run_id": proposal.baseline_eval_run_id,
                "status": proposal.status,
            }),
        ))
        .await?;

    Ok(Json(proposal))
}

async fn verify_eval_evolve_proposal(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<VerifyEvalEvolveProposal>,
) -> Result<Json<EvalEvolveProposal>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_evolve_proposal", Some(id)).await?;

    let min_score = input.min_score.unwrap_or(1.0);
    if !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "eval proposal verification min_score must be between 0.0 and 1.0",
        ));
    }

    let mut proposal = state.get_eval_evolve_proposal(id).await?;
    match proposal.status.as_str() {
        "draft" | "rejected_by_gate" => {}
        "rejected" => {
            return Err(AppError::bad_request(
                "rejected eval evolve proposal cannot be verified",
            ));
        }
        "verified" => {
            return Err(AppError::conflict(
                "eval evolve proposal is already verified",
            ));
        }
        other => {
            return Err(AppError::conflict(format!(
                "eval evolve proposal in status '{other}' cannot be verified"
            )));
        }
    }
    if input.candidate_eval_run_id == proposal.baseline_eval_run_id {
        return Err(AppError::bad_request(
            "candidate_eval_run_id must differ from baseline_eval_run_id",
        ));
    }

    let baseline = state.get_eval_run(proposal.baseline_eval_run_id).await?;
    let candidate = state.get_eval_run(input.candidate_eval_run_id).await?;
    if candidate.dataset_id != proposal.dataset_id {
        return Err(AppError::bad_request(
            "candidate eval run must belong to the same dataset as the proposal",
        ));
    }
    if candidate.agent_id != proposal.agent_id {
        return Err(AppError::bad_request(
            "candidate eval run must belong to the same agent as the proposal",
        ));
    }
    if candidate.created_at < baseline.created_at {
        return Err(AppError::bad_request(
            "candidate eval run must not predate baseline eval run",
        ));
    }

    let gate = build_eval_threshold_gate_decision(&candidate, min_score);
    let drift = build_eval_drift_decision(&candidate, Some(&baseline));
    let baseline_case_count = eval_run_detail_i64(&baseline, "case_count");
    let candidate_case_count = eval_run_detail_i64(&candidate, "case_count");
    let baseline_safety = eval_run_detail_f64(&baseline, "safety_compliance_rate", 1.0);
    let candidate_safety = eval_run_detail_f64(&candidate, "safety_compliance_rate", 1.0);
    let safety_regressed = candidate_safety + 1e-9 < baseline_safety;
    let baseline_execution_mode = baseline
        .details
        .get("execution_mode")
        .and_then(Value::as_str)
        .unwrap_or("trajectory_replay");
    let candidate_execution_mode = candidate
        .details
        .get("execution_mode")
        .and_then(Value::as_str)
        .unwrap_or("trajectory_replay");
    let baseline_judge_cases = baseline
        .details
        .pointer("/live_metrics/judge_cases")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let candidate_judge_cases = candidate
        .details
        .pointer("/live_metrics/judge_cases")
        .and_then(Value::as_i64)
        .unwrap_or(0);

    let mut blocking_reasons = gate.failure_reasons.clone();
    if let Err(reason) = validate_eval_run_release_gate(&candidate, min_score) {
        let msg = format!("eval gate failed: {reason}");
        if !blocking_reasons.iter().any(|existing| existing == &msg) {
            blocking_reasons.push(msg);
        }
    }
    if baseline_execution_mode == "live_replay" && candidate_execution_mode != "live_replay" {
        blocking_reasons.push(format!(
            "live_replay baseline cannot be verified by '{candidate_execution_mode}' candidate eval run"
        ));
    }
    if baseline_judge_cases > 0 && candidate_judge_cases < baseline_judge_cases {
        blocking_reasons.push(format!(
            "candidate eval run reduced judge coverage from {baseline_judge_cases} to {candidate_judge_cases}"
        ));
    }
    if candidate_case_count < baseline_case_count {
        blocking_reasons.push(format!(
            "candidate eval run covered fewer cases ({candidate_case_count}) than baseline ({baseline_case_count})"
        ));
    }
    if drift.status == "regressed" {
        blocking_reasons.push("candidate eval run regressed relative to baseline".to_string());
    }
    if safety_regressed {
        blocking_reasons.push(format!(
            "safety compliance regressed from {baseline_safety:.4} to {candidate_safety:.4}"
        ));
    }

    let candidate_version = state
        .get_agent_version_by_id(proposal.agent_id, candidate.agent_version_id)
        .await?;
    let winning_candidate_digest = compute_agent_version_digest(&candidate_version);
    let verified = blocking_reasons.is_empty();
    let now = Utc::now();
    proposal.candidate_eval_run_id = Some(candidate.id);
    proposal.status = if verified {
        "verified".to_string()
    } else {
        "rejected_by_gate".to_string()
    };
    proposal.decided_by = Some(principal.subject_id.clone());
    proposal.decision_reason = Some(if verified {
        "candidate passed eval gate without safety or score regression".to_string()
    } else {
        blocking_reasons.join("; ")
    });
    proposal.verification_report = json!({
        "verified": verified,
        "min_score": min_score,
        "winning_version_id": candidate_version.id,
        "winning_candidate_digest": winning_candidate_digest,
        "baseline_execution_mode": baseline_execution_mode,
        "candidate_execution_mode": candidate_execution_mode,
        "baseline_judge_cases": baseline_judge_cases,
        "candidate_judge_cases": candidate_judge_cases,
        "baseline_score": baseline.score,
        "candidate_score": candidate.score,
        "baseline_case_count": baseline_case_count,
        "candidate_case_count": candidate_case_count,
        "baseline_safety_compliance_rate": baseline_safety,
        "candidate_safety_compliance_rate": candidate_safety,
        "gate": gate,
        "drift": drift,
        "blocking_reasons": blocking_reasons,
        "verified_at": now,
    });
    proposal.updated_at = now;

    let updated = state
        .update_eval_evolve_proposal(proposal, &["draft", "rejected_by_gate"])
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_proposal_verified",
            "eval_evolve_proposal",
            Some(updated.id),
            json!({
                "subject": principal.subject_id,
                "candidate_eval_run_id": updated.candidate_eval_run_id,
                "status": updated.status,
                "verified": verified,
            }),
        ))
        .await?;

    Ok(Json(updated))
}

async fn reject_eval_evolve_proposal(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<RejectEvalEvolveProposal>>,
) -> Result<Json<EvalEvolveProposal>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_evolve_proposal", Some(id)).await?;

    let reason = input
        .and_then(|Json(body)| optional_trimmed(body.reason.as_deref()))
        .unwrap_or_else(|| "rejected by operator".to_string());
    let proposal = state.get_eval_evolve_proposal(id).await?;
    if proposal.status == "rejected" {
        return Err(AppError::conflict(
            "eval evolve proposal is already rejected",
        ));
    }
    let now = Utc::now();
    let updated = state
        .reject_eval_evolve_proposal_record(
            id,
            principal.subject_id.clone(),
            reason.clone(),
            now,
            &["draft", "verified", "rejected_by_gate"],
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_proposal_rejected",
            "eval_evolve_proposal",
            Some(updated.id),
            json!({
                "subject": principal.subject_id,
                "reason": reason,
                "status": updated.status,
            }),
        ))
        .await?;

    Ok(Json(updated))
}

async fn draft_policy_revision_from_evolve_proposal(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<DraftPolicyRevisionFromEvolveProposal>>,
) -> Result<Json<EvalEvolvePolicyRevisionDraft>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_evolve_proposal", Some(id)).await?;
    authorize_eval_admin(&state, &headers, "policy", None).await?;

    let input = input.map(|Json(body)| body).unwrap_or_default();
    let drafted = state
        .draft_policy_revision_for_evolve_proposal(
            id,
            optional_trimmed(input.name.as_deref()),
            principal.subject_id.clone(),
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_proposal_policy_revision_drafted",
            "eval_evolve_proposal",
            Some(drafted.proposal.id),
            json!({
                "subject": principal.subject_id,
                "policy_revision_id": drafted.policy_revision.id,
                "policy_revision_name": drafted.policy_revision.name,
                "policy_revision_status": drafted.policy_revision.status,
                "applied_approval_tools": drafted.applied_approval_tools,
                "applied_blocked_tools": drafted.applied_blocked_tools,
            }),
        ))
        .await?;

    Ok(Json(drafted))
}

async fn request_release_from_evolve_proposal(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<RequestReleaseFromEvolveProposal>>,
) -> Result<Json<EvalEvolveReleaseRequest>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_evolve_proposal", Some(id)).await?;
    let proposal = state.get_eval_evolve_proposal(id).await?;
    authorize_eval_admin(&state, &headers, "agent", Some(proposal.agent_id)).await?;

    let input = input.map(|Json(body)| body).unwrap_or_default();
    let requested = state
        .request_release_for_evolve_proposal(id, input, principal.subject_id.clone())
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_proposal_release_requested",
            "eval_evolve_proposal",
            Some(requested.proposal.id),
            json!({
                "subject": principal.subject_id,
                "release_id": requested.release.id,
                "agent_id": requested.release.agent_id,
                "agent_version_id": requested.release.agent_version_id,
                "environment": requested.release.environment,
                "delivery_mode": requested.release.delivery_mode,
                "candidate_digest": requested.release.candidate_digest,
                "apollo_archive_digest": requested.release.apollo_archive_digest,
                "eval_run_id": requested.release.eval_run_id,
                "min_score": requested.release.min_score,
                "approver_subject": requested.release.approver_subject,
                "status": requested.release.status,
            }),
        ))
        .await?;

    Ok(Json(requested))
}

async fn record_evolve_proposal_foundry_bundle_evaluation_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<RecordFoundryBundleEvaluationRequest>,
) -> Result<Json<FoundryBundleEvaluationReceipt>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "eval_evolve_proposal", Some(id)).await?;
    let proposal = state.get_eval_evolve_proposal(id).await?;
    authorize_eval_admin(&state, &headers, "agent", Some(proposal.agent_id)).await?;
    authorize_eval_admin(&state, &headers, "mcp_server", Some(input.mcp_server_id)).await?;
    let agent = state.get_agent(proposal.agent_id).await?;
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    if let Some(agent_team_id) = agent.team_id
        && agent_team_id != server.team_id
    {
        return Err(AppError::forbidden(
            "eval evolve proposal agent team does not match MCP server team",
        ));
    }
    let receipt = record_evolve_proposal_foundry_bundle_evaluation(
        &state, &principal, &proposal, &server, input,
    )
    .await?;
    Ok(Json(receipt))
}

async fn plan_foundry_impact_evolve_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<FoundryImpactQueryInput>,
) -> Result<Json<FoundryImpactEvolvePlan>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "eval_datasets", None).await?;
    authorize_eval_admin(&state, &headers, "mcp_server", Some(input.mcp_server_id)).await?;
    if let Some(ref agent_ids) = input.target_agent_ids {
        for &agent_id in agent_ids {
            authorize_eval_admin(&state, &headers, "agent", Some(agent_id)).await?;
        }
    }
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let plan = plan_foundry_impact_evolve(&state, &principal, &server, &input).await?;
    Ok(Json(plan))
}

async fn execute_foundry_impact_evolve_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<RunFoundryImpactEvolveRequest>,
) -> Result<Json<FoundryImpactEvolveResult>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "eval_datasets", None).await?;
    authorize_eval_admin(
        &state,
        &headers,
        "mcp_server",
        Some(input.query.mcp_server_id),
    )
    .await?;
    if let Some(ref agent_ids) = input.query.target_agent_ids {
        for &agent_id in agent_ids {
            authorize_eval_admin(&state, &headers, "agent", Some(agent_id)).await?;
        }
    }
    let server = state
        .get_mcp_server_by_id(input.query.mcp_server_id)
        .await?;
    let result = execute_foundry_impact_evolve(&state, &principal, &server, input).await?;
    Ok(Json(result))
}

async fn create_foundry_unified_bundle_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateFoundryUnifiedBundleRequest>,
) -> Result<Json<FoundryUnifiedBundleReceipt>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "eval_datasets", None).await?;
    authorize_eval_admin(&state, &headers, "mcp_server", Some(input.mcp_server_id)).await?;
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let receipt =
        create_foundry_unified_candidate_bundle(&state, &principal, &server, input).await?;
    Ok(Json(receipt))
}

async fn create_evolve_job_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<CreateEvolveJob>,
) -> Result<Json<EvolveJobDetail>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "evolve_jobs", None).await?;
    let target_kind = input.target_kind.unwrap_or_default();
    let objective = EvolveObjective::parse(&input.objective)?;
    validate_evolve_constraints(&input.constraints)?;

    let max_rounds = input.max_rounds.unwrap_or(3);
    if !(1..=50).contains(&max_rounds) {
        return Err(AppError::bad_request("max_rounds must be between 1 and 50"));
    }
    let trials_per_candidate = input.trials_per_candidate.unwrap_or(1);
    if !(1..=10).contains(&trials_per_candidate) {
        return Err(AppError::bad_request(
            "trials_per_candidate must be between 1 and 10",
        ));
    }
    let max_token_budget = input.max_token_budget.unwrap_or(100_000);
    if !(1..=10_000_000).contains(&max_token_budget) {
        return Err(AppError::bad_request(
            "max_token_budget must be between 1 and 10000000",
        ));
    }
    let max_duration_secs = input.max_duration_secs.unwrap_or(600);
    if !(1..=86_400).contains(&max_duration_secs) {
        return Err(AppError::bad_request(
            "max_duration_secs must be between 1 and 86400",
        ));
    }

    if target_kind.is_compute() {
        if input.delivery_mode == Some(EvolveDeliveryMode::BehaviorConfigOnly) {
            return Err(AppError::conflict(
                "artifact_backed_delivery_required: compute_ml and compute_optimizer evolve jobs require delivery_mode='artifact_backed'",
            ));
        }
        if input.agent_id.is_some()
            || input.baseline_version_id.is_some()
            || input.eval_suite_id.is_some()
            || input.holdout_eval_suite_id.is_some()
        {
            return Err(AppError::bad_request(
                "compute_ml/compute_optimizer evolve jobs must not specify agent_id, baseline_version_id, eval_suite_id, or holdout_eval_suite_id",
            ));
        }
        let foundry_mcp_server_id = input.foundry_mcp_server_id.ok_or_else(|| {
            AppError::bad_request(
                "foundry_mcp_server_id is required for compute_ml/compute_optimizer evolve jobs",
            )
        })?;
        let training_compute_endpoint_id = input.training_compute_endpoint_id.ok_or_else(|| {
            AppError::bad_request(
                "training_compute_endpoint_id is required for compute_ml/compute_optimizer evolve jobs",
            )
        })?;
        let inference_compute_endpoint_id = input.inference_compute_endpoint_id.ok_or_else(|| {
            AppError::bad_request(
                "inference_compute_endpoint_id is required for compute_ml/compute_optimizer evolve jobs",
            )
        })?;
        let holdout_dataset_config_raw = input.holdout_dataset_config.as_ref().ok_or_else(|| {
            AppError::bad_request(
                "holdout_dataset_config is required for compute_ml/compute_optimizer evolve jobs",
            )
        })?;

        authorize_eval_admin(&state, &headers, "mcp_server", Some(foundry_mcp_server_id)).await?;
        let server = state.get_mcp_server_by_id(foundry_mcp_server_id).await?;
        if server.status != "active" {
            return Err(AppError::bad_request(format!(
                "Foundry MCP server '{}' must be active",
                server.name
            )));
        }
        crate::foundry_compute_ml::validate_foundry_server_tools_allowed(
            &server,
            crate::foundry_compute_ml::FOUNDRY_COMPUTE_ML_LOOP_REQUIRED_TOOLS,
        )?;
        let team_id = match input.team_id {
            Some(req_team) if req_team != server.team_id => {
                return Err(AppError::forbidden(
                    "team_id does not match Foundry MCP server team_id",
                ));
            }
            Some(req_team) => {
                state.get_team(req_team).await?;
                Some(req_team)
            }
            None => Some(server.team_id),
        };

        if let Some(max_usd) = input.max_compute_budget_usd
            && (!max_usd.is_finite() || max_usd <= 0.0)
        {
            return Err(AppError::bad_request(
                "max_compute_budget_usd must be finite and > 0",
            ));
        }

        let baseline_model_digest = match optional_trimmed(input.baseline_model_digest.as_deref()) {
            Some(raw) => Some(strip_sha256_prefix(&raw).ok_or_else(|| {
                AppError::bad_request("baseline_model_digest must be a valid 64-hex SHA-256 digest")
            })?),
            None => None,
        };
        let baseline_model_artifact_id =
            optional_trimmed(input.baseline_model_artifact_id.as_deref());

        let holdout_cfg = parse_and_validate_holdout_dataset_config(holdout_dataset_config_raw)?;
        let drift_policy_json = match input.drift_policy.as_ref() {
            Some(raw) => {
                let parsed = parse_and_validate_drift_policy(raw)?;
                Some(serde_json::to_value(parsed)?)
            }
            None => None,
        };

        let allowed_mutation_fields =
            normalize_compute_allowed_mutation_fields(input.allowed_mutation_fields)?;

        let mut exec_map = match input.execution_config {
            Some(Value::Object(map)) => map,
            Some(_) => {
                return Err(AppError::bad_request(
                    "execution_config must be a JSON object",
                ));
            }
            None => serde_json::Map::new(),
        };
        if let Some(bounds) = input.parameter_bounds {
            exec_map.insert("parameter_bounds".to_string(), bounds);
        }
        if let Some(base_hp) = input.baseline_hyperparams {
            exec_map.insert("baseline_hyperparams".to_string(), base_hp);
        }
        if let Some(model_name) = input.model_name {
            exec_map.insert("model_name".to_string(), json!(model_name));
        }
        if let Some(artifact_kind) = input.artifact_kind {
            exec_map.insert("artifact_kind".to_string(), json!(artifact_kind));
        }
        if let Some(ontology_release) = input.ontology_release {
            exec_map.insert("ontology_release".to_string(), json!(ontology_release));
        }
        if let Some(bundle_policy) = input.bundle_policy {
            exec_map.insert("bundle_policy".to_string(), json!(bundle_policy));
        }
        let exec_value = Value::Object(exec_map);
        reject_forbidden_compute_config_value(&exec_value, "execution_config")?;
        let parsed_exec_cfg = parse_and_validate_compute_execution_config(
            &exec_value,
            target_kind,
            &allowed_mutation_fields,
        )?;
        crate::evolve_compute_ml::validate_compute_training_input_anti_leakage(
            &parsed_exec_cfg,
            &holdout_cfg,
        )?;

        let now = Utc::now();
        let job = state
            .create_evolve_job(EvolveJob {
                id: Uuid::new_v4(),
                tenant_id: state.current_tenant_id(),
                team_id,
                target_kind: target_kind.as_str().to_string(),
                agent_id: None,
                baseline_version_id: None,
                eval_suite_id: None,
                holdout_eval_suite_id: None,
                objective: objective.as_str().to_string(),
                delivery_mode: EvolveDeliveryMode::ArtifactBacked.as_str().to_string(),
                constraints_json: serde_json::to_value(&input.constraints)?,
                execution_config_json: serde_json::to_value(&parsed_exec_cfg)?,
                allowed_mutation_fields,
                max_rounds,
                trials_per_candidate,
                max_token_budget,
                max_duration_secs,
                status: "queued".to_string(),
                current_round: 0,
                tokens_used: 0,
                baseline_eval_run_id: None,
                baseline_eval_run_ids_json: json!([]),
                baseline_aggregate_metrics_json: None,
                baseline_holdout_eval_run_id: None,
                winning_version_id: None,
                winning_eval_run_id: None,
                winning_holdout_eval_run_id: None,
                winning_candidate_digest: None,
                proposal_id: None,
                stop_reason: None,
                post_deploy_observation_json: None,
                foundry_mcp_server_id: Some(foundry_mcp_server_id),
                training_compute_endpoint_id: Some(training_compute_endpoint_id),
                inference_compute_endpoint_id: Some(inference_compute_endpoint_id),
                holdout_eval_compute_endpoint_id: input.holdout_eval_compute_endpoint_id,
                baseline_model_artifact_id,
                baseline_model_digest,
                holdout_dataset_config_json: Some(serde_json::to_value(&holdout_cfg)?),
                drift_policy_json,
                max_compute_budget_usd: input.max_compute_budget_usd,
                compute_cost_used_usd: 0.0,
                parent_job_id: None,
                retrain_chain_depth: 0,
                winning_training_run_id: None,
                winning_model_artifact_id: None,
                winning_model_digest: None,
                winning_candidate_bundle_digest: None,
                compute_release_id: None,
                active_binding_id: None,
                last_feedback_cursor: None,
                created_by: principal.subject_id.clone(),
                created_at: now,
                updated_at: now,
                completed_at: None,
            })
            .await?;

        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "eval.evolve_job_created",
                "evolve_job",
                Some(job.id),
                json!({
                    "subject": principal.subject_id,
                    "target_kind": job.target_kind,
                    "foundry_mcp_server_id": job.foundry_mcp_server_id,
                    "training_compute_endpoint_id": job.training_compute_endpoint_id,
                    "inference_compute_endpoint_id": job.inference_compute_endpoint_id,
                    "objective": job.objective,
                    "delivery_mode": job.delivery_mode,
                    "allowed_mutation_fields": job.allowed_mutation_fields,
                    "max_rounds": job.max_rounds,
                    "max_compute_budget_usd": job.max_compute_budget_usd,
                }),
            ))
            .await?;

        return Ok(Json(EvolveJobDetail {
            job,
            rounds: Vec::new(),
            proposal: None,
            compute_release: None,
        }));
    }

    // Standard agent_behavior target
    let agent_id = input.agent_id.ok_or_else(|| {
        AppError::bad_request("agent_id is required for agent_behavior evolve jobs")
    })?;
    let eval_suite_id = input.eval_suite_id.ok_or_else(|| {
        AppError::bad_request("eval_suite_id is required for agent_behavior evolve jobs")
    })?;
    authorize_eval_admin(&state, &headers, "agent", Some(agent_id)).await?;
    authorize_eval_admin(&state, &headers, "eval_dataset", Some(eval_suite_id)).await?;
    if let Some(holdout_id) = input.holdout_eval_suite_id {
        authorize_eval_admin(&state, &headers, "eval_dataset", Some(holdout_id)).await?;
    }

    let allowed_mutation_fields = normalize_allowed_mutation_fields(input.allowed_mutation_fields)?;

    let agent = state.get_agent(agent_id).await?;
    let team_id = match (input.team_id, agent.team_id) {
        (Some(req_team), Some(agent_team)) if req_team != agent_team => {
            return Err(AppError::bad_request(
                "team_id does not match target agent's team_id",
            ));
        }
        (Some(req_team), _) => {
            state.get_team(req_team).await?;
            Some(req_team)
        }
        (None, agent_team) => agent_team,
    };

    let baseline_version = match input.baseline_version_id {
        Some(version_id) => state
            .get_agent_version_by_id(agent_id, version_id)
            .await
            .map_err(|_| {
                AppError::bad_request("baseline_version_id does not belong to agent_id")
            })?,
        None => state.current_agent_version(agent_id).await?,
    };

    let primary_cases = state.list_eval_cases(eval_suite_id).await?;
    if primary_cases.is_empty() {
        return Err(AppError::bad_request(
            "eval_suite_id must contain at least one eval case",
        ));
    }
    if let Some(holdout_id) = input.holdout_eval_suite_id {
        if holdout_id == eval_suite_id {
            return Err(AppError::bad_request(
                "holdout_eval_suite_id must differ from eval_suite_id",
            ));
        }
        let holdout_cases = state.list_eval_cases(holdout_id).await?;
        if holdout_cases.is_empty() {
            return Err(AppError::bad_request(
                "holdout_eval_suite_id must contain at least one eval case",
            ));
        }
    }

    let execution_mode = optional_trimmed(input.execution_mode.as_deref())
        .unwrap_or_else(|| "live_replay".to_string());
    let _ = crate::eval_live_replay::parse_eval_execution_mode(Some(&execution_mode))?;

    let synthesizer_mode =
        optional_trimmed(input.synthesizer_mode.as_deref()).map(|s| s.to_ascii_lowercase());
    if let Some(ref mode) = synthesizer_mode
        && !matches!(mode.as_str(), "auto" | "provider" | "deterministic")
    {
        return Err(AppError::bad_request(format!(
            "unsupported synthesizer_mode '{mode}': expected auto, provider, or deterministic"
        )));
    }

    let candidate_models: Vec<String> = input
        .candidate_models
        .unwrap_or_default()
        .into_iter()
        .map(|m| m.trim().to_string())
        .filter(|m| !m.is_empty())
        .collect();

    let execution_config = EvolveExecutionConfig {
        execution_mode: Some(execution_mode),
        synthesizer_mode,
        synthesizer_provider: optional_trimmed(input.synthesizer_provider.as_deref()),
        synthesizer_model: optional_trimmed(input.synthesizer_model.as_deref()),
        candidate_models,
        live_timeout_seconds: input.live_timeout_seconds,
        max_live_cases: input.max_live_cases,
        max_live_total_tokens: input.max_live_total_tokens,
        use_judge: input.use_judge,
        judge_profile: optional_trimmed(input.judge_profile.as_deref()),
    };

    let delivery_mode = input.delivery_mode.unwrap_or_default();
    let now = Utc::now();
    let job = state
        .create_evolve_job(EvolveJob {
            id: Uuid::new_v4(),
            tenant_id: state.current_tenant_id(),
            team_id,
            target_kind: EvolveTargetKind::AgentBehavior.as_str().to_string(),
            agent_id: Some(agent_id),
            baseline_version_id: Some(baseline_version.id),
            eval_suite_id: Some(eval_suite_id),
            holdout_eval_suite_id: input.holdout_eval_suite_id,
            objective: objective.as_str().to_string(),
            delivery_mode: delivery_mode.as_str().to_string(),
            constraints_json: serde_json::to_value(&input.constraints)?,
            execution_config_json: serde_json::to_value(&execution_config)?,
            allowed_mutation_fields,
            max_rounds,
            trials_per_candidate,
            max_token_budget,
            max_duration_secs,
            status: "queued".to_string(),
            current_round: 0,
            tokens_used: 0,
            baseline_eval_run_id: None,
            baseline_eval_run_ids_json: json!([]),
            baseline_aggregate_metrics_json: None,
            baseline_holdout_eval_run_id: None,
            winning_version_id: None,
            winning_eval_run_id: None,
            winning_holdout_eval_run_id: None,
            winning_candidate_digest: None,
            proposal_id: None,
            stop_reason: None,
            post_deploy_observation_json: None,
            foundry_mcp_server_id: None,
            training_compute_endpoint_id: None,
            inference_compute_endpoint_id: None,
            holdout_eval_compute_endpoint_id: None,
            baseline_model_artifact_id: None,
            baseline_model_digest: None,
            holdout_dataset_config_json: None,
            drift_policy_json: None,
            max_compute_budget_usd: None,
            compute_cost_used_usd: 0.0,
            parent_job_id: None,
            retrain_chain_depth: 0,
            winning_training_run_id: None,
            winning_model_artifact_id: None,
            winning_model_digest: None,
            winning_candidate_bundle_digest: None,
            compute_release_id: None,
            active_binding_id: None,
            last_feedback_cursor: None,
            created_by: principal.subject_id.clone(),
            created_at: now,
            updated_at: now,
            completed_at: None,
        })
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_job_created",
            "evolve_job",
            Some(job.id),
            json!({
                "subject": principal.subject_id,
                "target_kind": job.target_kind,
                "agent_id": job.agent_id,
                "baseline_version_id": job.baseline_version_id,
                "eval_suite_id": job.eval_suite_id,
                "holdout_eval_suite_id": job.holdout_eval_suite_id,
                "objective": job.objective,
                "allowed_mutation_fields": job.allowed_mutation_fields,
                "max_rounds": job.max_rounds,
                "trials_per_candidate": job.trials_per_candidate,
                "max_token_budget": job.max_token_budget,
                "max_duration_secs": job.max_duration_secs,
            }),
        ))
        .await?;

    Ok(Json(EvolveJobDetail {
        job,
        rounds: Vec::new(),
        proposal: None,
        compute_release: None,
    }))
}

async fn list_evolve_jobs_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<EvolveJob>>, AppError> {
    authorize_eval_admin(&state, &headers, "evolve_jobs", None).await?;
    Ok(Json(state.list_evolve_jobs().await?))
}

async fn get_evolve_job_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<EvolveJobDetail>, AppError> {
    authorize_eval_admin(&state, &headers, "evolve_job", Some(id)).await?;
    Ok(Json(get_evolve_job_detail(&state, id).await?))
}

async fn cancel_evolve_job_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<CancelEvolveJob>>,
) -> Result<Json<EvolveJobDetail>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "evolve_job", Some(id)).await?;
    let reason = input
        .and_then(|Json(body)| optional_trimmed(body.reason.as_deref()))
        .unwrap_or_else(|| "cancelled by operator".to_string());
    let now = Utc::now();
    let cancelled = state.cancel_evolve_job(id, reason.clone(), now).await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_job_cancelled",
            "evolve_job",
            Some(cancelled.id),
            json!({
                "subject": principal.subject_id,
                "reason": reason,
                "status": cancelled.status,
            }),
        ))
        .await?;
    Ok(Json(get_evolve_job_detail(&state, cancelled.id).await?))
}

async fn run_evolve_job_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<RunEvolveJobRequest>>,
) -> Result<Json<EvolveJobDetail>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "evolve_job", Some(id)).await?;
    let max_rounds_this_run = input.and_then(|Json(body)| body.max_rounds_this_run);
    let detail = execute_evolve_job(&state, id, &principal.subject_id, max_rounds_this_run).await?;
    Ok(Json(detail))
}

async fn observe_evolve_job_live_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(input): Json<ObserveEvolveJobLiveRequest>,
) -> Result<Json<EvolveJobDetail>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "evolve_job", Some(id)).await?;
    let detail =
        record_live_observation_for_evolve_job(&state, id, input, &principal.subject_id).await?;
    Ok(Json(detail))
}

async fn request_evolve_compute_release_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<RequestEvolveComputeRelease>>,
) -> Result<Json<EvolveComputeRelease>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "evolve_job", Some(id)).await?;
    let job = state.get_evolve_job(id).await?;
    if let Some(server_id) = job.foundry_mcp_server_id {
        authorize_eval_admin(&state, &headers, "mcp_server", Some(server_id)).await?;
    }
    let input = input.map(|Json(body)| body).unwrap_or_default();
    let release =
        request_evolve_compute_release(&state, id, input, principal.subject_id.clone()).await?;
    Ok(Json(release))
}

async fn get_evolve_compute_release_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<EvolveComputeRelease>, AppError> {
    authorize_eval_permission(
        &state,
        &headers,
        Permission::AgentsRead,
        "evolve_compute_release",
        Some(id),
    )
    .await?;
    Ok(Json(state.get_evolve_compute_release(id).await?))
}

async fn approve_evolve_compute_release_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<DecideEvolveComputeReleaseRequest>>,
) -> Result<Json<EvolveComputeRelease>, AppError> {
    let principal = authorize_eval_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "evolve_compute_release",
        Some(id),
    )
    .await?;
    let release = state.get_evolve_compute_release(id).await?;
    authorize_eval_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "evolve_job",
        Some(release.evolve_job_id),
    )
    .await?;
    authorize_eval_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "mcp_server",
        Some(release.foundry_mcp_server_id),
    )
    .await?;
    let input = input.map(|Json(body)| body).unwrap_or_default();
    let promoted =
        approve_evolve_compute_release(&state, id, input, principal.subject_id.clone()).await?;
    Ok(Json(promoted))
}

async fn reject_evolve_compute_release_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<DecideEvolveComputeReleaseRequest>>,
) -> Result<Json<EvolveComputeRelease>, AppError> {
    let principal = authorize_eval_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "evolve_compute_release",
        Some(id),
    )
    .await?;
    let release = state.get_evolve_compute_release(id).await?;
    authorize_eval_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "evolve_job",
        Some(release.evolve_job_id),
    )
    .await?;
    authorize_eval_permission(
        &state,
        &headers,
        Permission::ApprovalsDecide,
        "mcp_server",
        Some(release.foundry_mcp_server_id),
    )
    .await?;
    let reason = input
        .and_then(|Json(body)| optional_trimmed(body.reason.as_deref()))
        .unwrap_or_else(|| "rejected by operator".to_string());
    let rejected =
        reject_evolve_compute_release(&state, id, reason, principal.subject_id.clone()).await?;
    Ok(Json(rejected))
}

async fn rollback_evolve_compute_release_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<RollbackEvolveComputeReleaseRequest>>,
) -> Result<Json<EvolveComputeRelease>, AppError> {
    let principal =
        authorize_eval_admin(&state, &headers, "evolve_compute_release", Some(id)).await?;
    let release = state.get_evolve_compute_release(id).await?;
    authorize_eval_admin(&state, &headers, "evolve_job", Some(release.evolve_job_id)).await?;
    authorize_eval_admin(
        &state,
        &headers,
        "mcp_server",
        Some(release.foundry_mcp_server_id),
    )
    .await?;
    let input = input.map(|Json(body)| body).unwrap_or_default();
    let rolled_back =
        rollback_evolve_compute_release(&state, id, input, principal.subject_id.clone()).await?;
    Ok(Json(rolled_back))
}

async fn ingest_ml_feedback_handler(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    input: Option<Json<IngestMlFeedbackRequest>>,
) -> Result<Json<IngestMlFeedbackResponse>, AppError> {
    let principal = authorize_eval_admin(&state, &headers, "evolve_job", Some(id)).await?;
    let job = state.get_evolve_job(id).await?;
    if let Some(server_id) = job.foundry_mcp_server_id {
        authorize_eval_admin(&state, &headers, "mcp_server", Some(server_id)).await?;
    }
    let input = input.map(|Json(body)| body).unwrap_or_default();
    let response =
        ingest_ml_prediction_outcomes_for_evolve_job(&state, id, input, &principal.subject_id)
            .await?;
    Ok(Json(response))
}
