use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::IntoResponse,
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use uuid::Uuid;

use crate::execution::{
    publish_execution_completion_tail, publish_execution_failure_tail,
    recover_expired_execution_with_durable_outcome,
};
use crate::{
    AppError, AppState, CreateRemoteComputerJobAssignment, ExecutionJobStatus, Permission,
    RemoteComputerJobAssignment, Role, SessionLoopJob, StoreBackend, WorkerLoadValidationRun,
    WorkerReadinessReport, authorize_collection_request, authorize_execution_job_run,
    authorize_request, authorize_session_loop_job_run, build_worker_readiness,
    cleanup_remote_computer_lease_runtime, deterministic_record_id,
    enforce_worker_environment_binding, enforce_worker_pool_binding,
    ensure_http_execution_process_role, ensure_worker_process_role, environment_worker_pool,
    execute_worker_load_validation, header_value, new_audit_log, principal_from_request,
    record_remote_computer_job_assignment_event,
    record_remote_computer_job_assignment_event_for_execution_claim,
    replay_remote_computer_lease_runtime_cleanup_evidence, run_execution_job_with_lease_renewal,
    run_session_loop_with_lease_renewal, session_accepts_worker_execution,
    visible_session_ids_for_principal, worker_environment_scope_required,
    worker_scope_headers_present,
};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/execution-jobs", get(list_execution_jobs))
        .route(
            "/api/execution-jobs/claim-next",
            post(claim_next_execution_job_route),
        )
        .route("/api/queue/notify-wait", get(queue_notify_wait))
        .route("/api/session-loop-jobs", get(list_session_loop_jobs))
        .route(
            "/api/session-loop-jobs/claim-next",
            post(claim_next_session_loop_job_route),
        )
        .route(
            "/api/session-loop-jobs/{id}/run",
            post(run_session_loop_job_route),
        )
        .route(
            "/api/execution-jobs/{id}/cancel",
            post(cancel_execution_job_route),
        )
        .route(
            "/api/execution-jobs/{id}/remote-computer-lease",
            post(assign_execution_job_remote_computer_lease),
        )
        .route(
            "/api/execution-jobs/worker-readiness",
            get(get_worker_readiness),
        )
        .route(
            "/api/execution-jobs/worker-load-validation/run",
            post(run_worker_load_validation),
        )
        .route(
            "/api/execution-jobs/{id}/run",
            post(run_execution_job_route),
        )
}

fn trusted_worker_principal(
    state: &AppState,
    principal: &crate::Principal,
) -> Result<(), AppError> {
    ensure_worker_process_role(state)?;
    if principal.roles.contains(&Role::Worker) {
        Ok(())
    } else {
        Err(AppError::forbidden(
            "worker daemon requires a worker principal",
        ))
    }
}

fn trusted_worker_id(headers: &HeaderMap) -> Result<String, AppError> {
    let worker_id = headers
        .get("x-mdn-agents-worker-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            AppError::bad_request("x-mdn-agents-worker-id header is required for job execution")
        })?;
    if worker_id == "api" || worker_id == "session-loop-worker" {
        return Err(AppError::bad_request(
            "x-mdn-agents-worker-id must identify a concrete worker",
        ));
    }
    Ok(worker_id.to_string())
}

pub(crate) async fn worker_list_execution_jobs(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Vec<crate::execution_queue::ExecutionJob>, AppError> {
    let principal =
        authorize_collection_request(state, headers, Permission::SessionsRead, "execution_jobs")
            .await?;
    trusted_worker_principal(state, &principal)?;
    let has_worker_scope = worker_scope_headers_present(headers)?;
    let worker_environment_id = worker_environment_id_from_headers(headers)?;
    let worker_pool = worker_pool_from_headers(headers);
    let worker_pool_environment_ids =
        worker_pool_environment_ids(state, worker_pool.as_deref()).await?;
    let visible_session_ids = visible_session_ids_for_principal(state, &principal).await?;
    Ok(state
        .execution_queue
        .list()
        .await?
        .into_iter()
        .filter(|job| visible_session_ids.contains(&job.session_id))
        .filter(|job| {
            has_worker_scope || !worker_environment_scope_required() || job.environment_id.is_none()
        })
        .filter(|job| {
            worker_environment_id
                .is_none_or(|environment_id| job.environment_id == Some(environment_id))
        })
        .filter(|job| {
            worker_pool.as_ref().is_none_or(|_| {
                job.environment_id.is_some_and(|environment_id| {
                    worker_pool_environment_ids.contains(&environment_id)
                })
            })
        })
        .collect())
}

pub(crate) async fn worker_list_session_loop_jobs(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Vec<SessionLoopJob>, AppError> {
    let principal = authorize_collection_request(
        state,
        headers,
        Permission::SessionsRead,
        "session_loop_jobs",
    )
    .await?;
    trusted_worker_principal(state, &principal)?;
    let has_worker_scope = worker_scope_headers_present(headers)?;
    let worker_environment_id = worker_environment_id_from_headers(headers)?;
    let worker_pool = worker_pool_from_headers(headers);
    let worker_pool_environment_ids =
        worker_pool_environment_ids(state, worker_pool.as_deref()).await?;
    let visible_session_ids = visible_session_ids_for_principal(state, &principal).await?;

    let environment_filter = if let Some(env_id) = worker_environment_id {
        if worker_pool.is_some() && !worker_pool_environment_ids.contains(&env_id) {
            crate::store_session_loop_jobs::WorkerEnvironmentFilter::Pool(Vec::new())
        } else {
            crate::store_session_loop_jobs::WorkerEnvironmentFilter::Exact(env_id)
        }
    } else if worker_pool.is_some() {
        crate::store_session_loop_jobs::WorkerEnvironmentFilter::Pool(
            worker_pool_environment_ids.into_iter().collect(),
        )
    } else if !has_worker_scope && worker_environment_scope_required() {
        crate::store_session_loop_jobs::WorkerEnvironmentFilter::UnscopedOnly
    } else {
        crate::store_session_loop_jobs::WorkerEnvironmentFilter::Any
    };

    let scope = crate::store_session_loop_jobs::WorkerSessionLoopJobScope {
        visible_session_ids,
        environment_filter,
    };
    let _ = state.expire_exhausted_session_loop_jobs().await?;
    state
        .list_active_session_loop_jobs_scoped(
            &scope,
            crate::store_session_loop_jobs::DEFAULT_ACTIVE_SESSION_LOOP_JOBS_LIMIT,
        )
        .await
}

pub(crate) async fn worker_run_session_loop_job(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
) -> Result<SessionLoopJob, AppError> {
    let principal = principal_from_request(state, headers).await?;
    trusted_worker_principal(state, &principal)?;
    authorize_session_loop_job_run(state, headers, id).await?;
    let worker_id = trusted_worker_id(headers)?;
    run_session_loop_job_as_worker(state, id, headers, &worker_id).await
}

pub(crate) async fn worker_run_execution_job(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
) -> Result<crate::execution_queue::ExecutionJob, AppError> {
    let principal = principal_from_request(state, headers).await?;
    trusted_worker_principal(state, &principal)?;
    authorize_execution_job_run(state, headers, id).await?;
    let worker_id = trusted_worker_id(headers)?;
    run_execution_job_as_worker(state, id, headers, &worker_id).await
}

async fn run_session_loop_job_as_worker(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
    worker_id: &str,
) -> Result<SessionLoopJob, AppError> {
    let job = state.get_session_loop_job(id).await?;
    enforce_worker_environment_binding(state, headers, job.session_id, job.environment_id).await?;
    enforce_worker_pool_binding(state, headers, job.session_id, job.environment_id).await?;
    // A delegated claim is never a model turn. In particular, an open
    // approval blocks a model claim but must not block parking its step.
    if job.reason == crate::worker_scheduler::DELEGATED_JOB_REASON {
        return Box::pin(crate::recover_lost_delegated_worker(state, &job)).await;
    }
    let runner_token = Uuid::new_v4();
    let running = if job.status == crate::SessionLoopJobStatus::Running
        && job
            .lease_expires_at
            .is_some_and(|expires_at| expires_at > chrono::Utc::now())
    {
        if job.worker_id.as_deref() == Some(worker_id) {
            // Claim-aware exclusive single-runner ownership: atomically acquire
            // active_runner_token (WHERE active_runner_token IS NULL) so two
            // overlapping HTTP /run calls from the same worker cannot execute the
            // same live attempt concurrently (the second call gets 409 Conflict).
            state
                .acquire_claimed_session_loop_job_runner(
                    job.id,
                    worker_id,
                    job.attempt_count,
                    runner_token,
                    crate::worker_execution_runtime::WORKER_JOB_LEASE_SECONDS,
                )
                .await?
        } else {
            return Err(AppError::conflict(
                "session loop job is currently claimed by another worker",
            ));
        }
    } else {
        state
            .start_session_loop_job_with_runner_token(id, worker_id, runner_token)
            .await?
    };
    let run_outcome = Box::pin(execute_running_session_loop_job(state, &running, worker_id)).await;
    if run_outcome.is_err() {
        let _ = state
            .release_claimed_session_loop_job_runner(running.id, runner_token)
            .await;
    }
    run_outcome
}

async fn execute_running_session_loop_job(
    state: &AppState,
    running: &SessionLoopJob,
    worker_id: &str,
) -> Result<SessionLoopJob, AppError> {
    if !session_accepts_worker_execution(state, running.session_id).await? {
        let outcome = crate::resume_recorded_workflow_completion(state, running)
            .await?
            .ok_or_else(|| {
                AppError::bad_request("session is terminal and cannot run session loop work")
            });
        let settled =
            crate::settle_session_loop_attempt(state, running, worker_id, &outcome, None).await?;
        state
            .append_event(
                "worker",
                Some(settled.job.id),
                settled.job.session_id,
                "session.loop.skipped",
                json!({"session_loop_job_id": settled.job.id, "status": settled.job.status, "reason": "session is terminal"}),
            )
            .await?;
        return Ok(settled.job);
    }
    state
        .append_event(
            "worker",
            Some(running.id),
            running.session_id,
            "session.loop.started",
            json!({"session_loop_job_id": running.id, "environment_id": running.environment_id,
            "worker_id": worker_id, "attempt_count": running.attempt_count}),
        )
        .await?;
    let result = run_session_loop_with_lease_renewal(state, running, worker_id, None).await;
    let settled =
        crate::settle_session_loop_attempt(state, running, worker_id, &result, None).await?;
    result?;
    Ok(settled.job)
}

async fn run_execution_job_as_worker(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
    worker_id: &str,
) -> Result<crate::execution_queue::ExecutionJob, AppError> {
    let job = state.execution_queue.get(id).await?;
    enforce_worker_environment_binding(state, headers, job.session_id, job.environment_id).await?;
    enforce_worker_pool_binding(state, headers, job.session_id, job.environment_id).await?;
    if job.status == ExecutionJobStatus::Completed
        && job.finalization_details["stage"] == "completion_pending"
    {
        publish_execution_completion_tail(state, &job).await?;
        return state.execution_queue.get(id).await;
    }
    if job.status == ExecutionJobStatus::Failed
        && job.finalization_details["stage"] == "failure_pending"
    {
        publish_execution_failure_tail(state, &job).await?;
        return state.execution_queue.get(id).await;
    }
    if job.status == ExecutionJobStatus::CancelRequested {
        let owned = job.worker_id.as_deref() == Some(worker_id)
            && job
                .lease_expires_at
                .is_some_and(|lease_expires_at| lease_expires_at > chrono::Utc::now());
        let claimed = if owned {
            job
        } else {
            state
                .execution_queue
                .claim_cancellation(id, worker_id)
                .await?
        };
        let settled = finalize_execution_cancellation(state, &claimed).await?;
        return Box::pin(crate::execution::settle_ended_session_job(state, settled)).await;
    }
    if job.status == ExecutionJobStatus::Executing {
        if job
            .lease_expires_at
            .is_some_and(|expires_at| expires_at > chrono::Utc::now())
        {
            return Err(AppError::conflict(
                "execution job is already actively executing",
            ));
        }
        return recover_expired_execution_with_durable_outcome(state, &job, worker_id).await;
    }
    if job.status == ExecutionJobStatus::Finalizing
        && job
            .lease_expires_at
            .is_some_and(|expires_at| expires_at > chrono::Utc::now())
    {
        return Err(AppError::conflict(
            "execution job is already actively finalizing",
        ));
    }
    let finished = if job.status == ExecutionJobStatus::Running
        && job
            .lease_expires_at
            .is_some_and(|expires_at| expires_at > chrono::Utc::now())
    {
        if job.worker_id.as_deref() == Some(worker_id) {
            // Claim-aware exclusive single-runner ownership: atomically acquire
            // active_runner_token (WHERE active_runner_token IS NULL) so overlapping
            // HTTP /run calls from the same worker return 409 Conflict.
            let runner_token = Uuid::new_v4();
            let acquired = state
                .execution_queue
                .acquire_claimed_runner(
                    job.id,
                    worker_id,
                    job.claim_generation,
                    runner_token,
                    crate::worker_execution_runtime::WORKER_JOB_LEASE_SECONDS,
                )
                .await?;
            let result = Box::pin(
                crate::worker_execution_runtime::run_claimed_execution_job_with_lease_renewal(
                    state, acquired, worker_id,
                ),
            )
            .await;
            if result.is_err() {
                let _ = state
                    .execution_queue
                    .release_claimed_runner(job.id, runner_token)
                    .await;
            }
            result?
        } else {
            return Err(AppError::conflict(
                "execution job is currently claimed by another worker",
            ));
        }
    } else if job.status == ExecutionJobStatus::Finalizing
        || (job.status == ExecutionJobStatus::Running && job.attempt_count >= job.max_attempts)
    {
        Box::pin(run_execution_job_with_lease_renewal(state, id, worker_id)).await?
    } else {
        let runner_token = Uuid::new_v4();
        let started = state
            .execution_queue
            .start_with_runner_token(id, worker_id, runner_token)
            .await?;
        let result = Box::pin(
            crate::worker_execution_runtime::run_claimed_execution_job_with_lease_renewal(
                state, started, worker_id,
            ),
        )
        .await;
        if result.is_err() {
            let _ = state
                .execution_queue
                .release_claimed_runner(id, runner_token)
                .await;
        }
        result?
    };
    if finished.status == ExecutionJobStatus::CancelRequested {
        let settled = finalize_execution_cancellation(state, &finished).await?;
        return Box::pin(crate::execution::settle_ended_session_job(state, settled)).await;
    }
    Ok(finished)
}

pub(crate) async fn worker_recover_execution_cancellation(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
) -> Result<crate::execution_queue::ExecutionJob, AppError> {
    let principal = principal_from_request(state, headers).await?;
    trusted_worker_principal(state, &principal)?;
    authorize_execution_job_run(state, headers, id).await?;
    let worker_id = trusted_worker_id(headers)?;
    let job = state.execution_queue.get(id).await?;
    enforce_worker_environment_binding(state, headers, job.session_id, job.environment_id).await?;
    enforce_worker_pool_binding(state, headers, job.session_id, job.environment_id).await?;
    if job.status != ExecutionJobStatus::CancelRequested {
        return Err(AppError::not_found("execution job not found"));
    }
    let claimed = state
        .execution_queue
        .claim_cancellation(job.id, &worker_id)
        .await?;
    let settled = finalize_execution_cancellation(state, &claimed).await?;
    Box::pin(crate::execution::settle_ended_session_job(state, settled)).await
}

pub(crate) async fn worker_record_execution_outcome_unknown(
    state: &AppState,
    id: Uuid,
    headers: &HeaderMap,
) -> Result<crate::execution_queue::ExecutionJob, AppError> {
    let principal = principal_from_request(state, headers).await?;
    trusted_worker_principal(state, &principal)?;
    authorize_execution_job_run(state, headers, id).await?;
    let worker_id = trusted_worker_id(headers)?;
    let job = state.execution_queue.get(id).await?;
    enforce_worker_environment_binding(state, headers, job.session_id, job.environment_id).await?;
    enforce_worker_pool_binding(state, headers, job.session_id, job.environment_id).await?;
    let now = chrono::Utc::now();
    if job.status != ExecutionJobStatus::Executing
        || job
            .lease_expires_at
            .is_some_and(|lease_expires_at| lease_expires_at > now)
    {
        return Err(AppError::not_found("execution job not found"));
    }
    recover_expired_execution_with_durable_outcome(state, &job, &worker_id).await
}

pub(crate) async fn finalize_execution_cancellation(
    state: &AppState,
    job: &crate::execution_queue::ExecutionJob,
) -> Result<crate::execution_queue::ExecutionJob, AppError> {
    let job = state
        .execution_queue
        .begin_cancellation_cleanup(
            job.id,
            job.worker_id.as_deref().unwrap_or(""),
            job.claim_generation,
        )
        .await?;
    record_execution_cancel_requested(state, &job).await?;
    propagate_remote_computer_execution_cancel(state, &job).await?;
    ensure_execution_cancellation_claim(state, &job).await?;
    let event_type = "execution.canceled";
    let event_id = deterministic_record_id(job.id, "execution-cancellation-event", &[event_type]);
    let details = json!({
        "execution_job_id": job.id,
        "approval_id": job.approval_id,
        "tool_call_id": job.tool_call_id,
        "tool": job.tool_name,
        "attempt_count": job.attempt_count,
        "cancellation_confirmed": true,
        "reason": "remote cleanup completed before cancellation terminal state",
    });
    state
        .append_event_once_for_execution_claim(
            &job,
            ExecutionJobStatus::CancelRequested,
            event_id,
            "worker",
            Some(job.id),
            job.session_id,
            event_type,
            details.clone(),
        )
        .await?;
    let mut audit = new_audit_log(
        Some(job.session_id),
        "worker",
        Some(job.id),
        event_type,
        "execution_job",
        Some(job.id),
        details,
    );
    audit.id = deterministic_record_id(event_id, "audit", &[event_type]);
    state
        .append_audit_log_for_execution_claim(&job, ExecutionJobStatus::CancelRequested, audit)
        .await?;
    ensure_execution_cancellation_claim(state, &job).await?;
    state
        .execution_queue
        .acknowledge_canceled(
            job.id,
            job.worker_id.as_deref().unwrap_or(""),
            job.claim_generation,
        )
        .await
}

async fn ensure_execution_cancellation_claim(
    state: &AppState,
    job: &crate::execution_queue::ExecutionJob,
) -> Result<(), AppError> {
    let current = state.execution_queue.get(job.id).await?;
    if current.status == ExecutionJobStatus::CancelRequested
        && current.worker_id == job.worker_id
        && current.claim_generation == job.claim_generation
        && current
            .lease_expires_at
            .is_some_and(|lease_expires_at| lease_expires_at > chrono::Utc::now())
    {
        Ok(())
    } else {
        Err(AppError::not_found(
            "execution cancellation claim is no longer owned",
        ))
    }
}

async fn resolve_worker_fair_share_scope(
    state: &AppState,
    principal: &crate::Principal,
    headers: &HeaderMap,
) -> Result<crate::worker_fairshare::WorkerFairShareScope, AppError> {
    let has_worker_scope = worker_scope_headers_present(headers)?;
    if principal.roles.contains(&Role::Worker)
        && worker_environment_scope_required()
        && !has_worker_scope
    {
        return Err(AppError::bad_request(
            "worker polling requires x-mdn-agents-environment-id or x-mdn-agents-worker-pool",
        ));
    }
    let worker_environment_id = worker_environment_id_from_headers(headers)?;
    let worker_pool = worker_pool_from_headers(headers);
    let worker_pool_environment_ids =
        worker_pool_environment_ids(state, worker_pool.as_deref()).await?;
    let visible_session_ids = state
        .list_sessions_open_to(principal, Permission::ExecutionJobsRun)
        .await?
        .into_iter()
        .map(|session| session.id)
        .collect();

    let environment_filter = if let Some(env_id) = worker_environment_id {
        if worker_pool.is_some() && !worker_pool_environment_ids.contains(&env_id) {
            crate::store_session_loop_jobs::WorkerEnvironmentFilter::Pool(Vec::new())
        } else {
            crate::store_session_loop_jobs::WorkerEnvironmentFilter::Exact(env_id)
        }
    } else if worker_pool.is_some() {
        crate::store_session_loop_jobs::WorkerEnvironmentFilter::Pool(
            worker_pool_environment_ids.into_iter().collect(),
        )
    } else if !has_worker_scope && worker_environment_scope_required() {
        crate::store_session_loop_jobs::WorkerEnvironmentFilter::UnscopedOnly
    } else {
        crate::store_session_loop_jobs::WorkerEnvironmentFilter::Any
    };

    Ok(crate::worker_fairshare::WorkerFairShareScope {
        visible_session_ids,
        environment_filter,
    })
}

async fn claim_next_execution_job_route(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppError> {
    ensure_http_execution_process_role(&state)?;
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::ExecutionJobsRun,
        "execution_jobs",
    )
    .await?;
    if !principal.roles.contains(&Role::Worker) && !principal.roles.contains(&Role::Admin) {
        return Err(AppError::forbidden(
            "worker or admin role is required to claim execution jobs",
        ));
    }
    let worker_id = trusted_worker_id(&headers)?;
    let scope = resolve_worker_fair_share_scope(&state, &principal, &headers).await?;
    let StoreBackend::Postgres(pool) = &state.store else {
        return Ok(Json(json!({"claimed": false, "job": Value::Null})));
    };
    let config = crate::worker_fairshare::WorkerBulkheadConfig::from_env();
    let claimed = crate::worker_fairshare::claim_next_execution_job_fair_share_scoped(
        pool,
        &worker_id,
        &[state.current_tenant_id()],
        config,
        Some(&scope),
    )
    .await?;
    Ok(Json(match claimed {
        Some((tenant_id, job)) => json!({"claimed": true, "tenant_id": tenant_id, "job": job}),
        None => json!({"claimed": false, "job": Value::Null}),
    }))
}

async fn claim_next_session_loop_job_route(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppError> {
    ensure_http_execution_process_role(&state)?;
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::ExecutionJobsRun,
        "session_loop_jobs",
    )
    .await?;
    if !principal.roles.contains(&Role::Worker) && !principal.roles.contains(&Role::Admin) {
        return Err(AppError::forbidden(
            "worker or admin role is required to claim session loop jobs",
        ));
    }
    let worker_id = trusted_worker_id(&headers)?;
    let scope = resolve_worker_fair_share_scope(&state, &principal, &headers).await?;
    let StoreBackend::Postgres(pool) = &state.store else {
        return Ok(Json(json!({"claimed": false, "job": Value::Null})));
    };
    let config = crate::worker_fairshare::WorkerBulkheadConfig::from_env();
    let claimed = crate::worker_fairshare::claim_next_session_loop_job_fair_share_scoped(
        pool,
        &worker_id,
        &[state.current_tenant_id()],
        config,
        Some(&scope),
    )
    .await?;
    Ok(Json(match claimed {
        Some((tenant_id, job)) => json!({"claimed": true, "tenant_id": tenant_id, "job": job}),
        None => json!({"claimed": false, "job": Value::Null}),
    }))
}

async fn list_execution_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<crate::execution_queue::ExecutionJob>>, AppError> {
    let principal =
        authorize_collection_request(&state, &headers, Permission::SessionsRead, "execution_jobs")
            .await?;
    if principal.roles.contains(&Role::Worker)
        && worker_environment_scope_required()
        && !worker_scope_headers_present(&headers)?
    {
        return Err(AppError::bad_request(
            "worker polling requires x-mdn-agents-environment-id or x-mdn-agents-worker-pool",
        ));
    }
    let worker_environment_id = worker_environment_id_from_headers(&headers)?;
    let worker_pool = worker_pool_from_headers(&headers);
    let worker_pool_environment_ids =
        worker_pool_environment_ids(&state, worker_pool.as_deref()).await?;
    let visible_sessions = state.list_sessions_visible_to(&principal).await?;
    let visible_session_ids: HashSet<_> =
        visible_sessions.iter().map(|session| session.id).collect();
    Ok(Json(
        state
            .execution_queue
            .list()
            .await?
            .into_iter()
            .filter(|job| visible_session_ids.contains(&job.session_id))
            .filter(|job| {
                worker_environment_id
                    .is_none_or(|environment_id| job.environment_id == Some(environment_id))
            })
            .filter(|job| {
                worker_pool.as_ref().is_none_or(|_| {
                    job.environment_id.is_some_and(|environment_id| {
                        worker_pool_environment_ids.contains(&environment_id)
                    })
                })
            })
            .collect(),
    ))
}

async fn queue_notify_wait(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    if let Err(e) = authorize_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "queue_notify_wait",
        None,
    )
    .await
    {
        return e.into_response();
    }

    let timeout_ms = params
        .get("timeout_ms")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(5_000)
        .min(29_000);

    let Some(channel) = state.execution_queue.notify_channel() else {
        tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
        return axum::http::StatusCode::NO_CONTENT.into_response();
    };

    let StoreBackend::Postgres(pool) = &state.store else {
        tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
        return axum::http::StatusCode::NO_CONTENT.into_response();
    };

    let notified = crate::store_session_loop_jobs::wait_for_postgres_work_notification(
        pool,
        state.current_tenant_id(),
        Some(&channel),
        Duration::from_millis(timeout_ms),
    )
    .await;
    if notified {
        axum::http::StatusCode::OK.into_response()
    } else {
        axum::http::StatusCode::NO_CONTENT.into_response()
    }
}

async fn list_session_loop_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<SessionLoopJob>>, AppError> {
    let principal = authorize_collection_request(
        &state,
        &headers,
        Permission::SessionsRead,
        "session_loop_jobs",
    )
    .await?;
    if principal.roles.contains(&Role::Worker)
        && worker_environment_scope_required()
        && !worker_scope_headers_present(&headers)?
    {
        return Err(AppError::bad_request(
            "worker polling requires x-mdn-agents-environment-id or x-mdn-agents-worker-pool",
        ));
    }
    let worker_environment_id = worker_environment_id_from_headers(&headers)?;
    let worker_pool = worker_pool_from_headers(&headers);
    let worker_pool_environment_ids =
        worker_pool_environment_ids(&state, worker_pool.as_deref()).await?;
    let visible_session_ids = visible_session_ids_for_principal(&state, &principal).await?;
    if principal.roles.contains(&Role::Worker) {
        let _ = state.expire_exhausted_session_loop_jobs().await?;
    }
    Ok(Json(
        state
            .list_session_loop_jobs()
            .await?
            .into_iter()
            .filter(|job| visible_session_ids.contains(&job.session_id))
            .filter(|job| {
                worker_environment_id
                    .is_none_or(|environment_id| job.environment_id == Some(environment_id))
            })
            .filter(|job| {
                worker_pool.as_ref().is_none_or(|_| {
                    job.environment_id.is_some_and(|environment_id| {
                        worker_pool_environment_ids.contains(&environment_id)
                    })
                })
            })
            .collect(),
    ))
}

async fn run_session_loop_job_route(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<SessionLoopJob>, AppError> {
    ensure_http_execution_process_role(&state)?;
    authorize_session_loop_job_run(&state, &headers, id).await?;
    let worker_id = headers
        .get("x-mdn-agents-worker-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("session-loop-worker")
        .to_string();
    Ok(Json(
        run_session_loop_job_as_worker(&state, id, &headers, &worker_id).await?,
    ))
}

async fn cancel_execution_job_route(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<crate::execution_queue::ExecutionJob>, AppError> {
    let job = state.execution_queue.get(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(job.session_id),
    )
    .await?;
    if matches!(
        job.status,
        ExecutionJobStatus::Executing
            | ExecutionJobStatus::Finalizing
            | ExecutionJobStatus::Completed
            | ExecutionJobStatus::Failed
            | ExecutionJobStatus::OutcomeUnknown
            | ExecutionJobStatus::Canceled
    ) {
        return Ok(Json(job));
    }
    let cancel_requested = state.execution_queue.cancel(id).await?;
    if cancel_requested.status != ExecutionJobStatus::CancelRequested {
        return Ok(Json(cancel_requested));
    }
    if job.status == ExecutionJobStatus::Running {
        record_execution_cancel_requested(&state, &cancel_requested).await?;
        return Ok(Json(cancel_requested));
    }
    Ok(Json(
        finish_queued_cancellation(&state, cancel_requested.id).await?,
    ))
}

pub(crate) async fn cancel_queued_session_jobs(
    state: &AppState,
    session_id: Uuid,
) -> Result<(), AppError> {
    for job in state.execution_queue.list_for_session(session_id).await? {
        // A worker can claim the job between the list and the write. Recovery
        // can only claim a cancellation that has no live worker.
        let current = if job.status == ExecutionJobStatus::Queued {
            state.execution_queue.cancel_if_queued(job.id).await?
        } else {
            job
        };
        if current.status == ExecutionJobStatus::CancelRequested {
            finish_queued_cancellation(state, current.id).await?;
        }
    }
    Ok(())
}

async fn finish_queued_cancellation(
    state: &AppState,
    id: Uuid,
) -> Result<crate::execution_queue::ExecutionJob, AppError> {
    let claimed = match state
        .execution_queue
        .claim_cancellation(id, "api-cancel")
        .await
    {
        Ok(claimed) => claimed,
        Err(_) => return state.execution_queue.get(id).await,
    };
    finalize_execution_cancellation(state, &claimed).await
}

async fn record_execution_cancel_requested(
    state: &AppState,
    job: &crate::execution_queue::ExecutionJob,
) -> Result<(), AppError> {
    let event_type = "execution.cancel_requested";
    let event_id = deterministic_record_id(job.id, "execution-cancellation-event", &[event_type]);
    let details = json!({
        "execution_job_id": job.id,
        "approval_id": job.approval_id,
        "tool_call_id": job.tool_call_id,
        "tool": job.tool_name,
        "attempt_count": job.attempt_count,
        "reason": "authorized cancellation awaiting worker cleanup",
    });
    state
        .append_event_once_for_execution_claim(
            job,
            ExecutionJobStatus::CancelRequested,
            event_id,
            "worker",
            Some(job.id),
            job.session_id,
            event_type,
            details.clone(),
        )
        .await?;
    let mut audit = new_audit_log(
        Some(job.session_id),
        "worker",
        Some(job.id),
        event_type,
        "execution_job",
        Some(job.id),
        details,
    );
    audit.id = deterministic_record_id(event_id, "audit", &[event_type]);
    state
        .append_audit_log_for_execution_claim(job, ExecutionJobStatus::CancelRequested, audit)
        .await
        .map(|_| ())
}

async fn assign_execution_job_remote_computer_lease(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(mut input): Json<CreateRemoteComputerJobAssignment>,
) -> Result<Json<RemoteComputerJobAssignment>, AppError> {
    let job = state.execution_queue.get(id).await?;
    authorize_request(
        &state,
        &headers,
        Permission::SessionsRun,
        "session",
        Some(job.session_id),
    )
    .await?;
    if job.status != ExecutionJobStatus::Queued && job.status != ExecutionJobStatus::Running {
        return Err(AppError::bad_request(
            "only queued or running execution jobs can be assigned to remote computer leases",
        ));
    }
    let attempt_count = if job.status == ExecutionJobStatus::Queued {
        job.attempt_count + 1
    } else {
        job.attempt_count
    };
    let claim_generation = if job.status == ExecutionJobStatus::Queued {
        job.claim_generation + 1
    } else {
        job.claim_generation
    };
    let mut metadata = input.metadata.take().unwrap_or_else(|| json!({}));
    let Some(metadata) = metadata.as_object_mut() else {
        return Err(AppError::bad_request(
            "remote computer assignment metadata must be an object",
        ));
    };
    metadata.insert("execution_attempt_count".to_string(), json!(attempt_count));
    metadata.insert(
        "execution_claim_generation".to_string(),
        json!(claim_generation),
    );
    input.metadata = Some(Value::Object(metadata.clone()));
    let assignment = state
        .create_remote_computer_job_assignment(id, job.session_id, input)
        .await?;
    record_remote_computer_job_assignment_event(
        &state,
        &assignment,
        &job,
        "remote_computer.execution_handoff_planned",
    )
    .await?;
    Ok(Json(assignment))
}

async fn get_worker_readiness(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<WorkerReadinessReport>, AppError> {
    authorize_request(&state, &headers, Permission::Admin, "execution_jobs", None).await?;
    Ok(Json(build_worker_readiness(&state).await?))
}

async fn run_worker_load_validation(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<WorkerLoadValidationRun>, AppError> {
    authorize_request(
        &state,
        &headers,
        Permission::Admin,
        "worker_load_validation",
        None,
    )
    .await?;
    Ok(Json(execute_worker_load_validation(&state).await?))
}

async fn run_execution_job_route(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<crate::execution_queue::ExecutionJob>, AppError> {
    ensure_http_execution_process_role(&state)?;
    authorize_execution_job_run(&state, &headers, id).await?;
    let worker_id = headers
        .get("x-mdn-agents-worker-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("api")
        .to_string();
    let completed = run_execution_job_as_worker(&state, id, &headers, &worker_id).await?;
    Ok(Json(completed))
}

fn worker_environment_id_from_headers(headers: &HeaderMap) -> Result<Option<Uuid>, AppError> {
    let Some(value) = header_value(headers, "x-mdn-agents-environment-id")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    Uuid::parse_str(value)
        .map(Some)
        .map_err(|_| AppError::bad_request("x-mdn-agents-environment-id must be a UUID"))
}

fn worker_pool_from_headers(headers: &HeaderMap) -> Option<String> {
    header_value(headers, "x-mdn-agents-worker-pool")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

async fn worker_pool_environment_ids(
    state: &AppState,
    worker_pool: Option<&str>,
) -> Result<HashSet<Uuid>, AppError> {
    let Some(worker_pool) = worker_pool.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(HashSet::new());
    };
    Ok(state
        .list_environments()
        .await?
        .into_iter()
        .filter(|environment| environment.archived_at.is_none())
        .filter(|environment| {
            environment_worker_pool(&environment.worker_queue_binding).as_deref()
                == Some(worker_pool)
        })
        .map(|environment| environment.id)
        .collect())
}

pub(crate) async fn propagate_remote_computer_execution_cancel(
    state: &AppState,
    job: &crate::execution_queue::ExecutionJob,
) -> Result<Value, AppError> {
    let attempt_count = job.attempt_count.max(1);
    let assignments = state.list_remote_computer_job_assignments().await?;
    let assignment = assignments.iter().find(|assignment| {
        assignment.execution_job_id == job.id
            && assignment.metadata["execution_attempt_count"].as_i64()
                == Some(i64::from(attempt_count))
            && matches!(assignment.status.as_str(), "assigned" | "canceled")
    });
    let Some(assignment) = assignment else {
        if assignments.iter().any(|assignment| {
            assignment.execution_job_id == job.id && assignment.status == "assigned"
        }) {
            return Err(AppError::internal(
                "active Remote Computer assignment does not match the canceled execution attempt",
            ));
        }
        return Ok(json!({"assigned": false, "pod_delete_attempted": false}));
    };
    let lease = state
        .list_remote_computer_leases()
        .await?
        .into_iter()
        .find(|lease| lease.id == assignment.lease_id)
        .ok_or_else(|| AppError::not_found("Remote computer lease not found"))?;
    if assignment.status == "canceled" {
        replay_remote_computer_lease_runtime_cleanup_evidence(
            state,
            &lease,
            None,
            "execution_job_cancel",
        )
        .await?;
        record_remote_computer_job_assignment_event_for_execution_claim(
            state,
            assignment,
            job,
            "remote_computer.execution_handoff_canceled",
            ExecutionJobStatus::CancelRequested,
        )
        .await?;
        return Ok(json!({
            "assigned": false,
            "assignment_id": assignment.id,
            "remote_computer_id": assignment.remote_computer_id,
            "lease_id": assignment.lease_id,
            "cancellation_evidence_replayed": true,
        }));
    }
    let cleanup_operation_id = deterministic_record_id(
        job.id,
        "execution-cancellation-cleanup",
        &[attempt_count.to_string().as_str()],
    );
    state
        .finalize_remote_computer_job_assignment_for_attempt(
            assignment.id,
            job.id,
            attempt_count,
            job.claim_generation,
            job.worker_id.as_deref().unwrap_or(""),
            ExecutionJobStatus::CancelRequested,
            "assigned",
            json!({
                "execution_cancellation_cleanup": {
                    "operation_id": cleanup_operation_id,
                    "status": "started"
                }
            }),
        )
        .await?;
    let cleanup = cleanup_remote_computer_lease_runtime(
        state,
        &lease,
        None,
        "execution_job_cancel",
        "canceled",
    )
    .await?;
    ensure_execution_cancellation_claim(state, job).await?;
    let updated = state
        .finalize_remote_computer_job_assignment_for_attempt(
            assignment.id,
            job.id,
            attempt_count,
            job.claim_generation,
            job.worker_id.as_deref().unwrap_or(""),
            ExecutionJobStatus::CancelRequested,
            "canceled",
            json!({
                "execution_cancellation_confirmed": true,
                "execution_cancellation_cleanup": {
                    "operation_id": cleanup_operation_id,
                    "status": "completed",
                    "result": cleanup.clone()
                }
            }),
        )
        .await?;
    record_remote_computer_job_assignment_event_for_execution_claim(
        state,
        &updated,
        job,
        "remote_computer.execution_handoff_canceled",
        ExecutionJobStatus::CancelRequested,
    )
    .await?;
    Ok(json!({
        "assigned": true,
        "assignment_id": updated.id,
        "remote_computer_id": updated.remote_computer_id,
        "lease_id": updated.lease_id,
        "runtime_cleanup": cleanup,
    }))
}
