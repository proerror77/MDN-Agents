use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use axum::http::{HeaderMap, HeaderValue};
use chrono::Utc;
use uuid::Uuid;

use crate::{
    AppState, RunWorkflowStepRun, StoreBackend,
    handlers::{execution_jobs, workflows},
};

use crate::worker_scheduler::{
    Work, WorkKind, WorkerBackend, concurrency_from_lookup, interleave_work, run_worker,
    work_attempt_result,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcessRole {
    Api,
    Worker,
}

impl ProcessRole {
    pub(crate) fn from_env() -> Result<Self> {
        Self::from_lookup(&|key| std::env::var(key).ok())
    }

    fn from_lookup<F>(lookup: &F) -> Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let value = lookup("MDN_AGENTS_PROCESS_ROLE")
            .unwrap_or_else(|| "api".to_string())
            .trim()
            .to_ascii_lowercase();
        match value.as_str() {
            "" | "api" => Ok(Self::Api),
            "worker" => Ok(Self::Worker),
            other => bail!("unsupported MDN_AGENTS_PROCESS_ROLE={other}; use api or worker"),
        }
    }

    pub(crate) fn seeds_demo_data(self) -> bool {
        self == Self::Api
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkerDaemonConfig {
    worker_id: String,
    worker_environment_id: Option<String>,
    worker_pool: Option<String>,
    worker_token: String,
    poll_interval: Duration,
    max_jobs: usize,
    concurrency: usize,
    run_once: bool,
    lease_seconds: i64,
}

impl WorkerDaemonConfig {
    fn from_env() -> Result<Self> {
        Self::from_lookup(&|key| std::env::var(key).ok())
    }

    fn from_lookup<F>(lookup: &F) -> Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let database_url = lookup("DATABASE_URL")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        if database_url.is_none() {
            bail!("MDN_AGENTS_PROCESS_ROLE=worker requires DATABASE_URL");
        }
        let worker_token = required_env(lookup, "MDN_AGENTS_WORKER_TOKEN")?;
        let worker_id = required_env(lookup, "WORKER_ID")?;
        if crate::execution::remote_computer_pod_execution_requested_from_lookup(lookup) {
            bail!(
                "MDN_AGENTS_PROCESS_ROLE=worker cannot own Kubernetes Remote Computer live execution; deploy a separate narrow Kubernetes bridge with scoped RBAC, and do not grant Kubernetes API credentials to the queue worker"
            );
        }
        let worker_environment_id = optional_env(lookup, "WORKER_ENVIRONMENT_ID");
        let worker_pool =
            optional_env(lookup, "WORKER_POOL").or_else(|| optional_env(lookup, "WORKER_QUEUE"));
        let poll_interval = lookup("POLL_INTERVAL_SECONDS")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .map(|seconds| Duration::from_millis((seconds * 1000.0) as u64))
            .unwrap_or_else(|| Duration::from_millis(2_000))
            .max(Duration::from_millis(100));
        let max_jobs = lookup("MAX_JOBS")
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        let run_once = lookup("RUN_ONCE").is_some_and(|value| value.trim() == "1");
        let lease_seconds = lookup("MDN_AGENTS_WORKER_LEASE_SECONDS")
            .map(|value| {
                value
                    .trim()
                    .parse::<i64>()
                    .context("MDN_AGENTS_WORKER_LEASE_SECONDS must be an integer")
            })
            .transpose()?
            .unwrap_or(600);
        if !(180..=86_400).contains(&lease_seconds) {
            bail!("MDN_AGENTS_WORKER_LEASE_SECONDS must be between 180 and 86400");
        }

        Ok(Self {
            worker_id,
            worker_environment_id,
            worker_pool,
            worker_token,
            poll_interval,
            max_jobs,
            concurrency: concurrency_from_lookup(lookup)?,
            run_once,
            lease_seconds,
        })
    }

    fn worker_headers(&self, tenant_id: Uuid) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {}", self.worker_token))
                .context("worker token is not a valid header value")?,
        );
        headers.insert(
            "x-mdn-agents-worker-id",
            HeaderValue::from_str(&self.worker_id)
                .context("worker id is not a valid header value")?,
        );
        headers.insert(
            "x-mdn-agents-tenant-id",
            HeaderValue::from_str(&tenant_id.to_string())
                .context("worker tenant id is not a valid header value")?,
        );
        if let Some(environment_id) = self.worker_environment_id.as_deref() {
            headers.insert(
                "x-mdn-agents-environment-id",
                HeaderValue::from_str(environment_id)
                    .context("worker environment id is not a valid header value")?,
            );
        }
        if let Some(worker_pool) = self.worker_pool.as_deref() {
            headers.insert(
                "x-mdn-agents-worker-pool",
                HeaderValue::from_str(worker_pool)
                    .context("worker pool is not a valid header value")?,
            );
        }
        Ok(headers)
    }
}

fn required_env<F>(lookup: &F, key: &str) -> Result<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .with_context(|| format!("{key} is required"))
}

fn optional_env<F>(lookup: &F, key: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(crate) async fn drain_worker_telemetry_on_exit(
    exporter: &dyn crate::observability::TelemetryExporter,
    otlp_enabled: bool,
    timeout: Duration,
) -> bool {
    if !otlp_enabled {
        return true;
    }
    let drained = exporter.flush_and_shutdown(timeout).await;
    if !drained {
        tracing::warn!(
            timeout_ms = timeout.as_millis() as u64,
            "OTLP telemetry drain timed out on worker exit; continuing shutdown"
        );
    }
    drained
}

pub(crate) async fn run_worker_daemon(state: AppState) -> Result<()> {
    let config = WorkerDaemonConfig::from_env()?;
    if !matches!(state.store, StoreBackend::Postgres(_)) {
        bail!("MDN_AGENTS_PROCESS_ROLE=worker requires Postgres-backed state");
    }
    let telemetry_exporter = state.telemetry_exporter.clone();
    let otlp_enabled = state.observability_config.is_enabled();
    let headers = config.worker_headers(state.configured_tenant_id())?;
    let worker = ManagedWorker::new(
        state,
        headers,
        config.worker_id.clone(),
        config.lease_seconds,
        config.run_once,
    );
    let run_result = run_worker(
        &worker,
        config.concurrency,
        config.poll_interval,
        config.max_jobs,
        config.run_once,
    )
    .await;
    let _ = drain_worker_telemetry_on_exit(
        telemetry_exporter.as_ref(),
        otlp_enabled,
        crate::observability::otlp_shutdown_drain_timeout(),
    )
    .await;
    let processed = run_result?;
    println!("mdn-agents worker processed {processed} job(s)");
    Ok(())
}

pub(crate) struct ManagedWorker {
    state: AppState,
    headers: HeaderMap,
    worker_id: String,
    lease_seconds: i64,
    run_once: bool,
    work_subscription:
        tokio::sync::Mutex<Option<crate::store_session_loop_jobs::WorkNotificationSubscription>>,
}

impl ManagedWorker {
    pub(crate) fn new(
        state: AppState,
        headers: HeaderMap,
        worker_id: String,
        lease_seconds: i64,
        run_once: bool,
    ) -> Self {
        Self {
            state,
            headers,
            worker_id,
            lease_seconds,
            run_once,
            work_subscription: tokio::sync::Mutex::new(None),
        }
    }

    async fn prepare_work_subscription_before_discovery(&self) {
        let mut guard = self.work_subscription.lock().await;
        if let Some(sub) = guard.as_mut() {
            sub.drain_pending();
            return;
        }
        let tenant_id = self.state.configured_tenant_id();
        if let Ok(sub) = crate::store_session_loop_jobs::subscribe_work_notifications_for_tenant(
            &self.state,
            tenant_id,
        )
        .await
        {
            *guard = Some(sub);
        }
    }

    async fn idle_postgres_queues(&self) -> Result<bool, crate::AppError> {
        let StoreBackend::Postgres(pool) = &self.state.store else {
            return Ok(false);
        };
        // The daemon's Postgres queue shares its tenant pool with the store.
        // One-shot drains and other backends retain the full discovery path.
        if self.run_once || self.state.execution_queue.backend_kind() != "postgres" {
            return Ok(false);
        }

        // An empty queue must not turn an authentication or scope error into
        // successful discovery. These checks do not enumerate visible sessions.
        crate::ensure_worker_process_role(&self.state)?;
        for collection in ["session_loop_jobs", "execution_jobs", "task_board"] {
            let principal = crate::authorize_collection_request(
                &self.state,
                &self.headers,
                crate::Permission::SessionsRead,
                collection,
            )
            .await?;
            if !principal.roles.contains(&crate::Role::Worker) {
                return Err(crate::AppError::forbidden(
                    "worker daemon requires a worker principal",
                ));
            }
        }
        if crate::worker_scope_headers_present(&self.headers)? {
            // Exact bindings and worker pools need the original scope resolution.
            return Ok(false);
        }
        Ok(!postgres_discovery_needed(
            pool,
            self.state.current_tenant_id(),
            crate::worker_environment_scope_required(),
        )
        .await?)
    }
}

// A single snapshot can rule out work, never authorize it. Deliberately include
// expired running loops even at max_attempts: discovery also retires those leases.
// Use the later of the worker and database clocks for lease and retry checks.
// Only exclude explicitly environment-bound *queued* rows for workers required
// to stay unscoped. A missing binding can fall back to the session at execution.
// Workflow steps enforce that same binding before claim in run_workflow_step_run_inner.
async fn postgres_discovery_needed(
    pool: &sqlx::PgPool,
    tenant: Uuid,
    unscoped_only: bool,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM session_loop_jobs
             WHERE tenant_id = $1 AND (
                 (status = 'queued' AND attempt_count < max_attempts
                     AND (NOT $3 OR environment_id IS NULL))
                 OR (status = 'running' AND (lease_expires_at IS NULL
                     OR lease_expires_at <= GREATEST($2, statement_timestamp())))
             )
         ) OR EXISTS (
             SELECT 1 FROM execution_jobs
             WHERE tenant_id = $1 AND CASE
                 WHEN status = 'queued' THEN (NOT $3 OR environment_id IS NULL)
                     AND (available_at IS NULL OR available_at <= GREATEST($2, statement_timestamp()))
                 WHEN status IN ('running', 'executing', 'finalizing', 'cancel_requested')
                     THEN lease_expires_at IS NULL
                     OR lease_expires_at <= GREATEST($2, statement_timestamp())
                 WHEN status = 'completed' THEN finalization_details ->> 'stage' = 'completion_pending'
                 WHEN status = 'failed' THEN finalization_details ->> 'stage' = 'failure_pending'
                 WHEN status IN ('outcome_unknown', 'canceled', 'cancelled') THEN false
                 ELSE true
             END
         ) OR EXISTS (
             SELECT 1 FROM workflow_step_runs
             WHERE tenant_id = $1 AND agent_id IS NOT NULL AND task_grant_id IS NOT NULL
               AND ((status = 'queued' AND (NOT $3 OR environment_id IS NULL)) OR (status = 'running'
                    AND lease_expires_at <= GREATEST($2, statement_timestamp())))
         )",
    )
    .bind(tenant)
    .bind(Utc::now())
    .bind(unscoped_only)
    .fetch_one(pool)
    .await
}

#[async_trait::async_trait]
impl WorkerBackend for ManagedWorker {
    #[cfg(unix)]
    async fn wait_for_shutdown(&self) -> Result<()> {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate =
            signal(SignalKind::terminate()).context("install worker SIGTERM handler")?;
        terminate
            .recv()
            .await
            .context("worker SIGTERM handler closed")?;
        eprintln!("mdn-agents worker draining");
        Ok(())
    }

    async fn discover(&self) -> Result<VecDeque<Work>> {
        self.prepare_work_subscription_before_discovery().await;
        if self
            .idle_postgres_queues()
            .await
            .map_err(|error| anyhow::anyhow!("worker discovery: {}", error.message))?
        {
            return Ok(VecDeque::new());
        }
        let (loops, executions, board) = tokio::try_join!(
            execution_jobs::worker_list_session_loop_jobs(&self.state, &self.headers),
            execution_jobs::worker_list_execution_jobs(&self.state, &self.headers),
            workflows::worker_get_task_board(&self.state, &self.headers),
        )
        .map_err(|error| anyhow::anyhow!("worker discovery: {}", error.message))?;
        let now = Utc::now();
        let occupied: HashSet<_> = loops
            .iter()
            .filter(|job| {
                job.status == crate::SessionLoopJobStatus::Running
                    && job.lease_expires_at.is_some_and(|deadline| deadline > now)
                    && !session_loop_job_ready_for_worker(job, now)
            })
            .map(|job| job.session_id.to_string())
            .chain(
                executions
                    .iter()
                    .filter(|job| {
                        matches!(
                            job.status,
                            crate::ExecutionJobStatus::Running
                                | crate::ExecutionJobStatus::Executing
                                | crate::ExecutionJobStatus::Finalizing
                                | crate::ExecutionJobStatus::CancelRequested
                        ) && !execution_job_ready_for_worker(job, now)
                    })
                    .map(|job| job.session_id.to_string()),
            )
            .collect();
        let tenant_id_str = self.state.current_tenant_id().to_string();
        let session_agents: std::collections::HashMap<Uuid, String> = self
            .state
            .list_sessions()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|session| (session.id, session.agent_id.to_string()))
            .collect();
        let loop_work = loops
            .into_iter()
            .filter(|job| session_loop_job_ready_for_worker(job, now))
            .map(|job| Work {
                id: job.id.to_string(),
                session_id: Some(job.session_id.to_string()),
                tenant_id: Some(tenant_id_str.clone()),
                agent_id: session_agents.get(&job.session_id).cloned(),
                priority: 0,
                kind: WorkKind::SessionLoop,
            })
            .collect();
        let execution_work = executions
            .into_iter()
            .filter(|job| execution_job_ready_for_worker(job, now))
            .map(|job| Work {
                id: job.id.to_string(),
                session_id: Some(job.session_id.to_string()),
                tenant_id: Some(tenant_id_str.clone()),
                agent_id: session_agents.get(&job.session_id).cloned(),
                priority: 0,
                kind: WorkKind::Execution,
            })
            .collect();
        let mut step_work = VecDeque::new();
        for item in board.items.into_iter().filter(|item| item.claimable) {
            let Some(agent_id) = item.agent_id else {
                continue;
            };
            let step = self
                .state
                .get_workflow_step_run(item.workflow_step_run_id)
                .await
                .map_err(|error| anyhow::anyhow!("workflow identity: {}", error.message))?;
            let session_id = match step.session_id {
                Some(id) => id,
                None => {
                    self.state
                        .get_workflow_run(step.workflow_run_id)
                        .await
                        .map_err(|error| anyhow::anyhow!("workflow identity: {}", error.message))?
                        .primary_session_id
                }
            };
            step_work.push_back(Work {
                id: step.id.to_string(),
                session_id: Some(session_id.to_string()),
                tenant_id: Some(tenant_id_str.clone()),
                agent_id: Some(agent_id.to_string()),
                priority: 0,
                kind: WorkKind::WorkflowStep {
                    agent_id: agent_id.to_string(),
                },
            });
        }
        Ok(interleave_work(
            [loop_work, execution_work, step_work],
            &occupied,
        ))
    }

    async fn run(&self, work: &Work) -> Result<bool> {
        let id = Uuid::parse_str(&work.id)?;
        let result = match &work.kind {
            WorkKind::SessionLoop => {
                execution_jobs::worker_run_session_loop_job(&self.state, id, &self.headers)
                    .await
                    .map(|job| job.status.as_str().to_string())
            }
            WorkKind::Execution => {
                let job =
                    self.state.execution_queue.get(id).await.map_err(|error| {
                        anyhow::anyhow!("execution identity: {}", error.message)
                    })?;
                // Preserve recovery semantics: uncertain writes are reconciled,
                // never sent through the normal executor a second time.
                let result = match job.status {
                    crate::ExecutionJobStatus::Executing => {
                        execution_jobs::worker_record_execution_outcome_unknown(
                            &self.state,
                            id,
                            &self.headers,
                        )
                        .await
                    }
                    crate::ExecutionJobStatus::CancelRequested => {
                        execution_jobs::worker_recover_execution_cancellation(
                            &self.state,
                            id,
                            &self.headers,
                        )
                        .await
                    }
                    _ => {
                        execution_jobs::worker_run_execution_job(&self.state, id, &self.headers)
                            .await
                    }
                };
                result.map(|job| job.status.as_str().to_string())
            }
            WorkKind::WorkflowStep { agent_id } => workflows::worker_run_workflow_step_run(
                &self.state,
                id,
                &self.headers,
                RunWorkflowStepRun {
                    agent_id: Some(Uuid::parse_str(agent_id)?),
                    worker_id: Some(self.worker_id.clone()),
                    lease_seconds: Some(self.lease_seconds),
                },
            )
            .await
            .map(|response| response.step.status),
        };
        match result {
            Ok(status) => {
                println!("work attempt finished: {} status={status}", work.key());
                work_attempt_result(&status)
            }
            Err(error) if worker_claim_rejected(&error) => Ok(false),
            Err(error) => bail!("{}: {}", work.key(), error.message),
        }
    }

    async fn wait_for_work(&self, interval: Duration) {
        let mut guard = self.work_subscription.lock().await;
        if guard.is_none() {
            let tenant_id = self.state.configured_tenant_id();
            if let Ok(sub) =
                crate::store_session_loop_jobs::subscribe_work_notifications_for_tenant(
                    &self.state,
                    tenant_id,
                )
                .await
            {
                *guard = Some(sub);
            }
        }
        if let Some(sub) = guard.as_mut() {
            let _ = sub.wait_or_timeout(interval).await;
        } else {
            tokio::time::sleep(interval).await;
        }
    }
}

pub(crate) fn session_loop_job_ready_for_worker(
    job: &crate::SessionLoopJob,
    now: chrono::DateTime<Utc>,
) -> bool {
    if job.reason == crate::worker_scheduler::DELEGATED_JOB_REASON {
        return job.status == crate::SessionLoopJobStatus::Running
            && job.lease_expires_at.is_none_or(|deadline| deadline <= now);
    }
    job.attempt_count < job.max_attempts
        && (job.status == crate::SessionLoopJobStatus::Queued
            || (job.status == crate::SessionLoopJobStatus::Running
                && job
                    .lease_expires_at
                    .is_none_or(|lease_expires_at| lease_expires_at <= now)))
}

fn execution_job_ready_for_worker(
    job: &crate::execution_queue::ExecutionJob,
    now: chrono::DateTime<Utc>,
) -> bool {
    (job.status == crate::ExecutionJobStatus::Queued
        && job
            .available_at
            .is_none_or(|available_at| available_at <= now))
        || (job.status == crate::ExecutionJobStatus::Completed
            && job.finalization_details["stage"] == "completion_pending")
        || (job.status == crate::ExecutionJobStatus::Failed
            && job.finalization_details["stage"] == "failure_pending")
        || (matches!(
            job.status,
            crate::ExecutionJobStatus::Running
                | crate::ExecutionJobStatus::Executing
                | crate::ExecutionJobStatus::Finalizing
                | crate::ExecutionJobStatus::CancelRequested
        ) && job
            .lease_expires_at
            .is_none_or(|lease_expires_at| lease_expires_at <= now))
}

fn worker_claim_rejected(error: &crate::AppError) -> bool {
    matches!(
        error.status,
        axum::http::StatusCode::BAD_REQUEST
            | axum::http::StatusCode::NOT_FOUND
            | axum::http::StatusCode::CONFLICT
            | axum::http::StatusCode::TOO_MANY_REQUESTS
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires live postgres MDN_AGENTS_TEST_POSTGRES_URL"]
    async fn postgres_idle_probe_classifies_leases_and_finalization_per_tenant() -> Result<()> {
        // Keep the queue snapshots on one connection. No business tables are
        // visible here, even if the test database has already been migrated.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?)
            .await?;
        sqlx::raw_sql(
            "SET search_path = pg_temp;
             CREATE TEMP TABLE session_loop_jobs (
                 tenant_id uuid, status text, attempt_count int, max_attempts int, lease_expires_at timestamptz,
                 environment_id uuid
             );
             CREATE TEMP TABLE execution_jobs (
                 tenant_id uuid, status text, available_at timestamptz,
                 lease_expires_at timestamptz, finalization_details jsonb, environment_id uuid
             );
             CREATE TEMP TABLE workflow_step_runs (
                 tenant_id uuid, status text, lease_expires_at timestamptz,
                 agent_id uuid, task_grant_id uuid, environment_id uuid
             );",
        )
        .execute(&pool)
        .await?;
        let idle_tenant = Uuid::new_v4();
        let past = Utc::now() - chrono::Duration::hours(1);
        let future = Utc::now() + chrono::Duration::hours(1);
        for (status, attempts, lease, expected) in [
            ("queued", 0, None, true),
            ("queued", 3, None, false),
            ("running", 1, None, true),
            ("running", 3, Some(past), true),
            ("running", 1, Some(future), false),
            ("completed", 1, None, false),
        ] {
            let tenant = Uuid::new_v4();
            sqlx::query("INSERT INTO pg_temp.session_loop_jobs VALUES ($1, $2, $3, 3, $4, NULL)")
                .bind(tenant)
                .bind(status)
                .bind(attempts)
                .bind(lease)
                .execute(&pool)
                .await?;
            for unscoped_only in [false, true] {
                assert_eq!(
                    postgres_discovery_needed(&pool, tenant, unscoped_only).await?,
                    expected,
                    "loop {status}"
                );
            }
            sqlx::query(
                "UPDATE pg_temp.session_loop_jobs SET environment_id = $1 WHERE tenant_id = $1",
            )
            .bind(tenant)
            .execute(&pool)
            .await?;
            assert_eq!(
                postgres_discovery_needed(&pool, tenant, true).await?,
                expected && status != "queued",
                "bound session_loop_jobs {status:?}"
            );
        }
        use crate::ExecutionJobStatus::*;
        for (status, available, lease, stage) in [
            (Queued, None, None, ""),
            (Queued, Some(future), None, ""),
            (Running, None, Some(future), ""),
            (Running, None, Some(past), ""),
            (Executing, None, None, ""),
            (Finalizing, None, Some(past), ""),
            (CancelRequested, None, None, ""),
            (Completed, None, None, "completion_pending"),
            (Completed, None, None, ""),
            (Failed, None, None, "failure_pending"),
            (Failed, None, None, ""),
            (Canceled, None, None, ""),
            (OutcomeUnknown, None, None, ""),
        ] {
            let tenant = Uuid::new_v4();
            let mut job = execution_job(status, lease);
            job.available_at = available;
            job.finalization_details = serde_json::json!({"stage":stage});
            sqlx::query("INSERT INTO pg_temp.execution_jobs VALUES ($1, $2, $3, $4, $5, NULL)")
                .bind(tenant)
                .bind(job.status.as_str())
                .bind(available)
                .bind(lease)
                .bind(&job.finalization_details)
                .execute(&pool)
                .await?;
            for unscoped_only in [false, true] {
                assert_eq!(
                    postgres_discovery_needed(&pool, tenant, unscoped_only).await?,
                    execution_job_ready_for_worker(&job, Utc::now()),
                    "execution {:?} {stage}",
                    job.status
                );
            }
            sqlx::query(
                "UPDATE pg_temp.execution_jobs SET environment_id = $1 WHERE tenant_id = $1",
            )
            .bind(tenant)
            .execute(&pool)
            .await?;
            assert_eq!(
                postgres_discovery_needed(&pool, tenant, true).await?,
                execution_job_ready_for_worker(&job, Utc::now()) && job.status != Queued,
                "bound execution_jobs {:?}",
                job.status
            );
        }
        for (status, lease, expected) in [
            ("queued", None, true),
            ("scheduled", None, false),
            ("running", None, false),
            ("running", Some(past), true),
            ("running", Some(future), false),
            ("completed", Some(past), false),
        ] {
            let tenant = Uuid::new_v4();
            sqlx::query("INSERT INTO pg_temp.workflow_step_runs VALUES ($1, $2, $3, $1, $1, NULL)")
                .bind(tenant)
                .bind(status)
                .bind(lease)
                .execute(&pool)
                .await?;
            for unscoped_only in [false, true] {
                assert_eq!(
                    postgres_discovery_needed(&pool, tenant, unscoped_only).await?,
                    expected,
                    "step {status}"
                );
            }
            sqlx::query(
                "UPDATE pg_temp.workflow_step_runs SET environment_id = $1 WHERE tenant_id = $1",
            )
            .bind(tenant)
            .execute(&pool)
            .await?;
            assert_eq!(
                postgres_discovery_needed(&pool, tenant, true).await?,
                expected && status != "queued",
                "bound workflow_step_runs {status:?}"
            );
        }
        assert!(!postgres_discovery_needed(&pool, idle_tenant, true).await?);
        sqlx::query("ALTER TABLE pg_temp.execution_jobs RENAME COLUMN status TO invalid")
            .execute(&pool)
            .await?;
        assert!(
            postgres_discovery_needed(&pool, idle_tenant, true)
                .await
                .is_err()
        );
        Ok(())
    }

    fn execution_job(
        status: crate::ExecutionJobStatus,
        lease_expires_at: Option<chrono::DateTime<Utc>>,
    ) -> crate::execution_queue::ExecutionJob {
        crate::execution_queue::ExecutionJob {
            id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            environment_id: None,
            approval_id: uuid::Uuid::new_v4(),
            tool_call_id: uuid::Uuid::new_v4(),
            tool_name: "shell.exec".to_string(),
            status,
            enqueued_at: Utc::now(),
            started_at: None,
            completed_at: None,
            worker_id: None,
            lease_expires_at,
            available_at: None,
            claim_generation: 1,
            finalization_details: serde_json::json!({}),
            attempt_count: 0,
            max_attempts: 3,
            last_error: None,
        }
    }

    #[test]
    fn process_role_defaults_to_api() {
        let role = ProcessRole::from_lookup(&|_| None).expect("default process role");
        assert_eq!(role, ProcessRole::Api);
    }

    #[test]
    fn worker_process_role_does_not_seed_demo_data() {
        assert!(ProcessRole::Api.seeds_demo_data());
        assert!(!ProcessRole::Worker.seeds_demo_data());
    }

    #[test]
    fn worker_concurrency_is_bounded_for_both_transports() {
        assert_eq!(concurrency_from_lookup(&|_| None).unwrap(), 4);
        assert_eq!(concurrency_from_lookup(&|_| Some("1".into())).unwrap(), 1);
        for value in ["0", "33", "unlimited"] {
            assert!(concurrency_from_lookup(&|_| Some(value.into())).is_err());
        }
    }

    #[test]
    fn daemon_revisits_only_available_execution_jobs() {
        let now = Utc::now();
        let expired = Some(now - chrono::Duration::seconds(1));
        let active = Some(now + chrono::Duration::seconds(1));

        assert!(execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Queued, None),
            now
        ));
        assert!(execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Running, expired),
            now
        ));
        assert!(execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Executing, expired),
            now
        ));
        assert!(execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Finalizing, expired),
            now
        ));
        assert!(execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::CancelRequested, expired),
            now
        ));
        assert!(!execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Running, active),
            now
        ));
        assert!(!execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Executing, active),
            now
        ));
        assert!(!execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Finalizing, active),
            now
        ));
        let mut completion_pending = execution_job(crate::ExecutionJobStatus::Completed, None);
        completion_pending.finalization_details =
            serde_json::json!({"stage": "completion_pending"});
        assert!(execution_job_ready_for_worker(&completion_pending, now));
        let mut failure_pending = execution_job(crate::ExecutionJobStatus::Failed, None);
        failure_pending.finalization_details = serde_json::json!({"stage": "failure_pending"});
        assert!(execution_job_ready_for_worker(&failure_pending, now));
        assert!(!execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::Completed, None),
            now
        ));
        assert!(!execution_job_ready_for_worker(
            &execution_job(crate::ExecutionJobStatus::OutcomeUnknown, None),
            now
        ));
    }

    #[test]
    fn worker_config_requires_database_token_and_worker_id() {
        let error = WorkerDaemonConfig::from_lookup(&|key| match key {
            "DATABASE_URL" => Some("postgres://db".to_string()),
            "MDN_AGENTS_WORKER_TOKEN" => Some("worker-token".to_string()),
            _ => None,
        })
        .expect_err("missing WORKER_ID should fail");
        assert!(error.to_string().contains("WORKER_ID"));
    }

    #[test]
    fn worker_config_builds_headers_from_worker_scope() {
        let config = WorkerDaemonConfig::from_lookup(&|key| match key {
            "DATABASE_URL" => Some("postgres://db".to_string()),
            "MDN_AGENTS_WORKER_TOKEN" => Some("worker-token".to_string()),
            "WORKER_ID" => Some("worker-a".to_string()),
            "WORKER_POOL" => Some("isolated".to_string()),
            "WORKER_ENVIRONMENT_ID" => Some("00000000-0000-4000-8000-000000000001".to_string()),
            _ => None,
        })
        .expect("worker config");

        let tenant_id = uuid::Uuid::new_v4();
        let tenant_id_header = tenant_id.to_string();
        let headers = config.worker_headers(tenant_id).expect("worker headers");
        assert_eq!(
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer worker-token")
        );
        assert_eq!(
            headers
                .get("x-mdn-agents-worker-id")
                .and_then(|value| value.to_str().ok()),
            Some("worker-a")
        );
        assert_eq!(
            headers
                .get("x-mdn-agents-worker-pool")
                .and_then(|value| value.to_str().ok()),
            Some("isolated")
        );
        assert_eq!(
            headers
                .get("x-mdn-agents-tenant-id")
                .and_then(|value| value.to_str().ok()),
            Some(tenant_id_header.as_str())
        );
    }

    #[test]
    fn worker_config_rejects_kubernetes_live_execution_without_bridge() {
        let error = WorkerDaemonConfig::from_lookup(&|key| match key {
            "DATABASE_URL" => Some("postgres://db".to_string()),
            "MDN_AGENTS_WORKER_TOKEN" => Some("worker-token".to_string()),
            "WORKER_ID" => Some("worker-a".to_string()),
            "MDN_AGENTS_REMOTE_COMPUTER_EXECUTION_TRANSPORT" => Some("kubernetes".to_string()),
            "MDN_AGENTS_REMOTE_COMPUTER_EXECUTION_ENABLED"
            | "MDN_AGENTS_REMOTE_COMPUTER_MUTATION_ENABLED"
            | "MDN_AGENTS_REMOTE_COMPUTER_LIVE_MUTATION_ENABLED" => Some("true".to_string()),
            _ => None,
        })
        .expect_err("worker must not own Kubernetes live execution");

        assert!(error.to_string().contains("narrow Kubernetes bridge"));
    }

    #[test]
    fn worker_config_rejects_lease_shorter_than_heartbeat_window() {
        let error = WorkerDaemonConfig::from_lookup(&|key| match key {
            "DATABASE_URL" => Some("postgres://db".to_string()),
            "MDN_AGENTS_WORKER_TOKEN" => Some("worker-token".to_string()),
            "WORKER_ID" => Some("worker-a".to_string()),
            "MDN_AGENTS_WORKER_LEASE_SECONDS" => Some("60".to_string()),
            _ => None,
        })
        .expect_err("short worker lease should fail");

        assert!(error.to_string().contains("between 180 and 86400"));
    }
}
