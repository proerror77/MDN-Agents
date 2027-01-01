use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    AppError, SessionLoopJob,
    execution_queue::{ExecutionJob, execution_job_from_row},
    store_rows::session_loop_job_from_row,
    store_session_loop_jobs::WorkerEnvironmentFilter,
};

pub(crate) const DEFAULT_MAX_IN_FLIGHT_PER_TENANT: usize = 8;
pub(crate) const DEFAULT_MAX_IN_FLIGHT_PER_AGENT: usize = 4;

#[derive(Debug, Clone)]
pub(crate) struct WorkerFairShareScope {
    pub(crate) visible_session_ids: HashSet<Uuid>,
    pub(crate) environment_filter: WorkerEnvironmentFilter,
}

impl WorkerFairShareScope {
    fn is_empty(&self) -> bool {
        if self.visible_session_ids.is_empty() {
            return true;
        }
        matches!(&self.environment_filter, WorkerEnvironmentFilter::Pool(ids) if ids.is_empty())
    }

    fn sql_params(&self) -> (Vec<Uuid>, i16, Option<Uuid>, Vec<Uuid>) {
        let visible_sessions: Vec<Uuid> = self.visible_session_ids.iter().copied().collect();
        let (env_mode, exact_env, pool_envs) = match &self.environment_filter {
            WorkerEnvironmentFilter::Any => (0_i16, None, Vec::new()),
            WorkerEnvironmentFilter::UnscopedOnly => (1_i16, None, Vec::new()),
            WorkerEnvironmentFilter::Exact(env_id) => (2_i16, Some(*env_id), Vec::new()),
            WorkerEnvironmentFilter::Pool(ids) => (3_i16, None, ids.clone()),
        };
        (visible_sessions, env_mode, exact_env, pool_envs)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WorkerBulkheadConfig {
    pub(crate) max_in_flight_per_tenant: usize,
    pub(crate) max_in_flight_per_agent: usize,
    pub(crate) global_max_in_flight: Option<usize>,
}

impl Default for WorkerBulkheadConfig {
    fn default() -> Self {
        Self::from_env()
    }
}

impl WorkerBulkheadConfig {
    pub(crate) fn from_env() -> Self {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub(crate) fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let max_in_flight_per_tenant = lookup("MDN_AGENTS_WORKER_MAX_IN_FLIGHT_PER_TENANT")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map(|v| v.clamp(1, 256))
            .unwrap_or(DEFAULT_MAX_IN_FLIGHT_PER_TENANT);
        let max_in_flight_per_agent = lookup("MDN_AGENTS_WORKER_MAX_IN_FLIGHT_PER_AGENT")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map(|v| v.clamp(1, 128))
            .unwrap_or(DEFAULT_MAX_IN_FLIGHT_PER_AGENT);
        let global_max_in_flight = lookup("MDN_AGENTS_WORKER_GLOBAL_MAX_IN_FLIGHT")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map(|v| v.clamp(1, 1024));
        Self {
            max_in_flight_per_tenant,
            max_in_flight_per_agent,
            global_max_in_flight,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct WorkerFairShareMetrics {
    claims_succeeded: AtomicU64,
    fair_share_reorders: AtomicU64,
    tenant_bulkhead_rejections: AtomicU64,
    agent_bulkhead_rejections: AtomicU64,
    global_pool_saturations: AtomicU64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct WorkerFairShareMetricsSnapshot {
    pub(crate) max_in_flight_per_tenant: usize,
    pub(crate) max_in_flight_per_agent: usize,
    pub(crate) global_max_in_flight: Option<usize>,
    pub(crate) claims_succeeded: u64,
    pub(crate) fair_share_reorders: u64,
    pub(crate) tenant_bulkhead_rejections: u64,
    pub(crate) agent_bulkhead_rejections: u64,
    pub(crate) global_pool_saturations: u64,
}

impl WorkerFairShareMetrics {
    pub(crate) fn record_claim_succeeded(&self) {
        self.claims_succeeded.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_fair_share_reorder(&self) {
        self.fair_share_reorders.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_tenant_bulkhead_rejection(&self) {
        self.tenant_bulkhead_rejections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_agent_bulkhead_rejection(&self) {
        self.agent_bulkhead_rejections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_global_pool_saturation(&self) {
        self.global_pool_saturations.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, config: &WorkerBulkheadConfig) -> WorkerFairShareMetricsSnapshot {
        WorkerFairShareMetricsSnapshot {
            max_in_flight_per_tenant: config.max_in_flight_per_tenant,
            max_in_flight_per_agent: config.max_in_flight_per_agent,
            global_max_in_flight: config.global_max_in_flight,
            claims_succeeded: self.claims_succeeded.load(Ordering::Relaxed),
            fair_share_reorders: self.fair_share_reorders.load(Ordering::Relaxed),
            tenant_bulkhead_rejections: self.tenant_bulkhead_rejections.load(Ordering::Relaxed),
            agent_bulkhead_rejections: self.agent_bulkhead_rejections.load(Ordering::Relaxed),
            global_pool_saturations: self.global_pool_saturations.load(Ordering::Relaxed),
        }
    }
}

pub(crate) fn global_worker_fairshare_metrics() -> &'static WorkerFairShareMetrics {
    static METRICS: OnceLock<WorkerFairShareMetrics> = OnceLock::new();
    METRICS.get_or_init(WorkerFairShareMetrics::default)
}

#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FairShareJobCandidate {
    pub(crate) job_id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) agent_id: Option<Uuid>,
    pub(crate) priority: i32,
    pub(crate) enqueued_at: DateTime<Utc>,
}

/// Deterministically orders queued job candidates by fair-share priority:
/// `(tenant_active_in_flight ASC, tenant_last_served_at ASC, agent_active_in_flight ASC,
///   agent_last_served_at ASC, priority DESC, enqueued_at ASC, job_id ASC)`
/// while filtering out tenants/agents that have reached their hard bulkhead caps.
#[allow(dead_code)]
pub(crate) fn order_fair_share_candidates(
    candidates: &[FairShareJobCandidate],
    tenant_active: &HashMap<Uuid, usize>,
    tenant_last_served: &HashMap<Uuid, DateTime<Utc>>,
    agent_active: &HashMap<(Uuid, Uuid), usize>,
    agent_last_served: &HashMap<(Uuid, Uuid), DateTime<Utc>>,
    config: WorkerBulkheadConfig,
) -> Vec<FairShareJobCandidate> {
    let mut eligible: Vec<FairShareJobCandidate> = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let t_active = tenant_active
            .get(&candidate.tenant_id)
            .copied()
            .unwrap_or(0);
        if t_active >= config.max_in_flight_per_tenant {
            global_worker_fairshare_metrics().record_tenant_bulkhead_rejection();
            continue;
        }
        if let Some(agent_id) = candidate.agent_id {
            let a_active = agent_active
                .get(&(candidate.tenant_id, agent_id))
                .copied()
                .unwrap_or(0);
            if a_active >= config.max_in_flight_per_agent {
                global_worker_fairshare_metrics().record_agent_bulkhead_rejection();
                continue;
            }
        }
        eligible.push(candidate.clone());
    }
    eligible.sort_by_key(|c| {
        let t_active = tenant_active.get(&c.tenant_id).copied().unwrap_or(0);
        let t_served = tenant_last_served.get(&c.tenant_id).copied();
        let (a_active, a_served) = match c.agent_id {
            Some(aid) => (
                agent_active.get(&(c.tenant_id, aid)).copied().unwrap_or(0),
                agent_last_served.get(&(c.tenant_id, aid)).copied(),
            ),
            None => (0, None),
        };
        (
            t_active,
            t_served,
            a_active,
            a_served,
            Reverse(c.priority),
            c.enqueued_at,
            c.job_id,
        )
    });
    eligible
}

#[derive(Debug, Clone)]
struct TenantQueueSnapshot {
    tenant_id: Uuid,
    active_in_flight: i64,
    last_served_at: Option<DateTime<Utc>>,
    oldest_queued_at: Option<DateTime<Utc>>,
    queued_count: i64,
}

#[allow(dead_code)]
pub(crate) async fn claim_next_execution_job_fair_share(
    pool: &PgPool,
    worker_id: &str,
    candidate_tenants: &[Uuid],
    config: WorkerBulkheadConfig,
) -> Result<Option<(Uuid, ExecutionJob)>, AppError> {
    claim_next_execution_job_fair_share_scoped(pool, worker_id, candidate_tenants, config, None)
        .await
}

/// Atomically claims the next eligible queued `execution_jobs` row across
/// `candidate_tenants` in PostgreSQL using a single atomic transaction:
/// 1. Acquires transaction-scoped global admission lock (`mdn-bulkhead:exec:global`)
///    before counting active jobs across candidate tenants and mutating, guaranteeing
///    `global_max_in_flight` can never be breached under concurrent claims.
/// 2. Switches `SET LOCAL mandoforge.tenant_id` per tenant inside the transaction
///    (100% FORCE RLS & NOBYPASSRLS safe) and enforces worker visibility/environment/pool
///    `scope` inside SQL candidate selection BEFORE claiming or disclosing any job.
/// 3. Orders eligible tenants by `(active_in_flight ASC, last_served_at ASC, tenant_id ASC)`,
///    acquires per-tenant advisory lock (`mdn-bulkhead:exec:tenant:<id>`), and enforces
///    `max_in_flight_per_tenant` and `max_in_flight_per_agent` atomically.
pub(crate) async fn claim_next_execution_job_fair_share_scoped(
    pool: &PgPool,
    worker_id: &str,
    candidate_tenants: &[Uuid],
    config: WorkerBulkheadConfig,
    scope: Option<&WorkerFairShareScope>,
) -> Result<Option<(Uuid, ExecutionJob)>, AppError> {
    if candidate_tenants.is_empty() {
        return Ok(None);
    }
    if scope.is_some_and(WorkerFairShareScope::is_empty) {
        return Ok(None);
    }
    let mut unique_tenants: Vec<Uuid> = candidate_tenants
        .iter()
        .copied()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    unique_tenants.sort();

    let (use_scope, visible_sessions, env_mode, exact_env, pool_envs) = match scope {
        Some(s) => {
            let (vs, em, ee, pe) = s.sql_params();
            (true, vs, em, ee, pe)
        }
        None => (false, Vec::new(), 0_i16, None, Vec::new()),
    };

    // Single atomic transaction holding the global admission lock through global
    // active count (across ALL tenants via worker_global_inflight_slots), per-tenant
    // bulkhead check, and row claim.
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:exec:global', 0))")
        .execute(&mut *tx)
        .await?;

    // Check global_max_in_flight across ALL tenants globally (never just candidate_tenants),
    // using the opaque slot table so FORCE ROW LEVEL SECURITY + NOBYPASSRLS stay 100% intact.
    if let Some(global_cap) = config.global_max_in_flight {
        let global_active_total: i64 =
            sqlx::query_scalar("SELECT mandoforge_global_inflight_count('execution', NULL)")
                .fetch_one(&mut *tx)
                .await?;
        if global_active_total >= global_cap as i64 {
            tx.rollback().await?;
            global_worker_fairshare_metrics().record_global_pool_saturation();
            return Ok(None);
        }
    }

    let mut snapshots = Vec::with_capacity(unique_tenants.len());

    for &tenant_id in &unique_tenants {
        let tenant_text = tenant_id.to_string();
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
            .bind(&tenant_text)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:exec:tenant:' || $1, 0))",
        )
        .bind(&tenant_text)
        .execute(&mut *tx)
        .await?;
        let (active_in_flight, last_served_at, queued_count, oldest_queued_at): (
            i64,
            Option<DateTime<Utc>>,
            i64,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT
                COUNT(*) FILTER (
                    WHERE j.status IN ('running', 'executing', 'finalizing', 'cancel_requested')
                      AND (j.lease_expires_at IS NULL OR j.lease_expires_at > now())
                ) AS active_in_flight,
                MAX(j.started_at) AS last_served_at,
                COUNT(*) FILTER (
                    WHERE j.status = 'queued'
                      AND j.attempt_count < j.max_attempts
                      AND (j.available_at IS NULL OR j.available_at <= now())
                      AND (NOT $2 OR j.session_id = ANY($3))
                      AND (
                          $4 = 0
                          OR ($4 = 1 AND COALESCE(j.environment_id, s.environment_id) IS NULL)
                          OR ($4 = 2 AND COALESCE(j.environment_id, s.environment_id) = $5)
                          OR ($4 = 3 AND COALESCE(j.environment_id, s.environment_id) = ANY($6))
                      )
                ) AS queued_count,
                MIN(j.enqueued_at) FILTER (
                    WHERE j.status = 'queued'
                      AND j.attempt_count < j.max_attempts
                      AND (j.available_at IS NULL OR j.available_at <= now())
                      AND (NOT $2 OR j.session_id = ANY($3))
                      AND (
                          $4 = 0
                          OR ($4 = 1 AND COALESCE(j.environment_id, s.environment_id) IS NULL)
                          OR ($4 = 2 AND COALESCE(j.environment_id, s.environment_id) = $5)
                          OR ($4 = 3 AND COALESCE(j.environment_id, s.environment_id) = ANY($6))
                      )
                ) AS oldest_queued_at
             FROM execution_jobs j
             JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
             WHERE j.tenant_id = $1",
        )
        .bind(tenant_id)
        .bind(use_scope)
        .bind(&visible_sessions)
        .bind(env_mode)
        .bind(exact_env)
        .bind(&pool_envs)
        .fetch_one(&mut *tx)
        .await?;
        snapshots.push(TenantQueueSnapshot {
            tenant_id,
            active_in_flight,
            last_served_at,
            oldest_queued_at,
            queued_count,
        });
    }

    let fifo_oldest_tenant = snapshots
        .iter()
        .filter(|s| s.queued_count > 0)
        .min_by_key(|s| (s.oldest_queued_at, s.tenant_id))
        .map(|s| s.tenant_id);

    let mut eligible_tenants: Vec<TenantQueueSnapshot> = Vec::new();
    for snap in snapshots {
        if snap.queued_count <= 0 {
            continue;
        }
        if snap.active_in_flight >= config.max_in_flight_per_tenant as i64 {
            global_worker_fairshare_metrics().record_tenant_bulkhead_rejection();
            continue;
        }
        eligible_tenants.push(snap);
    }

    // Fair-share tenant ordering: fewest active in-flight jobs first, then least-recently-served.
    eligible_tenants.sort_by_key(|s| (s.active_in_flight, s.last_served_at, s.tenant_id));

    for snap in eligible_tenants {
        let tenant_id = snap.tenant_id;
        let tenant_text = tenant_id.to_string();
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
            .bind(&tenant_text)
            .execute(&mut *tx)
            .await?;

        let candidate_id: Option<Uuid> = sqlx::query_scalar(
            "WITH agent_stats AS (
                SELECT s.agent_id,
                       COUNT(*) FILTER (
                           WHERE j.status IN ('running', 'executing', 'finalizing', 'cancel_requested')
                             AND (j.lease_expires_at IS NULL OR j.lease_expires_at > now())
                       ) AS agent_active,
                       MAX(j.started_at) AS agent_last_served
                FROM execution_jobs j
                JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
                WHERE j.tenant_id = $1
                GROUP BY s.agent_id
             )
             SELECT j.id
             FROM execution_jobs j
             JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
             LEFT JOIN agent_stats a ON a.agent_id = s.agent_id
             WHERE j.tenant_id = $1
               AND j.status = 'queued'
               AND j.attempt_count < j.max_attempts
               AND (j.available_at IS NULL OR j.available_at <= now())
               AND COALESCE(a.agent_active, 0) < $2
               AND (NOT $3 OR j.session_id = ANY($4))
               AND (
                   $5 = 0
                   OR ($5 = 1 AND COALESCE(j.environment_id, s.environment_id) IS NULL)
                   OR ($5 = 2 AND COALESCE(j.environment_id, s.environment_id) = $6)
                   OR ($5 = 3 AND COALESCE(j.environment_id, s.environment_id) = ANY($7))
               )
             ORDER BY COALESCE(a.agent_active, 0) ASC,
                      COALESCE(a.agent_last_served, '1970-01-01T00:00:00Z'::timestamptz) ASC,
                      j.priority DESC,
                      j.enqueued_at ASC
             FOR UPDATE OF j SKIP LOCKED
             LIMIT 1",
        )
        .bind(tenant_id)
        .bind(config.max_in_flight_per_agent as i64)
        .bind(use_scope)
        .bind(&visible_sessions)
        .bind(env_mode)
        .bind(exact_env)
        .bind(&pool_envs)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(job_id) = candidate_id else {
            global_worker_fairshare_metrics().record_agent_bulkhead_rejection();
            continue;
        };

        let row = sqlx::query(
            "UPDATE execution_jobs
             SET status = 'running',
                 started_at = COALESCE(started_at, now()),
                 completed_at = NULL,
                 worker_id = $1,
                 lease_expires_at = now() + interval '5 minutes',
                 available_at = NULL,
                 claim_generation = claim_generation + 1,
                 finalization_details = '{}'::jsonb,
                 attempt_count = attempt_count + 1,
                 last_error = NULL,
                 active_runner_token = NULL
             WHERE tenant_id = $2
               AND id = $3
               AND status = 'queued'
             RETURNING id, session_id, environment_id, approval_id, tool_call_id, tool_name, status, enqueued_at, started_at, completed_at, worker_id, lease_expires_at, available_at, claim_generation, finalization_details, attempt_count, max_attempts, last_error",
        )
        .bind(worker_id)
        .bind(tenant_id)
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some(row) = row {
            tx.commit().await?;
            if fifo_oldest_tenant.is_some_and(|oldest| oldest != tenant_id) {
                global_worker_fairshare_metrics().record_fair_share_reorder();
            }
            global_worker_fairshare_metrics().record_claim_succeeded();
            return Ok(Some((tenant_id, execution_job_from_row(row)?)));
        }
    }

    tx.rollback().await?;
    Ok(None)
}

#[allow(dead_code)]
pub(crate) async fn claim_next_session_loop_job_fair_share(
    pool: &PgPool,
    worker_id: &str,
    candidate_tenants: &[Uuid],
    config: WorkerBulkheadConfig,
) -> Result<Option<(Uuid, SessionLoopJob)>, AppError> {
    claim_next_session_loop_job_fair_share_scoped(pool, worker_id, candidate_tenants, config, None)
        .await
}

/// Atomically claims the next eligible queued `session_loop_jobs` row across
/// `candidate_tenants` in PostgreSQL with atomic global concurrency cap admission,
/// worker visibility/environment/pool scope enforcement, fair-share tenant/agent ordering,
/// and hard bulkhead caps under `FORCE ROW LEVEL SECURITY`.
pub(crate) async fn claim_next_session_loop_job_fair_share_scoped(
    pool: &PgPool,
    worker_id: &str,
    candidate_tenants: &[Uuid],
    config: WorkerBulkheadConfig,
    scope: Option<&WorkerFairShareScope>,
) -> Result<Option<(Uuid, SessionLoopJob)>, AppError> {
    if candidate_tenants.is_empty() {
        return Ok(None);
    }
    if scope.is_some_and(WorkerFairShareScope::is_empty) {
        return Ok(None);
    }
    let mut unique_tenants: Vec<Uuid> = candidate_tenants
        .iter()
        .copied()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    unique_tenants.sort();

    let (use_scope, visible_sessions, env_mode, exact_env, pool_envs) = match scope {
        Some(s) => {
            let (vs, em, ee, pe) = s.sql_params();
            (true, vs, em, ee, pe)
        }
        None => (false, Vec::new(), 0_i16, None, Vec::new()),
    };

    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:loop:global', 0))")
        .execute(&mut *tx)
        .await?;

    // Check global_max_in_flight across ALL tenants globally (never just candidate_tenants),
    // using the opaque slot table so FORCE ROW LEVEL SECURITY + NOBYPASSRLS stay 100% intact.
    if let Some(global_cap) = config.global_max_in_flight {
        let global_active_total: i64 =
            sqlx::query_scalar("SELECT mandoforge_global_inflight_count('session_loop', NULL)")
                .fetch_one(&mut *tx)
                .await?;
        if global_active_total >= global_cap as i64 {
            tx.rollback().await?;
            global_worker_fairshare_metrics().record_global_pool_saturation();
            return Ok(None);
        }
    }

    let mut snapshots = Vec::with_capacity(unique_tenants.len());

    for &tenant_id in &unique_tenants {
        let tenant_text = tenant_id.to_string();
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
            .bind(&tenant_text)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:loop:tenant:' || $1, 0))",
        )
        .bind(&tenant_text)
        .execute(&mut *tx)
        .await?;
        let (active_in_flight, last_served_at, queued_count, oldest_queued_at): (
            i64,
            Option<DateTime<Utc>>,
            i64,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT
                COUNT(*) FILTER (
                    WHERE j.status = 'running'
                      AND (j.lease_expires_at IS NULL OR j.lease_expires_at > now())
                ) AS active_in_flight,
                MAX(j.started_at) AS last_served_at,
                COUNT(*) FILTER (
                    WHERE j.status = 'queued'
                      AND j.reason <> 'workflow.delegated_runtime.run'
                      AND j.attempt_count < j.max_attempts
                      AND (NOT $2 OR j.session_id = ANY($3))
                      AND (
                          $4 = 0
                          OR ($4 = 1 AND COALESCE(j.environment_id, s.environment_id) IS NULL)
                          OR ($4 = 2 AND COALESCE(j.environment_id, s.environment_id) = $5)
                          OR ($4 = 3 AND COALESCE(j.environment_id, s.environment_id) = ANY($6))
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM session_loop_jobs r
                          WHERE r.tenant_id = j.tenant_id
                            AND r.session_id = j.session_id
                            AND r.id <> j.id
                            AND r.status = 'running'
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM agent_versions v
                          WHERE v.id = s.agent_version_id
                            AND v.agent_id = s.agent_id
                            AND s.status = 'requires_action'
                            AND v.runtime_config ? 'readonly_wake'
                      )
                      AND NOT (
                          s.status NOT IN ('terminated', 'failed')
                          AND (
                              EXISTS (SELECT 1 FROM approvals a WHERE a.tenant_id = j.tenant_id AND a.session_id = j.session_id AND a.status = 'pending')
                              OR EXISTS (SELECT 1 FROM tool_calls tc WHERE tc.tenant_id = j.tenant_id AND tc.session_id = j.session_id AND tc.status IN ('running', 'waiting_approval', 'outcome_unknown'))
                              OR EXISTS (SELECT 1 FROM execution_jobs ej WHERE ej.tenant_id = j.tenant_id AND ej.session_id = j.session_id AND (ej.status NOT IN ('completed', 'failed', 'canceled') OR ej.finalization_details->>'stage' IN ('completion_pending', 'failure_pending')))
                          )
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM workflow_step_runs AS step
                          JOIN workflow_runs AS run
                            ON run.tenant_id = step.tenant_id
                           AND run.id = step.workflow_run_id
                          WHERE step.tenant_id = j.tenant_id
                            AND COALESCE(step.session_id, run.primary_session_id) = j.session_id
                            AND step.status = 'running'
                            AND step.claimed_by_worker IS DISTINCT FROM $7
                            AND step.lease_expires_at > now()
                      )
                ) AS queued_count,
                MIN(j.enqueued_at) FILTER (
                    WHERE j.status = 'queued'
                      AND j.reason <> 'workflow.delegated_runtime.run'
                      AND j.attempt_count < j.max_attempts
                      AND (NOT $2 OR j.session_id = ANY($3))
                      AND (
                          $4 = 0
                          OR ($4 = 1 AND COALESCE(j.environment_id, s.environment_id) IS NULL)
                          OR ($4 = 2 AND COALESCE(j.environment_id, s.environment_id) = $5)
                          OR ($4 = 3 AND COALESCE(j.environment_id, s.environment_id) = ANY($6))
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM session_loop_jobs r
                          WHERE r.tenant_id = j.tenant_id
                            AND r.session_id = j.session_id
                            AND r.id <> j.id
                            AND r.status = 'running'
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM agent_versions v
                          WHERE v.id = s.agent_version_id
                            AND v.agent_id = s.agent_id
                            AND s.status = 'requires_action'
                            AND v.runtime_config ? 'readonly_wake'
                      )
                      AND NOT (
                          s.status NOT IN ('terminated', 'failed')
                          AND (
                              EXISTS (SELECT 1 FROM approvals a WHERE a.tenant_id = j.tenant_id AND a.session_id = j.session_id AND a.status = 'pending')
                              OR EXISTS (SELECT 1 FROM tool_calls tc WHERE tc.tenant_id = j.tenant_id AND tc.session_id = j.session_id AND tc.status IN ('running', 'waiting_approval', 'outcome_unknown'))
                              OR EXISTS (SELECT 1 FROM execution_jobs ej WHERE ej.tenant_id = j.tenant_id AND ej.session_id = j.session_id AND (ej.status NOT IN ('completed', 'failed', 'canceled') OR ej.finalization_details->>'stage' IN ('completion_pending', 'failure_pending')))
                          )
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM workflow_step_runs AS step
                          JOIN workflow_runs AS run
                            ON run.tenant_id = step.tenant_id
                           AND run.id = step.workflow_run_id
                          WHERE step.tenant_id = j.tenant_id
                            AND COALESCE(step.session_id, run.primary_session_id) = j.session_id
                            AND step.status = 'running'
                            AND step.claimed_by_worker IS DISTINCT FROM $7
                            AND step.lease_expires_at > now()
                      )
                ) AS oldest_queued_at
             FROM session_loop_jobs j
             JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
             WHERE j.tenant_id = $1",
        )
        .bind(tenant_id)
        .bind(use_scope)
        .bind(&visible_sessions)
        .bind(env_mode)
        .bind(exact_env)
        .bind(&pool_envs)
        .bind(worker_id)
        .fetch_one(&mut *tx)
        .await?;
        snapshots.push(TenantQueueSnapshot {
            tenant_id,
            active_in_flight,
            last_served_at,
            oldest_queued_at,
            queued_count,
        });
    }

    let fifo_oldest_tenant = snapshots
        .iter()
        .filter(|s| s.queued_count > 0)
        .min_by_key(|s| (s.oldest_queued_at, s.tenant_id))
        .map(|s| s.tenant_id);

    let mut eligible_tenants: Vec<TenantQueueSnapshot> = Vec::new();
    for snap in snapshots {
        if snap.queued_count <= 0 {
            continue;
        }
        if snap.active_in_flight >= config.max_in_flight_per_tenant as i64 {
            global_worker_fairshare_metrics().record_tenant_bulkhead_rejection();
            continue;
        }
        eligible_tenants.push(snap);
    }
    eligible_tenants.sort_by_key(|s| (s.active_in_flight, s.last_served_at, s.tenant_id));

    for snap in eligible_tenants {
        let tenant_id = snap.tenant_id;
        let tenant_text = tenant_id.to_string();
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
            .bind(&tenant_text)
            .execute(&mut *tx)
            .await?;

        let candidate: Option<(Uuid, Uuid)> = sqlx::query_as(
            "WITH agent_stats AS (
                SELECT s.agent_id,
                       COUNT(*) FILTER (
                           WHERE j.status = 'running'
                             AND (j.lease_expires_at IS NULL OR j.lease_expires_at > now())
                       ) AS agent_active,
                       MAX(j.started_at) AS agent_last_served
                FROM session_loop_jobs j
                JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
                WHERE j.tenant_id = $1
                GROUP BY s.agent_id
             )
             SELECT j.id, j.session_id
             FROM session_loop_jobs j
             JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
             LEFT JOIN agent_stats a ON a.agent_id = s.agent_id
             WHERE j.tenant_id = $1
               AND j.status = 'queued'
               AND j.reason <> 'workflow.delegated_runtime.run'
               AND j.attempt_count < j.max_attempts
               AND COALESCE(a.agent_active, 0) < $2
               AND (NOT $3 OR j.session_id = ANY($4))
               AND (
                   $5 = 0
                   OR ($5 = 1 AND COALESCE(j.environment_id, s.environment_id) IS NULL)
                   OR ($5 = 2 AND COALESCE(j.environment_id, s.environment_id) = $6)
                   OR ($5 = 3 AND COALESCE(j.environment_id, s.environment_id) = ANY($7))
               )
               AND NOT EXISTS (
                   SELECT 1
                   FROM session_loop_jobs r
                   WHERE r.tenant_id = j.tenant_id
                     AND r.session_id = j.session_id
                     AND r.id <> j.id
                     AND r.status = 'running'
               )
               AND NOT EXISTS (
                   SELECT 1
                   FROM agent_versions v
                   WHERE v.id = s.agent_version_id
                     AND v.agent_id = s.agent_id
                     AND s.status = 'requires_action'
                     AND v.runtime_config ? 'readonly_wake'
               )
               AND NOT (
                   s.status NOT IN ('terminated', 'failed')
                   AND (
                       EXISTS (SELECT 1 FROM approvals a WHERE a.tenant_id = j.tenant_id AND a.session_id = j.session_id AND a.status = 'pending')
                       OR EXISTS (SELECT 1 FROM tool_calls tc WHERE tc.tenant_id = j.tenant_id AND tc.session_id = j.session_id AND tc.status IN ('running', 'waiting_approval', 'outcome_unknown'))
                       OR EXISTS (SELECT 1 FROM execution_jobs ej WHERE ej.tenant_id = j.tenant_id AND ej.session_id = j.session_id AND (ej.status NOT IN ('completed', 'failed', 'canceled') OR ej.finalization_details->>'stage' IN ('completion_pending', 'failure_pending')))
                   )
               )
               AND NOT EXISTS (
                   SELECT 1
                   FROM workflow_step_runs AS step
                   JOIN workflow_runs AS run
                     ON run.tenant_id = step.tenant_id
                    AND run.id = step.workflow_run_id
                   WHERE step.tenant_id = j.tenant_id
                     AND COALESCE(step.session_id, run.primary_session_id) = j.session_id
                     AND step.status = 'running'
                     AND step.claimed_by_worker IS DISTINCT FROM $8
                     AND step.lease_expires_at > now()
               )
             ORDER BY COALESCE(a.agent_active, 0) ASC,
                      COALESCE(a.agent_last_served, '1970-01-01T00:00:00Z'::timestamptz) ASC,
                      j.priority DESC,
                      j.enqueued_at ASC
             FOR UPDATE OF j SKIP LOCKED
             LIMIT 1",
        )
        .bind(tenant_id)
        .bind(config.max_in_flight_per_agent as i64)
        .bind(use_scope)
        .bind(&visible_sessions)
        .bind(env_mode)
        .bind(exact_env)
        .bind(&pool_envs)
        .bind(worker_id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some((job_id, session_id)) = candidate else {
            global_worker_fairshare_metrics().record_agent_bulkhead_rejection();
            continue;
        };

        // Acquire the same per-session advisory lock used by direct start_session_loop_job
        // (strict partial order: global -> tenant -> session) and re-verify full eligibility
        // before mutating the row.
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))",
        )
        .bind(tenant_id)
        .bind(session_id)
        .execute(&mut *tx)
        .await?;

        let paused: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM sessions s
             JOIN agent_versions v ON v.id=s.agent_version_id AND v.agent_id=s.agent_id
             WHERE s.tenant_id=$1 AND s.id=$2 AND s.status='requires_action'
               AND v.runtime_config ? 'readonly_wake')",
        )
        .bind(tenant_id)
        .bind(session_id)
        .fetch_one(&mut *tx)
        .await?;
        if paused {
            continue;
        }
        let pending: bool =
            sqlx::query_scalar(crate::store_session_threads::SESSION_PENDING_ACTIONS_SQL)
                .bind(tenant_id)
                .bind(session_id)
                .fetch_one(&mut *tx)
                .await?;
        if pending {
            continue;
        }
        let foreign_step: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM workflow_step_runs AS step JOIN workflow_runs AS run
             ON run.tenant_id = step.tenant_id AND run.id = step.workflow_run_id
             WHERE step.tenant_id = $1 AND COALESCE(step.session_id, run.primary_session_id) = $2
               AND step.status = 'running' AND step.claimed_by_worker IS DISTINCT FROM $3 AND step.lease_expires_at > now())",
        )
        .bind(tenant_id)
        .bind(session_id)
        .bind(worker_id)
        .fetch_one(&mut *tx)
        .await?;
        if foreign_step {
            continue;
        }

        let row = sqlx::query(
            "UPDATE session_loop_jobs
             SET status = 'running',
                 started_at = COALESCE(started_at, now()),
                 completed_at = NULL,
                 worker_id = $1,
                 lease_expires_at = now() + interval '5 minutes',
                 attempt_count = attempt_count + 1,
                 active_runner_token = NULL
             WHERE tenant_id = $2
               AND id = $3
               AND status = 'queued'
               AND NOT EXISTS (
                   SELECT 1
                   FROM session_loop_jobs running_job
                   WHERE running_job.tenant_id = session_loop_jobs.tenant_id
                     AND running_job.session_id = session_loop_jobs.session_id
                     AND running_job.id <> session_loop_jobs.id
                     AND running_job.status = 'running'
               )
             RETURNING id, session_id, environment_id, status, trigger_event_id,
                       pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                       enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                       attempt_count, max_attempts, last_error",
        )
        .bind(worker_id)
        .bind(tenant_id)
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some(row) = row {
            tx.commit().await?;
            if fifo_oldest_tenant.is_some_and(|oldest| oldest != tenant_id) {
                global_worker_fairshare_metrics().record_fair_share_reorder();
            }
            global_worker_fairshare_metrics().record_claim_succeeded();
            return Ok(Some((tenant_id, session_loop_job_from_row(row)?)));
        }
    }

    tx.rollback().await?;
    Ok(None)
}
