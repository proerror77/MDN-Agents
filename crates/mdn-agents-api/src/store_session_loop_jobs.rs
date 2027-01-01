use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use chrono::Utc;
use sqlx::{
    PgPool,
    postgres::{PgListener, PgPoolOptions},
};
use tokio::sync::{OnceCell, broadcast, mpsc, oneshot};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_events::POSTGRES_SESSION_EVENT_CHANNEL;
use crate::store_rows::session_loop_job_from_row;
use crate::worker_scheduler::DELEGATED_JOB_REASON;
use crate::{AppError, AppState, SessionLoopJob, SessionLoopJobStatus};

pub(crate) const POSTGRES_WORK_AVAILABLE_CHANNEL: &str = "mf_work_available";
pub(crate) const DEFAULT_ACTIVE_SESSION_LOOP_JOBS_LIMIT: usize = 256;

struct DelegatedDispatch {
    event_id: Uuid,
    step_id: Uuid,
    attempt_id: Uuid,
}

enum JobStart {
    RunnerToken(Uuid),
    Delegated(DelegatedDispatch),
}

#[derive(Debug, Clone)]
pub(crate) enum WorkerEnvironmentFilter {
    Any,
    UnscopedOnly,
    Exact(Uuid),
    Pool(Vec<Uuid>),
}

#[derive(Debug, Clone)]
pub(crate) struct WorkerSessionLoopJobScope {
    pub(crate) visible_session_ids: HashSet<Uuid>,
    pub(crate) environment_filter: WorkerEnvironmentFilter,
}

impl WorkerSessionLoopJobScope {
    fn matches(&self, job: &SessionLoopJob) -> bool {
        if !self.visible_session_ids.contains(&job.session_id) {
            return false;
        }
        match &self.environment_filter {
            WorkerEnvironmentFilter::Any => true,
            WorkerEnvironmentFilter::UnscopedOnly => job.environment_id.is_none(),
            WorkerEnvironmentFilter::Exact(env_id) => job.environment_id == Some(*env_id),
            WorkerEnvironmentFilter::Pool(pool_ids) => job
                .environment_id
                .is_some_and(|env_id| pool_ids.contains(&env_id)),
        }
    }
}
const WORK_NOTIFY_BROADCAST_CAPACITY: usize = 1024;

#[derive(Clone, Debug)]
pub(crate) struct PostgresWorkNotification {
    pub(crate) tenant_id: Option<Uuid>,
    pub(crate) tenant_simple: Option<String>,
}

impl PostgresWorkNotification {
    pub(crate) fn matches_tenant(&self, tenant_id: Uuid) -> bool {
        if let Some(id) = self.tenant_id {
            return id == tenant_id;
        }
        if let Some(ref simple) = self.tenant_simple {
            return *simple == tenant_id.simple().to_string();
        }
        // Unscoped notification on mf_work_available wakes all workers.
        true
    }
}

pub(crate) struct PostgresWorkNotifyHub {
    notifications: broadcast::Sender<PostgresWorkNotification>,
    listen_tx: mpsc::UnboundedSender<(String, oneshot::Sender<()>)>,
    subscribed_channels: Mutex<HashSet<String>>,
    alive: Arc<AtomicBool>,
    connect_fingerprint: String,
}

struct WorkHubAliveGuard(Arc<AtomicBool>);

impl Drop for WorkHubAliveGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn pool_connect_fingerprint(pool: &PgPool) -> String {
    let opts = pool.connect_options();
    format!(
        "{}:{}:{}",
        opts.get_host(),
        opts.get_port(),
        opts.get_database().unwrap_or_default()
    )
}

fn parse_work_notification(channel: &str, payload: &str) -> PostgresWorkNotification {
    if let Some(rest) = channel.strip_prefix("mf_queue_") {
        let trimmed = rest.trim();
        if !trimmed.is_empty() {
            return PostgresWorkNotification {
                tenant_id: Uuid::parse_str(trimmed).ok(),
                tenant_simple: Some(trimmed.to_string()),
            };
        }
    }
    let candidate = payload
        .split(':')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let tenant_id = candidate.and_then(|raw| Uuid::parse_str(raw).ok());
    PostgresWorkNotification {
        tenant_id,
        tenant_simple: None,
    }
}

async fn spawn_postgres_work_notify_hub(
    pool: &PgPool,
) -> Result<Arc<PostgresWorkNotifyHub>, AppError> {
    let fingerprint = pool_connect_fingerprint(pool);
    let listener_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let mut listener = PgListener::connect_with(&listener_pool).await?;
    listener.listen(POSTGRES_WORK_AVAILABLE_CHANNEL).await?;
    listener.listen(POSTGRES_SESSION_EVENT_CHANNEL).await?;

    let mut initial_channels = HashSet::new();
    initial_channels.insert(POSTGRES_WORK_AVAILABLE_CHANNEL.to_string());
    initial_channels.insert(POSTGRES_SESSION_EVENT_CHANNEL.to_string());

    let (notifications, _) = broadcast::channel(WORK_NOTIFY_BROADCAST_CAPACITY);
    let (listen_tx, listen_rx) = mpsc::unbounded_channel();
    let alive = Arc::new(AtomicBool::new(true));

    tokio::spawn(run_postgres_work_notify_hub(
        listener,
        notifications.clone(),
        listen_rx,
        WorkHubAliveGuard(alive.clone()),
    ));

    Ok(Arc::new(PostgresWorkNotifyHub {
        notifications,
        listen_tx,
        subscribed_channels: Mutex::new(initial_channels),
        alive,
        connect_fingerprint: fingerprint,
    }))
}

async fn run_postgres_work_notify_hub(
    mut listener: PgListener,
    notifications: broadcast::Sender<PostgresWorkNotification>,
    mut listen_rx: mpsc::UnboundedReceiver<(String, oneshot::Sender<()>)>,
    _alive_guard: WorkHubAliveGuard,
) {
    loop {
        tokio::select! {
            biased;
            maybe_cmd = listen_rx.recv() => {
                let Some((channel, ack)) = maybe_cmd else {
                    break;
                };
                if let Err(error) = listener.listen(&channel).await {
                    tracing::warn!(%error, %channel, "PostgresWorkNotifyHub failed to listen on channel");
                }
                let _ = ack.send(());
            }
            recv_res = listener.recv() => {
                match recv_res {
                    Ok(notification) => {
                        let parsed = parse_work_notification(
                            notification.channel(),
                            notification.payload(),
                        );
                        let _ = notifications.send(parsed);
                    }
                    Err(error) => {
                        tracing::warn!(%error, "PostgresWorkNotifyHub listener recv error; waking subscribers");
                        let _ = notifications.send(PostgresWorkNotification {
                            tenant_id: None,
                            tenant_simple: None,
                        });
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            }
        }
    }
}

pub(crate) async fn postgres_work_notify_hub(
    pool: &PgPool,
) -> Result<Arc<PostgresWorkNotifyHub>, AppError> {
    static PRIMARY_HUB: OnceCell<Arc<PostgresWorkNotifyHub>> = OnceCell::const_new();
    static FALLBACK_HUB: OnceLock<tokio::sync::Mutex<Option<Arc<PostgresWorkNotifyHub>>>> =
        OnceLock::new();

    let desired_fp = pool_connect_fingerprint(pool);
    let primary = PRIMARY_HUB
        .get_or_try_init(|| spawn_postgres_work_notify_hub(pool))
        .await?;
    if primary.alive.load(Ordering::Acquire) && primary.connect_fingerprint == desired_fp {
        return Ok(primary.clone());
    }

    let fallback_mutex = FALLBACK_HUB.get_or_init(|| tokio::sync::Mutex::new(None));
    let mut guard = fallback_mutex.lock().await;
    if let Some(existing) = guard.as_ref()
        && existing.alive.load(Ordering::Acquire)
        && existing.connect_fingerprint == desired_fp
    {
        return Ok(existing.clone());
    }
    let fresh = spawn_postgres_work_notify_hub(pool).await?;
    *guard = Some(fresh.clone());
    Ok(fresh)
}

impl PostgresWorkNotifyHub {
    pub(crate) async fn ensure_channel(&self, channel: &str) {
        let trimmed = channel.trim();
        if trimmed.is_empty() {
            return;
        }
        {
            let guard = self
                .subscribed_channels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if guard.contains(trimmed) {
                return;
            }
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.listen_tx.send((trimmed.to_string(), ack_tx)).is_ok()
            && tokio::time::timeout(Duration::from_millis(500), ack_rx)
                .await
                .is_ok()
        {
            let mut guard = self
                .subscribed_channels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.insert(trimmed.to_string());
        }
    }
}

fn memory_work_broadcaster() -> &'static broadcast::Sender<Uuid> {
    static TX: OnceLock<broadcast::Sender<Uuid>> = OnceLock::new();
    TX.get_or_init(|| {
        let (tx, _) = broadcast::channel(WORK_NOTIFY_BROADCAST_CAPACITY);
        tx
    })
}

pub(crate) fn notify_memory_work_available(tenant_id: Uuid) {
    let _ = memory_work_broadcaster().send(tenant_id);
}

pub(crate) async fn notify_postgres_work_available(
    pool: &PgPool,
    tenant_id: Uuid,
    kind: &str,
    resource_id: Uuid,
) {
    let payload = format!("{tenant_id}:{kind}:{resource_id}");
    let tenant_channel = format!("mf_queue_{}", tenant_id.simple());
    let resource_str = resource_id.to_string();
    let _ = sqlx::query("SELECT pg_notify($1, $2), pg_notify($3, $4)")
        .bind(POSTGRES_WORK_AVAILABLE_CHANNEL)
        .bind(&payload)
        .bind(&tenant_channel)
        .bind(&resource_str)
        .execute(pool)
        .await;
}

pub(crate) async fn notify_state_work_available(state: &AppState, kind: &str, resource_id: Uuid) {
    let tenant_id = state.current_tenant_id();
    match &state.store {
        StoreBackend::Memory(_) => notify_memory_work_available(tenant_id),
        StoreBackend::Postgres(pool) => {
            notify_postgres_work_available(pool, tenant_id, kind, resource_id).await;
        }
    }
}

pub(crate) enum WorkNotificationSubscription {
    Memory {
        tenant_id: Uuid,
        receiver: broadcast::Receiver<Uuid>,
    },
    Postgres {
        _hub: Arc<PostgresWorkNotifyHub>,
        tenant_id: Uuid,
        receiver: broadcast::Receiver<PostgresWorkNotification>,
    },
}

impl WorkNotificationSubscription {
    pub(crate) fn drain_pending(&mut self) {
        match self {
            Self::Memory { receiver, .. } => {
                while matches!(
                    receiver.try_recv(),
                    Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_))
                ) {}
            }
            Self::Postgres { receiver, .. } => {
                while matches!(
                    receiver.try_recv(),
                    Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_))
                ) {}
            }
        }
    }

    pub(crate) async fn wait_or_timeout(&mut self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline - now;
            match self {
                Self::Memory {
                    tenant_id,
                    receiver,
                } => match tokio::time::timeout(remaining, receiver.recv()).await {
                    Ok(Ok(notified_tenant)) if notified_tenant == *tenant_id => return true,
                    Ok(Ok(_)) => continue,
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => return true,
                    Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return false,
                },
                Self::Postgres {
                    tenant_id,
                    receiver,
                    ..
                } => match tokio::time::timeout(remaining, receiver.recv()).await {
                    Ok(Ok(notif)) if notif.matches_tenant(*tenant_id) => return true,
                    Ok(Ok(_)) => continue,
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => return true,
                    Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return false,
                },
            }
        }
    }
}

pub(crate) async fn subscribe_work_notifications_for_tenant(
    state: &AppState,
    tenant_id: Uuid,
) -> Result<WorkNotificationSubscription, AppError> {
    match &state.store {
        StoreBackend::Memory(_) => Ok(WorkNotificationSubscription::Memory {
            tenant_id,
            receiver: memory_work_broadcaster().subscribe(),
        }),
        StoreBackend::Postgres(pool) => {
            let hub = postgres_work_notify_hub(pool).await?;
            let receiver = hub.notifications.subscribe();
            let tenant_channel = format!("mf_queue_{}", tenant_id.simple());
            hub.ensure_channel(&tenant_channel).await;
            Ok(WorkNotificationSubscription::Postgres {
                _hub: hub,
                tenant_id,
                receiver,
            })
        }
    }
}

pub(crate) async fn wait_for_postgres_work_notification(
    pool: &PgPool,
    tenant_id: Uuid,
    extra_channel: Option<&str>,
    timeout: Duration,
) -> bool {
    let Ok(hub) = postgres_work_notify_hub(pool).await else {
        tokio::time::sleep(timeout).await;
        return false;
    };
    let receiver = hub.notifications.subscribe();
    if let Some(ch) = extra_channel {
        hub.ensure_channel(ch).await;
    }
    let mut sub = WorkNotificationSubscription::Postgres {
        _hub: hub,
        tenant_id,
        receiver,
    };
    sub.wait_or_timeout(timeout).await
}

pub(crate) fn memory_loop_high_watermark(
    store: &crate::store_backend::MemoryStore,
    session_id: Uuid,
) -> Option<i64> {
    store
        .session_loop_jobs
        .values()
        .filter(|job| job.session_id == session_id)
        .filter_map(|job| {
            [
                job.processed_event_seq,
                job.pending_event_seq_end.filter(|_| {
                    matches!(
                        job.status,
                        SessionLoopJobStatus::Queued | SessionLoopJobStatus::Running
                    )
                }),
            ]
            .into_iter()
            .flatten()
            .max()
        })
        .max()
}

pub(crate) fn queued_loop_job(
    session_id: Uuid,
    environment_id: Option<Uuid>,
    trigger_event_id: Option<Uuid>,
    reason: &str,
    pending_event_seq_start: Option<i64>,
    pending_event_seq_end: Option<i64>,
    cursor_high_watermark: Option<i64>,
) -> SessionLoopJob {
    SessionLoopJob {
        id: Uuid::new_v4(),
        session_id,
        environment_id,
        status: SessionLoopJobStatus::Queued,
        trigger_event_id,
        pending_event_seq_start,
        pending_event_seq_end,
        processed_event_seq: cursor_high_watermark,
        reason: reason.to_string(),
        enqueued_at: Utc::now(),
        started_at: None,
        completed_at: None,
        worker_id: None,
        lease_expires_at: None,
        attempt_count: 0,
        max_attempts: 3,
        last_error: None,
    }
}

pub(crate) fn enqueue_memory_loop_job(
    store: &mut crate::store_backend::MemoryStore,
    job: SessionLoopJob,
) -> SessionLoopJob {
    if let Some(existing) = store.session_loop_jobs.values_mut().find(|existing| {
        existing.session_id == job.session_id && existing.status == SessionLoopJobStatus::Queued
    }) {
        existing.trigger_event_id = job.trigger_event_id;
        if let Some(seq_start) = job.pending_event_seq_start
            && existing
                .pending_event_seq_start
                .is_none_or(|existing_start| seq_start < existing_start)
        {
            existing.pending_event_seq_start = Some(seq_start);
            existing.processed_event_seq = Some(seq_start.saturating_sub(1));
        }
        existing.pending_event_seq_end =
            max_optional_i64(existing.pending_event_seq_end, job.pending_event_seq_end);
        existing.reason = job.reason;
        return existing.clone();
    }
    store.session_loop_jobs.insert(job.id, job.clone());
    job
}

pub(crate) fn project_wake_memory(
    store: &mut crate::store_backend::MemoryStore,
    event: &crate::SessionEvent,
) -> Result<Option<Uuid>, AppError> {
    use crate::readonly_wake::busy;
    let id = event.session_id;
    let session = store
        .sessions
        .get(&id)
        .ok_or_else(|| AppError::not_found("session not found"))?;
    let mut cursor = None;
    let mut covered = false;
    for job in store
        .session_loop_jobs
        .values()
        .filter(|job| job.session_id == id)
    {
        match job.status {
            SessionLoopJobStatus::Completed => {
                cursor = max_optional_i64(cursor, job.processed_event_seq)
            }
            SessionLoopJobStatus::Queued | SessionLoopJobStatus::Running => {
                covered |= job
                    .pending_event_seq_start
                    .is_some_and(|start| start <= event.seq)
                    && job
                        .pending_event_seq_end
                        .is_some_and(|end| end >= event.seq);
            }
            SessionLoopJobStatus::Failed => {}
        }
    }
    if covered || cursor.is_some_and(|seq| seq >= event.seq) {
        return Ok(None);
    }
    if !matches!(
        session.status,
        crate::SessionStatus::Idle
            | crate::SessionStatus::Rescheduling
            | crate::SessionStatus::Running
    ) {
        return Err(busy());
    }
    let job = queued_loop_job(
        id,
        session.environment_id,
        Some(event.id),
        &event.event_type,
        Some(cursor.unwrap_or(0) + 1),
        Some(event.seq),
        cursor,
    );
    Ok(Some(enqueue_memory_loop_job(store, job).id))
}

pub(crate) async fn project_wake_tx(
    conn: &mut sqlx::PgConnection,
    tenant: Uuid,
    event: &crate::SessionEvent,
) -> Result<Option<Uuid>, AppError> {
    use crate::readonly_wake::busy;
    let id = event.session_id;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
                    .bind(tenant).bind(id).execute(&mut *conn).await?;
    let available:bool=sqlx::query_scalar(
                    "SELECT status IN ('idle','rescheduling','running') FROM sessions WHERE tenant_id=$1 AND id=$2 FOR SHARE")
                    .bind(tenant).bind(id).fetch_one(&mut *conn).await?;
    let (covered, cursor): (bool, Option<i64>) = sqlx::query_as(
                    "SELECT COUNT(*) FILTER (WHERE status IN ('queued','running')
                               AND $3 BETWEEN pending_event_seq_start AND pending_event_seq_end) > 0,
                            MAX(processed_event_seq) FILTER (WHERE status='completed')
                     FROM session_loop_jobs WHERE tenant_id=$1 AND session_id=$2",
                )
                .bind(tenant).bind(id).bind(event.seq)
                .fetch_one(&mut *conn).await?;
    if covered || cursor.is_some_and(|seq| seq >= event.seq) {
        return Ok(None);
    }
    if !available {
        return Err(busy());
    }
    let job_id:Uuid=sqlx::query_scalar(
                    "INSERT INTO session_loop_jobs
                         (id,tenant_id,session_id,environment_id,trigger_event_id,reason,
                          pending_event_seq_start,pending_event_seq_end,processed_event_seq)
                     SELECT $3,$1,$2,environment_id,$4,$5,$6,$7,$8 FROM sessions
                     WHERE tenant_id=$1 AND id=$2
                     ON CONFLICT (tenant_id,session_id) WHERE status='queued'
                     DO UPDATE SET trigger_event_id=EXCLUDED.trigger_event_id,
                         pending_event_seq_start=EXCLUDED.pending_event_seq_start,
                         pending_event_seq_end=GREATEST(session_loop_jobs.pending_event_seq_end,EXCLUDED.pending_event_seq_end),
                         processed_event_seq=EXCLUDED.processed_event_seq
                     RETURNING id")
                    .bind(tenant).bind(id).bind(Uuid::new_v4()).bind(event.id).bind(&event.event_type)
                    .bind(cursor.unwrap_or(0)+1).bind(event.seq).bind(cursor)
                    .fetch_one(&mut *conn).await?;
    Ok(Some(job_id))
}

impl AppState {
    /// Admission and claim share the memory write lock or the Postgres session lock.
    /// An exact queued/running window acknowledges delivery, not consumption. Only
    /// completed windows advance the cursor, so a pause retains any unfinished prefix.
    pub(crate) async fn project_readonly_wake(
        &self,
        event: &crate::SessionEvent,
    ) -> Result<(), AppError> {
        let tenant = self.current_tenant_id();
        let id = event.session_id;
        // A repair projection of an existing event can race the same revocation as HTTP ingress.
        let version = self.agent_version_for_session(id).await?;
        let (_, expected, _) = crate::readonly_wake::authorized_ingress(self, id, &version).await?;
        let defaults = self.policy_defaults_for_task_grant(&expected).await?;
        let denied = || AppError::forbidden("read-only wake grant is no longer active");
        let check = |run: &crate::WorkflowRun, grant: &crate::TaskGrant| {
            if run.root_task_grant_id != Some(expected.id)
                || run.primary_session_id != id
                || grant.session_id != Some(id)
                || grant.workflow_run_id != run.id
                || !crate::readonly_wake::is_timed_per_wake(grant)
                || crate::store_workflows::task_grant_runtime_denial_with_defaults(
                    grant,
                    Utc::now(),
                    &defaults,
                )
                .is_some()
            {
                return Err(denied());
            }
            Ok(())
        };
        let job_id = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                check(
                    store
                        .workflow_runs
                        .get(&expected.workflow_run_id)
                        .ok_or_else(denied)?,
                    store.task_grants.get(&expected.id).ok_or_else(denied)?,
                )?;
                project_wake_memory(&mut store, event)?
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
                    .bind(tenant).bind(id).execute(&mut *tx).await?;
                let (run, _, grant) = crate::store_workflows::lock_wake_rows(
                    &mut tx,
                    tenant,
                    expected.workflow_run_id,
                    id,
                    expected.id,
                )
                .await?;
                check(&run, &grant)?;
                let result = project_wake_tx(&mut tx, tenant, event).await?;
                tx.commit().await?;
                result
            }
        };
        let Some(job_id) = job_id else {
            return Ok(());
        };
        notify_state_work_available(self, "session_loop", job_id).await;
        self.append_event(
            "system",
            Some(job_id),
            id,
            "session.loop.queued",
            serde_json::json!({
                "session_loop_job_id":job_id,"reason":event.event_type,"status":"queued"
            }),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn enqueue_session_loop_job(
        &self,
        session_id: Uuid,
        trigger_event_id: Option<Uuid>,
        reason: &str,
    ) -> Result<SessionLoopJob, AppError> {
        self.enqueue_session_loop_job_from(session_id, trigger_event_id, reason, None)
            .await
    }

    pub(crate) async fn enqueue_session_loop_job_from(
        &self,
        session_id: Uuid,
        trigger_event_id: Option<Uuid>,
        reason: &str,
        pending_event_seq_start_floor: Option<i64>,
    ) -> Result<SessionLoopJob, AppError> {
        let session = self.get_session(session_id).await?;
        let pending_event_seq_end = self
            .session_loop_trigger_event_seq(session_id, trigger_event_id)
            .await?;
        let mut cursor_high_watermark = match self
            .session_loop_cursor_high_watermark(session_id)
            .await?
        {
            Some(seq) => Some(seq),
            None => match (pending_event_seq_start_floor, pending_event_seq_end) {
                (Some(seq_start), _) => Some(seq_start.saturating_sub(1)),
                (None, Some(seq_end)) => self.session_event_seq_before(session_id, seq_end).await?,
                (None, None) => None,
            },
        };
        if let Some(seq_start) = pending_event_seq_start_floor
            && cursor_high_watermark.is_some_and(|high_watermark| high_watermark >= seq_start)
        {
            cursor_high_watermark = Some(seq_start.saturating_sub(1));
        }
        let pending_event_seq_start = pending_event_seq_end.and_then(|seq_end| {
            let seq_start = pending_event_seq_start_floor
                .unwrap_or_else(|| cursor_high_watermark.unwrap_or(0) + 1);
            (seq_start <= seq_end).then_some(seq_start)
        });
        let job = queued_loop_job(
            session_id,
            session.environment_id,
            trigger_event_id,
            reason,
            pending_event_seq_start,
            pending_event_seq_end,
            cursor_high_watermark,
        );
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let updated = enqueue_memory_loop_job(&mut store, job);
                drop(store);
                notify_memory_work_available(self.current_tenant_id());
                Ok(updated)
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let row = sqlx::query(
                    "INSERT INTO session_loop_jobs
                        (id, tenant_id, session_id, environment_id, status, trigger_event_id,
                         pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                         enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                         attempt_count, max_attempts, last_error)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULL, NULL, NULL, NULL, $12, $13, NULL)
                     ON CONFLICT (tenant_id, session_id)
                     WHERE status = 'queued'
                     DO UPDATE SET trigger_event_id = EXCLUDED.trigger_event_id,
                                   pending_event_seq_start = CASE
                                       WHEN session_loop_jobs.pending_event_seq_start IS NULL THEN EXCLUDED.pending_event_seq_start
                                       WHEN EXCLUDED.pending_event_seq_start IS NULL THEN session_loop_jobs.pending_event_seq_start
                                       ELSE LEAST(session_loop_jobs.pending_event_seq_start, EXCLUDED.pending_event_seq_start)
                                   END,
                                   pending_event_seq_end = NULLIF(GREATEST(COALESCE(session_loop_jobs.pending_event_seq_end, 0), COALESCE(EXCLUDED.pending_event_seq_end, 0)), 0),
                                   processed_event_seq = CASE
                                       WHEN EXCLUDED.pending_event_seq_start IS NOT NULL
                                        AND (session_loop_jobs.pending_event_seq_start IS NULL
                                             OR EXCLUDED.pending_event_seq_start < session_loop_jobs.pending_event_seq_start)
                                           THEN EXCLUDED.processed_event_seq
                                       ELSE session_loop_jobs.processed_event_seq
                                   END,
                                   reason = EXCLUDED.reason
                     RETURNING id, session_id, environment_id, status, trigger_event_id,
                               pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                               enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                               attempt_count, max_attempts, last_error",
                )
                .bind(job.id)
                .bind(tenant_id)
                .bind(job.session_id)
                .bind(job.environment_id)
                .bind(job.status.as_str())
                .bind(job.trigger_event_id)
                .bind(job.pending_event_seq_start)
                .bind(job.pending_event_seq_end)
                .bind(job.processed_event_seq)
                .bind(&job.reason)
                .bind(job.enqueued_at)
                .bind(job.attempt_count)
                .bind(job.max_attempts)
                .fetch_one(pool)
                .await?;
                let enqueued = session_loop_job_from_row(row)?;
                notify_postgres_work_available(pool, tenant_id, "session_loop", enqueued.id).await;
                Ok(enqueued)
            }
        }
    }

    pub(crate) async fn list_session_loop_jobs(&self) -> Result<Vec<SessionLoopJob>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut jobs: Vec<_> = inner
                    .read()
                    .await
                    .session_loop_jobs
                    .values()
                    .cloned()
                    .collect();
                jobs.sort_by_key(|job| job.enqueued_at);
                Ok(jobs)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, environment_id, status, trigger_event_id,
                            pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                            enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                            attempt_count, max_attempts, last_error
                     FROM session_loop_jobs
                     WHERE tenant_id = $1
                     ORDER BY enqueued_at ASC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(session_loop_job_from_row).collect()
            }
        }
    }

    /// Targeted worker discovery query returning only active (`running` + `queued`)
    /// jobs via `idx_session_loop_jobs_tenant_status` with `LIMIT`, avoiding full-table
    /// historical scans of `completed` and `failed` rows.
    pub(crate) async fn list_active_session_loop_jobs_scoped(
        &self,
        scope: &WorkerSessionLoopJobScope,
        limit: usize,
    ) -> Result<Vec<SessionLoopJob>, AppError> {
        let capped_limit = limit.clamp(1, 2_048);
        if scope.visible_session_ids.is_empty() {
            return Ok(Vec::new());
        }
        if let WorkerEnvironmentFilter::Pool(pool_ids) = &scope.environment_filter
            && pool_ids.is_empty()
        {
            return Ok(Vec::new());
        }

        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut running: Vec<_> = store
                    .session_loop_jobs
                    .values()
                    .filter(|job| job.status == SessionLoopJobStatus::Running && scope.matches(job))
                    .cloned()
                    .collect();
                running.sort_by_key(|job| job.enqueued_at);
                running.truncate(capped_limit);

                let mut queued: Vec<_> = store
                    .session_loop_jobs
                    .values()
                    .filter(|job| job.status == SessionLoopJobStatus::Queued && scope.matches(job))
                    .cloned()
                    .collect();
                queued.sort_by_key(|job| job.enqueued_at);
                queued.truncate(capped_limit);

                running.extend(queued);
                running.sort_by_key(|job| job.enqueued_at);
                Ok(running)
            }
            StoreBackend::Postgres(pool) => {
                let visible_vec: Vec<Uuid> = scope.visible_session_ids.iter().copied().collect();
                let (env_mode, exact_env, pool_envs): (i16, Option<Uuid>, Vec<Uuid>) =
                    match &scope.environment_filter {
                        WorkerEnvironmentFilter::Any => (0, None, Vec::new()),
                        WorkerEnvironmentFilter::UnscopedOnly => (1, None, Vec::new()),
                        WorkerEnvironmentFilter::Exact(env_id) => (2, Some(*env_id), Vec::new()),
                        WorkerEnvironmentFilter::Pool(ids) => (3, None, ids.clone()),
                    };
                let rows = sqlx::query(
                    "SELECT id, session_id, environment_id, status, trigger_event_id,
                            pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                            enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                            attempt_count, max_attempts, last_error
                     FROM (
                         (
                             SELECT id, session_id, environment_id, status, trigger_event_id,
                                    pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                    enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                    attempt_count, max_attempts, last_error
                             FROM session_loop_jobs
                             WHERE tenant_id = $1
                               AND status = 'running'
                               AND session_id = ANY($3)
                               AND (
                                   $4 = 0
                                   OR ($4 = 1 AND environment_id IS NULL)
                                   OR ($4 = 2 AND environment_id = $5)
                                   OR ($4 = 3 AND environment_id = ANY($6))
                               )
                             ORDER BY enqueued_at ASC
                             LIMIT $2
                         )
                         UNION ALL
                         (
                             SELECT id, session_id, environment_id, status, trigger_event_id,
                                    pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                    enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                    attempt_count, max_attempts, last_error
                             FROM session_loop_jobs
                             WHERE tenant_id = $1
                               AND status = 'queued'
                               AND session_id = ANY($3)
                               AND (
                                   $4 = 0
                                   OR ($4 = 1 AND environment_id IS NULL)
                                   OR ($4 = 2 AND environment_id = $5)
                                   OR ($4 = 3 AND environment_id = ANY($6))
                               )
                             ORDER BY enqueued_at ASC
                             LIMIT $2
                         )
                     ) AS active_jobs
                     ORDER BY enqueued_at ASC",
                )
                .bind(self.current_tenant_id())
                .bind(capped_limit as i64)
                .bind(&visible_vec)
                .bind(env_mode)
                .bind(exact_env)
                .bind(&pool_envs)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(session_loop_job_from_row).collect()
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn list_active_session_loop_jobs(
        &self,
        limit: usize,
    ) -> Result<Vec<SessionLoopJob>, AppError> {
        let capped_limit = limit.clamp(1, 2_048);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut running: Vec<_> = store
                    .session_loop_jobs
                    .values()
                    .filter(|job| job.status == SessionLoopJobStatus::Running)
                    .cloned()
                    .collect();
                running.sort_by_key(|job| job.enqueued_at);
                running.truncate(capped_limit);

                let mut queued: Vec<_> = store
                    .session_loop_jobs
                    .values()
                    .filter(|job| job.status == SessionLoopJobStatus::Queued)
                    .cloned()
                    .collect();
                queued.sort_by_key(|job| job.enqueued_at);
                queued.truncate(capped_limit);

                running.extend(queued);
                running.sort_by_key(|job| job.enqueued_at);
                Ok(running)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, environment_id, status, trigger_event_id,
                            pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                            enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                            attempt_count, max_attempts, last_error
                     FROM (
                         (
                             SELECT id, session_id, environment_id, status, trigger_event_id,
                                    pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                    enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                    attempt_count, max_attempts, last_error
                             FROM session_loop_jobs
                             WHERE tenant_id = $1 AND status = 'running'
                             ORDER BY enqueued_at ASC
                             LIMIT $2
                         )
                         UNION ALL
                         (
                             SELECT id, session_id, environment_id, status, trigger_event_id,
                                    pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                    enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                    attempt_count, max_attempts, last_error
                             FROM session_loop_jobs
                             WHERE tenant_id = $1 AND status = 'queued'
                             ORDER BY enqueued_at ASC
                             LIMIT $2
                         )
                     ) AS active_jobs
                     ORDER BY enqueued_at ASC",
                )
                .bind(self.current_tenant_id())
                .bind(capped_limit as i64)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(session_loop_job_from_row).collect()
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn list_claimable_session_loop_jobs(
        &self,
        now: chrono::DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<SessionLoopJob>, AppError> {
        let capped_limit = limit.clamp(1, 2_048);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut jobs: Vec<_> = inner
                    .read()
                    .await
                    .session_loop_jobs
                    .values()
                    .filter(|job| crate::worker_daemon::session_loop_job_ready_for_worker(job, now))
                    .cloned()
                    .collect();
                jobs.sort_by_key(|job| job.enqueued_at);
                jobs.truncate(capped_limit);
                Ok(jobs)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, environment_id, status, trigger_event_id,
                            pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                            enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                            attempt_count, max_attempts, last_error
                     FROM (
                         (
                             SELECT id, session_id, environment_id, status, trigger_event_id,
                                    pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                    enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                    attempt_count, max_attempts, last_error
                             FROM session_loop_jobs
                             WHERE tenant_id = $1
                               AND status = 'running'
                               AND (attempt_count < max_attempts OR reason = 'workflow.delegated_runtime.run')
                               AND (lease_expires_at IS NULL OR lease_expires_at <= $2)
                             ORDER BY enqueued_at ASC
                             LIMIT $3
                         )
                         UNION ALL
                         (
                             SELECT id, session_id, environment_id, status, trigger_event_id,
                                    pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                    enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                    attempt_count, max_attempts, last_error
                             FROM session_loop_jobs
                             WHERE tenant_id = $1
                               AND status = 'queued'
                               AND reason <> 'workflow.delegated_runtime.run'
                               AND attempt_count < max_attempts
                             ORDER BY enqueued_at ASC
                             LIMIT $3
                         )
                     ) AS claimable_jobs
                     ORDER BY enqueued_at ASC
                     LIMIT $3",
                )
                .bind(self.current_tenant_id())
                .bind(now)
                .bind(capped_limit as i64)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(session_loop_job_from_row).collect()
            }
        }
    }

    /// Retire exhausted model jobs. Delegated jobs need their step settled
    /// by the scoped worker that discovers the expired lease.
    pub(crate) async fn expire_exhausted_session_loop_jobs(
        &self,
    ) -> Result<Vec<SessionLoopJob>, AppError> {
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut expired = Vec::new();
                for job in store.session_loop_jobs.values_mut() {
                    let lease_expired = job
                        .lease_expires_at
                        .is_none_or(|expires_at| expires_at <= now);
                    if job.status == SessionLoopJobStatus::Running
                        && lease_expired
                        && job.reason != DELEGATED_JOB_REASON
                        && job.attempt_count >= job.max_attempts
                    {
                        job.status = SessionLoopJobStatus::Failed;
                        job.completed_at = job.completed_at.or(Some(now));
                        job.lease_expires_at = None;
                        if job
                            .last_error
                            .as_deref()
                            .map(str::trim)
                            .is_none_or(str::is_empty)
                        {
                            job.last_error =
                                Some("session_loop_job_max_attempts_exceeded".to_string());
                        }
                        expired.push(job.clone());
                    }
                }
                Ok(expired)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "UPDATE session_loop_jobs
                     SET status = 'failed',
                         completed_at = COALESCE(completed_at, now()),
                         lease_expires_at = NULL,
                         last_error = COALESCE(NULLIF(last_error, ''), 'session_loop_job_max_attempts_exceeded')
                     WHERE tenant_id = $1
                       AND status = 'running'
                       AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                       AND reason <> 'workflow.delegated_runtime.run'
                       AND attempt_count >= max_attempts
                     RETURNING id, session_id, environment_id, status, trigger_event_id,
                               pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                               enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                               attempt_count, max_attempts, last_error",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(session_loop_job_from_row).collect()
            }
        }
    }

    pub(crate) async fn list_session_loop_jobs_for_session(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<SessionLoopJob>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut jobs: Vec<_> = inner
                    .read()
                    .await
                    .session_loop_jobs
                    .values()
                    .filter(|job| job.session_id == session_id)
                    .cloned()
                    .collect();
                jobs.sort_by_key(|job| job.enqueued_at);
                Ok(jobs)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, session_id, environment_id, status, trigger_event_id,
                            pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                            enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                            attempt_count, max_attempts, last_error
                     FROM session_loop_jobs
                     WHERE tenant_id = $1 AND session_id = $2
                     ORDER BY enqueued_at ASC",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(session_loop_job_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_session_loop_job(&self, id: Uuid) -> Result<SessionLoopJob, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .session_loop_jobs
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("session loop job not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, session_id, environment_id, status, trigger_event_id,
                            pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                            enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                            attempt_count, max_attempts, last_error
                     FROM session_loop_jobs
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                session_loop_job_from_row(row)
            }
        }
    }

    pub(crate) async fn start_session_loop_job(
        &self,
        id: Uuid,
        worker_id: &str,
    ) -> Result<SessionLoopJob, AppError> {
        self.update_session_loop_job_status(
            id,
            SessionLoopJobStatus::Running,
            Some(worker_id),
            None,
            None,
            None,
        )
        .await
    }

    pub(crate) async fn start_delegated_session_loop_job(
        &self,
        id: Uuid,
        worker_id: &str,
        dispatch_event_id: Uuid,
        step_id: Uuid,
        attempt_id: Uuid,
    ) -> Result<SessionLoopJob, AppError> {
        self.update_session_loop_job_status(
            id,
            SessionLoopJobStatus::Running,
            Some(worker_id),
            None,
            None,
            Some(JobStart::Delegated(DelegatedDispatch {
                event_id: dispatch_event_id,
                step_id,
                attempt_id,
            })),
        )
        .await
    }

    pub(crate) async fn start_session_loop_job_with_runner_token(
        &self,
        id: Uuid,
        worker_id: &str,
        runner_token: Uuid,
    ) -> Result<SessionLoopJob, AppError> {
        self.update_session_loop_job_status(
            id,
            SessionLoopJobStatus::Running,
            Some(worker_id),
            None,
            None,
            Some(JobStart::RunnerToken(runner_token)),
        )
        .await
    }

    pub(crate) async fn complete_session_loop_job(
        &self,
        id: Uuid,
        worker_id: &str,
        expected_attempt_count: i32,
    ) -> Result<SessionLoopJob, AppError> {
        self.update_session_loop_job_status(
            id,
            SessionLoopJobStatus::Completed,
            Some(worker_id),
            Some(expected_attempt_count),
            None,
            None,
        )
        .await
    }

    pub(crate) async fn renew_session_loop_job_lease(
        &self,
        id: Uuid,
        worker_id: &str,
        expected_attempt_count: i32,
        lease_seconds: i64,
    ) -> Result<SessionLoopJob, AppError> {
        if !(1..=86_400).contains(&lease_seconds) {
            return Err(AppError::bad_request(
                "session loop lease_seconds must be between 1 and 86400",
            ));
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let now = Utc::now();
                let job = store
                    .session_loop_jobs
                    .get_mut(&id)
                    .filter(|job| {
                        job.status == SessionLoopJobStatus::Running
                            && job.worker_id.as_deref() == Some(worker_id)
                            && job.attempt_count == expected_attempt_count
                            && job
                                .lease_expires_at
                                .is_some_and(|expires_at| expires_at > now)
                    })
                    .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                job.lease_expires_at = Some(now + chrono::Duration::seconds(lease_seconds));
                Ok(job.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE session_loop_jobs
                     SET lease_expires_at = now() + $1 * interval '1 second'
                     WHERE tenant_id = $2
                       AND id = $3
                       AND status = 'running'
                       AND worker_id = $4
                       AND attempt_count = $5
                       AND lease_expires_at > now()
                     RETURNING id, session_id, environment_id, status, trigger_event_id,
                               pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                               enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                               attempt_count, max_attempts, last_error",
                )
                .bind(lease_seconds)
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(worker_id)
                .bind(expected_attempt_count)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                session_loop_job_from_row(row)
            }
        }
    }

    pub(crate) async fn acquire_claimed_session_loop_job_runner(
        &self,
        id: Uuid,
        worker_id: &str,
        expected_attempt_count: i32,
        runner_token: Uuid,
        lease_seconds: i64,
    ) -> Result<SessionLoopJob, AppError> {
        if !(1..=86_400).contains(&lease_seconds) {
            return Err(AppError::bad_request(
                "session loop job lease_seconds must be between 1 and 86400",
            ));
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let now = Utc::now();
                let job = store
                    .session_loop_jobs
                    .get(&id)
                    .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                let live_lease = job
                    .lease_expires_at
                    .is_some_and(|expires_at| expires_at > now);
                if job.status == SessionLoopJobStatus::Running && live_lease {
                    if job.worker_id.as_deref() != Some(worker_id)
                        || job.attempt_count != expected_attempt_count
                        || store.session_loop_active_runners.contains_key(&id)
                    {
                        return Err(AppError::conflict(
                            "session loop job is already actively executing",
                        ));
                    }
                    store.session_loop_active_runners.insert(id, runner_token);
                    let job_mut = store
                        .session_loop_jobs
                        .get_mut(&id)
                        .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                    job_mut.lease_expires_at = Some(now + chrono::Duration::seconds(lease_seconds));
                    return Ok(job_mut.clone());
                }
                Err(AppError::not_found("session loop job not found"))
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let row = sqlx::query(
                    "UPDATE session_loop_jobs
                     SET active_runner_token = $1,
                         lease_expires_at = now() + $2 * interval '1 second'
                     WHERE tenant_id = $3
                       AND id = $4
                       AND status = 'running'
                       AND worker_id = $5
                       AND attempt_count = $6
                       AND lease_expires_at > now()
                       AND active_runner_token IS NULL
                     RETURNING id, session_id, environment_id, status, trigger_event_id,
                               pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                               enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                               attempt_count, max_attempts, last_error",
                )
                .bind(runner_token)
                .bind(lease_seconds)
                .bind(tenant_id)
                .bind(id)
                .bind(worker_id)
                .bind(expected_attempt_count)
                .fetch_optional(pool)
                .await?;
                if let Some(row) = row {
                    return session_loop_job_from_row(row);
                }
                let active: Option<bool> = sqlx::query_scalar(
                    "SELECT (status = 'running' AND (lease_expires_at IS NULL OR lease_expires_at > now()))
                     FROM session_loop_jobs
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(pool)
                .await?;
                if active == Some(true) {
                    return Err(AppError::conflict(
                        "session loop job is already actively executing",
                    ));
                }
                Err(AppError::not_found("session loop job not found"))
            }
        }
    }

    pub(crate) async fn release_claimed_session_loop_job_runner(
        &self,
        id: Uuid,
        runner_token: Uuid,
    ) -> Result<(), AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if store.session_loop_active_runners.get(&id) == Some(&runner_token) {
                    store.session_loop_active_runners.remove(&id);
                }
                Ok(())
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query(
                    "UPDATE session_loop_jobs
                     SET active_runner_token = NULL
                     WHERE tenant_id = $1
                       AND id = $2
                       AND active_runner_token = $3",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .bind(runner_token)
                .execute(pool)
                .await?;
                Ok(())
            }
        }
    }

    pub(crate) async fn fail_session_loop_job(
        &self,
        id: Uuid,
        worker_id: &str,
        expected_attempt_count: i32,
        error: &str,
    ) -> Result<SessionLoopJob, AppError> {
        self.update_session_loop_job_status(
            id,
            SessionLoopJobStatus::Failed,
            Some(worker_id),
            Some(expected_attempt_count),
            Some(error.to_string()),
            None,
        )
        .await
    }

    async fn update_session_loop_job_status(
        &self,
        id: Uuid,
        status: SessionLoopJobStatus,
        worker_id: Option<&str>,
        expected_attempt_count: Option<i32>,
        last_error: Option<String>,
        start: Option<JobStart>,
    ) -> Result<SessionLoopJob, AppError> {
        // Inputs can join a queued job. Restore the dispatch identity in
        // the same write that starts the adapter, leaving those events intact.
        let (runner_token, dispatch) = match start {
            Some(JobStart::RunnerToken(token)) => (Some(token), None),
            Some(JobStart::Delegated(dispatch)) => (None, Some(dispatch)),
            None => (None, None),
        };
        let pending_execution = if matches!(&self.store, StoreBackend::Memory(_))
            && status == SessionLoopJobStatus::Running
        {
            let job = self.get_session_loop_job(id).await?;
            self.execution_queue
                .list_for_session(job.session_id)
                .await?
                .iter()
                .any(crate::store_session_threads::execution_pending_for_model)
        } else {
            false
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if status == SessionLoopJobStatus::Running {
                    let now = Utc::now();
                    let bulkhead = crate::worker_fairshare::WorkerBulkheadConfig::from_env();
                    let session_id = store
                        .session_loop_jobs
                        .get(&id)
                        .ok_or_else(|| AppError::not_found("session loop job not found"))?
                        .session_id;
                    let target_agent_id = store.sessions.get(&session_id).map(|s| s.agent_id);
                    let active_tenant = store
                        .session_loop_jobs
                        .values()
                        .filter(|existing| {
                            existing.id != id
                                && existing.status == SessionLoopJobStatus::Running
                                && existing
                                    .lease_expires_at
                                    .is_none_or(|expires_at| expires_at > now)
                        })
                        .count();
                    if let Some(global_cap) = bulkhead.global_max_in_flight
                        && active_tenant >= global_cap
                    {
                        crate::worker_fairshare::global_worker_fairshare_metrics()
                            .record_global_pool_saturation();
                        return Err(AppError::too_many_requests(
                            "global worker bulkhead concurrency cap reached",
                        ));
                    }
                    if active_tenant >= bulkhead.max_in_flight_per_tenant {
                        crate::worker_fairshare::global_worker_fairshare_metrics()
                            .record_tenant_bulkhead_rejection();
                        return Err(AppError::too_many_requests(
                            "tenant worker bulkhead concurrency cap reached",
                        ));
                    }
                    if let Some(agent_id) = target_agent_id {
                        let active_agent = store
                            .session_loop_jobs
                            .values()
                            .filter(|existing| {
                                existing.id != id
                                    && existing.status == SessionLoopJobStatus::Running
                                    && existing
                                        .lease_expires_at
                                        .is_none_or(|expires_at| expires_at > now)
                                    && store
                                        .sessions
                                        .get(&existing.session_id)
                                        .is_some_and(|s| s.agent_id == agent_id)
                            })
                            .count();
                        if active_agent >= bulkhead.max_in_flight_per_agent {
                            crate::worker_fairshare::global_worker_fairshare_metrics()
                                .record_agent_bulkhead_rejection();
                            return Err(AppError::too_many_requests(
                                "agent worker bulkhead concurrency cap reached",
                            ));
                        }
                    }
                    for sibling in store.session_loop_jobs.values_mut() {
                        if sibling.id != id
                            && sibling.session_id == session_id
                            && sibling.status == SessionLoopJobStatus::Running
                            && sibling.reason != DELEGATED_JOB_REASON
                            && sibling
                                .lease_expires_at
                                .is_none_or(|expires_at| expires_at <= now)
                            && sibling.attempt_count >= sibling.max_attempts
                        {
                            sibling.status = SessionLoopJobStatus::Failed;
                            sibling.completed_at = sibling.completed_at.or(Some(now));
                            sibling.lease_expires_at = None;
                            if sibling
                                .last_error
                                .as_deref()
                                .map(str::trim)
                                .is_none_or(str::is_empty)
                            {
                                sibling.last_error =
                                    Some("session_loop_job_max_attempts_exceeded".to_string());
                            }
                        }
                    }
                    let job = store
                        .session_loop_jobs
                        .get(&id)
                        .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                    if (dispatch.is_some() && job.status != SessionLoopJobStatus::Queued)
                        || (dispatch.is_none() && job.reason == DELEGATED_JOB_REASON)
                    {
                        return Err(AppError::conflict(
                            "delegated job is reserved for its workflow",
                        ));
                    }
                    if let Some(s) = store.sessions.get(&job.session_id)
                        && s.status == crate::SessionStatus::RequiresAction
                        && store
                            .agent_versions
                            .get(&s.agent_id)
                            .is_some_and(|versions| {
                                versions.iter().any(|v| {
                                    Some(v.id) == s.agent_version_id
                                        && crate::readonly_wake::configured(v)
                                })
                            })
                    {
                        return Err(AppError::not_found("read-only wake is paused"));
                    }
                    let terminal = store.sessions.get(&job.session_id).is_some_and(|session| {
                        matches!(
                            session.status,
                            crate::SessionStatus::Terminated | crate::SessionStatus::Failed
                        )
                    });
                    if !terminal
                        && (pending_execution
                            || crate::store_session_threads::memory_session_has_pending_actions(
                                &store,
                                job.session_id,
                            ))
                    {
                        return Err(AppError::not_found(
                            "session is waiting for a tool action or approval",
                        ));
                    }
                    let lease_expired = matches!(job.status, SessionLoopJobStatus::Running)
                        && job
                            .lease_expires_at
                            .is_none_or(|expires_at| expires_at <= now);
                    let other_running_job = store.session_loop_jobs.values().any(|existing| {
                        existing.id != id
                            && existing.session_id == job.session_id
                            && existing.status == SessionLoopJobStatus::Running
                    });
                    let foreign_step = store.workflow_step_runs.values().any(|step| {
                        step.session_id.or_else(|| {
                            store
                                .workflow_runs
                                .get(&step.workflow_run_id)
                                .map(|run| run.primary_session_id)
                        }) == Some(job.session_id)
                            && step.status == "running"
                            && step.claimed_by_worker.as_deref() != worker_id
                            && step.lease_expires_at.is_some_and(|deadline| deadline > now)
                    });
                    if foreign_step {
                        return Err(AppError::not_found(
                            "session has a live workflow step owner",
                        ));
                    }
                    // A replacement can reuse both the worker name and the queued
                    // job. Only the attempt that still owns the step may start it.
                    if let Some(dispatch) = &dispatch
                        && !store
                            .workflow_step_runs
                            .get(&dispatch.step_id)
                            .is_some_and(|step| {
                                step.status == "running"
                                    && step.active_attempt_id == Some(dispatch.attempt_id)
                                    && step.claimed_by_worker.as_deref() == worker_id
                                    && step.claim_owner_version
                                        == crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION
                                    && step.lease_expires_at.is_some_and(|lease| lease > now)
                                    && step.session_id.or_else(|| {
                                        store
                                            .workflow_runs
                                            .get(&step.workflow_run_id)
                                            .map(|run| run.primary_session_id)
                                    }) == Some(session_id)
                            })
                    {
                        return Err(AppError::conflict("delegated attempt is no longer active"));
                    }
                    let exhausted_expired_lease = job.status == SessionLoopJobStatus::Running
                        && lease_expired
                        && job.reason != DELEGATED_JOB_REASON
                        && job.attempt_count >= job.max_attempts;
                    if exhausted_expired_lease {
                        if let Some(expired_job) = store.session_loop_jobs.get_mut(&id) {
                            expired_job.status = SessionLoopJobStatus::Failed;
                            expired_job.completed_at = expired_job.completed_at.or(Some(now));
                            expired_job.lease_expires_at = None;
                            if expired_job
                                .last_error
                                .as_deref()
                                .map(str::trim)
                                .is_none_or(str::is_empty)
                            {
                                expired_job.last_error =
                                    Some("session_loop_job_max_attempts_exceeded".to_string());
                            }
                        }
                        store.session_loop_active_runners.remove(&id);
                        return Err(AppError::not_found(
                            "session_loop_job_max_attempts_exceeded",
                        ));
                    }
                    let claimable = match job.status {
                        SessionLoopJobStatus::Queued => {
                            !other_running_job && job.attempt_count < job.max_attempts
                        }
                        SessionLoopJobStatus::Running => {
                            lease_expired && job.attempt_count < job.max_attempts
                        }
                        SessionLoopJobStatus::Completed | SessionLoopJobStatus::Failed => false,
                    };
                    let active_contention = (job.status == SessionLoopJobStatus::Running
                        && !lease_expired)
                        || (job.status == SessionLoopJobStatus::Queued
                            && job.attempt_count < job.max_attempts
                            && other_running_job);
                    if !claimable {
                        if runner_token.is_some() && active_contention {
                            return Err(AppError::conflict(
                                "session loop job is already actively claimed or blocked by a running session job",
                            ));
                        }
                        return Err(AppError::not_found("session loop job not found"));
                    }
                } else if matches!(
                    status,
                    SessionLoopJobStatus::Completed | SessionLoopJobStatus::Failed
                ) {
                    let now = Utc::now();
                    let job = store
                        .session_loop_jobs
                        .get(&id)
                        .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                    if job.status != SessionLoopJobStatus::Running
                        || job.worker_id.as_deref() != worker_id
                        || expected_attempt_count
                            .is_some_and(|expected| job.attempt_count != expected)
                        || !job
                            .lease_expires_at
                            .is_some_and(|expires_at| expires_at > now)
                    {
                        return Err(AppError::not_found("session loop job not found"));
                    }
                }
                let cloned = {
                    let job = store
                        .session_loop_jobs
                        .get_mut(&id)
                        .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                    apply_session_loop_job_status(job, status, worker_id, last_error);
                    if let Some(dispatch) = dispatch {
                        job.reason = DELEGATED_JOB_REASON.to_owned();
                        job.trigger_event_id = Some(dispatch.event_id);
                    }
                    job.clone()
                };
                if cloned.status == SessionLoopJobStatus::Running {
                    store
                        .session_loop_active_runners
                        .insert(id, runner_token.unwrap_or_else(Uuid::new_v4));
                } else {
                    store.session_loop_active_runners.remove(&id);
                }
                Ok(cloned)
            }
            StoreBackend::Postgres(pool) => {
                let row = match status {
                    SessionLoopJobStatus::Running => {
                        let mut tx = pool.begin().await?;
                        let tenant_id = self.current_tenant_id();
                        let tenant_text = tenant_id.to_string();
                        let bulkhead = crate::worker_fairshare::WorkerBulkheadConfig::from_env();
                        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
                            .bind(&tenant_text)
                            .execute(&mut *tx)
                            .await?;
                        // Strict partial lock order matching worker_fairshare.rs:
                        // global -> tenant -> session.
                        sqlx::query(
                            "SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:loop:global', 0))",
                        )
                        .execute(&mut *tx)
                        .await?;
                        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:loop:tenant:' || $1, 0))")
                            .bind(&tenant_text).execute(&mut *tx).await?;
                        if let Some(global_cap) = bulkhead.global_max_in_flight {
                            let active_global: i64 = sqlx::query_scalar(
                                "SELECT mandoforge_global_inflight_count('session_loop', $1)",
                            )
                            .bind(id)
                            .fetch_one(&mut *tx)
                            .await?;
                            if active_global >= global_cap as i64 {
                                tx.rollback().await?;
                                crate::worker_fairshare::global_worker_fairshare_metrics()
                                    .record_global_pool_saturation();
                                return Err(AppError::too_many_requests(
                                    "global worker bulkhead concurrency cap reached",
                                ));
                            }
                        }
                        let session_id: Uuid = sqlx::query_scalar("SELECT session_id FROM session_loop_jobs WHERE tenant_id = $1 AND id = $2")
                            .bind(tenant_id).bind(id).fetch_optional(&mut *tx).await?
                            .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
                            .bind(tenant_id).bind(session_id).execute(&mut *tx).await?;
                        let active_tenant: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM session_loop_jobs
                             WHERE tenant_id = $1 AND id <> $2 AND status = 'running'
                               AND (lease_expires_at IS NULL OR lease_expires_at > now())",
                        )
                        .bind(tenant_id)
                        .bind(id)
                        .fetch_one(&mut *tx)
                        .await?;
                        if active_tenant >= bulkhead.max_in_flight_per_tenant as i64 {
                            tx.rollback().await?;
                            crate::worker_fairshare::global_worker_fairshare_metrics()
                                .record_tenant_bulkhead_rejection();
                            return Err(AppError::too_many_requests(
                                "tenant worker bulkhead concurrency cap reached",
                            ));
                        }
                        let active_agent: Option<i64> = sqlx::query_scalar(
                            "SELECT COUNT(*)
                             FROM session_loop_jobs j
                             JOIN sessions s ON s.tenant_id = j.tenant_id AND s.id = j.session_id
                             WHERE j.tenant_id = $1
                               AND j.id <> $2
                               AND j.status = 'running'
                               AND (j.lease_expires_at IS NULL OR j.lease_expires_at > now())
                               AND s.agent_id = (
                                   SELECT agent_id FROM sessions WHERE tenant_id = $1 AND id = $3
                               )",
                        )
                        .bind(tenant_id)
                        .bind(id)
                        .bind(session_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                        if active_agent.is_some_and(|count| count >= bulkhead.max_in_flight_per_agent as i64) {
                            tx.rollback().await?;
                            crate::worker_fairshare::global_worker_fairshare_metrics()
                                .record_agent_bulkhead_rejection();
                            return Err(AppError::too_many_requests(
                                "agent worker bulkhead concurrency cap reached",
                            ));
                        }
                        let paused: bool = sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM sessions s
                             JOIN agent_versions v ON v.id=s.agent_version_id AND v.agent_id=s.agent_id
                             WHERE s.tenant_id=$1 AND s.id=$2 AND s.status='requires_action'
                               AND v.runtime_config ? 'readonly_wake')")
                            .bind(self.current_tenant_id()).bind(session_id).fetch_one(&mut *tx).await?;
                        if paused {return Err(AppError::not_found("read-only wake is paused"));}
                        let pending: bool = sqlx::query_scalar(crate::store_session_threads::SESSION_PENDING_ACTIONS_SQL)
                            .bind(self.current_tenant_id()).bind(session_id).fetch_one(&mut *tx).await?;
                        if pending { return Err(AppError::not_found("session is waiting for a tool action or approval")); }
                        let foreign_step: bool = sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM workflow_step_runs AS step JOIN workflow_runs AS run
                             ON run.tenant_id = step.tenant_id AND run.id = step.workflow_run_id
                             WHERE step.tenant_id = $1 AND COALESCE(step.session_id, run.primary_session_id) = $2
                               AND step.status = 'running' AND step.claimed_by_worker IS DISTINCT FROM $3 AND step.lease_expires_at > now())",
                        ).bind(self.current_tenant_id()).bind(session_id).bind(worker_id).fetch_one(&mut *tx).await?;
                        if foreign_step { return Err(AppError::not_found("session has a live workflow step owner")); }
                        sqlx::query(
                            "UPDATE session_loop_jobs
                             SET status = 'failed',
                                 completed_at = COALESCE(completed_at, now()),
                                 lease_expires_at = NULL,
                                 last_error = COALESCE(NULLIF(last_error, ''), 'session_loop_job_max_attempts_exceeded')
                             WHERE tenant_id = $1
                               AND session_id = $2
                               AND id <> $3
                               AND status = 'running'
                               AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                               AND reason <> 'workflow.delegated_runtime.run'
                               AND attempt_count >= max_attempts",
                        )
                        .bind(self.current_tenant_id())
                        .bind(session_id)
                        .bind(id)
                        .execute(&mut *tx)
                        .await?;
                        // Step claims take the same session lock. Use the wall
                        // clock because the lease may have expired while waiting.
                        if let Some(dispatch) = &dispatch {
                            sqlx::query(
                                "SELECT 1 FROM workflow_step_runs AS step JOIN workflow_runs AS run
                                   ON run.tenant_id = step.tenant_id AND run.id = step.workflow_run_id
                                 WHERE step.tenant_id = $1 AND COALESCE(step.session_id, run.primary_session_id) = $2
                                   AND step.id = $3 AND step.active_attempt_id = $4 AND step.status = 'running'
                                   AND step.claimed_by_worker = $5 AND step.claim_owner_version = $6
                                   AND step.lease_expires_at > clock_timestamp()
                                 FOR UPDATE OF step",
                            )
                            .bind(tenant_id)
                            .bind(session_id)
                            .bind(dispatch.step_id)
                            .bind(dispatch.attempt_id)
                            .bind(worker_id)
                            .bind(crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION)
                            .fetch_optional(&mut *tx)
                            .await?
                            .ok_or_else(|| AppError::conflict("delegated attempt is no longer active"))?;
                        }
                        let direct_runner_token = runner_token.unwrap_or_else(Uuid::new_v4);
                        let row = sqlx::query(
                        "UPDATE session_loop_jobs
                         SET status = 'running',
                             started_at = COALESCE(started_at, now()),
                             completed_at = NULL,
                             worker_id = $1,
                             lease_expires_at = now() + interval '5 minutes',
                             attempt_count = attempt_count + 1,
                             active_runner_token = $4,
                             reason = CASE WHEN $5::uuid IS NULL THEN reason ELSE $6 END,
                             trigger_event_id = COALESCE($5, trigger_event_id)
                         WHERE tenant_id = $2
                           AND id = $3
                           AND (($5 IS NULL AND reason <> $6) OR ($5 IS NOT NULL AND status = 'queued'))
                           AND attempt_count < max_attempts
                           AND (
                               (
                                   status = 'queued'
                                   AND NOT EXISTS (
                                       SELECT 1
                                       FROM session_loop_jobs running_job
                                       WHERE running_job.tenant_id = session_loop_jobs.tenant_id
                                         AND running_job.session_id = session_loop_jobs.session_id
                                         AND running_job.id <> session_loop_jobs.id
                                         AND running_job.status = 'running'
                                   )
                               )
                               OR (
                                   status = 'running'
                                   AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                                   AND attempt_count < max_attempts
                               )
                           )
                         RETURNING id, session_id, environment_id, status, trigger_event_id,
                                   pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                   enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                   attempt_count, max_attempts, last_error",
                    )
                    .bind(worker_id.unwrap_or("session-loop-worker"))
                    .bind(self.current_tenant_id())
                    .bind(id)
                    .bind(direct_runner_token)
                    .bind(dispatch.map(|d| d.event_id))
                    .bind(DELEGATED_JOB_REASON)
                    .fetch_optional(&mut *tx)
                    .await?;
                        if row.is_none() {
                            let exhausted = sqlx::query(
                                "UPDATE session_loop_jobs
                                 SET status = 'failed',
                                     completed_at = COALESCE(completed_at, now()),
                                     lease_expires_at = NULL,
                                     active_runner_token = NULL,
                                     last_error = COALESCE(NULLIF(last_error, ''), 'session_loop_job_max_attempts_exceeded')
                                 WHERE tenant_id = $1
                                   AND id = $2
                                   AND status = 'running'
                                   AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                                   AND reason <> 'workflow.delegated_runtime.run'
                                   AND attempt_count >= max_attempts",
                            )
                            .bind(self.current_tenant_id())
                            .bind(id)
                            .execute(&mut *tx)
                            .await?;
                            if exhausted.rows_affected() > 0 {
                                tx.commit().await?;
                                return Err(AppError::not_found(
                                    "session_loop_job_max_attempts_exceeded",
                                ));
                            }
                            // Explicit positive conflict classification: return 409 Conflict ONLY
                            // when the job is actively running (live lease) or runnable-queued but
                            // blocked by another running sibling on the same session. All terminal
                            // states (completed, failed), exhausted queued rows, and missing rows
                            // consistently return 404 Not Found.
                            let active_contention: Option<bool> = sqlx::query_scalar(
                                "SELECT (
                                     (status = 'running' AND (lease_expires_at IS NULL OR lease_expires_at > now()))
                                     OR (
                                         status = 'queued'
                                         AND attempt_count < max_attempts
                                         AND EXISTS (
                                             SELECT 1
                                             FROM session_loop_jobs r
                                             WHERE r.tenant_id = session_loop_jobs.tenant_id
                                               AND r.session_id = session_loop_jobs.session_id
                                               AND r.id <> session_loop_jobs.id
                                               AND r.status = 'running'
                                         )
                                     )
                                 )
                                 FROM session_loop_jobs
                                 WHERE tenant_id = $1 AND id = $2",
                            )
                            .bind(tenant_id)
                            .bind(id)
                            .fetch_optional(&mut *tx)
                            .await?;
                            tx.commit().await?;
                            if active_contention == Some(true) {
                                return Err(AppError::conflict(
                                    "session loop job is already actively claimed or blocked by a running session job",
                                ));
                            }
                            return Err(AppError::not_found("session loop job not found"));
                        }
                        tx.commit().await?;
                        row
                    },
                    SessionLoopJobStatus::Completed | SessionLoopJobStatus::Failed => {
                        let expected_attempt_count = expected_attempt_count.ok_or_else(|| {
                            AppError::bad_request("expected attempt_count is required")
                        })?;
                        sqlx::query(
                            "UPDATE session_loop_jobs
                             SET status = $1,
                                 completed_at = COALESCE(completed_at, now()),
                                 lease_expires_at = NULL,
                                 active_runner_token = NULL,
                                 processed_event_seq = CASE
                                     WHEN $1 = 'completed' THEN COALESCE(pending_event_seq_end, processed_event_seq)
                                     ELSE processed_event_seq
                                 END,
                                 last_error = COALESCE($2, last_error)
                             WHERE tenant_id = $3
                               AND id = $4
                               AND status = 'running'
                               AND worker_id = $5
                               AND attempt_count = $6
                               AND lease_expires_at > now()
                             RETURNING id, session_id, environment_id, status, trigger_event_id,
                                       pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                       enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                       attempt_count, max_attempts, last_error",
                        )
                        .bind(status.as_str())
                        .bind(last_error)
                        .bind(self.current_tenant_id())
                        .bind(id)
                        .bind(worker_id.unwrap_or("session-loop-worker"))
                        .bind(expected_attempt_count)
                        .fetch_optional(pool)
                        .await?
                    }
                    SessionLoopJobStatus::Queued => sqlx::query(
                        "UPDATE session_loop_jobs
                         SET status = 'queued',
                             started_at = NULL,
                             completed_at = NULL,
                             worker_id = NULL,
                             lease_expires_at = NULL,
                             active_runner_token = NULL,
                             last_error = NULL
                         WHERE tenant_id = $1 AND id = $2
                         RETURNING id, session_id, environment_id, status, trigger_event_id,
                                   pending_event_seq_start, pending_event_seq_end, processed_event_seq, reason,
                                   enqueued_at, started_at, completed_at, worker_id, lease_expires_at,
                                   attempt_count, max_attempts, last_error",
                    )
                    .bind(self.current_tenant_id())
                    .bind(id)
                    .fetch_optional(pool)
                    .await?,
                }
                .ok_or_else(|| AppError::not_found("session loop job not found"))?;
                session_loop_job_from_row(row)
            }
        }
    }
}

fn apply_session_loop_job_status(
    job: &mut SessionLoopJob,
    status: SessionLoopJobStatus,
    worker_id: Option<&str>,
    last_error: Option<String>,
) {
    job.status = status;
    match job.status {
        SessionLoopJobStatus::Queued => {
            job.started_at = None;
            job.completed_at = None;
            job.worker_id = None;
            job.lease_expires_at = None;
            job.last_error = None;
        }
        SessionLoopJobStatus::Running => {
            job.started_at = Some(Utc::now());
            job.completed_at = None;
            job.worker_id = worker_id.map(str::to_string);
            job.lease_expires_at = Some(Utc::now() + chrono::Duration::minutes(5));
            job.attempt_count += 1;
        }
        SessionLoopJobStatus::Completed | SessionLoopJobStatus::Failed => {
            job.completed_at = Some(Utc::now());
            job.lease_expires_at = None;
            if job.status == SessionLoopJobStatus::Completed {
                job.processed_event_seq = job.pending_event_seq_end.or(job.processed_event_seq);
            }
            if let Some(last_error) = last_error {
                job.last_error = Some(last_error);
            }
        }
    }
}

impl AppState {
    async fn session_loop_trigger_event_seq(
        &self,
        session_id: Uuid,
        trigger_event_id: Option<Uuid>,
    ) -> Result<Option<i64>, AppError> {
        if let Some(trigger_event_id) = trigger_event_id
            && let Some(seq) = self.session_event_seq(session_id, trigger_event_id).await?
        {
            return Ok(Some(seq));
        }
        self.latest_session_event_seq(session_id).await
    }

    async fn session_event_seq(
        &self,
        session_id: Uuid,
        event_id: Uuid,
    ) -> Result<Option<i64>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                Ok(inner
                    .read()
                    .await
                    .events
                    .get(&session_id)
                    .and_then(|events| {
                        events
                            .iter()
                            .find(|event| event.id == event_id)
                            .map(|event| event.seq)
                    }))
            }
            StoreBackend::Postgres(pool) => {
                let seq = sqlx::query_scalar::<_, i64>(
                    "SELECT seq
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2 AND id = $3",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .bind(event_id)
                .fetch_optional(pool)
                .await?;
                Ok(seq)
            }
        }
    }

    async fn latest_session_event_seq(&self, session_id: Uuid) -> Result<Option<i64>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner
                .read()
                .await
                .events
                .get(&session_id)
                .and_then(|events| events.iter().map(|event| event.seq).max())),
            StoreBackend::Postgres(pool) => {
                let seq = sqlx::query_scalar::<_, Option<i64>>(
                    "SELECT MAX(seq)
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .fetch_one(pool)
                .await?;
                Ok(seq)
            }
        }
    }

    async fn session_event_seq_before(
        &self,
        session_id: Uuid,
        seq: i64,
    ) -> Result<Option<i64>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                Ok(inner
                    .read()
                    .await
                    .events
                    .get(&session_id)
                    .and_then(|events| {
                        events
                            .iter()
                            .filter(|event| event.seq < seq)
                            .map(|event| event.seq)
                            .max()
                    }))
            }
            StoreBackend::Postgres(pool) => {
                let previous_seq = sqlx::query_scalar::<_, Option<i64>>(
                    "SELECT MAX(seq)
                     FROM session_events
                     WHERE tenant_id = $1 AND session_id = $2 AND seq < $3",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .bind(seq)
                .fetch_one(pool)
                .await?;
                Ok(previous_seq)
            }
        }
    }

    async fn session_loop_cursor_high_watermark(
        &self,
        session_id: Uuid,
    ) -> Result<Option<i64>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(memory_loop_high_watermark(&store, session_id))
            }
            StoreBackend::Postgres(pool) => {
                let seq = sqlx::query_scalar::<_, Option<i64>>(
                    "SELECT MAX(GREATEST(
                         COALESCE(processed_event_seq, 0),
                         CASE
                             WHEN status IN ('queued', 'running') THEN COALESCE(pending_event_seq_end, 0)
                             ELSE 0
                         END
                     ))
                     FROM session_loop_jobs
                     WHERE tenant_id = $1 AND session_id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .fetch_one(pool)
                .await?
                .filter(|seq| *seq > 0);
                Ok(seq)
            }
        }
    }

    pub(crate) async fn session_loop_projection_covers(
        &self,
        session_id: Uuid,
        event_seq: i64,
    ) -> Result<bool, AppError> {
        Ok(self
            .session_loop_cursor_high_watermark(session_id)
            .await?
            .is_some_and(|high_watermark| high_watermark >= event_seq))
    }

    pub(crate) async fn session_loop_projection_covers_range(
        &self,
        session_id: Uuid,
        seq_start: i64,
        seq_end: i64,
    ) -> Result<bool, AppError> {
        if seq_start > seq_end {
            return Ok(true);
        }
        let mut ranges = self
            .list_session_loop_jobs_for_session(session_id)
            .await?
            .into_iter()
            .filter_map(|job| {
                let range_start = job.pending_event_seq_start?;
                let range_end = match job.status {
                    SessionLoopJobStatus::Queued | SessionLoopJobStatus::Running => {
                        max_optional_i64(job.processed_event_seq, job.pending_event_seq_end)
                    }
                    SessionLoopJobStatus::Completed | SessionLoopJobStatus::Failed => {
                        job.processed_event_seq
                    }
                }?;
                (range_end >= range_start).then_some((range_start, range_end))
            })
            .collect::<Vec<_>>();
        ranges.sort_unstable();
        let mut next_seq = seq_start;
        for (range_start, range_end) in ranges {
            if range_end < next_seq {
                continue;
            }
            if range_start > next_seq {
                break;
            }
            if range_end >= seq_end {
                return Ok(true);
            }
            next_seq = range_end.saturating_add(1);
        }
        Ok(false)
    }
}

fn max_optional_i64(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}
