use anyhow::{Result, bail};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet, VecDeque},
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::time::{Instant, sleep};

// This job holds the delegated session during dispatch. Its only independent
// worker operation is settlement of an expired claim, even at the retry cap.
pub(crate) const DELEGATED_JOB_REASON: &str = "workflow.delegated_runtime.run";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SchedulerBulkheadCaps {
    pub(crate) max_in_flight_per_tenant: usize,
    pub(crate) max_in_flight_per_agent: usize,
}

impl Default for SchedulerBulkheadCaps {
    fn default() -> Self {
        Self::from_env()
    }
}

impl SchedulerBulkheadCaps {
    pub(crate) fn from_env() -> Self {
        Self::from_lookup(&|key| std::env::var(key).ok())
    }

    pub(crate) fn from_lookup(lookup: &impl Fn(&str) -> Option<String>) -> Self {
        let max_in_flight_per_tenant = lookup("MDN_AGENTS_WORKER_MAX_IN_FLIGHT_PER_TENANT")
            .and_then(|value| value.trim().parse::<usize>().ok())
            .map(|v| v.clamp(1, 256))
            .unwrap_or(8);
        let max_in_flight_per_agent = lookup("MDN_AGENTS_WORKER_MAX_IN_FLIGHT_PER_AGENT")
            .and_then(|value| value.trim().parse::<usize>().ok())
            .map(|v| v.clamp(1, 128))
            .unwrap_or(4);
        Self {
            max_in_flight_per_tenant,
            max_in_flight_per_agent,
        }
    }
}

#[derive(Debug)]
pub(crate) enum WorkKind {
    SessionLoop,
    Execution,
    WorkflowStep { agent_id: String },
}

#[derive(Debug)]
pub(crate) struct Work {
    pub(crate) id: String,
    pub(crate) session_id: Option<String>,
    pub(crate) tenant_id: Option<String>,
    pub(crate) agent_id: Option<String>,
    pub(crate) priority: i32,
    pub(crate) kind: WorkKind,
}

impl Work {
    pub(crate) fn effective_agent_id(&self) -> Option<&str> {
        if let Some(agent_id) = self.agent_id.as_deref() {
            return Some(agent_id);
        }
        match &self.kind {
            WorkKind::WorkflowStep { agent_id } => Some(agent_id.as_str()),
            _ => None,
        }
    }
    pub(crate) fn route(&self) -> &'static str {
        match self.kind {
            WorkKind::SessionLoop => "session-loop-jobs",
            WorkKind::Execution => "execution-jobs",
            WorkKind::WorkflowStep { .. } => "workflow-step-runs",
        }
    }

    pub(crate) fn key(&self) -> String {
        format!("{}/{}", self.route(), self.id)
    }
}

#[async_trait::async_trait]
pub(crate) trait WorkerBackend {
    // Polled before discovery and retained for the scheduler lifetime.
    async fn wait_for_shutdown(&self) -> Result<()> {
        std::future::pending().await
    }
    async fn discover(&self) -> Result<VecDeque<Work>>;
    async fn run(&self, work: &Work) -> Result<bool>;
    async fn wait_for_work(&self, interval: Duration) {
        sleep(interval).await;
    }
}

pub(crate) fn work_attempt_result(status: &str) -> Result<bool> {
    match status {
        "queued" | "running" | "executing" | "finalizing" | "completed" | "requires_action"
        | "cancel_requested" | "canceled" | "skipped" | "scheduled" => Ok(true),
        "failed" | "outcome_unknown" => bail!("work ended with status {status}"),
        _ => bail!("unsupported work result status {status}"),
    }
}

pub(crate) fn concurrency_from_lookup(lookup: &impl Fn(&str) -> Option<String>) -> Result<usize> {
    let concurrency = lookup("WORKER_CONCURRENCY")
        .unwrap_or_else(|| "4".into())
        .parse::<usize>()?;
    if !(1..=32).contains(&concurrency) {
        bail!("WORKER_CONCURRENCY must be between 1 and 32");
    }
    Ok(concurrency)
}

pub(crate) fn interleave_work(
    mut lanes: [VecDeque<Work>; 3],
    occupied: &HashSet<String>,
) -> VecDeque<Work> {
    let mut work = VecDeque::new();
    while lanes.iter().any(|lane| !lane.is_empty()) {
        for lane in &mut lanes {
            if let Some(item) = lane.pop_front()
                && item
                    .session_id
                    .as_ref()
                    .is_none_or(|id| !occupied.contains(id))
            {
                work.push_back(item);
            }
        }
    }
    work
}

pub(crate) async fn run_worker<B: WorkerBackend + Sync>(
    worker: &B,
    concurrency: usize,
    interval: Duration,
    max_jobs: usize,
    run_once: bool,
) -> Result<usize> {
    run_worker_with_bulkhead(
        worker,
        concurrency,
        interval,
        max_jobs,
        run_once,
        SchedulerBulkheadCaps::from_env(),
    )
    .await
}

pub(crate) async fn run_worker_with_bulkhead<B: WorkerBackend + Sync>(
    worker: &B,
    concurrency: usize,
    interval: Duration,
    max_jobs: usize,
    run_once: bool,
    bulkhead: SchedulerBulkheadCaps,
) -> Result<usize> {
    let shutdown = worker.wait_for_shutdown();
    tokio::pin!(shutdown);
    let initial = tokio::select! {
        biased;
        result = &mut shutdown => return result.map(|()| 0),
        work = worker.discover() => work,
    };
    let mut pending = match initial {
        Ok(work) => work,
        Err(error) if run_once => return Err(error),
        Err(error) => {
            eprintln!("worker discovery failed: {error:#}");
            VecDeque::new()
        }
    };
    let draining = &AtomicBool::new(false);
    let mut active = FuturesUnordered::new();
    let mut active_ids = HashSet::new();
    let mut active_sessions = HashSet::new();
    let mut active_per_tenant: HashMap<String, usize> = HashMap::new();
    let mut active_per_agent: HashMap<String, usize> = HashMap::new();
    let mut tenant_last_served: HashMap<String, u64> = HashMap::new();
    let mut agent_last_served: HashMap<String, u64> = HashMap::new();
    let mut serve_seq: u64 = 0;
    let mut exclusive = false;
    let mut processed = 0;
    let mut last_failure = None;
    let mut refresh_after_completion = false;
    let mut refresh_at = Instant::now() + interval;
    let shutdown_result = loop {
        while active.len() < concurrency
            && (max_jobs == 0 || processed + active.len() < max_jobs)
            && !exclusive
        {
            // Let an older unscoped operation drain the active set before
            // admitting newer operations; unscoped work must not starve.
            let first_unscoped_idx = pending.iter().position(|work| work.session_id.is_none());
            let search_end = if active.is_empty() {
                pending.len()
            } else {
                first_unscoped_idx.unwrap_or(pending.len())
            };
            let index = pending
                .iter()
                .take(search_end)
                .enumerate()
                .filter(|(_, work)| {
                    let session_ok = match &work.session_id {
                        Some(session) => !active_sessions.contains(session),
                        None => active.is_empty(),
                    };
                    if !session_ok {
                        return false;
                    }
                    if let Some(tenant) = work.tenant_id.as_deref()
                        && active_per_tenant.get(tenant).copied().unwrap_or(0)
                            >= bulkhead.max_in_flight_per_tenant
                    {
                        return false;
                    }
                    if let Some(agent) = work.effective_agent_id() {
                        let agent_key = match work.tenant_id.as_deref() {
                            Some(tenant) => format!("{tenant}:{agent}"),
                            None => agent.to_string(),
                        };
                        if active_per_agent.get(&agent_key).copied().unwrap_or(0)
                            >= bulkhead.max_in_flight_per_agent
                        {
                            return false;
                        }
                    }
                    true
                })
                .min_by_key(|(idx, work)| {
                    let (t_active, t_served) = match work.tenant_id.as_deref() {
                        Some(tenant) => (
                            active_per_tenant.get(tenant).copied().unwrap_or(0),
                            tenant_last_served.get(tenant).copied().unwrap_or(0),
                        ),
                        None => (0, 0),
                    };
                    let (a_active, a_served) = match work.effective_agent_id() {
                        Some(agent) => {
                            let agent_key = match work.tenant_id.as_deref() {
                                Some(tenant) => format!("{tenant}:{agent}"),
                                None => agent.to_string(),
                            };
                            (
                                active_per_agent.get(&agent_key).copied().unwrap_or(0),
                                agent_last_served.get(&agent_key).copied().unwrap_or(0),
                            )
                        }
                        None => (0, 0),
                    };
                    (
                        t_active,
                        t_served,
                        a_active,
                        a_served,
                        Reverse(work.priority),
                        *idx,
                    )
                })
                .map(|(idx, _)| idx);
            let Some(index) = index else {
                break;
            };
            let work = pending.remove(index).expect("selected pending work");
            if !active_ids.insert(work.key()) {
                continue;
            }
            if let Some(session) = &work.session_id {
                active_sessions.insert(session.clone());
            } else {
                exclusive = true;
            }
            serve_seq = serve_seq.saturating_add(1);
            if let Some(tenant) = &work.tenant_id {
                *active_per_tenant.entry(tenant.clone()).or_insert(0) += 1;
                tenant_last_served.insert(tenant.clone(), serve_seq);
            }
            if let Some(agent) = work.effective_agent_id() {
                let agent_key = match work.tenant_id.as_deref() {
                    Some(tenant) => format!("{tenant}:{agent}"),
                    None => agent.to_string(),
                };
                *active_per_agent.entry(agent_key.clone()).or_insert(0) += 1;
                agent_last_served.insert(agent_key, serve_seq);
            }
            active.push(async move {
                // FuturesUnordered may contain work that has never been
                // polled. Only a started attempt may run through shutdown.
                let result = if draining.load(Ordering::Relaxed) {
                    Ok(false)
                } else {
                    worker.run(&work).await
                };
                (work, result)
            });
        }
        if active.is_empty() {
            if (max_jobs > 0 && processed >= max_jobs) || (run_once && pending.is_empty()) {
                if let Some(error) = last_failure {
                    return Err(error);
                }
                return Ok(processed);
            }
            if !pending.is_empty() {
                continue;
            }
            if !refresh_after_completion {
                tokio::select! {
                    biased;
                    result = &mut shutdown => break result,
                    () = worker.wait_for_work(interval) => {}
                }
            }
            refresh_after_completion = false;
        } else {
            tokio::select! {
                biased;
                result = &mut shutdown => break result,
                Some((work, result)) = active.next() => {
                    active_ids.remove(&work.key());
                    if result.is_err() {
                        // Do not dispatch a queued sibling until fresh leases show
                        // whether a failed HTTP call is still running remotely.
                        pending.retain(|pending| work.session_id.is_some() && pending.session_id != work.session_id);
                    }
                    if let Some(tenant) = &work.tenant_id
                        && let Some(count) = active_per_tenant.get_mut(tenant)
                    {
                        *count = count.saturating_sub(1);
                    }
                    if let Some(agent) = work.effective_agent_id() {
                        let agent_key = match work.tenant_id.as_deref() {
                            Some(tenant) => format!("{tenant}:{agent}"),
                            None => agent.to_string(),
                        };
                        if let Some(count) = active_per_agent.get_mut(&agent_key) {
                            *count = count.saturating_sub(1);
                        }
                    }
                    if let Some(session) = work.session_id { active_sessions.remove(&session); } else { exclusive = false; }
                    match result {
                        Ok(true) => { processed += 1; refresh_after_completion = true; },
                        Ok(false) => {},
                        Err(error) => {
                            processed += 1;
                            eprintln!("worker attempt failed: {error:#}");
                            // Batches report all failures. A long-lived daemon's
                            // exit status describes only its final drain.
                            if run_once || max_jobs > 0 {
                                last_failure = Some(error);
                            }
                        },
                    }
                    continue;
                }
                _ = tokio::time::sleep_until(refresh_at), if !run_once => {}
            }
        }

        // Discovery cannot claim work. Drop it on shutdown, retaining every
        // started attempt in the independently owned active set.
        let discovered = tokio::select! {
            biased;
            result = &mut shutdown => break result,
            work = worker.discover() => work,
        };
        pending = discovered.unwrap_or_else(|error| {
            eprintln!("worker discovery failed: {error:#}");
            VecDeque::new()
        });
        if !active.is_empty() {
            let mut seen = active_ids.clone();
            pending.retain(|work| seen.insert(work.key()));
        }
        refresh_at = Instant::now() + interval;
    };

    draining.store(true, Ordering::Relaxed);
    while let Some((_, result)) = active.next().await {
        match result {
            Ok(true) => processed += 1,
            Ok(false) => {}
            Err(error) => {
                eprintln!("worker attempt failed: {error:#}");
                last_failure = Some(error);
            }
        }
    }
    shutdown_result?;
    last_failure.map_or(Ok(processed), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct DrainWorker {
        jobs: usize,
        fail_first: bool,
        hold_discovery: bool,
        empty_on_refresh: bool,
        stop_after_discovery: bool,
        shutdown: Notify,
        release: Notify,
        refreshing: Notify,
        discoveries: AtomicUsize,
        starts: AtomicUsize,
        finishes: AtomicUsize,
        idle: AtomicBool,
    }

    #[async_trait::async_trait]
    impl WorkerBackend for DrainWorker {
        async fn wait_for_shutdown(&self) -> Result<()> {
            self.shutdown.notified().await;
            Ok(())
        }

        async fn discover(&self) -> Result<VecDeque<Work>> {
            let previous = self.discoveries.fetch_add(1, Ordering::Relaxed);
            if previous > 0 && self.empty_on_refresh {
                return Ok(VecDeque::new());
            }
            if self.hold_discovery || previous > 0 {
                self.refreshing.notify_one();
                return std::future::pending().await;
            }
            if self.stop_after_discovery {
                self.shutdown.notify_one();
            }
            Ok((0..self.jobs)
                .map(|i| Work {
                    id: i.to_string(),
                    // The third job is a sibling of the first one.
                    session_id: Some((i % 2).to_string()),
                    tenant_id: None,
                    agent_id: None,
                    priority: 0,
                    kind: WorkKind::SessionLoop,
                })
                .collect())
        }

        async fn run(&self, work: &Work) -> Result<bool> {
            self.starts.fetch_add(1, Ordering::Relaxed);
            self.release.notified().await;
            self.finishes.fetch_add(1, Ordering::Relaxed);
            if self.fail_first && work.id == "0" {
                bail!("test attempt failed");
            }
            Ok(true)
        }

        async fn wait_for_work(&self, _: Duration) {
            self.idle.store(true, Ordering::Relaxed);
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn shutdown_interrupts_idle_wait_and_initial_discovery() {
        for hold_discovery in [false, true] {
            let worker = DrainWorker {
                hold_discovery,
                ..Default::default()
            };
            let mut task =
                std::pin::pin!(run_worker(&worker, 1, Duration::from_secs(60), 0, false));
            assert!(futures_util::poll!(&mut task).is_pending());
            assert_eq!(worker.idle.load(Ordering::Relaxed), !hold_discovery);
            worker.shutdown.notify_one();
            assert!(matches!(
                futures_util::poll!(&mut task),
                std::task::Poll::Ready(Ok(0))
            ));
            assert_eq!(worker.discoveries.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn shutdown_does_not_start_discovered_but_unpolled_attempts() {
        let worker = DrainWorker {
            jobs: 2,
            stop_after_discovery: true,
            ..Default::default()
        };
        let mut task = std::pin::pin!(run_worker(&worker, 2, Duration::from_secs(60), 0, false));
        assert!(matches!(
            futures_util::poll!(&mut task),
            std::task::Poll::Ready(Ok(0))
        ));
        assert_eq!(worker.starts.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn shutdown_drains_started_jobs_and_leaves_queued_sibling_for_successor() {
        for fail_first in [false, true] {
            let worker = DrainWorker {
                jobs: 3,
                fail_first,
                ..Default::default()
            };
            let mut task =
                std::pin::pin!(run_worker(&worker, 3, Duration::from_secs(60), 0, false));
            assert!(futures_util::poll!(&mut task).is_pending());
            assert_eq!(worker.starts.load(Ordering::Relaxed), 2);
            worker.shutdown.notify_one();
            assert!(futures_util::poll!(&mut task).is_pending());
            worker.release.notify_waiters();
            let result = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap();
            if fail_first {
                assert_eq!(result.unwrap_err().to_string(), "test attempt failed");
            } else {
                assert_eq!(result.unwrap(), 2);
            }
            assert_eq!(worker.starts.load(Ordering::Relaxed), 2);
            assert_eq!(worker.finishes.load(Ordering::Relaxed), 2);
            assert_eq!(worker.discoveries.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn only_bounded_batches_report_failures_from_before_shutdown() {
        for (max_jobs, run_once) in [(0, false), (3, false), (2, false), (0, true)] {
            let worker = DrainWorker {
                jobs: 2,
                fail_first: true,
                empty_on_refresh: true,
                ..Default::default()
            };
            let mut task = std::pin::pin!(run_worker(
                &worker,
                1,
                Duration::from_secs(60),
                max_jobs,
                run_once
            ));
            // Finish a failed attempt, then a successful independent job.
            for started in 1..=2 {
                assert!(futures_util::poll!(&mut task).is_pending());
                assert_eq!(worker.starts.load(Ordering::Relaxed), started);
                worker.release.notify_one();
            }
            if !run_once && max_jobs != 2 {
                assert!(futures_util::poll!(&mut task).is_pending());
                assert!(worker.idle.load(Ordering::Relaxed));
                worker.shutdown.notify_one();
            }
            let result = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap();
            assert_eq!(worker.finishes.load(Ordering::Relaxed), 2);
            if run_once || max_jobs > 0 {
                assert_eq!(result.unwrap_err().to_string(), "test attempt failed");
            } else {
                assert_eq!(result.unwrap(), 2);
            }
        }
    }

    #[tokio::test]
    async fn shutdown_interrupts_refresh_without_canceling_active_attempt() {
        let worker = DrainWorker {
            jobs: 1,
            ..Default::default()
        };
        let mut task = std::pin::pin!(run_worker(&worker, 2, Duration::from_millis(1), 0, false));
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                () = worker.refreshing.notified() => {}
                _ = &mut task => panic!("worker exited before refresh"),
            }
        })
        .await
        .unwrap();
        assert_eq!(worker.starts.load(Ordering::Relaxed), 1);
        worker.shutdown.notify_one();
        assert!(futures_util::poll!(&mut task).is_pending());
        worker.release.notify_one();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap(),
            1
        );
        assert_eq!(worker.finishes.load(Ordering::Relaxed), 1);
        assert_eq!(worker.discoveries.load(Ordering::Relaxed), 2);
    }
}
