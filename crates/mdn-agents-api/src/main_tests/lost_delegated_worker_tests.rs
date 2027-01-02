use super::*;
use crate::handlers::execution_jobs::{worker_list_session_loop_jobs, worker_run_session_loop_job};

// The worker future is dropped after dispatch (and, for the SDK, an actual
// bridge request). Neither the adapter return path nor its cleanup can run.
const PROGRAM: &str = r#"#!/usr/bin/env python3
import json, os, pathlib, time, urllib.request
if "MDN_AGENTS_RESUME_DELTA_EVENTS_FILE" in os.environ:
    with open(os.environ["MDN_AGENTS_RESUME_DELTA_EVENTS_FILE"]) as f:
        decisions = [e["decision"] for e in json.load(f) if e["kind"] == "approval_decision"]
    print(json.dumps({"type": "turn.completed", "final_message": "received " + " ".join(decisions)}))
    raise SystemExit
if pathlib.Path(__file__).name == "approve.py":
    body = {"jsonrpc":"2.0","id":"ask","method":"tools/call","params":{
        "name":"forge_tool_file_write","idempotency_key":"request",
        "arguments":{"path":"report.txt","content":"approved"}}}
    req = urllib.request.Request(os.environ["MDN_AGENTS_BRIDGE_MCP_URL"], json.dumps(body).encode(),
        {"Content-Type":"application/json", "Authorization":"Bearer " + os.environ["MDN_AGENTS_BRIDGE_TOKEN"]})
    with urllib.request.urlopen(req, timeout=5) as response:
        assert json.load(response)["result"]["structuredContent"]["status"] == "approval_required"
pathlib.Path("started").touch()
time.sleep(30)
"#;

fn worker(id: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-mdn-agents-roles", "worker".parse().unwrap());
    headers.insert("x-mdn-agents-subject", "replacement".parse().unwrap());
    headers.insert("x-mdn-agents-worker-id", id.parse().unwrap());
    headers
}

struct Lost {
    state: AppState,
    program: ProgramRun,
    step: WorkflowStepRun,
    job: SessionLoopJob,
    _dir: tempfile::TempDir,
    _allow: EnvVarGuard,
}

async fn worker_test_state(pg: bool) -> AppState {
    if pg {
        let mut state = workflow_start_tests::in_another_tenant(
            workflow_store_postgres_tests::postgres_workflow_store_state().await,
        )
        .await;
        let StoreBackend::Postgres(pool) = &state.store else {
            unreachable!()
        };
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
        state
    } else {
        test_state_with_worker(Arc::new(InlineExecutionWorker))
    }
}

impl Lost {
    async fn start(pg: bool, approval: bool) -> Self {
        Self::start_with_input(pg, approval, None).await
    }

    async fn start_with_input(pg: bool, approval: bool, route: Option<&str>) -> Self {
        let mut state = worker_test_state(pg).await;
        let dir = tempfile::tempdir().unwrap();
        state.workspace_root = dir.path().join("workspace");
        let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
        let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
        let path = executable(
            dir.path(),
            if approval { "approve.py" } else { "claude" },
            PROGRAM,
        );
        let allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
        let adapter = if approval {
            "sdk_program"
        } else {
            "claude_code"
        };
        let program = ProgramRun::with_types(
            &state,
            "lost-worker",
            &path,
            false,
            (adapter, adapter),
            "delegated_runtime",
            json!({}),
        )
        .await;
        let session = program.run.primary_session_id;
        let marker = state
            .workspace_root
            .join(session.to_string())
            .join("started");
        let execute = async {
            let Some(route) = route else {
                return program.execute().await;
            };
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let attempt = DELEGATED_WRITES.scope(tx, program.execute());
            tokio::pin!(attempt);
            let (write, resume) = tokio::select! {
                result = &mut attempt => panic!("dispatch did not enqueue: {result}"),
                message = rx.recv() => message.unwrap(),
            };
            assert_eq!(write, "queued");
            let _: Value = request_json(
                program.app.clone(),
                post(
                    &format!("/api/sessions/{session}/{route}"),
                    json!({"message": "Please continue"}),
                    "operator",
                ),
            )
            .await;
            resume.send(()).unwrap();
            attempt.await
        };
        tokio::select! {
            result = execute => panic!("adapter returned before worker loss: {result}"),
            ready = tokio::time::timeout(Duration::from_secs(15), async {
                while !marker.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }) => ready.expect("adapter started"),
        }
        let step = state.get_workflow_step_run(program.step.id).await.unwrap();
        assert_eq!(
            step.status,
            if approval {
                "waiting_approval"
            } else {
                "running"
            }
        );
        assert!(step.claimed_by_worker.is_some() && step.active_attempt_id.is_some());
        let job = state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(job.status, SessionLoopJobStatus::Running);
        assert_eq!(job.worker_id, step.claimed_by_worker);
        if route.is_none() {
            assert_eq!(job.reason, "workflow.delegated_runtime.run");
        }
        Self {
            state,
            program,
            step,
            job,
            _dir: dir,
            _allow: allow,
        }
    }

    async fn expire(&self) {
        provider_harness_tests::expire_workflow_completion_claims(
            &self.state,
            self.job.id,
            self.step.id,
        )
        .await;
    }

    async fn decide(&self, id: Uuid, decision: &str) {
        let _: Approval = request_json(
            self.program.app.clone(),
            post(
                &format!("/api/approvals/{id}/{decision}"),
                json!({"reason":"test decision"}),
                "approver",
            ),
        )
        .await;
    }

    async fn take_over(&self) -> Result<SessionLoopJob, AppError> {
        let headers = worker("replacement");
        let visible = worker_list_session_loop_jobs(&self.state, &headers)
            .await
            .unwrap();
        assert!(visible.iter().any(|j| j.id == self.job.id));
        worker_run_session_loop_job(&self.state, self.job.id, &headers).await
    }

    async fn check(&self, expected: &str, delegation: &str) {
        let job = self.state.get_session_loop_job(self.job.id).await.unwrap();
        let step = self
            .state
            .get_workflow_step_run(self.step.id)
            .await
            .unwrap();
        let run = self
            .state
            .get_workflow_run(self.program.run.id)
            .await
            .unwrap();
        let session = self.state.get_session(self.job.session_id).await.unwrap();
        let events = self.state.list_events(session.id).await.unwrap();
        let requests = events
            .iter()
            .filter(|e| e.event_type == "llm.request")
            .count();
        eprintln!(
            "llm.request={requests}, step={}, claimed={}, run={}, delegation={:?}, session={:?}, job={:?}",
            step.status,
            step.claimed_by_worker.is_some(),
            run.status,
            run.delegation_status,
            session.status,
            job.status
        );
        assert_eq!(requests, 0);
        assert_eq!(step.status, expected);
        assert_eq!(run.delegation_status.as_deref(), Some(delegation));
        assert!(step.claimed_by_worker.is_none());
        assert_ne!(session.status, SessionStatus::Failed);
        self.check_closed().await;
        self.check_stale_writes().await;
    }

    async fn check_closed(&self) {
        let job = self.state.get_session_loop_job(self.job.id).await.unwrap();
        assert_eq!(job.status, SessionLoopJobStatus::Completed);
        assert!(job.completed_at.is_some() && job.lease_expires_at.is_none());
        assert_eq!(job.last_error.as_deref(), Some("delegated_worker_lost"));
        assert_eq!(job.attempt_count, self.job.attempt_count);
        let tokens = self
            .state
            .list_runtime_bridge_tokens_for_workflow_run(self.program.run.id)
            .await
            .unwrap();
        let old: Vec<_> = tokens
            .iter()
            .filter(|token| Some(token.attempt_id) == self.step.active_attempt_id)
            .collect();
        assert!(!old.is_empty() && old.iter().all(|t| t.revoked_at.is_some()));
        let events = self.state.list_events(job.session_id).await.unwrap();
        let lost = "workflow.delegated_runtime.worker_lost";
        assert_eq!(
            events
                .iter()
                .filter(
                    |e| e.event_type == lost && e.payload["session_loop_job_id"] == json!(job.id)
                )
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == "workflow.delegated_runtime.dispatch_requested")
                .count(),
            1
        );
        assert!(!events.iter().any(|e| e.event_type == "llm.request"));
        let audit = self
            .state
            .list_audit_logs(Some(job.session_id))
            .await
            .unwrap();
        assert_eq!(
            audit
                .iter()
                .filter(|a| a.action == lost
                    && a.details["attempt_id"] == json!(self.step.active_attempt_id))
                .count(),
            1
        );
    }

    async fn check_stale_writes(&self) {
        let old = &self.step;
        let owner = old.claimed_by_worker.as_deref().unwrap();
        let mut finished = old.clone();
        finished.status = "completed".into();
        self.state
            .park_workflow_step_for_approval(
                old.id,
                owner,
                old.active_attempt_id.unwrap(),
                1,
                None,
                None,
                json!({}),
            )
            .await
            .unwrap_err();
        self.state
            .update_claimed_workflow_step_run(finished, owner)
            .await
            .unwrap_err();
        self.state
            .renew_workflow_step_run_lease_for_attempt(old.id, owner, 300, old.active_attempt_id)
            .await
            .unwrap_err();
        self.state
            .complete_session_loop_job(self.job.id, owner, self.job.attempt_count)
            .await
            .unwrap_err();
        self.state
            .renew_session_loop_job_lease(self.job.id, owner, self.job.attempt_count, 300)
            .await
            .unwrap_err();
    }

    async fn resume(&self, expected: &str) {
        let response = self.program.execute().await;
        let output = completed(&response);
        assert!(
            output["stdout"].as_str().unwrap().contains(expected),
            "{output}"
        );
        assert_ne!(
            response["step"]["active_attempt_id"],
            json!(self.step.active_attempt_id)
        );
        let jobs = self
            .state
            .list_session_loop_jobs_for_session(self.job.session_id)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 2);
        assert!(jobs.iter().all(|j| j.reason == self.job.reason && j.status == SessionLoopJobStatus::Completed));
    }
}

async fn running(pg: bool) {
    let lost = Lost::start(pg, false).await;
    lost.expire().await;
    // A worker returning in the gap before discovery has already lost authority.
    lost.check_stale_writes().await;
    let result = lost.take_over().await;
    lost.check("requires_action", "outcome_unknown").await;
    result.unwrap();
    let board = handlers::workflows::worker_get_task_board(&lost.state, &worker("next"))
        .await
        .unwrap();
    assert!(
        !board
            .items
            .iter()
            .any(|i| i.workflow_step_run_id == lost.step.id && i.claimable)
    );
}

async fn waiting(pg: bool) {
    let lost = Lost::start(pg, true).await;
    lost.expire().await;
    lost.take_over().await.unwrap();
    lost.check("waiting_approval", "waiting_approval").await;
    lost.decide(lost.step.approval_ids[0], "reject").await;
    lost.check("queued", "resumable").await;
    lost.resume("received rejected").await;
}

async fn early_decision(pg: bool) {
    let lost = Lost::start(pg, true).await;
    lost.decide(lost.step.approval_ids[0], "approve").await;
    // The remote worker cannot pick up a live job, even with its owner's name.
    let headers = worker(lost.job.worker_id.as_deref().unwrap());
    worker_run_session_loop_job(&lost.state, lost.job.id, &headers)
        .await
        .unwrap_err();
    assert_eq!(
        lost.state
            .get_workflow_step_run(lost.step.id)
            .await
            .unwrap()
            .claimed_by_worker,
        lost.step.claimed_by_worker
    );
    lost.expire().await;
    lost.take_over().await.unwrap();
    lost.check("queued", "resumable").await;
    lost.resume("received approved").await;
    assert_eq!(
        fs::read_to_string(
            lost.state
                .workspace_root
                .join(lost.job.session_id.to_string())
                .join("report.txt")
        )
        .unwrap(),
        "approved"
    );
}

async fn second_approval(pg: bool) {
    let lost = Lost::start(pg, true).await;
    let first = lost.step.approval_ids[0];
    let second = lost
        .state
        .insert_approval(Approval {
            id: Uuid::new_v4(),
            tool_call_id: None,
            action: "manual.review".into(),
            ..lost.state.get_approval(first).await.unwrap()
        })
        .await
        .unwrap();
    lost.state
        .mark_delegated_step_waiting_approval_from_bridge(
            lost.step.id,
            lost.step.active_attempt_id.unwrap(),
            lost.step.resume_after_event_seq.unwrap(),
            second.id,
            None,
        )
        .await
        .unwrap();
    lost.expire().await;
    lost.decide(first, "reject").await;
    lost.take_over().await.unwrap();
    lost.check("waiting_approval", "waiting_approval").await;
    lost.decide(second.id, "approve").await;
    lost.check("queued", "resumable").await;
    lost.resume("received rejected approved").await;
}

async fn cancelled(pg: bool) {
    for before_expiry in [true, false] {
        let lost = Lost::start(pg, before_expiry).await;
        if !before_expiry {
            lost.expire().await;
        }
        let _: WorkflowRun = request_json(
            lost.program.app.clone(),
            post(
                &format!("/api/workflow-runs/{}/cancel", lost.program.run.id),
                json!({}),
                "operator",
            ),
        )
        .await;
        if before_expiry {
            lost.expire().await;
        }
        lost.take_over().await.unwrap();
        lost.check("cancelled", "cancelled").await;
        assert_eq!(
            lost.state
                .get_workflow_run(lost.program.run.id)
                .await
                .unwrap()
                .status,
            "cancelled"
        );
    }
}

async fn replaced_or_final(pg: bool) {
    for replacement_lease in [Some(300), Some(-1), None] {
        let lost = Lost::start(pg, false).await;
        lost.expire().await;
        let mut step = lost.step.clone();
        if let Some(lease) = replacement_lease {
            // Worker names are reusable. Only the attempt identity changes.
            let attempt = Uuid::new_v4();
            step.active_attempt_id = Some(attempt);
            step.lease_expires_at = Some(Utc::now() + ChronoDuration::seconds(lease));
            lost.state
                .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
                    workflow_run_id: step.workflow_run_id,
                    workflow_step_run_id: step.id,
                    session_id: lost.job.session_id,
                    task_grant_id: step.task_grant_id.unwrap(),
                    context_packet_id: step.context_packet_id.unwrap(),
                    parent_bridge_token_id: None,
                    attempt_id: attempt,
                    worker_id: step.claimed_by_worker.clone().unwrap(),
                    adapter_name: "claude_code".into(),
                    allowed_surface: "mcp_bridge".into(),
                    ttl_seconds: 600,
                })
                .await
                .unwrap();
        } else {
            step.status = "completed".into();
            step.completed_at = Some(Utc::now());
            step.lease_expires_at = None;
        }
        let saved = lost.state.update_workflow_step_run(step).await.unwrap();
        let run = lost
            .state
            .get_workflow_run(saved.workflow_run_id)
            .await
            .unwrap();
        let session = lost.state.get_session(lost.job.session_id).await.unwrap();
        lost.take_over().await.unwrap();
        lost.check_closed().await;
        lost.check_stale_writes().await;
        if replacement_lease.is_some() {
            let tokens = lost
                .state
                .list_runtime_bridge_tokens_for_workflow_run(run.id)
                .await
                .unwrap();
            assert!(
                tokens.iter().any(
                    |t| Some(t.attempt_id) == saved.active_attempt_id && t.revoked_at.is_none()
                )
            );
        }
        assert_eq!(
            json!(lost.state.get_workflow_step_run(saved.id).await.unwrap()),
            json!(saved)
        );
        assert_eq!(
            json!(lost.state.get_workflow_run(run.id).await.unwrap()),
            json!(run)
        );
        assert_eq!(
            json!(lost.state.get_session(session.id).await.unwrap()),
            json!(session)
        );
    }
}

async fn legacy_dispatch(pg: bool) {
    let lost = Lost::start(pg, true).await;
    let trigger = lost.job.trigger_event_id.unwrap();
    match &lost.state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            let event = store
                .events
                .get_mut(&lost.job.session_id)
                .unwrap()
                .iter_mut()
                .find(|e| e.id == trigger)
                .unwrap();
            event
                .payload
                .as_object_mut()
                .unwrap()
                .remove("attempt_id")
                .unwrap();
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE session_events SET payload = payload - 'attempt_id' WHERE id = $1")
                .bind(trigger)
                .execute(pool)
                .await
                .unwrap();
        }
    }
    lost.expire().await;
    lost.take_over().await.unwrap();
    lost.check("waiting_approval", "waiting_approval").await;
}

async fn concurrent_take_over(pg: bool) {
    let lost = Lost::start(pg, false).await;
    lost.expire().await;
    let first = worker("first");
    let second = worker("second");
    let (a, b) = tokio::join!(
        worker_run_session_loop_job(&lost.state, lost.job.id, &first),
        worker_run_session_loop_job(&lost.state, lost.job.id, &second),
    );
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    lost.check("requires_action", "outcome_unknown").await;
}

async fn exhausted(pg: bool) {
    let lost = Lost::start(pg, true).await;
    lost.expire().await;
    match &lost.state.store {
        StoreBackend::Memory(inner) => {
            inner
                .write()
                .await
                .session_loop_jobs
                .get_mut(&lost.job.id)
                .unwrap()
                .max_attempts = lost.job.attempt_count;
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE session_loop_jobs SET max_attempts = attempt_count WHERE id=$1")
                .bind(lost.job.id)
                .execute(pool)
                .await
                .unwrap();
        }
    }
    let request = |method: &str, path: &str| {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        *request.headers_mut() = worker("remote");
        request
    };
    let jobs: Vec<SessionLoopJob> = request_json(
        lost.program.app.clone(),
        request("GET", "/api/session-loop-jobs"),
    )
    .await;
    assert!(
        jobs.iter()
            .any(|j| j.id == lost.job.id && j.status == SessionLoopJobStatus::Running)
    );
    let _: SessionLoopJob = request_json(
        lost.program.app.clone(),
        request(
            "POST",
            &format!("/api/session-loop-jobs/{}/run", lost.job.id),
        ),
    )
    .await;
    lost.check("waiting_approval", "waiting_approval").await;
    lost.decide(lost.step.approval_ids[0], "reject").await;
    lost.resume("received rejected").await;
}

async fn expire_job(state: &AppState, job_id: Uuid) {
    match &state.store {
        StoreBackend::Memory(inner) => {
            inner
                .write()
                .await
                .session_loop_jobs
                .get_mut(&job_id)
                .unwrap()
                .lease_expires_at = Some(Utc::now() - ChronoDuration::seconds(1));
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE session_loop_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1")
                .bind(job_id).execute(pool).await.unwrap();
        }
    }
}

async fn ordinary(pg: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut state = worker_test_state(pg).await;
    state.workspace_root = dir.path().join("workspace");
    // Give the ordinary mock provider its standard diagnostics tools.
    let agent = session_creator_tests::create_agent(
        &build_router(state.clone()),
        json!({"tools":["file.read","sql.get_schema","sql.query","shell.exec","approval.request"]}),
    )
    .await;
    let session = state
        .create_session(CreateSession {
            agent_id: serde_json::from_value(agent["id"].clone()).unwrap(),
            environment_id: None,
            title: "ordinary".into(),
            message: None,
        })
        .await
        .unwrap();
    let event = append_user_message_event(&state, session.id, "hello".into())
        .await
        .unwrap();
    let queued = state
        .enqueue_session_loop_job(session.id, Some(event.id), "user.message")
        .await
        .unwrap();
    let job = state
        .start_session_loop_job(queued.id, "old")
        .await
        .unwrap();
    expire_job(&state, job.id).await;
    let handled = worker_run_session_loop_job(&state, job.id, &worker("replacement"))
        .await
        .unwrap();
    assert_eq!(handled.attempt_count, job.attempt_count + 1);
    assert_eq!(handled.status, SessionLoopJobStatus::Completed);
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_type == "llm.request")
    );
}

macro_rules! both_stores {
    ($test:ident, $pg:ident, $case:ident $(, $arg:expr)* $(,)?) => {
        #[tokio::test]
        async fn $test() {
            let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
            $case(false $(, $arg)*).await;
        }
        #[tokio::test]
        #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
        async fn $pg() {
            let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
            $case(true $(, $arg)*).await;
        }
    };
}

both_stores!(lost_worker_running, postgres_lost_worker_running, running);
both_stores!(
    lost_worker_waiting_approval,
    postgres_lost_worker_waiting_approval,
    waiting
);
both_stores!(
    approved_before_expiry,
    postgres_approved_before_expiry,
    early_decision
);
both_stores!(
    one_approval_open,
    postgres_one_approval_open,
    second_approval
);
both_stores!(cancelled_run, postgres_cancelled_run, cancelled);
both_stores!(
    newer_or_final_step,
    postgres_newer_or_final_step,
    replaced_or_final
);
both_stores!(two_workers, postgres_two_workers, concurrent_take_over);
both_stores!(at_attempt_limit, postgres_at_attempt_limit, exhausted);
both_stores!(
    ordinary_loop_retries,
    postgres_ordinary_loop_retries,
    ordinary
);

both_stores!(legacy_job, postgres_legacy_job, legacy_dispatch);

#[path = "delegated_settlement_tests.rs"]
mod delegated_settlement_tests;
