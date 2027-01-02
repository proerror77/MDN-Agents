use super::*;

const ADMIN: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "admin-1"),
    ("x-mdn-agents-roles", "admin"),
];

fn post(path: &str, body: Value) -> Request<Body> {
    json_request_with_headers("POST", path, body, ADMIN)
}

async fn fixture(pg: bool) -> (AppState, Router, Agent) {
    let mut state = if pg {
        workflow_store_postgres_tests::postgres_workflow_store_state().await
    } else {
        test_state_with_worker(Arc::new(QueueBackedExecutionWorker))
    };
    if let StoreBackend::Postgres(pool) = &state.store {
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
        state.execution_worker = Arc::new(QueueBackedExecutionWorker);
    }
    let app = build_router(state.clone());
    let agent = request_json(
        app.clone(),
        post(
            "/api/agents",
            json!({
                "name": format!("Session end {}", Uuid::new_v4()), "provider": "mock",
                "tools": ["file.write", "approval.request"]
            }),
        ),
    )
    .await;
    (state, app, agent)
}

async fn session(app: &Router, agent: &Agent) -> Uuid {
    let session: Session = request_json(
        app.clone(),
        post(
            "/api/sessions",
            json!({"agent_id":agent.id, "title":"End a session"}),
        ),
    )
    .await;
    session.id
}

pub(super) async fn pending(state: &AppState, app: &Router, session_id: Uuid) -> Approval {
    let result: Value = request_json(
        app.clone(),
        post(
            "/api/tools/file.write/execute",
            json!({
                "session_id":session_id,
                "args":{"path":format!("{}.txt", Uuid::new_v4()),"content":"held"}
            }),
        ),
    )
    .await;
    state
        .get_approval(serde_json::from_value(result["approval_id"].clone()).expect("approval id"))
        .await
        .unwrap()
}

fn approve(id: Uuid) -> Request<Body> {
    approve_request(format!("/api/approvals/{id}/approve"))
}

pub(super) async fn enqueue(
    state: &AppState,
    app: &Router,
    id: Uuid,
) -> execution_queue::ExecutionJob {
    let approval = pending(state, app, id).await;
    let _: Approval = request_json(app.clone(), approve(approval.id)).await;
    state
        .execution_queue
        .list_for_session(id)
        .await
        .unwrap()
        .into_iter()
        .find(|j| j.approval_id == approval.id)
        .unwrap()
}

fn interrupt(id: Uuid) -> Request<Body> {
    post(
        &format!("/api/sessions/{id}/events"),
        json!({"events":[{"type":"user.interrupt","payload":{"reason":"finished"}}]}),
    )
}

async fn check_interruption(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let other = session(&app, &agent).await;
    let untouched = pending(&state, &app, other).await;
    let running = enqueue(&state, &app, id).await;
    let queue = &state.execution_queue;
    let running = queue.start(running.id, "worker").await.unwrap();
    let running = queue
        .begin_executing_started(running.id, "worker", running.claim_generation)
        .await
        .unwrap();
    let claimed = enqueue(&state, &app, id).await;
    let claimed = queue.start(claimed.id, "other-worker").await.unwrap();
    let queued = enqueue(&state, &app, id).await;
    let waiting = pending(&state, &app, id).await;
    let _: Value = request_json(app, interrupt(id)).await;
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Terminated
    );
    let closed = state.get_approval(waiting.id).await.unwrap();
    assert_eq!(closed.status, "rejected");
    assert_eq!(closed.decision_payload["reason"], "session ended");
    let denied = state
        .get_tool_call(waiting.tool_call_id.unwrap())
        .await
        .unwrap();
    assert_eq!(denied.status, "denied");
    assert_eq!(denied.result.unwrap()["reason"], "session ended");
    assert!(
        state
            .list_approvals_for_sessions(&[id])
            .await
            .unwrap()
            .iter()
            .all(|a| a.status != "pending")
    );
    assert_eq!(
        state.get_approval(untouched.id).await.unwrap().status,
        "pending"
    );
    assert_eq!(
        queue.get(queued.id).await.unwrap().status,
        ExecutionJobStatus::Canceled
    );
    let events = state.list_events(id).await.unwrap();
    for kind in [
        "approval.rejected",
        "execution.canceled",
        "session.interrupted",
    ] {
        assert_eq!(
            events.iter().filter(|e| e.event_type == kind).count(),
            1,
            "{kind}"
        );
    }
    assert_eq!(
        queue.get(claimed.id).await.unwrap().status,
        ExecutionJobStatus::Running
    );
    for active in [&claimed, &running] {
        assert_eq!(
            state
                .get_tool_call(active.tool_call_id)
                .await
                .unwrap()
                .status,
            "waiting_approval"
        );
    }
    assert_eq!(
        queue.get(running.id).await.unwrap().status,
        ExecutionJobStatus::Executing
    );
    // The worker that already owns the claim can still record its result.
    state
        .update_tool_call_status(
            running.tool_call_id,
            "completed",
            Some(json!({"written":true})),
            None,
        )
        .await
        .unwrap();
    queue
        .begin_finalizing_started(
            running.id,
            "worker",
            running.claim_generation,
            None,
            json!({}),
        )
        .await
        .unwrap();
    let done = queue
        .finish_finalizing_started(running.id, "worker", running.claim_generation, false)
        .await
        .unwrap();
    assert_eq!(done.status, ExecutionJobStatus::Completed);
    assert_eq!(
        state
            .get_tool_call(done.tool_call_id)
            .await
            .unwrap()
            .result
            .unwrap()["written"],
        true
    );
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Terminated
    );
}

async fn check_decisions(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let approval = pending(&state, &app, id).await;
    set_managed_session_status(&state, id, SessionStatus::Failed, "failed")
        .await
        .unwrap();
    let before = state.get_approval(approval.id).await.unwrap();
    let events = state.list_events(id).await.unwrap().len();
    let args = state
        .get_tool_call(approval.tool_call_id.unwrap())
        .await
        .unwrap()
        .args;
    let modify = post(
        &format!("/api/approvals/{}/modify", approval.id),
        json!({"args":{"path":"other.txt","content":"altered"}}),
    );
    for request in [modify, approve(approval.id)] {
        let (status, body) = request_value(app.clone(), request).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body["error"].as_str().unwrap().contains("session ended"));
    }
    assert_eq!(before.status, "rejected");
    assert_eq!(
        json!(state.get_approval(approval.id).await.unwrap()),
        json!(before)
    );
    assert_eq!(
        state
            .get_tool_call(approval.tool_call_id.unwrap())
            .await
            .unwrap()
            .args,
        args
    );
    assert_eq!(state.list_events(id).await.unwrap().len(), events);
    assert!(
        state
            .approval_commit_token_for_approval(approval.id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        state
            .execution_queue
            .list_for_session(id)
            .await
            .unwrap()
            .is_empty()
    );
}

async fn check_race(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let waiting = pending(&state, &app, id).await;
    let ((approved, reply), (ended, body)) = tokio::join!(
        request_value(app.clone(), approve(waiting.id)),
        request_value(app, interrupt(id))
    );
    assert_eq!(ended, StatusCode::OK, "{body}");
    assert!(
        matches!(approved, StatusCode::OK | StatusCode::CONFLICT),
        "{approved} {reply}"
    );
    let status = state.get_approval(waiting.id).await.unwrap().status;
    assert!(matches!(status.as_str(), "approved" | "rejected"));
    let jobs = state.execution_queue.list_for_session(id).await.unwrap();
    assert!(
        jobs.iter()
            .all(|job| job.status == ExecutionJobStatus::Canceled)
    );
    if status == "rejected" {
        assert!(jobs.is_empty());
        assert!(
            state
                .approval_commit_token_for_approval(waiting.id)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Terminated
    );
}

async fn check_repeat_end(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let pending = manual_approval(&state, id).await;
    let thread = ensure_primary_session_thread(&state, id).await.unwrap();
    // Simulate a stop after the terminal transaction but before either event.
    let (ended, _) = state
        .set_session_and_primary_thread_status(id, thread.id, SessionStatus::Failed, "failed")
        .await
        .unwrap();
    for reason in ["run ended", "retry"] {
        set_managed_session_status(&state, id, SessionStatus::Failed, reason)
            .await
            .unwrap();
    }
    let other =
        set_managed_session_status(&state, id, SessionStatus::Terminated, "different result")
            .await
            .unwrap();
    assert_eq!(other.status, SessionStatus::Failed);
    assert_eq!(
        state.get_approval(pending.id).await.unwrap().status,
        "rejected"
    );
    let events = state.list_events(id).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "thread.status_changed"
                && e.actor_id == Some(thread.id)
                && e.payload["status"] == "failed")
            .count(),
        1
    );
    let failed: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "session.status_failed")
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].payload["reason"], "run ended");
    assert!(
        !events
            .iter()
            .any(|e| e.event_type == "session.status_terminated")
    );
    assert_eq!(other.updated_at, ended.updated_at);
}

#[tokio::test]
async fn repeat_end_restores_missing_events_and_keeps_the_first_terminal_status() {
    check_repeat_end(false).await;
}

#[tokio::test]
async fn repeat_interrupt_reuses_the_first_event_and_finishes_cleanup() {
    let (state, app, agent) = fixture(false).await;
    let id = session(&app, &agent).await;
    let held = manual_approval(&state, id).await;
    let StoreBackend::Memory(inner) = &state.store else {
        unreachable!()
    };
    inner
        .write()
        .await
        .approvals
        .get_mut(&held.id)
        .unwrap()
        .tool_call_id = Some(Uuid::new_v4());
    assert_eq!(
        request_value(app.clone(), interrupt(id)).await.0,
        StatusCode::NOT_FOUND
    );
    inner.write().await.approvals.insert(held.id, held.clone());
    let retry: Vec<SessionEvent> = request_json(app.clone(), interrupt(id)).await;
    let repeated: Vec<SessionEvent> = request_json(app, interrupt(id)).await;
    assert_eq!(retry[0].id, repeated[0].id);
    assert_eq!(
        state.get_approval(held.id).await.unwrap().status,
        "rejected"
    );
    let events = state.list_events(id).await.unwrap();
    for name in [
        "user.interrupt",
        "session.interrupted",
        "session.status_terminated",
        "approval.rejected",
    ] {
        assert_eq!(
            events.iter().filter(|e| e.event_type == name).count(),
            1,
            "{name}"
        );
    }
}

#[tokio::test]
async fn interrupt_closes_only_pending_and_queued_work() {
    check_interruption(false).await;
}

#[tokio::test]
async fn failed_session_refuses_late_decisions_without_writes() {
    check_decisions(false).await;
}

#[tokio::test]
async fn approval_and_interrupt_do_not_leave_work_queued() {
    check_race(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end() {
    check_repeat_end(true).await;
    check_interruption(true).await;
    check_decisions(true).await;
    check_race(true).await;
    check_delayed_enqueue(true).await;
}

async fn start_run(app: &Router, agent: &Agent, graph: Value) -> WorkflowRun {
    let definition: Value = request_json(
        app.clone(),
        post(
            "/api/workflow-definitions",
            json!({
                "name":format!("End workflow {}", Uuid::new_v4()), "entrypoint":"end-workflow", "release_state":"released",
                "default_agent_id":agent.id, "step_graph":graph
            }),
        ),
    )
    .await;
    request_json(
        app.clone(),
        post(
            "/api/workflow-runs",
            json!({"workflow_definition_id":definition["id"]}),
        ),
    )
    .await
}

async fn manual_approval(state: &AppState, session_id: Uuid) -> Approval {
    // A workflow can wait for a human decision without a tool call.
    state
        .insert_approval(Approval {
            id: Uuid::new_v4(),
            session_id,
            tool_call_id: None,
            action: "manual.review".into(),
            risk_level: "low".into(),
            reason: "Review workflow".into(),
            evidence: json!({}),
            decision_payload: json!({}),
            status: "pending".into(),
            expires_at: None,
            created_at: Utc::now(),
            decided_at: None,
        })
        .await
        .unwrap()
}

fn cancel(run: &WorkflowRun) -> Request<Body> {
    post(&format!("/api/workflow-runs/{}/cancel", run.id), json!({}))
}

#[tokio::test]
async fn cancel_workflow_closes_its_session_approval() {
    let (state, app, agent) = fixture(false).await;
    let run = start_run(&app, &agent, json!({})).await;
    let approval = manual_approval(&state, run.primary_session_id).await;
    let _: Value = request_json(app, cancel(&run)).await;
    assert_eq!(
        state
            .get_session(run.primary_session_id)
            .await
            .unwrap()
            .status,
        SessionStatus::Terminated
    );
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "rejected"
    );
}

async fn run_with_child(pg: bool) -> (AppState, Router, WorkflowRun, WorkflowStepRun) {
    child_workflow(pg, None).await
}

async fn child_workflow(
    pg: bool,
    successor: Option<Value>,
) -> (AppState, Router, WorkflowRun, WorkflowStepRun) {
    let (state, app, primary) = fixture(pg).await;
    let agent: Agent = request_json(app.clone(), post("/api/agents",json!({
        "name":format!("Child {}", Uuid::new_v4()), "kind":"specialist", "agent_role":"specialist",
        "provider":"mock", "tools":["file.write","approval.request"]
    }))).await;
    let version = state.get_agent_version(agent.id, 1).await.unwrap();
    let mut steps = vec![json!({
        "key":"child","type":"agent","agent_id":agent.id,"agent_version_id":version.id,"start":true
    })];
    steps.extend(successor);
    let run = start_run(&app, &primary, json!({"steps":steps})).await;
    let step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    assert_ne!(step.session_id.unwrap(), run.primary_session_id);
    (state, app, run, step)
}

async fn check_failed_start_with_child(pg: bool) {
    let (state, _app, run, step) = run_with_child(pg).await;
    let child = step.session_id.unwrap();
    assert_eq!(step.status, "queued");
    // A second start step fails after the first created its own session.
    let starting = state
        .update_workflow_run_status(run.id, "initializing".into(), None, None)
        .await
        .unwrap();
    let error = crate::handlers::workflows::finish_workflow_start(
        &state,
        &starting,
        run.root_task_grant_id,
        Err(AppError::bad_request("second step failed")),
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "failed"
    );
    for session in [run.primary_session_id, child] {
        assert_eq!(
            state.get_session(session).await.unwrap().status,
            SessionStatus::Failed
        );
    }
}

#[tokio::test]
async fn failed_start_ends_the_unfinished_child_session() {
    check_failed_start_with_child(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_failed_start_ends_the_unfinished_child_session() {
    check_failed_start_with_child(true).await;
}

async fn check_waiting_child(pg: bool) {
    let (state, app, run, mut step) = run_with_child(pg).await;
    let child = step.session_id.unwrap();
    let approval = manual_approval(&state, child).await;
    let step_id = step.id;
    step.status = "requires_action".into();
    step.approval_ids = vec![approval.id];
    step.lease_expires_at = None;
    state.update_workflow_step_run(step).await.unwrap();
    let ended: WorkflowRun = request_json(app.clone(), cancel(&run)).await;
    assert_eq!(ended.status, "cancelled");
    assert_eq!(
        state.list_workflow_step_runs(run.id).await.unwrap()[0].status,
        "cancelled"
    );
    assert_eq!(
        state.get_session(child).await.unwrap().status,
        SessionStatus::Terminated
    );
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "rejected"
    );
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/workflow-step-runs/{step_id}"),
            json!({"status":"queued"}),
            ADMIN,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        state.get_workflow_step_run(step_id).await.unwrap().status,
        "cancelled"
    );
    assert_eq!(
        request_value(app, approve(approval.id)).await.0,
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn cancel_run_ends_waiting_child_session() {
    check_waiting_child(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_cancel_run_ends_waiting_child_session() {
    check_waiting_child(true).await;
}

async fn check_cancel_with_delegated_lease(pg: bool, strategy: &str, worker_in_child: bool) {
    let (mut state, app, primary) = fixture(pg).await;
    let child: Agent = request_json(
        app.clone(),
        post(
            "/api/agents",
            json!({
                "name":format!("Child {}", Uuid::new_v4()), "kind":"specialist",
                "agent_role":"specialist", "provider":"mock", "tools":["file.write"]
            }),
        ),
    )
    .await;
    let version = state.get_agent_version(child.id, 1).await.unwrap();
    // In the fully delegated run, dispatch depends on the strategy alone.
    let child_type = if worker_in_child && strategy == "native_steps" {
        "delegated_runtime"
    } else {
        "agent"
    };
    let mut graph = vec![json!({
        "key":"child", "type":child_type, "agent_id":child.id,
        "agent_version_id":version.id, "start":true
    })];
    if !worker_in_child {
        graph.push(json!({"key":"primary", "type":"delegated_runtime", "start":true}));
    }
    let client = Arc::new(runtime_adapter_contract_tests::GatedPollCodexAppServerClient::default());
    state.codex_app_server_config = Some(CodexAppServerConfig {
        endpoint: "http://codex-app-server.test".into(),
        timeout_seconds: 5,
    });
    state.codex_app_server_client = client.clone();
    let app = build_router(state.clone());
    let definition: WorkflowDefinition = request_json(
        app.clone(),
        post(
            "/api/workflow-definitions",
            json!({
                "name":format!("Cancel {}", Uuid::new_v4()), "entrypoint":"cancel",
                "release_state":"released", "default_agent_id":primary.id,
                "execution_strategy":strategy, "runtime_adapter":"codex_app_server",
                "step_graph":{"steps":graph}, "handoff_rules":{"root_task_grant":{
                    "tool_scope":{"read":[],"write":["file.write"],"external_write":[]}
                }}
            }),
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app.clone(),
        post(
            "/api/workflow-runs",
            json!({"workflow_definition_id":definition.id}),
        ),
    )
    .await;
    let steps = state.list_workflow_step_runs(run.id).await.unwrap();
    let child = steps.iter().find(|s| s.step_key == "child").unwrap();
    let child_session = child.session_id.unwrap();
    assert_ne!(child_session, run.primary_session_id);
    let (worker, other, waiting) = if worker_in_child {
        (child, run.primary_session_id, None)
    } else {
        let invoked: Value = request_json(
            app.clone(),
            post(
                "/api/tools/file.write/execute",
                json!({
                    "session_id":child_session, "task_grant_id":child.task_grant_id,
                    "args":{"path":"held.txt","content":"held"}
                }),
            ),
        )
        .await;
        let approval = state
            .get_approval(serde_json::from_value(invoked["approval_id"].clone()).unwrap())
            .await
            .unwrap();
        assert_eq!(approval.status, "pending");
        let mut parked = child.clone();
        parked.status = "requires_action".into();
        parked.approval_ids = vec![approval.id];
        parked.tool_call_ids = vec![approval.tool_call_id.unwrap()];
        state.update_workflow_step_run(parked).await.unwrap();
        (
            steps.iter().find(|s| s.step_key == "primary").unwrap(),
            child_session,
            Some(approval),
        )
    };
    let leased = worker.session_id.unwrap_or(run.primary_session_id);
    assert_ne!(leased, other);
    // Stop polling the worker future while both cancel requests run. Neither
    // the adapter nor its cancellation watcher can finish cleanup early.
    let entered = client.poll_entered.notified();
    let mut running = Box::pin(request_json::<Value>(
        app.clone(),
        post(
            &format!("/api/workflow-step-runs/{}/run", worker.id),
            json!({"agent_id":worker.agent_id,"lease_seconds":600}),
        ),
    ));
    tokio::select! {
        _ = entered => {}
        early = &mut running => panic!("worker finished before poll: {early}"),
        _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("worker never reached poll"),
    }
    for _ in 0..2 {
        let ended: WorkflowRun = request_json(app.clone(), cancel(&run)).await;
        assert_eq!(ended.status, "cancelled");
        assert_eq!(ended.delegation_status.as_deref(), Some("cancel_requested"));
        assert!(
            !state
                .get_session(leased)
                .await
                .unwrap()
                .status
                .is_terminal()
        );
        assert_eq!(
            state.get_session(other).await.unwrap().status,
            SessionStatus::Terminated
        );
        if let Some(approval) = &waiting {
            assert_eq!(
                state.get_approval(approval.id).await.unwrap().status,
                "rejected"
            );
            assert_eq!(
                state
                    .get_tool_call(approval.tool_call_id.unwrap())
                    .await
                    .unwrap()
                    .status,
                "denied"
            );
        }
    }
    client.release_poll.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .unwrap();
    assert_eq!(result["step"]["status"], "cancelled");
    assert_eq!(
        state.get_session(leased).await.unwrap().status,
        SessionStatus::Terminated
    );
    let ended = state.get_workflow_run(run.id).await.unwrap();
    assert_eq!(ended.status, "cancelled");
    assert_eq!(ended.delegation_status.as_deref(), Some("cancelled"));
}

#[tokio::test]
async fn primary_delegated_lease_does_not_keep_waiting_child_open() {
    check_cancel_with_delegated_lease(false, "native_steps", false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_primary_delegated_lease_does_not_keep_waiting_child_open() {
    check_cancel_with_delegated_lease(true, "native_steps", false).await;
}

#[tokio::test]
async fn child_delegated_lease_does_not_keep_primary_open() {
    check_cancel_with_delegated_lease(false, "native_steps", true).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_child_delegated_lease_does_not_keep_primary_open() {
    check_cancel_with_delegated_lease(true, "native_steps", true).await;
}

#[tokio::test]
async fn child_delegated_lease_in_delegated_run_does_not_keep_primary_open() {
    check_cancel_with_delegated_lease(false, "delegated_runtime", true).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_child_delegated_lease_in_delegated_run_does_not_keep_primary_open() {
    check_cancel_with_delegated_lease(true, "delegated_runtime", true).await;
}

#[tokio::test]
async fn repeated_cancel_repairs_interrupted_cleanup_once() {
    let (state, app, agent) = fixture(false).await;
    let run = start_run(&app, &agent, json!({})).await;
    let id = run.primary_session_id;
    let approval = manual_approval(&state, id).await;
    // Fail the approval lookup after the cancellation and session status commit.
    let StoreBackend::Memory(inner) = &state.store else {
        unreachable!()
    };
    inner
        .write()
        .await
        .approvals
        .get_mut(&approval.id)
        .unwrap()
        .tool_call_id = Some(Uuid::new_v4());
    let (status, error) = request_value(app.clone(), cancel(&run)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Terminated
    );
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "pending"
    );
    inner
        .write()
        .await
        .approvals
        .insert(approval.id, approval.clone());
    for _ in 0..2 {
        let ended: WorkflowRun = request_json(app.clone(), cancel(&run)).await;
        assert_eq!(ended.status, "cancelled");
    }
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "rejected"
    );
    assert!(
        state
            .list_task_grants_for_workflow_run(run.id)
            .await
            .unwrap()
            .iter()
            .all(|g| g.status != "active")
    );
    let events = state.list_events(id).await.unwrap();
    for name in ["workflow.run.cancelled", "session.status_terminated"] {
        assert_eq!(
            events.iter().filter(|e| e.event_type == name).count(),
            1,
            "{name}"
        );
    }
    assert_eq!(
        state
            .list_audit_logs(Some(id))
            .await
            .unwrap()
            .iter()
            .filter(|a| a.action == "workflow.run.cancelled")
            .count(),
        1
    );
}

// Reproduce an interrupt between the decision and the queue write, even on
// a single-threaded memory store where concurrent HTTP calls may run serially.
async fn assert_approved_but_stopped(state: &AppState, approval_id: Uuid, job_count: usize) {
    let decision = state.get_approval(approval_id).await.unwrap();
    assert_eq!(decision.status, "approved");
    let call = state
        .get_tool_call(decision.tool_call_id.unwrap())
        .await
        .unwrap();
    assert_eq!(call.status, "denied");
    assert_eq!(call.result.unwrap()["reason"], "session ended");
    assert!(
        state
            .approval_commit_token_for_approval(approval_id)
            .await
            .unwrap()
            .is_none()
    );
    let jobs = state
        .execution_queue
        .list_for_session(decision.session_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), job_count);
    assert!(
        jobs.iter()
            .all(|j| j.status == ExecutionJobStatus::Canceled)
    );
    let events = state.list_events(decision.session_id).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "approval.approved" && e.actor_id == Some(approval_id))
            .count(),
        1
    );
    let audit = state
        .list_audit_logs(Some(decision.session_id))
        .await
        .unwrap();
    assert_eq!(
        audit
            .iter()
            .filter(|a| a.action == "approval.approved" && a.resource_id == Some(approval_id))
            .count(),
        1
    );
}

struct EndBeforeEnqueue;

#[async_trait::async_trait]
impl ExecutionWorker for EndBeforeEnqueue {
    fn mode(&self) -> &'static str {
        "queue"
    }
    async fn execute_approved_tool(
        &self,
        state: &AppState,
        approval: &Approval,
    ) -> Result<ExecutionWorkerOutcome, AppError> {
        // End after the decision and before enqueue. No other caller runs cleanup.
        commit_end(state, approval.session_id).await;
        QueueBackedExecutionWorker
            .execute_approved_tool(state, approval)
            .await
    }
}

async fn commit_end(state: &AppState, id: Uuid) {
    let thread = ensure_primary_session_thread(state, id).await.unwrap();
    state
        .set_session_and_primary_thread_status(
            id,
            thread.id,
            SessionStatus::Terminated,
            "terminated",
        )
        .await
        .unwrap();
}

async fn check_accepted_end(pg: bool, interrupt_enqueue: bool) {
    let (mut state, _, agent) = fixture(pg).await;
    if interrupt_enqueue {
        state.execution_worker = Arc::new(EndBeforeEnqueue);
    }
    let app = build_router(state.clone());
    let id = session(&app, &agent).await;
    let approval = pending(&state, &app, id).await;
    let (status, body) = request_value(app.clone(), approve(approval.id)).await;
    if interrupt_enqueue {
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
    } else {
        assert_eq!(status, StatusCode::OK, "{body}");
        let _: Value = request_json(app, interrupt(id)).await;
    }
    assert_approved_but_stopped(&state, approval.id, usize::from(!interrupt_enqueue)).await;
}

async fn check_delayed_enqueue(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let call = pending(&state, &app, id).await;
    let approved = state.decide_approval(call.id, "approved").await.unwrap();
    let _: Value = request_json(app, interrupt(id)).await;
    let error = state
        .execution_worker
        .execute_approved_tool(&state, &approved)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::CONFLICT);
    assert_eq!(
        state
            .get_tool_call(call.tool_call_id.unwrap())
            .await
            .unwrap()
            .status,
        "denied"
    );
    assert!(
        state
            .execution_queue
            .list_for_session(id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn delayed_approval_cannot_enqueue_after_interrupt() {
    check_delayed_enqueue(false).await;
}

async fn assigned_worker(
    executing: bool,
) -> (
    AppState,
    Router,
    execution_queue::ExecutionJob,
    RemoteComputerLease,
    RemoteComputerJobAssignment,
) {
    assigned_worker_in(false, executing).await
}

pub(crate) async fn assigned_worker_in(
    pg: bool,
    executing: bool,
) -> (
    AppState,
    Router,
    execution_queue::ExecutionJob,
    RemoteComputerLease,
    RemoteComputerJobAssignment,
) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let job = enqueue(&state, &app, id).await;
    let job = state.execution_queue.start(job.id, "worker").await.unwrap();
    let computer: RemoteComputer = request_json(app.clone(),post("/api/remote-computers",
        json!({"name":"worker-on-session-end","profile":"workspace-write","pod_name":format!("test-end-{id}")}))).await;
    let lease: RemoteComputerLease = request_json(
        app.clone(),
        post(
            &format!("/api/remote-computers/{}/leases", computer.id),
            json!({"session_id":id,"worker_id":"worker","lease_seconds":900}),
        ),
    )
    .await;
    let assignment: RemoteComputerJobAssignment = request_json(
        app.clone(),
        post(
            &format!("/api/execution-jobs/{}/remote-computer-lease", job.id),
            json!({"lease_id":lease.id}),
        ),
    )
    .await;
    let job = if executing {
        state
            .execution_queue
            .begin_executing_started(job.id, "worker", job.claim_generation)
            .await
            .unwrap()
    } else {
        job
    };
    (state, app, job, lease, assignment)
}

#[tokio::test]
async fn session_end_before_dispatch_releases_an_attached_worker_lease() {
    let (state, app, job, lease, assignment) = assigned_worker(false).await;
    assert_eq!(job.status, ExecutionJobStatus::Running);
    let _: Value = request_json(app, interrupt(job.session_id)).await;
    let lease_status = || async {
        state
            .list_remote_computer_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|l| l.id == lease.id)
            .unwrap()
            .status
    };
    assert_eq!(lease_status().await, "leased");
    let ended = run_claimed_execution_job(&state, &job, "worker")
        .await
        .unwrap();
    assert_eq!(ended.status, ExecutionJobStatus::Canceled);
    let assigned = state
        .list_remote_computer_job_assignments()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == assignment.id)
        .unwrap();
    assert_eq!(assigned.status, "canceled");
    assert_eq!(lease_status().await, "released");
}

#[tokio::test]
async fn session_end_during_retry_publication_does_not_rewrite_a_released_assignment() {
    let (state, app, job, _, assignment) = assigned_worker(true).await;
    assert!(job.attempt_count < job.max_attempts);
    let job = state
        .execution_queue
        .begin_finalizing_started(
            job.id,
            "worker",
            job.claim_generation,
            Some("transient"),
            json!({"stage":"transient"}),
        )
        .await
        .unwrap();
    // Crash after the first durable write of the retry tail.
    state
        .finalize_remote_computer_job_assignment_for_attempt(
            assignment.id,
            job.id,
            job.attempt_count,
            job.claim_generation,
            "worker",
            ExecutionJobStatus::Finalizing,
            "released",
            json!({"execution_job_status":"queued"}),
        )
        .await
        .unwrap();
    let _: Value = request_json(app, interrupt(job.session_id)).await;
    let done = run_claimed_execution_job(&state, &job, "worker")
        .await
        .unwrap();
    assert_eq!(done.status, ExecutionJobStatus::Canceled);
    assert_eq!(
        state.execution_queue.get(job.id).await.unwrap().status,
        ExecutionJobStatus::Canceled
    );
    assert_eq!(
        state
            .list_remote_computer_job_assignments()
            .await
            .unwrap()
            .into_iter()
            .find(|a| a.id == assignment.id)
            .unwrap()
            .status,
        "released"
    );
}

#[tokio::test]
async fn session_end_preserves_a_retry_event_without_a_remote_assignment() {
    let (state, app, agent) = fixture(false).await;
    let id = session(&app, &agent).await;
    let job = enqueue(&state, &app, id).await;
    let queue = &state.execution_queue;
    let job = queue.start(job.id, "worker").await.unwrap();
    let job = queue
        .begin_executing_started(job.id, "worker", job.claim_generation)
        .await
        .unwrap();
    let job = queue
        .begin_finalizing_started(
            job.id,
            "worker",
            job.claim_generation,
            Some("transient"),
            json!({"stage":"transient"}),
        )
        .await
        .unwrap();
    let event_type = "execution.retry_queued";
    state.append_event_once_for_execution_claim(
        &job,
        ExecutionJobStatus::Finalizing,
        crate::execution::execution_attempt_event_id(&job, event_type),
        "worker",
        Some(job.id),
        id,
        event_type,
        json!({"execution_job_id":job.id, "attempt_count":job.attempt_count, "status":"queued"}),
    ).await.unwrap();
    let _: Value = request_json(app, interrupt(id)).await;
    let done = run_claimed_execution_job(&state, &job, "worker")
        .await
        .unwrap();
    assert_eq!(done.status, ExecutionJobStatus::Canceled);
    let events = state.list_events(id).await.unwrap();
    assert_eq!(
        events.iter().filter(|e| e.event_type == event_type).count(),
        1
    );
    assert!(!events.iter().any(|e| e.event_type == "execution.failed"));
}

#[tokio::test]
async fn running_worker_keeps_its_lease_until_the_result_is_recorded() {
    let (state, app, job, lease, _) = assigned_worker(true).await;
    let id = job.session_id;
    let _: Value = request_json(app, interrupt(id)).await;
    let lease_status = || async {
        state
            .list_remote_computer_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|l| l.id == lease.id)
            .unwrap()
            .status
    };
    assert_eq!(lease_status().await, "leased");
    let job = state
        .execution_queue
        .begin_finalizing_started(job.id, "worker", job.claim_generation, None, json!({}))
        .await
        .unwrap();
    let done = run_claimed_execution_job(&state, &job, "worker")
        .await
        .unwrap();
    assert_eq!(done.status, ExecutionJobStatus::Completed);
    assert!(
        state
            .list_events(id)
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_type == "execution.completed")
    );
    assert_eq!(lease_status().await, "released");
}

// Hold the tool row until rejection, modification and another tool start
// have reached their respective locks. Use real Postgres waiters as barriers.
pub(super) async fn waiter(pool: &sqlx::PgPool, blockers: &[i32], exclude: i32) -> i32 {
    tokio::time::timeout(std::time::Duration::from_secs(6),async {
        loop {
            let pid=sqlx::query_scalar::<_,i32>(
                "SELECT pid FROM pg_stat_activity WHERE pid<>$2 AND pg_blocking_pids(pid) && $1::int[] LIMIT 1"
            ).bind(blockers).bind(exclude).fetch_optional(pool).await.unwrap();
            if let Some(pid)=pid {return pid}
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.expect("expected lock waiter")
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_before_run_for_wake_and_step_creation() {
    let (state, app, agent) = fixture(true).await;
    let run = start_run(&app, &agent, json!({})).await;
    let other = session(&app, &agent).await;
    let session = run.primary_session_id;
    let root = state
        .get_task_grant(run.root_task_grant_id.unwrap())
        .await
        .unwrap();
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let mut reversed = Vec::new();
    for path in ["wake", "step", "keyed", "grant", "other_grantee"] {
        let grantee = (path == "other_grantee").then_some(other);
        let mut barrier = pool.begin().await.unwrap();
        let pid: i32 =
            sqlx::query_scalar("SELECT pg_backend_pid() FROM workflow_runs WHERE id=$1 FOR UPDATE")
                .bind(run.id)
                .fetch_one(&mut *barrier)
                .await
                .unwrap();
        let write = async {
            let mut step =
                workflow_store_postgres_tests::postgres_workflow_step(run.id, path, Utc::now());
            step.session_id = Some(session);
            match path {
                "wake" => {
                    let mut tx = pool.begin().await.unwrap();
                    crate::store_workflows::lock_wake_rows(
                        &mut tx,
                        state.current_tenant_id(),
                        run.id,
                        session,
                        root.id,
                    )
                    .await
                    .unwrap();
                    tx.commit().await.unwrap();
                }
                "step" => {
                    state.create_workflow_step_run(step).await.unwrap();
                }
                "keyed" => {
                    state
                        .create_workflow_step_run_if_key_absent(step)
                        .await
                        .unwrap()
                        .unwrap();
                }
                "grant" | "other_grantee" => {
                    let grant = TaskGrant {
                        id: Uuid::new_v4(),
                        workflow_step_run_id: Some(step.id),
                        parent_grant_id: Some(root.id),
                        grantee_session_id: grantee.or(root.grantee_session_id),
                        ..root.clone()
                    };
                    state
                        .create_workflow_step_run_with_task_grant(step, grant)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
        };
        let probe = async {
            waiter(pool, &[pid], 0).await;
            // A writer waiting on the run must hold every session referenced
            // by the step and grant, even if the grantee has its own session.
            let unlocked =
                sqlx::query("SELECT 1 FROM sessions WHERE id IN ($1,$2) FOR UPDATE SKIP LOCKED")
                    .bind(session)
                    .bind(grantee)
                    .fetch_optional(&mut *barrier)
                    .await
                    .unwrap()
                    .is_some();
            barrier.rollback().await.unwrap();
            if unlocked {
                reversed.push(path);
            }
        };
        tokio::join!(write, probe);
    }
    assert!(reversed.is_empty(), "locked the run first: {reversed:?}");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_decline_modify_and_tool_start_share_a_lock_order() {
    let (state, app, agent) = fixture(true).await;
    let id = session(&app, &agent).await;
    let approval = pending(&state, &app, id).await;
    let mut tool = state
        .get_tool_call(approval.tool_call_id.unwrap())
        .await
        .unwrap();
    let version = state.current_agent_version(agent.id).await.unwrap();
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let mut barrier = pool.begin().await.unwrap();
    let holding = sqlx::query_scalar::<_, i32>(
        "SELECT pg_backend_pid() FROM tool_calls WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
    )
    .bind(state.current_tenant_id())
    .bind(tool.id)
    .fetch_one(&mut *barrier)
    .await
    .unwrap();
    let reject_state = state.clone();
    let reject = tokio::spawn(async move {
        reject_state
            .decline_approval_and_tool_call(approval.id, "rejected", "user")
            .await
    });
    let rejecting = waiter(pool, &[holding], 0).await;
    let modify_state = state.clone();
    let modify = tokio::spawn(async move {
        modify_state
            .modify_approval(
                approval.id,
                json!({"path":"test.txt","content":"edited"}),
                None,
            )
            .await
    });
    let modifying = waiter(pool, &[rejecting], 0).await;
    tool.id = Uuid::new_v4();
    tool.event_id = Some(Uuid::new_v4());
    let start_state = state.clone();
    let start = tokio::spawn(async move {
        start_state
            .commit_tool_invocation_start(tool, version.id, version.version)
            .await
    });
    waiter(pool, &[rejecting, modifying], modifying).await;
    barrier.commit().await.unwrap();
    let (reject, modify, start) = tokio::join!(reject, modify, start);
    assert_eq!(reject.unwrap().unwrap().0.status, "rejected");
    let error = modify.unwrap().unwrap_err();
    assert!(
        matches!(error.status, StatusCode::BAD_REQUEST | StatusCode::CONFLICT),
        "{error:?}"
    );
    start.unwrap().unwrap();
}

async fn claimed_step(state: &AppState, run: &WorkflowRun) -> WorkflowStepRun {
    let mut step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    let now = Utc::now();
    step.status = "running".into();
    step.claimed_by_worker = Some("claim".into());
    step.claim_owner_version = crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    step.lease_expires_at = Some(now + chrono::Duration::minutes(1));
    step.started_at = Some(now);
    state
        .claim_workflow_step_run_if_available(step, now)
        .await
        .unwrap()
}

async fn check_parked_end(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    for failed in [false, true] {
        let definition:WorkflowDefinition=request_json(app.clone(), post("/api/workflow-definitions",json!({
            "name":format!("Parked {}",Uuid::new_v4()),"entrypoint":"session-end",
            "execution_strategy":"delegated_runtime","runtime_adapter":"pi","runtime_mode":"normal",
            "release_state":"released","default_agent_id":agent.id,
            "step_graph":{"steps":[{"key":"one","type":"agent","start":true}]}
        }))).await;
        let run: WorkflowRun = request_json(
            app.clone(),
            post(
                "/api/workflow-runs",
                json!({"workflow_definition_id":definition.id}),
            ),
        )
        .await;
        let step = claimed_step(&state, &run).await;
        let id = step.session_id.unwrap_or(run.primary_session_id);
        // A delegated runtime persists a waiting call and its approval before parking.
        let template = pending(&state, &app, session(&app, &agent).await).await;
        let call = state
            .insert_tool_call(ToolCall {
                id: Uuid::new_v4(),
                session_id: id,
                event_id: None,
                task_grant_id: step.task_grant_id.or(run.root_task_grant_id),
                ..state
                    .get_tool_call(template.tool_call_id.unwrap())
                    .await
                    .unwrap()
            })
            .await
            .unwrap();
        let approval = state
            .insert_approval(Approval {
                id: Uuid::new_v4(),
                session_id: id,
                tool_call_id: Some(call.id),
                ..template
            })
            .await
            .unwrap();
        state
            .park_workflow_step_for_approval(
                step.id,
                "claim",
                Uuid::new_v4(),
                1,
                None,
                None,
                json!({}),
            )
            .await
            .unwrap();
        if failed {
            set_managed_session_status(&state, id, SessionStatus::Failed, "failed")
                .await
                .unwrap();
        } else {
            let _: Value = request_json(app.clone(), interrupt(id)).await;
        }
        assert_eq!(
            state.get_approval(approval.id).await.unwrap().status,
            "rejected"
        );
        assert_eq!(
            state
                .get_tool_call(approval.tool_call_id.unwrap())
                .await
                .unwrap()
                .status,
            "denied"
        );
        // The worker performs this final check after parking, even if the session has since ended.
        assert!(
            state
                .rearm_delegated_step_after_resolution(id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            state.get_workflow_step_run(step.id).await.unwrap().status,
            "waiting_approval"
        );
        assert_eq!(
            state
                .get_workflow_run(run.id)
                .await
                .unwrap()
                .delegation_status
                .as_deref(),
            Some("waiting_approval")
        );
    }
}

async fn check_late_worker_status(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let run = start_run(
        &app,
        &agent,
        json!({"steps":[{"key":"one","type":"agent","start":true}]}),
    )
    .await;
    let mut late = claimed_step(&state, &run).await;
    let ended: WorkflowRun = request_json(app, cancel(&run)).await;
    assert_eq!(ended.status, "cancelled");
    let before = state
        .list_events(run.primary_session_id)
        .await
        .unwrap()
        .len();
    let logs = state
        .list_audit_logs(Some(run.primary_session_id))
        .await
        .unwrap()
        .len();
    let recorded = update_workflow_run_status_and_record(&state, &run, "requires_action")
        .await
        .unwrap();
    assert_eq!(recorded.status, "cancelled");
    assert_eq!(
        state
            .list_events(run.primary_session_id)
            .await
            .unwrap()
            .len(),
        before
    );
    assert_eq!(
        state
            .list_audit_logs(Some(run.primary_session_id))
            .await
            .unwrap()
            .len(),
        logs
    );
    late.status = "requires_action".into();
    late.output_payload = json!({"worker_execution":{"status":"requires_action"}});
    late.lease_expires_at = None;
    let saved = state
        .update_claimed_workflow_step_run(late, "claim")
        .await
        .unwrap();
    assert_eq!(saved.status, "canceled");
    assert_eq!(
        saved.output_payload["worker_execution"]["status"],
        "canceled"
    );
    assert!(saved.completed_at.is_some());
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "cancelled"
    );
}

// A worker can still claim before the sweep, or immediately after a retry
// commits. Recovery of an earlier published decision must never republish it.
enum StopPoint {
    BeforeSweep,
    AfterRetry,
    LiveRecovery,
}
async fn check_stopped_worker(pg: bool, stop: StopPoint) {
    let (mut state, _, agent) = fixture(pg).await;
    let clock = if pg {
        None
    } else {
        let (queue, clock) = ExecutionQueue::memory_with_test_clock();
        state.execution_queue = queue;
        Some(clock)
    };
    let app = build_router(state.clone());
    let id = session(&app, &agent).await;
    let job = enqueue(&state, &app, id).await;
    let queue = &state.execution_queue;
    let first_retry = !matches!(stop, StopPoint::BeforeSweep);
    let live = matches!(stop, StopPoint::LiveRecovery);
    let result = if first_retry {
        let first = queue.start(job.id, "first").await.unwrap();
        let held = queue
            .begin_executing_started(first.id, "first", first.claim_generation)
            .await
            .unwrap();
        let details = json!({"stage":"transient","retry_after_ms":1});
        let finalizing = queue
            .begin_finalizing_started(
                held.id,
                "first",
                held.claim_generation,
                Some("retry"),
                details.clone(),
            )
            .await
            .unwrap();
        crate::execution::record_execution_failure_tail(&state, &finalizing, None, true, details)
            .await
            .unwrap();
        if !live {
            let _: Value = request_json(app, interrupt(id)).await;
            let queued = queue
                .finish_finalizing_started(held.id, "first", held.claim_generation, true)
                .await
                .unwrap();
            assert_eq!(queued.status, ExecutionJobStatus::Queued);
        }
        if let Some(clock) = clock {
            clock.write().await.expire_for_test(job.id);
        } else if let StoreBackend::Postgres(pool) = &state.store {
            sqlx::query("UPDATE execution_jobs SET lease_expires_at=now()-interval '1 second',available_at=NULL WHERE tenant_id=$1 AND id=$2")
              .bind(state.current_tenant_id()).bind(job.id).execute(pool).await.unwrap();
        }
        let second = if live {
            queue.resume_finalizing(job.id, "second").await.unwrap()
        } else {
            queue.start(job.id, "second").await.unwrap()
        };
        assert!(second.claim_generation > held.claim_generation);
        run_claimed_execution_job(&state, &second, "second").await
    } else {
        commit_end(&state, id).await;
        let claimed = queue.start(job.id, "first").await.unwrap();
        run_claimed_execution_job(&state, &claimed, "first").await
    };
    let settled = result.unwrap();
    if live {
        assert_eq!(settled.status, ExecutionJobStatus::Queued);
        assert_eq!(settled.attempt_count, 1);
    } else {
        assert_eq!(settled.status, ExecutionJobStatus::Canceled);
        assert_eq!(
            state.get_tool_call(job.tool_call_id).await.unwrap().status,
            "denied"
        );
    }
    let events = state.list_events(id).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "execution.retry_queued")
            .count(),
        usize::from(first_retry)
    );
    assert!(!events.iter().any(|e| e.event_type == "execution.failed"));
}
#[tokio::test]
async fn session_end_approved_idle() {
    check_accepted_end(false, false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_approved_idle() {
    check_accepted_end(true, false).await;
}

#[tokio::test]
async fn session_end_approved_late_enqueue() {
    check_accepted_end(false, true).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_approved_late_enqueue() {
    check_accepted_end(true, true).await;
}

#[tokio::test]
async fn session_end_delegated_parked() {
    check_parked_end(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_delegated_parked() {
    check_parked_end(true).await;
}

#[tokio::test]
async fn session_end_late_workflow_status() {
    check_late_worker_status(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_late_workflow_status() {
    check_late_worker_status(true).await;
}

#[tokio::test]
async fn session_end_ended_after_claim() {
    check_stopped_worker(false, StopPoint::BeforeSweep).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_ended_after_claim() {
    check_stopped_worker(true, StopPoint::BeforeSweep).await;
}

#[tokio::test]
async fn session_end_ended_after_retry() {
    check_stopped_worker(false, StopPoint::AfterRetry).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_ended_after_retry() {
    check_stopped_worker(true, StopPoint::AfterRetry).await;
}

#[tokio::test]
async fn session_end_live_retry_recovery() {
    check_stopped_worker(false, StopPoint::LiveRecovery).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_live_retry_recovery() {
    check_stopped_worker(true, StopPoint::LiveRecovery).await;
}

async fn check_modified_end(pg: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let approval = pending(&state, &app, id).await;
    let input = ModifyApproval {
        args: json!({"path":"test.txt","content":"edited"}),
        comment: Some("new content".into()),
    };
    let updated = state
        .modify_approval(approval.id, input.args.clone(), input.comment.clone())
        .await
        .unwrap();
    commit_end(&state, id).await;
    let error = crate::handlers::approvals::finish_modified_approval(&state, updated, input)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::CONFLICT);
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "rejected"
    );
    assert_eq!(
        state
            .get_tool_call(approval.tool_call_id.unwrap())
            .await
            .unwrap()
            .status,
        "denied"
    );
    assert!(
        state
            .execution_queue
            .list_for_session(id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        state
            .list_events(id)
            .await
            .unwrap()
            .iter()
            .filter(|e| e.event_type == "approval.modified" && e.actor_id == Some(approval.id))
            .count(),
        1
    );
    assert_eq!(
        state
            .list_audit_logs(Some(id))
            .await
            .unwrap()
            .iter()
            .filter(|a| a.action == "approval.modified" && a.resource_id == Some(approval.id))
            .count(),
        1
    );
}

#[tokio::test]
async fn session_end_after_modification() {
    check_modified_end(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_end_after_modification() {
    check_modified_end(true).await;
}

async fn check_interrupted_child(pg: bool, compensate: bool) {
    let successor = if compensate {
        json!({"key":"cleanup","type":"rollback_adapter","on_failure_of":["child"],
            "adapter":{"kind":"internal_compensation"}})
    } else {
        json!({"key":"after","type":"agent","depends_on":["child"]})
    };
    let (state, app, run, _) = child_workflow(pg, Some(successor)).await;
    let run = state
        .update_workflow_run_status(run.id, "running".into(), Some(Utc::now()), None)
        .await
        .unwrap();
    let step = claimed_step(&state, &run).await;
    let id = step.session_id.unwrap();
    let event = append_user_message_event(&state, id, "Start now".into())
        .await
        .unwrap();
    let job = state
        .enqueue_session_loop_job(id, Some(event.id), "user.message")
        .await
        .unwrap();
    let turn = state.start_session_loop_job(job.id, "claim").await.unwrap();
    set_managed_session_status(&state, id, SessionStatus::Running, "managed turn")
        .await
        .unwrap();
    let _: Value = request_json(app.clone(), interrupt(id)).await;
    let session = state.get_session(id).await.unwrap();
    let job = state
        .complete_session_loop_job(turn.id, "claim", turn.attempt_count)
        .await
        .unwrap();
    let refs = collect_session_runtime_refs(&state, id).await.unwrap();
    let stopped = Box::pin(update_workflow_step_after_worker_session(
        &state, &run, &step, &session, &job, "claim", refs, None, false,
    ))
    .await
    .unwrap();
    assert_eq!(stopped.status, "canceled");
    if !compensate {
        let run = state.get_workflow_run(run.id).await.unwrap();
        assert_eq!(run.status, "canceled");
        assert_ne!(
            state
                .get_task_grant(run.root_task_grant_id.unwrap())
                .await
                .unwrap()
                .status,
            "active"
        );
        let steps = state.list_workflow_step_runs(run.id).await.unwrap();
        assert!(
            steps
                .iter()
                .any(|s| s.step_key == "after" && s.status == "skipped")
        );
        return;
    }
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "running"
    );
    let cleanup = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.step_key == "cleanup")
        .expect("failure policy must run after a session interrupt");
    assert_eq!(cleanup.status, "queued");
    let result: Value = request_json(
        app,
        post(
            &format!("/api/workflow-step-runs/{}/run", cleanup.id),
            json!({"worker_id":"cleanup-worker"}),
        ),
    )
    .await;
    assert_eq!(result["step"]["status"], "completed");
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "canceled"
    );
}

#[tokio::test]
async fn session_interrupt_keeps_the_live_runs_failure_policy() {
    Box::pin(check_interrupted_child(false, true)).await;
}
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_interrupt_keeps_the_live_runs_failure_policy() {
    Box::pin(check_interrupted_child(true, true)).await;
}

#[tokio::test]
async fn session_interrupt_skips_dependents_and_closes_the_root_grant() {
    Box::pin(check_interrupted_child(false, false)).await;
}
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_interrupt_skips_dependents_and_closes_the_root_grant() {
    Box::pin(check_interrupted_child(true, false)).await;
}

#[tokio::test]
async fn cancellation_attempts_all_unfinished_sessions_even_if_cleanup_fails() {
    // Cover primary and child errors independently and in either HashSet order.
    for failed in [Some(0), Some(1), None] {
        check_all_ends(failed).await;
    }
}
async fn check_all_ends(failed: Option<usize>) {
    let (state, app, run, step) = run_with_child(false).await;
    let sessions = [run.primary_session_id, step.session_id.unwrap()];
    for (i, id) in sessions.into_iter().enumerate() {
        let held = manual_approval(&state, id).await;
        if failed.is_some_and(|n| n != i) {
            continue;
        }
        let StoreBackend::Memory(inner) = &state.store else {
            unreachable!()
        };
        inner
            .write()
            .await
            .approvals
            .get_mut(&held.id)
            .unwrap()
            .tool_call_id = Some(Uuid::new_v4());
    }
    assert_eq!(
        request_value(app, cancel(&run)).await.0,
        StatusCode::NOT_FOUND
    );
    for id in sessions {
        assert_eq!(
            state.get_session(id).await.unwrap().status,
            SessionStatus::Terminated
        );
    }
}

async fn check_other_end(pg: bool, interrupt_request: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let queued = enqueue(&state, &app, id).await;
    let pending = manual_approval(&state, id).await;
    let thread = ensure_primary_session_thread(&state, id).await.unwrap();
    state
        .set_session_and_primary_thread_status(id, thread.id, SessionStatus::Failed, "failed")
        .await
        .unwrap();
    if interrupt_request {
        assert_eq!(
            request_value(app, interrupt(id)).await.0,
            StatusCode::CONFLICT
        );
    } else {
        set_managed_session_status(&state, id, SessionStatus::Terminated, "late end")
            .await
            .unwrap();
    }
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Failed
    );
    assert_eq!(
        state.get_approval(pending.id).await.unwrap().status,
        "rejected"
    );
    assert!(
        state
            .execution_queue
            .list_for_session(id)
            .await
            .unwrap()
            .iter()
            .any(|job| job.id == queued.id && job.status == ExecutionJobStatus::Canceled)
    );
    let events = state.list_events(id).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "session.status_failed")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "thread.status_changed"
                && e.actor_id == Some(thread.id)
                && e.payload["status"] == "failed")
            .count(),
        1
    );
    assert!(!events.iter().any(|e| matches!(
        e.event_type.as_str(),
        "user.interrupt" | "session.status_terminated"
    )));
}

#[tokio::test]
async fn another_terminal_status_finishes_cleanup() {
    check_other_end(false, false).await;
}
#[tokio::test]
async fn interrupt_finishes_cleanup_before_refusing_a_failed_session() {
    check_other_end(false, true).await;
}
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_other_terminal_status_and_interrupt_finish_cleanup() {
    for interrupt_request in [false, true] {
        check_other_end(true, interrupt_request).await;
    }
}

// A late result must queue behind rejection's event lock without holding its tool.
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_approval_request_result_takes_event_before_tool() {
    let (state, app, agent) = fixture(true).await;
    let id = session(&app, &agent).await;
    let approval = pending(&state, &app, id).await;
    let tool = approval.tool_call_id.unwrap();
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let tenant = state.current_tenant_id();
    sqlx::query("UPDATE tool_calls SET tool_name='approval.request',status='running',completed_at=NULL WHERE tenant_id=$1 AND id=$2")
        .bind(tenant).bind(tool).execute(pool).await.unwrap();
    let mut rejection = pool.begin().await.unwrap();
    let pid=sqlx::query_scalar::<_,i32>("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
        .bind(tenant).bind(id).fetch_one(&mut *rejection).await.unwrap();
    let writer = state.clone();
    let result = tokio::spawn(async move {
        writer
            .commit_tool_invocation_result(
                tool,
                "completed",
                json!({"status":"approval_requested","approval_id":approval.id}),
                "manual",
            )
            .await
    });
    waiter(pool, &[pid], 0).await;
    let lock =
        sqlx::query("SELECT id FROM tool_calls WHERE tenant_id=$1 AND id=$2 FOR UPDATE NOWAIT")
            .bind(tenant)
            .bind(tool)
            .fetch_one(&mut *rejection)
            .await;
    rejection.rollback().await.unwrap();
    result.await.unwrap().unwrap();
    lock.expect("the waiting result must not hold rejection's tool row");
    let (decision, _, _) = state
        .decline_approval_and_tool_call(approval.id, "rejected", "user")
        .await
        .unwrap();
    assert_eq!(decision.status, "rejected");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_bridge_can_publish_approval_while_worker_saves_a_step() {
    let (state, _, run, _) = run_with_child(true).await;
    let mut step = claimed_step(&state, &run).await;
    let tenant = state.current_tenant_id();
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let mut bridge = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout = '500ms'")
        .execute(&mut *bridge)
        .await
        .unwrap();
    let pid=sqlx::query_scalar::<_,i32>("UPDATE workflow_step_runs SET status='waiting_approval',claimed_by_worker=NULL,claim_owner_version=0,lease_expires_at=NULL WHERE tenant_id=$1 AND id=$2 RETURNING pg_backend_pid()")
        .bind(tenant).bind(step.id).fetch_one(&mut *bridge).await.unwrap();
    let writer = state.clone();
    step.status = "completed".into();
    let save =
        tokio::spawn(async move { writer.update_claimed_workflow_step_run(step, "claim").await });
    waiter(pool, &[pid], 0).await;
    let update=sqlx::query("UPDATE workflow_runs SET delegation_status='waiting_approval' WHERE tenant_id=$1 AND id=$2")
        .bind(tenant).bind(run.id).execute(&mut *bridge).await;
    bridge.commit().await.unwrap();
    let saved = save.await.unwrap();
    update.expect("the worker must allow a non-key update of the run");
    assert_eq!(saved.unwrap_err().status, StatusCode::NOT_FOUND);
    assert_eq!(
        state
            .get_workflow_run(run.id)
            .await
            .unwrap()
            .delegation_status
            .as_deref(),
        Some("waiting_approval")
    );
}

async fn check_recovered_cancellation(pg: bool, recover: bool) {
    let (state, app, agent) = fixture(pg).await;
    let id = session(&app, &agent).await;
    let job = enqueue(&state, &app, id).await;
    commit_end(&state, id).await;
    state
        .execution_queue
        .cancel_if_queued(job.id)
        .await
        .unwrap();
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-mdn-agents-worker-id", "cancel-owner".parse().unwrap());
    headers.insert("x-mdn-agents-subject", "worker".parse().unwrap());
    headers.insert("x-mdn-agents-roles", "worker".parse().unwrap());
    let settled = if recover {
        crate::handlers::execution_jobs::worker_recover_execution_cancellation(
            &state, job.id, &headers,
        )
        .await
        .unwrap()
    } else {
        state
            .execution_queue
            .claim_cancellation(job.id, "cancel-owner")
            .await
            .unwrap();
        set_managed_session_status(&state, id, SessionStatus::Terminated, "retry")
            .await
            .unwrap();
        assert_eq!(
            state.get_tool_call(job.tool_call_id).await.unwrap().status,
            "waiting_approval"
        );
        crate::handlers::execution_jobs::worker_run_execution_job(&state, job.id, &headers)
            .await
            .unwrap()
    };
    assert_eq!(settled.status, ExecutionJobStatus::Canceled);
    assert_eq!(
        state.get_tool_call(job.tool_call_id).await.unwrap().status,
        "denied"
    );
}

async fn run_canceling_worker(app: &Router, id: Uuid, worker: &str) {
    let job: execution_queue::ExecutionJob = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/execution-jobs/{id}/run"))
            .header("x-mdn-agents-worker-id", worker)
            .header("x-mdn-agents-subject", "worker")
            .header("x-mdn-agents-roles", "worker")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(job.status, ExecutionJobStatus::Canceled);
}

async fn hold_session_events(
    state: &AppState,
    session_id: Uuid,
) -> (
    &sqlx::PgPool,
    sqlx::Transaction<'static, sqlx::Postgres>,
    i32,
) {
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let mut tx = pool.begin().await.unwrap();
    let pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::uuid::text, 0))")
        .bind(state.current_tenant_id()).bind(session_id).fetch_one(&mut *tx).await.unwrap();
    (pool, tx, pid)
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_run_canceled_after_step_save_skips_compensation() {
    let cleanup = json!({"key":"cleanup","type":"rollback_adapter","on_failure_of":["child"],
        "adapter":{"kind":"internal_compensation"}});
    let (state, _, run, _) = child_workflow(true, Some(cleanup)).await;
    let step = claimed_step(&state, &run).await;
    let id = step.session_id.unwrap();
    let job = state
        .enqueue_session_loop_job(id, None, "user.message")
        .await
        .unwrap();
    let turn = state.start_session_loop_job(job.id, "claim").await.unwrap();
    commit_end(&state, id).await;
    let session = state.get_session(id).await.unwrap();
    let job = state
        .complete_session_loop_job(turn.id, "claim", turn.attempt_count)
        .await
        .unwrap();

    // Publication of the step event follows the save and precedes the second run read.
    let (pool, barrier, pid) = hold_session_events(&state, run.primary_session_id).await;
    let save = Box::pin(update_workflow_step_after_worker_session(
        &state,
        &run,
        &step,
        &session,
        &job,
        "claim",
        Default::default(),
        None,
        false,
    ));
    let (result, ()) = tokio::join!(save, async {
        waiter(pool, &[pid], 0).await;
        assert_eq!(
            state.get_workflow_step_run(step.id).await.unwrap().status,
            "canceled"
        );
        let canceled = state
            .update_workflow_run_status(
                run.id,
                "cancelled".into(),
                run.started_at,
                Some(Utc::now()),
            )
            .await
            .unwrap();
        assert_eq!(canceled.status, "cancelled");
        barrier.commit().await.unwrap();
    });
    assert_eq!(result.unwrap().status, "canceled");
    assert!(
        !state
            .list_workflow_step_runs(run.id)
            .await
            .unwrap()
            .iter()
            .any(|s| s.step_key == "cleanup")
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_cancel_during_worker_run_settles_the_call() {
    let (state, app, job, _, _) = assigned_worker_in(true, false).await;
    // Pause at the handoff event, after /run checked the job and before tool dispatch.
    let (pool, barrier, pid) = hold_session_events(&state, job.session_id).await;
    // The fixture starts a direct runner. Hand its live claim back to /run.
    let token = sqlx::query_scalar(
        "SELECT active_runner_token FROM execution_jobs WHERE tenant_id=$1 AND id=$2",
    )
    .bind(state.current_tenant_id())
    .bind(job.id)
    .fetch_one(pool)
    .await
    .unwrap();
    state
        .execution_queue
        .release_claimed_runner(job.id, token)
        .await
        .unwrap();
    let run = run_canceling_worker(&app, job.id, "worker");
    tokio::join!(run, async {
        waiter(pool, &[pid], 0).await;
        let canceled = state.execution_queue.cancel(job.id).await.unwrap();
        assert_eq!(canceled.status, ExecutionJobStatus::CancelRequested);
        commit_end(&state, job.session_id).await;
        barrier.commit().await.unwrap();
    });
    assert_eq!(
        state.get_tool_call(job.tool_call_id).await.unwrap().status,
        "denied"
    );
}

enum Sweep {
    Worker,
    SessionEnd,
}

async fn check_canceling_computer(pg: bool, sweep: Sweep, claim_lease: bool) {
    let (state, app, b, lease, assignment) = assigned_worker_in(pg, false).await;
    let queue = &state.execution_queue;
    let a = enqueue(&state, &app, b.session_id).await;
    let a = queue.start(a.id, "sibling").await.unwrap();
    for id in [a.id, b.id] {
        assert_eq!(
            queue.cancel(id).await.unwrap().status,
            ExecutionJobStatus::CancelRequested
        );
    }
    if matches!(sweep, Sweep::Worker) {
        commit_end(&state, b.session_id).await;
    }

    // Pause B after marking its assignment, or one write later with its lease claimed.
    state
        .finalize_remote_computer_job_assignment_for_attempt(
            assignment.id,
            b.id,
            b.attempt_count,
            b.claim_generation,
            "worker",
            ExecutionJobStatus::CancelRequested,
            "assigned",
            json!({"execution_cancellation_cleanup":{"status":"started"}}),
        )
        .await
        .unwrap();
    let claimed = if claim_lease {
        Some(
            state
                .claim_remote_computer_lease_runtime_cleanup(
                    lease.id,
                    "execution_job_cancel",
                    "canceled",
                    None,
                )
                .await
                .unwrap()
                .expect("B owns the cleanup"),
        )
    } else {
        None
    };

    match sweep {
        Sweep::Worker => run_canceling_worker(&app, a.id, "sibling").await,
        Sweep::SessionEnd => {
            let _: Value = request_json(app.clone(), interrupt(b.session_id)).await;
        }
    }
    if let Some(mut claimed) = claimed {
        // Let B resume the same intent through /run without waiting for claim expiry.
        claimed
            .metadata
            .as_object_mut()
            .unwrap()
            .remove(REMOTE_COMPUTER_RUNTIME_CLEANUP_CLAIM_UNTIL_MARKER);
        state
            .schedule_remote_computer_lease_cleanup_retry(lease.id, claimed.metadata)
            .await
            .unwrap();
    }
    run_canceling_worker(&app, b.id, "worker").await;
    if matches!(sweep, Sweep::SessionEnd) {
        run_canceling_worker(&app, a.id, "sibling").await;
    }
    for id in [a.id, b.id] {
        assert_eq!(
            queue.get(id).await.unwrap().status,
            ExecutionJobStatus::Canceled
        );
    }
    let stored = state
        .list_remote_computer_job_assignments()
        .await
        .unwrap()
        .into_iter()
        .find(|item| item.id == assignment.id)
        .unwrap();
    assert_eq!(stored.status, "canceled");
    let stored = state
        .list_remote_computer_leases()
        .await
        .unwrap()
        .into_iter()
        .find(|item| item.id == lease.id)
        .unwrap();
    assert_eq!(stored.status, "released");
}

#[tokio::test]
async fn worker_sweep_keeps_canceling_computer() {
    Box::pin(check_canceling_computer(false, Sweep::Worker, false)).await;
}

#[tokio::test]
async fn worker_sweep_keeps_canceling_computer_claim() {
    Box::pin(check_canceling_computer(false, Sweep::Worker, true)).await;
}

#[tokio::test]
async fn end_sweep_keeps_canceling_computer() {
    Box::pin(check_canceling_computer(false, Sweep::SessionEnd, false)).await;
}

#[tokio::test]
async fn end_sweep_keeps_canceling_computer_claim() {
    Box::pin(check_canceling_computer(false, Sweep::SessionEnd, true)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_worker_sweep_keeps_canceling_computer() {
    Box::pin(check_canceling_computer(true, Sweep::Worker, false)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_worker_sweep_keeps_canceling_computer_claim() {
    Box::pin(check_canceling_computer(true, Sweep::Worker, true)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_end_sweep_keeps_canceling_computer() {
    Box::pin(check_canceling_computer(true, Sweep::SessionEnd, false)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_end_sweep_keeps_canceling_computer_claim() {
    Box::pin(check_canceling_computer(true, Sweep::SessionEnd, true)).await;
}

async fn check_unknown_outcome(pg: bool) {
    let (state, app, job, lease, assignment) = assigned_worker_in(pg, true).await;
    let _: Value = request_json(app, interrupt(job.session_id)).await;
    let before = state.get_tool_call(job.tool_call_id).await.unwrap();
    let recovering = state
        .execution_queue
        .begin_finalizing_started(
            job.id,
            "worker",
            job.claim_generation,
            None,
            json!({"stage":"outcome_reconciliation"}),
        )
        .await
        .unwrap();
    let done = Box::pin(run_claimed_execution_job(&state, &recovering, "worker"))
        .await
        .unwrap();
    assert_eq!(done.status, ExecutionJobStatus::OutcomeUnknown);
    assert_eq!(
        state.get_tool_call(job.tool_call_id).await.unwrap().status,
        before.status
    );
    let stored = state
        .list_remote_computer_job_assignments()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == assignment.id)
        .unwrap();
    assert_eq!(stored.status, "released");
    assert_eq!(
        state
            .list_remote_computer_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|l| l.id == lease.id)
            .unwrap()
            .status,
        "released"
    );
}

async fn check_stale_graph(pg: bool, status: &str) {
    let (state, app, run, mut step) = run_with_child(pg).await;
    let definition = state
        .get_workflow_definition(run.workflow_definition_id.unwrap())
        .await
        .unwrap();
    step.status = status.into();
    step.completed_at = Some(Utc::now());
    let saved = state.update_workflow_step_run(step).await.unwrap();
    let ended: WorkflowRun = request_json(app, cancel(&run)).await;
    assert_eq!(ended.status, "cancelled");
    let before = state.list_workflow_transitions(run.id).await.unwrap().len();
    let events = state
        .list_events(run.primary_session_id)
        .await
        .unwrap()
        .len();
    let logs = state
        .list_audit_logs(Some(run.primary_session_id))
        .await
        .unwrap()
        .len();
    Box::pin(finalize_workflow_graph_after_transition_policy(
        &state,
        &definition,
        &run,
        &saved,
    ))
    .await
    .unwrap();
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "cancelled"
    );
    assert_eq!(
        state.list_workflow_transitions(run.id).await.unwrap().len(),
        before
    );
    assert_eq!(
        state
            .list_events(run.primary_session_id)
            .await
            .unwrap()
            .len(),
        events
    );
    assert_eq!(
        state
            .list_audit_logs(Some(run.primary_session_id))
            .await
            .unwrap()
            .len(),
        logs
    );
}

#[tokio::test]

async fn unknown_outcome_releases_the_lease() {
    Box::pin(check_unknown_outcome(false)).await;
}

#[tokio::test]

async fn worker_run_settles_the_call_after_cancellation() {
    Box::pin(check_recovered_cancellation(false, false)).await;
}

#[tokio::test]

async fn worker_recovery_settles_the_call_after_cancellation() {
    Box::pin(check_recovered_cancellation(false, true)).await;
}

#[tokio::test]

async fn late_completion_cannot_publish_a_transition() {
    Box::pin(check_stale_graph(false, "completed")).await;
}

#[tokio::test]

async fn late_failure_cannot_publish_a_transition() {
    Box::pin(check_stale_graph(false, "failed")).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_unknown_outcome_releases_the_lease() {
    Box::pin(check_unknown_outcome(true)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_worker_run_settles_the_call_after_cancellation() {
    Box::pin(check_recovered_cancellation(true, false)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_worker_recovery_settles_the_call_after_cancellation() {
    Box::pin(check_recovered_cancellation(true, true)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_late_completion_cannot_publish_a_transition() {
    Box::pin(check_stale_graph(true, "completed")).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_late_failure_cannot_publish_a_transition() {
    Box::pin(check_stale_graph(true, "failed")).await;
}
