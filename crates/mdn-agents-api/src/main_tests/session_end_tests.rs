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

async fn pending(state: &AppState, app: &Router, session_id: Uuid) -> Approval {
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

async fn enqueue(state: &AppState, app: &Router, id: Uuid) -> execution_queue::ExecutionJob {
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
    let (state, app, primary) = fixture(pg).await;
    let agent: Agent = request_json(app.clone(), post("/api/agents",json!({
        "name":format!("Child {}", Uuid::new_v4()), "kind":"specialist", "agent_role":"specialist",
        "provider":"mock", "tools":["file.write","approval.request"]
    }))).await;
    let version = state.get_agent_version(agent.id, 1).await.unwrap();
    let run = start_run(&app, &primary, json!({"steps":[{
        "key":"child","type":"agent","agent_id":agent.id,"agent_version_id":version.id,"start":true
    }]})).await;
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
    let (state, app, agent) = fixture(false).await;
    let id = session(&app, &agent).await;
    let job = enqueue(&state, &app, id).await;
    let job = state.execution_queue.start(job.id, "worker").await.unwrap();
    let computer: RemoteComputer = request_json(app.clone(),post("/api/remote-computers",
        json!({"name":"worker-on-session-end","profile":"workspace-write","pod_name":"test-end"}))).await;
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
    let error = run_claimed_execution_job(&state, &job, "worker")
        .await
        .unwrap_err();
    assert!(error.message.contains("no longer active"), "{error:?}");
    assert_eq!(
        state.execution_queue.get(job.id).await.unwrap().status,
        ExecutionJobStatus::Failed
    );
    let assigned = state
        .list_remote_computer_job_assignments()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.id == assignment.id)
        .unwrap();
    assert_eq!(assigned.status, "failed");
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
