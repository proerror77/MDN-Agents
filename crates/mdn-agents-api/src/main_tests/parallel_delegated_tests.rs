use super::*;

struct Parallel {
    state: AppState,
    app: Router,
    run: WorkflowRun,
    a: WorkflowStepRun,
    b: WorkflowStepRun,
    client: Arc<RecordingCodexAppServerClient>,
    _dir: tempfile::TempDir,
}

fn post(uri: &str, body: Value, role: &str) -> Request<Body> {
    json_request_with_headers("POST", uri, body, &[("x-mdn-agents-roles", role)])
}

impl Parallel {
    async fn new(pg: bool, strategy: &str, adapter: &str, polls: Vec<&str>) -> Self {
        Self::setup(pg, strategy, adapter, polls, false).await
    }

    async fn setup(
        pg: bool,
        strategy: &str,
        adapter: &str,
        polls: Vec<&str>,
        shared: bool,
    ) -> Self {
        let state = if pg {
            workflow_start_tests::in_another_tenant(
                workflow_store_postgres_tests::postgres_workflow_store_state().await,
            )
            .await
        } else {
            test_state_with_worker(Arc::new(InlineExecutionWorker))
        };
        Self::build(state, strategy, adapter, polls, shared).await
    }

    async fn build(
        mut state: AppState,
        strategy: &str,
        adapter: &str,
        polls: Vec<&str>,
        shared: bool,
    ) -> Self {
        if let StoreBackend::Postgres(pool) = &state.store {
            state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
        }
        let dir = tempfile::tempdir().unwrap();
        state.workspace_root = dir.path().join("workspace");
        let client = Arc::new(RecordingCodexAppServerClient::with_poll_statuses(polls));
        state.codex_app_server_config = Some(CodexAppServerConfig {
            endpoint: "http://codex-app-server.test".into(),
            timeout_seconds: 5,
        });
        state.codex_app_server_client = client.clone();
        let app = build_router(state.clone());
        let profile_id = if adapter == "claude_code" {
            let path = dir.path().join("claude");
            fs::write(&path, r#"#!/bin/sh
printf '%s|%s|%s' "${MDN_AGENTS_RESUME_DELTA_EVENTS+resume}" "${MDN_AGENTS_RESUME_EXTERNAL_REF:-}" "${MDN_AGENTS_RESUME_CURSOR:-}" > received
printf '%s' "$MDN_AGENTS_AGENT_TASK" > received-task
printf '%s' "$MDN_AGENTS_RESUME_DELTA_EVENTS" > received-delta
echo '{"type":"result","subtype":"success","session_id":"bravo","result":"Done"}'
"#).unwrap();
            #[cfg(unix)]
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
            let profile: AgentRuntimeProfile = request_json(
                app.clone(),
                post(
                    "/api/agent-runtime-profiles",
                    json!({"name":"parallel", "runtime_type":adapter, "command":path}),
                    "admin",
                ),
            )
            .await;
            Some(profile.id)
        } else {
            None
        };
        let create = |name: &str| {
            request_json::<Agent>(
                app.clone(),
                post(
                    "/api/agents",
                    json!({
                        "name":name, "kind":"worker", "provider":"mock", "model":"mock-1",
                        "runtime_profile_id":profile_id,
                        "runtime_config":{"session_interaction":session_interaction_tests::contract()},
                        "tools":["file.read","file.write"], "system_prompt":"Use the bridge."
                    }),
                    "admin",
                ),
            )
        };
        let alpha = create("alpha").await;
        let bravo = create("bravo").await;
        let version = state.list_agent_versions(alpha.id).await.unwrap().remove(0);
        let mut steps = vec![
            json!({"key":"a","type":"delegated_runtime","start":true,
                "agent_id":alpha.id,"agent_version_id":version.id}),
            json!({"key":"b","type":"delegated_runtime","start":true}),
        ];
        if shared {
            steps[0] = json!({"key":"a","type":"delegated_runtime","start":true});
        }
        if strategy == "native_steps" {
            steps.push(json!({"key":"join","type":"agent","depends_on":["a","b"]}));
        }
        let definition: WorkflowDefinition = request_json(
            app.clone(),
            post("/api/workflow-definitions",json!({
                "name":"Parallel", "entrypoint":"parallel", "default_agent_id":bravo.id,
                "execution_strategy":strategy, "runtime_adapter":adapter,"release_state":"released",
                "step_graph":{"steps":steps},
                "handoff_rules":{"root_task_grant":{"tool_scope":{
                    "read":["file.read"],"write":["file.write"],"external_write":[]}}}
            }), "admin"),
        ).await;
        let run: WorkflowRun = request_json(
            app.clone(),
            post(
                "/api/workflow-runs",
                json!({"workflow_definition_id":definition.id, "input_payload":{"goal":"Review"}}),
                "operator",
            ),
        )
        .await;
        let steps = state.list_workflow_step_runs(run.id).await.unwrap();
        let step = |key| steps.iter().find(|s| s.step_key == key).unwrap().clone();
        let a = step("a");
        let b = step("b");
        assert_eq!(a.agent_id == b.agent_id, shared);
        assert_eq!(
            a.session_id.unwrap_or(run.primary_session_id) == run.primary_session_id,
            shared
        );
        assert_eq!(
            b.session_id.unwrap_or(run.primary_session_id),
            run.primary_session_id
        );
        Self {
            state,
            app,
            run,
            a,
            b,
            client,
            _dir: dir,
        }
    }

    async fn bridge(&self, step: &WorkflowStepRun) -> BridgeFixture {
        claim_bridge(
            self.state.clone(),
            self.app.clone(),
            self.run.id,
            step.id,
            step.session_id.unwrap_or(self.run.primary_session_id),
            step.agent_id.unwrap(),
            self.run.runtime_adapter.as_deref().unwrap(),
        )
        .await
    }

    async fn execute(&self, step: &WorkflowStepRun) -> Value {
        request_json(
            self.app.clone(),
            post(
                &format!("/api/workflow-step-runs/{}/run", step.id),
                json!({"agent_id":step.agent_id}),
                "operator",
            ),
        )
        .await
    }

    async fn cancel(&self) {
        let cancelled: WorkflowRun = request_json(
            self.app.clone(),
            post(
                &format!("/api/workflow-runs/{}/cancel", self.run.id),
                json!({}),
                "operator",
            ),
        )
        .await;
        assert_eq!(cancelled.status, "cancelled");
    }

    async fn summary(&self) -> WorkflowRun {
        self.state.get_workflow_run(self.run.id).await.unwrap()
    }

    async fn submit(&self) -> (StatusCode, Value) {
        request_value(
            self.app.clone(),
            post(
                &format!("/api/sessions/{}/events", self.run.primary_session_id),
                json!({"events":[{"type":"user.interaction","payload":{"event_name":"quote.adjust",
                "expected_revision":0, "request_id":Uuid::new_v4(),"input":{"reason":"Review"}}}]}),
                "admin",
            ),
        )
        .await
    }

    async fn park_a(&self) -> Uuid {
        let f = self.bridge(&self.a).await;
        let approval = write(&f).await;
        let step = self.state.get_workflow_step_run(f.step_id).await.unwrap();
        self.state
            .park_workflow_step_for_approval(
                f.step_id,
                &f.worker_id,
                f.attempt_id,
                step.resume_after_event_seq.unwrap(),
                Some("alpha".into()),
                Some("cursor-a".into()),
                json!({}),
            )
            .await
            .unwrap();
        approval
    }

    async fn approve(&self, approval: Uuid) {
        let _: Approval = request_json(
            self.app.clone(),
            post(
                &format!("/api/approvals/{approval}/approve"),
                json!({}),
                "approver",
            ),
        )
        .await;
        let a = self.state.get_workflow_step_run(self.a.id).await.unwrap();
        assert_eq!(a.status, "queued");
        assert!(a.resume_after_event_seq.is_some());
    }

    fn received(&self, step: &WorkflowStepRun) -> String {
        let session = step.session_id.unwrap_or(self.run.primary_session_id);
        fs::read_to_string(
            self.state
                .workspace_root
                .join(session.to_string())
                .join("received"),
        )
        .unwrap()
    }
}

async fn write(f: &BridgeFixture) -> Uuid {
    let result = f
        .call(
            &f.raw_token,
            json!("write"),
            &json!({
                "name":"forge_tool_file_write","idempotency_key":"write",
                "arguments":{"path":"out.txt","content":"approval required"}
            }),
        )
        .await;
    assert_eq!(result["status"], "approval_required", "{result}");
    serde_json::from_value(result["approval_id"].clone()).unwrap()
}

async fn sibling_report(pg: bool, strategy: &str, report: &str, input: bool) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec![report]).await;
    let f = if input {
        None
    } else {
        Some(p.bridge(&p.b).await)
    };
    let response = p.execute(&p.a).await;
    assert_eq!(
        response["step"]["status"],
        if report == "failed" {
            "requires_action"
        } else {
            "completed"
        },
        "{response}"
    );
    let run = p.summary().await;
    assert!(workflow_run_status_allows_execution(&run.status));
    assert_eq!(run.delegation_status.as_deref(), Some(report));
    if let Some(f) = f {
        let workspace = p.state.workspace_root.join(f.session_id.to_string());
        fs::create_dir_all(&workspace).unwrap();
        fs::write(workspace.join("doc.txt"), "test").unwrap();
        let read = f
            .call(&f.raw_token, json!("read"), &json!({
                "name":"forge_tool_file_read","idempotency_key":"read","arguments":{"path":"doc.txt"}
            }))
            .await;
        assert!(
            read["result"]["files"]
                .as_array()
                .is_some_and(|files| !files.is_empty()),
            "{read}"
        );
        write(&f).await;
    } else {
        let (status, body) = p.submit().await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            p.state
                .interaction_events(run.primary_session_id, None, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}

async fn resume_own_conversation(pg: bool, strategy: &str, missing: bool) {
    let p = Parallel::new(pg, strategy, "claude_code", vec![]).await;
    let approval = p.park_a().await;
    if missing {
        let mut a = p.state.get_workflow_step_run(p.a.id).await.unwrap();
        a.external_run_ref = None;
        a.runtime_event_cursor = None;
        p.state.update_workflow_step_run(a).await.unwrap();
    }
    let response = p.execute(&p.b).await;
    assert_eq!(response["step"]["status"], "completed", "{response}");
    let run = p.summary().await;
    assert_eq!(run.external_run_ref.as_deref(), Some("bravo"));
    assert_eq!(run.runtime_event_cursor.as_deref(), Some("event:1"));
    p.approve(approval).await;
    let response = p.execute(&p.a).await;
    assert_eq!(response["step"]["status"], "completed", "{response}");
    assert_eq!(
        p.received(&p.a),
        if missing {
            "resume||"
        } else {
            "resume|alpha|cursor-a"
        }
    );
}

async fn fresh_start(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "claude_code", vec![]).await;
    p.approve(p.park_a().await).await;
    assert_eq!(
        p.summary().await.delegation_status.as_deref(),
        Some("resumable")
    );
    let response = p.execute(&p.b).await;
    assert_eq!(response["step"]["status"], "completed", "{response}");
    assert_eq!(p.received(&p.b), "||");
}

async fn queued_resume(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["completed"]).await;
    p.approve(p.park_a().await).await;
    let response = p.execute(&p.b).await;
    assert_eq!(response["step"]["status"], "completed", "{response}");
    assert_ne!(
        p.summary().await.delegation_status.as_deref(),
        Some("resumable")
    );
    let session = p.a.session_id.unwrap();
    let event = p
        .state
        .append_event(
            "user",
            None,
            session,
            "user.message",
            json!({"message":"continue"}),
        )
        .await
        .unwrap();
    assert!(
        project_session_event_to_loop(&p.state, &event)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        p.state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap()
            .is_empty()
    );
    let (_, owner) = p
        .state
        .delegated_runtime_step_for_session(session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.id, p.a.id);
    let (cancelled, _, _) = p
        .state
        .request_workflow_run_cancellation(p.run.id)
        .await
        .unwrap();
    assert_eq!(cancelled.delegation_status.as_deref(), Some("cancelled"));
}

async fn cancel_pending(pg: bool, strategy: &str, leased: bool) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running", "running"]).await;
    for step in [&p.a, &p.b] {
        if leased && step.id == p.b.id {
            let f = p.bridge(step).await;
            p.state
                .update_workflow_step_delegation_state(
                    f.step_id,
                    &f.worker_id,
                    Some(f.attempt_id),
                    Some("thread-2:turn-2".into()),
                    Some("turn.created".into()),
                    None,
                )
                .await
                .unwrap();
        } else {
            let response = p.execute(step).await;
            assert_eq!(response["step"]["status"], "running", "{response}");
        }
    }
    p.cancel().await;
    p.cancel().await;
    let calls = p.client.calls.lock().await;
    let mut interrupts: Vec<_> = calls
        .iter()
        .filter(|call| call.starts_with("interrupt:"))
        .collect();
    interrupts.sort();
    assert_eq!(interrupts, ["interrupt:turn-1", "interrupt:turn-2"]);
}

async fn cancel_during_create(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    p.execute(&p.a).await;
    // The second worker has contacted Codex but has no durable turn ID yet.
    let (entered, release) = p.client.create_gate.get_or_init(Default::default);
    let turn = p.execute(&p.b);
    tokio::pin!(turn);
    tokio::select! {
        _ = entered.notified() => {}
        response = &mut turn => panic!("turn finished before create: {response}"),
    }
    p.cancel().await;
    release.notify_one();
    let response = turn.await;
    assert_eq!(response["step"]["status"], "cancelled");
    let calls = p.client.calls.lock().await;
    let interrupts: Vec<_> = calls
        .iter()
        .filter(|call| call.starts_with("interrupt:"))
        .collect();
    assert_eq!(interrupts, ["interrupt:turn-1", "interrupt:turn-2"]);
}

async fn cancel_during_poll(pg: bool, strategy: &str, fail: bool, release_poll: bool) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running", "running"]).await;
    p.execute(&p.a).await;
    let (entered, release) = p.client.poll_gate.get_or_init(Default::default);
    if fail {
        *p.client.fail_interrupt_once.lock().await = Some("turn-2".into());
    }
    let turn = p.execute(&p.b);
    tokio::pin!(turn);
    tokio::select! {
        _ = entered.notified() => {}
        response = &mut turn => panic!("turn finished before poll: {response}"),
    }
    p.cancel().await;
    if release_poll {
        // The remote poll can answer before the worker observes the stop signal.
        release.notify_one();
    }
    let response = tokio::time::timeout(std::time::Duration::from_secs(10), turn)
        .await
        .expect("worker observes cancellation");
    assert_eq!(response["step"]["status"], "cancelled");
    let calls = p.client.calls.lock().await;
    let interrupts: Vec<_> = calls
        .iter()
        .filter(|call| call.starts_with("interrupt:"))
        .collect();
    let mut expected = vec!["interrupt:turn-1", "interrupt:turn-2"];
    if fail {
        expected.push("interrupt:turn-2");
    }
    assert_eq!(interrupts, expected);
    assert_eq!(
        response["step"]["output_payload"]["delegated_runtime"]["cancel_acknowledged"],
        true
    );
}

async fn cancel_distinct(pg: bool, strategy: &str) {
    for status in ["running", "completed", "cancelled"] {
        let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running", "running"]).await;
        p.execute(&p.a).await;
        p.execute(&p.b).await;
        let mut a = p.state.get_workflow_step_run(p.a.id).await.unwrap();
        a.status = status.into();
        if status == "running" {
            a.external_run_ref = Some("thread-2:turn-2".into());
        }
        p.state.update_workflow_step_run(a).await.unwrap();
        p.state
            .update_workflow_run_delegation_state(p.run.id, None, Some("stale:turn-1".into()), None)
            .await
            .unwrap();
        p.cancel().await;
        let calls = p.client.calls.lock().await;
        let interrupts: Vec<_> = calls
            .iter()
            .filter(|call| call.starts_with("interrupt:"))
            .collect();
        assert_eq!(interrupts, ["interrupt:turn-2"], "{status}");
    }
}

async fn denied(f: &BridgeFixture) {
    for write in [false, true] {
        let err = f
            .state
            .authenticate_runtime_bridge_token(&f.raw_token, write)
            .await
            .expect_err("token accepted");
        assert_eq!(err.status, StatusCode::FORBIDDEN, "{}", err.message);
    }
}

async fn token_fences(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec![]).await;
    let f = p.bridge(&p.a).await;
    p.state
        .authenticate_runtime_bridge_token(&f.raw_token, true)
        .await
        .unwrap();
    let mut step = p.state.get_workflow_step_run(f.step_id).await.unwrap();
    step.active_attempt_id = Some(Uuid::new_v4());
    p.state
        .update_workflow_step_run(step.clone())
        .await
        .unwrap();
    denied(&f).await;
    step.active_attempt_id = Some(f.attempt_id);
    for status in [
        "queued",
        "completed",
        "failed",
        "cancelled",
        "canceled",
        "skipped",
    ] {
        step.status = status.into();
        p.state
            .update_workflow_step_run(step.clone())
            .await
            .unwrap();
        denied(&f).await;
    }
}

async fn run_stops(pg: bool, strategy: &str) {
    for stop in [
        "outcome_unknown",
        "cancel_requested",
        "cancelled",
        "canceled",
    ] {
        // 0083 only accepts the British spelling on PostgreSQL.
        if pg && stop == "canceled" {
            continue;
        }
        let p = Parallel::new(pg, strategy, "codex_app_server", vec![]).await;
        let f = p.bridge(&p.a).await;
        p.state
            .update_workflow_run_delegation_state(p.run.id, Some(stop.into()), None, None)
            .await
            .unwrap();
        denied(&f).await;
        assert_eq!(p.submit().await.0, StatusCode::CONFLICT);
        let (status, body) = request_value(
            p.app.clone(),
            post(
                &format!("/api/workflow-step-runs/{}/run", p.b.id),
                json!({"agent_id":p.b.agent_id}),
                "operator",
            ),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{stop}: {body}");
        assert!(p.client.calls.lock().await.is_empty());
        p.state
            .update_workflow_run_delegation_state(p.run.id, Some("failed".into()), None, None)
            .await
            .unwrap();
        denied(&f).await;
    }
}

async fn terminal_run(pg: bool, strategy: &str) {
    for status in ["completed", "failed", "cancelled"] {
        let p = Parallel::new(pg, strategy, "codex_app_server", vec![]).await;
        let f = p.bridge(&p.a).await;
        let run = p
            .state
            .update_workflow_run_status(p.run.id, status.into(), None, Some(Utc::now()))
            .await
            .unwrap();
        assert_eq!(run.status, status);
        denied(&f).await;
        assert_eq!(p.submit().await.0, StatusCode::CONFLICT);
    }
}

macro_rules! both_stores {
    ($name:ident, $case:ident $(, $arg:expr)*) => {
        mod $name {
            use super::*;

            #[tokio::test]
            async fn delegated() {
                let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
                $case(false, "delegated_runtime" $(, $arg)*).await;
            }
            #[tokio::test]
            async fn mixed() {
                let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
                $case(false, "native_steps" $(, $arg)*).await;
            }
            #[tokio::test]
            #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
            async fn postgres_delegated() {
                let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
                $case(true, "delegated_runtime" $(, $arg)*).await;
            }
            #[tokio::test]
            #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
            async fn postgres_mixed() {
                let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
                $case(true, "native_steps" $(, $arg)*).await;
            }
        }
    }
}

both_stores!(completed_bridge, sibling_report, "completed", false);
both_stores!(failed_bridge, sibling_report, "failed", false);
both_stores!(completed_input, sibling_report, "completed", true);
both_stores!(failed_input, sibling_report, "failed", true);
both_stores!(own_conversation, resume_own_conversation, false);
both_stores!(missing_handle, resume_own_conversation, true);
both_stores!(first_start, fresh_start);
both_stores!(resume_ownership, queued_resume);
both_stores!(interrupt_all, cancel_pending, false);
both_stores!(interrupt_with_lease, cancel_pending, true);
both_stores!(distinct_turns, cancel_distinct);
both_stores!(late_turn, cancel_during_create);
both_stores!(retry_interrupt, cancel_during_poll, true, false);
both_stores!(interrupted_once, cancel_during_poll, false, false);
both_stores!(retry_at_poll_return, cancel_during_poll, true, true);
both_stores!(fenced, token_fences);
both_stores!(stopped, run_stops);
both_stores!(terminal, terminal_run);

#[path = "parallel_recovery_tests.rs"]
mod parallel_recovery_tests;
