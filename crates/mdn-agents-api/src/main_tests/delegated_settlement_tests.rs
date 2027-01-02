use super::*;

async fn follow_up(pg: bool, dropped: bool, complete: bool) {
    if dropped {
        let lost = Lost::start(pg, false).await;
        lost.expire().await;
        lost.take_over().await.unwrap();
        person_turn(&lost.state, &lost.program, Some(&lost), complete).await;
    } else {
        let dir = tempfile::tempdir().unwrap();
        let mut state = worker_test_state(pg).await;
        state.workspace_root = dir.path().join("workspace");
        let path = executable(dir.path(), "silent", "#!/bin/sh\nexit 0\n");
        let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
        let program = ProgramRun::new(&state, "silent", &path, false).await;
        let response = program.execute().await;
        assert_eq!(response["step"]["status"], "requires_action");
        person_turn(&state, &program, None, complete).await;
    }
}

async fn person_turn(state: &AppState, program: &ProgramRun, lost: Option<&Lost>, complete: bool) {
    let session = program.run.primary_session_id;
    let delegation = if lost.is_some() {
        "outcome_unknown"
    } else {
        "failed"
    };
    let before = state.get_workflow_step_run(program.step.id).await.unwrap();
    assert!(before.active_attempt_id.is_some());
    assert_eq!(before.status, "requires_action");

    // Hold the ordinary model request open while the abandoned adapter tries to settle.
    let requested = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let seen = requested.clone();
    let reply = release.clone();
    let provider = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let seen = seen.clone();
            let reply = reply.clone();
            async move {
                seen.notify_one();
                reply.notified().await;
                let message = if complete {
                    json!({"role":"assistant","tool_calls":[{
                        "id":"finish","type":"function","function":{"name":"complete_task",
                        "arguments":json!({"status":"completed","summary":"Finished"}).to_string()}
                    }]})
                } else {
                    json!({"role":"assistant","content":"Here is the answer."})
                };
                Json(json!({"choices":[{"message":message}],
                "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_CONTINUE_KEY", "test-only");
    state
        .create_provider(CreateProviderRecord {
            name: "mock".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{address}")),
            default_model: None,
            config: json!({"api_key_env":"MDN_AGENTS_TEST_CONTINUE_KEY"}),
        })
        .await
        .unwrap();

    if let Some(lost) = lost {
        lost.check_stale_writes().await;
    }
    let message: SessionEvent = request_json(
        program.app.clone(),
        post(
            &format!("/api/sessions/{session}/messages"),
            json!({"message":"Please continue"}),
            "operator",
        ),
    )
    .await;
    let job = state
        .list_session_loop_jobs_for_session(session)
        .await
        .unwrap()
        .into_iter()
        .find(|j| j.trigger_event_id == Some(message.id))
        .unwrap();
    // Reuse the old name so an owner comparison alone cannot distinguish the writers.
    let headers = worker(
        lost.and_then(|l| l.job.worker_id.as_deref())
            .unwrap_or("person"),
    );
    let turn = worker_run_session_loop_job(state, job.id, &headers);
    tokio::pin!(turn);
    tokio::select! {
        result = &mut turn => panic!("expected one model turn, got {result:?}"),
        _ = requested.notified() => {},
        _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("model request timed out"),
    }
    if let Some(lost) = lost {
        lost.check_stale_writes().await;
    }
    release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(10), turn)
        .await
        .unwrap();
    server.abort();
    if let Some(lost) = lost {
        lost.check_stale_writes().await;
    }
    let step = state.get_workflow_step_run(before.id).await.unwrap();
    let run = state.get_workflow_run(program.run.id).await.unwrap();
    let actual = state.get_session(session).await.unwrap();
    let requests = state
        .list_events(session)
        .await
        .unwrap()
        .iter()
        .filter(|e| e.event_type == "llm.request")
        .count();
    eprintln!(
        "follow-up: step={}, run={}, delegation={:?}, session={:?}, llm.request={requests}",
        step.status, run.status, run.delegation_status, actual.status
    );
    let handled = result.expect("ordinary session job settled under its own claim");
    assert_eq!(handled.attempt_count, 1);
    assert_eq!(handled.status, SessionLoopJobStatus::Completed);
    assert_eq!(requests, 1);
    assert_eq!(
        step.status,
        if complete {
            "completed"
        } else {
            "requires_action"
        }
    );
    assert_eq!(run.status, if complete { "completed" } else { "queued" });
    assert_eq!(
        actual.status,
        if complete {
            SessionStatus::Terminated
        } else {
            SessionStatus::Idle
        }
    );
    assert_eq!(run.delegation_status.as_deref(), Some(delegation));
}

both_stores!(
    failed_then_answer,
    postgres_failed_then_answer,
    follow_up,
    false,
    false
);
both_stores!(
    failed_then_complete,
    postgres_failed_then_complete,
    follow_up,
    false,
    true
);
both_stores!(
    lost_then_answer,
    postgres_lost_then_answer,
    follow_up,
    true,
    false
);
both_stores!(
    lost_then_complete,
    postgres_lost_then_complete,
    follow_up,
    true,
    true
);

async fn coalesced_input(pg: bool, route: &str) {
    let lost = Lost::start_with_input(pg, false, Some(route)).await;
    let events = lost.state.list_events(lost.job.session_id).await.unwrap();
    let dispatch = events
        .iter()
        .find(|e| e.event_type == "workflow.delegated_runtime.dispatch_requested")
        .unwrap();
    assert!(events.iter().any(|e| e.seq > dispatch.seq
        && e.event_type == "user.message"
        && e.payload["message"].as_str().is_some_and(|m| match route {
            "messages" => m == "Please continue",
            _ => m.contains("Compatibility run request"),
        })));
    lost.expire().await;
    let result = lost.take_over().await;
    lost.check("requires_action", "outcome_unknown").await;
    result.unwrap();
    assert_eq!(lost.job.reason, "workflow.delegated_runtime.run");
    assert_eq!(lost.job.trigger_event_id, Some(dispatch.id));
}

both_stores!(
    message_during_dispatch,
    postgres_message_during_dispatch,
    coalesced_input,
    "messages"
);
both_stores!(
    run_during_dispatch,
    postgres_run_during_dispatch,
    coalesced_input,
    "run"
);

// A real one-second step lease expires during each pause. The job lease is
// longer and remains the worker's authority to publish the committed step.
async fn settle_until(program: &ProgramRun, stop: Option<&str>) -> Option<Value> {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let turn = DELEGATED_WRITES.scope(tx, request_value(program.app.clone(), post(
        &format!("/api/workflow-step-runs/{}/run", program.step.id),
        json!({"agent_id": program.step.agent_id, "lease_seconds":if stop.is_some() { 300 } else { 1 }}),
        "operator",
    )));
    tokio::pin!(turn);
    let mut writes = Vec::new();
    loop {
        tokio::select! {
            (status, result) = &mut turn => {
                assert_eq!(status, StatusCode::OK, "after {writes:?}: {result}");
                assert_eq!(writes, ["queued","step","run","session","job"]);
                assert!(stop.is_none(), "missed stop at {stop:?}");
                return Some(result);
            }
            Some((write, resume)) = rx.recv() => {
                if write == "before_step" {
                    resume.send(()).unwrap();
                    continue;
                }
                writes.push(write);
                if stop == Some(write) { return None; }
                if write != "queued" && stop.is_none() {
                    tokio::time::sleep(Duration::from_millis(1100)).await;
                }
                resume.send(()).unwrap();
            }
        }
    }
}

async fn poll_program(state: &mut AppState) -> ProgramRun {
    state.codex_app_server_config = Some(CodexAppServerConfig {
        endpoint: "http://codex-app-server.test".into(),
        timeout_seconds: 5,
    });
    state.codex_app_server_client =
        Arc::new(RecordingCodexAppServerClient::with_poll_statuses(vec![
            "running",
        ]));
    let app = build_router(state.clone());
    session_creator_tests::create_agent(&app, json!({})).await;
    let run =
        create_delegated_runtime_test_run(app.clone(), "codex_app_server", "Wait for the answer")
            .await;
    let run = state
        .get_workflow_run(serde_json::from_value(run["id"].clone()).unwrap())
        .await
        .unwrap();
    let step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    ProgramRun { app, run, step }
}

fn answer_script(dir: &Path) -> PathBuf {
    executable(
        dir,
        "answer",
        r#"#!/bin/sh
echo start >>starts
echo '{"type":"turn.completed","final_message":"the answer"}'
"#,
    )
}

async fn settlement(pg: bool, poll: bool, stop: Option<&str>, graph: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut state = worker_test_state(pg).await;
    state.workspace_root = dir.path().join("workspace");
    let path = answer_script(dir.path());
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let program = if poll {
        poll_program(&mut state).await
    } else {
        let steps = if graph {
            json!({"steps":[
                {"key":"first","type":"delegated_runtime","start":true},
                {"key":"second","type":"delegated_runtime","depends_on":["first"]}
            ]})
        } else {
            json!({})
        };
        ProgramRun::with_types(
            &state,
            "answer",
            &path,
            false,
            ("sdk_program", "sdk_program"),
            "delegated_runtime",
            steps,
        )
        .await
    };
    let session = program.run.primary_session_id;
    let response = settle_until(&program, stop).await;
    let step = state.get_workflow_step_run(program.step.id).await.unwrap();
    assert_eq!(step.status, if poll { "running" } else { "completed" });
    let mut jobs = state
        .list_session_loop_jobs_for_session(session)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    let mut job = jobs.pop().unwrap();
    if response.is_none() {
        assert_eq!(
            job.status,
            SessionLoopJobStatus::Running,
            "step must be committed before queue closure"
        );
        expire_job(&state, job.id).await;
        job = worker_run_session_loop_job(&state, job.id, &worker("finisher"))
            .await
            .unwrap();
    }
    assert_eq!(job.status, SessionLoopJobStatus::Completed);
    assert_eq!(job.attempt_count, 1);
    assert!(job.last_error.is_none(), "{job:?}");
    let events = state.list_events(session).await.unwrap();
    assert!(!events.iter().any(|e| matches!(
        e.event_type.as_str(),
        "workflow.delegated_runtime.worker_lost" | "llm.request"
    )));
    assert!(
        !state
            .list_audit_logs(Some(session))
            .await
            .unwrap()
            .iter()
            .any(|a| a.action == "workflow.delegated_runtime.worker_lost")
    );
    let run = state.get_workflow_run(program.run.id).await.unwrap();
    if poll {
        assert_eq!(
            state.get_session(session).await.unwrap().status,
            SessionStatus::Running
        );
        assert_eq!(run.delegation_status.as_deref(), Some("running"));
        assert_eq!(step.output_payload["poll_status"], "running");
        assert_eq!(program.execute().await["step"]["status"], "completed");
    } else {
        assert_eq!(
            fs::read_to_string(
                state
                    .workspace_root
                    .join(session.to_string())
                    .join("starts")
            )
            .unwrap(),
            "start\n"
        );
        assert!(step.output_payload.to_string().contains("the answer"));
        let stored = state.get_workflow_step_run(step.id).await.unwrap();
        assert_eq!(stored.output_payload, step.output_payload);
        assert_eq!(stored.artifact_ids, step.artifact_ids);
        if graph {
            assert_eq!(
                state.get_session(session).await.unwrap().status,
                SessionStatus::Idle
            );
            let steps = state.list_workflow_step_runs(run.id).await.unwrap();
            assert_eq!(steps.len(), 2);
            let second = steps.into_iter().find(|s| s.step_key == "second").unwrap();
            advance_workflow_graph_after_step_update(&state, &run, &step)
                .await
                .unwrap();
            assert_eq!(
                state.list_workflow_step_runs(run.id).await.unwrap().len(),
                2
            );
            let next = ProgramRun {
                step: second,
                ..program
            };
            assert_eq!(next.execute().await["step"]["status"], "completed");
        } else {
            assert_eq!(run.delegation_status.as_deref(), Some("completed"));
        }
    }
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "completed"
    );
    assert_eq!(
        state.get_session(session).await.unwrap().status,
        SessionStatus::Terminated
    );
}

both_stores!(
    slow_answer,
    postgres_slow_answer,
    settlement,
    false,
    None,
    false
);
both_stores!(slow_poll, postgres_slow_poll, settlement, true, None, false);
both_stores!(
    saved_answer,
    postgres_saved_answer,
    settlement,
    false,
    Some("step"),
    false
);
both_stores!(
    saved_poll,
    postgres_saved_poll,
    settlement,
    true,
    Some("step"),
    false
);
both_stores!(
    saved_graph_answer,
    postgres_saved_graph_answer,
    settlement,
    false,
    Some("step"),
    true
);
both_stores!(
    saved_run,
    postgres_saved_run,
    settlement,
    false,
    Some("run"),
    false
);
both_stores!(
    saved_session,
    postgres_saved_session,
    settlement,
    false,
    Some("session"),
    false
);

// Cancel after the adapter's last cancellation check while the step is
// still leased. The API defers session termination to the settling worker.
async fn cancel_before_step(pg: bool, poll: bool, recover: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut state = worker_test_state(pg).await;
    state.workspace_root = dir.path().join("workspace");
    let path = answer_script(dir.path());
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let program = if poll {
        poll_program(&mut state).await
    } else {
        ProgramRun::new(&state, "answer", &path, false).await
    };
    let session = program.run.primary_session_id;
    {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let turn = DELEGATED_WRITES.scope(tx, program.execute());
        tokio::pin!(turn);
        for expected in ["queued", "before_step", "step"] {
            let (write, resume) = tokio::select! {
                result = &mut turn => panic!("missed {expected}: {result}"),
                message = rx.recv() => message.unwrap(),
            };
            assert_eq!(write, expected);
            if write == "before_step" {
                let cancelled: WorkflowRun = request_json(
                    program.app.clone(),
                    post(
                        &format!("/api/workflow-runs/{}/cancel", program.run.id),
                        json!({}),
                        "operator",
                    ),
                )
                .await;
                assert_eq!(
                    cancelled.delegation_status.as_deref(),
                    Some("cancel_requested")
                );
                assert!(
                    !state
                        .get_session(session)
                        .await
                        .unwrap()
                        .status
                        .is_terminal()
                );
            }
            if write == "step" && recover {
                break;
            }
            resume.send(()).unwrap();
        }
        if !recover {
            drop(rx);
            turn.await;
        }
    }
    let jobs = state
        .list_session_loop_jobs_for_session(session)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0];
    if recover {
        assert_eq!(job.status, SessionLoopJobStatus::Running);
        expire_job(&state, job.id).await;
        worker_run_session_loop_job(&state, job.id, &worker("finisher"))
            .await
            .unwrap();
    }
    let step = state.get_workflow_step_run(program.step.id).await.unwrap();
    assert_eq!(step.status, "canceled");
    let job = state.get_session_loop_job(job.id).await.unwrap();
    let run = state.get_workflow_run(program.run.id).await.unwrap();
    let actual = state.get_session(session).await.unwrap();
    eprintln!(
        "cancel before step: step={}, run={}, delegation={:?}, session={:?}, job={:?}",
        step.status, run.status, run.delegation_status, actual.status, job.status
    );
    assert_eq!(run.status, "cancelled");
    assert_eq!(run.delegation_status.as_deref(), Some("cancelled"));
    assert_eq!(actual.status, SessionStatus::Terminated);
    assert_eq!(job.status, SessionLoopJobStatus::Completed);
    assert_eq!(job.attempt_count, 1);
    assert!(job.last_error.is_none());
    let events = state.list_events(session).await.unwrap();
    let terminal = "workflow.delegated_runtime.cancelled";
    assert_eq!(
        events.iter().filter(|e| e.event_type == terminal).count(),
        1
    );
    assert_eq!(
        state
            .list_audit_logs(Some(session))
            .await
            .unwrap()
            .iter()
            .filter(|a| a.action == terminal)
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
    assert!(!events.iter().any(|e| matches!(
        e.event_type.as_str(),
        "workflow.delegated_runtime.worker_lost"
            | "workflow.delegated_runtime.completed"
            | "workflow.delegated_runtime.poll_pending"
            | "llm.request"
    )));
    if !poll {
        assert_eq!(
            fs::read_to_string(
                state
                    .workspace_root
                    .join(session.to_string())
                    .join("starts")
            )
            .unwrap(),
            "start\n"
        );
    }
}

both_stores!(
    cancel_before_answer_write,
    postgres_cancel_before_answer_write,
    cancel_before_step,
    false,
    false
);
both_stores!(
    cancel_before_poll_write,
    postgres_cancel_before_poll_write,
    cancel_before_step,
    true,
    false
);
both_stores!(
    recover_cancel_before_answer_write,
    postgres_recover_cancel_before_answer_write,
    cancel_before_step,
    false,
    true
);
both_stores!(
    recover_cancel_before_poll_write,
    postgres_recover_cancel_before_poll_write,
    cancel_before_step,
    true,
    true
);

// Poll only this request until the selected write. Its next poll happens
// when the test resumes it, without a second task or a scheduling race.
async fn pause_dispatch(
    program: &ProgramRun,
    checkpoint: &str,
    lease_seconds: i64,
) -> (
    tokio::sync::oneshot::Sender<()>,
    impl Future<Output = (StatusCode, Value)>,
) {
    pause_request(
        request_value(
            program.app.clone(),
            post(
                &format!("/api/workflow-step-runs/{}/run", program.step.id),
                json!({"agent_id":program.step.agent_id,"lease_seconds":lease_seconds}),
                "operator",
            ),
        ),
        checkpoint,
    )
    .await
}

async fn pause_request(
    request: impl Future<Output = (StatusCode, Value)>,
    checkpoint: &str,
) -> (
    tokio::sync::oneshot::Sender<()>,
    impl Future<Output = (StatusCode, Value)>,
) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut turn = Box::pin(DELEGATED_WRITES.scope(tx, request));
    loop {
        let (write, resume) = tokio::select! {
            result = &mut turn => panic!("missed {checkpoint}: {result:?}"),
            message = rx.recv() => message.unwrap(),
        };
        if write == checkpoint {
            return (resume, turn);
        }
        resume.send(()).unwrap();
    }
}

async fn fail_sdk_before_link(
    state: &AppState,
    program: &ProgramRun,
) -> (
    tokio::sync::oneshot::Sender<()>,
    impl Future<Output = (StatusCode, Value)>,
    WorkflowStepRun,
) {
    // Forward the SDK's actual file.write to the bridge. Fail the transport
    // after approval creation, keeping the in-flight handler alive for the test.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let app = program.app.clone();
    let proxy = Router::new().fallback(move |request: Request<Body>| {
        let tx = tx.clone();
        let app = app.clone();
        async move {
            let paused = pause_request(request_value(app, request), "before_approval_link").await;
            assert!(tx.send(paused).is_ok());
            StatusCode::BAD_GATEWAY
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let _url = EnvVarGuard::set("MDN_AGENTS_BRIDGE_BASE_URL", &url);
    let server = tokio::spawn(async move { axum::serve(listener, proxy).await.unwrap() });
    let (resume, worker) = pause_dispatch(program, "before_requires_action", 300).await;
    server.abort();
    let (link, bridge) = rx.try_recv().expect("SDK failed after approval creation");
    let snapshot = state.get_workflow_step_run(program.step.id).await.unwrap();
    assert_eq!(snapshot.status, "running");
    assert!(snapshot.active_attempt_id.is_some());
    assert!(snapshot.approval_ids.is_empty() && snapshot.tool_call_ids.is_empty());
    assert_eq!(snapshot.resume_after_event_seq, None);

    link.send(()).unwrap();
    let (status, body) = bridge.await;
    assert_eq!(status, StatusCode::OK);
    let result = &body["result"]["structuredContent"];
    assert_eq!(result["status"], "approval_required");
    let linked = state.get_workflow_step_run(program.step.id).await.unwrap();
    assert_eq!(linked.active_attempt_id, snapshot.active_attempt_id);
    assert_eq!(linked.status, "waiting_approval");
    assert_eq!(json!(linked.approval_ids), json!([result["approval_id"]]));
    assert_eq!(json!(linked.tool_call_ids), json!([result["tool_call_id"]]));
    assert!(linked.resume_after_event_seq.is_some());
    assert_eq!(
        json!(linked.resume_after_event_seq),
        result["resume_after_event_seq"]
    );
    (resume, worker, linked)
}

async fn cancel_at_exit(pg: bool, strategy: &str, checkpoint: &str) {
    let dir = tempfile::tempdir().unwrap();
    let mut state = worker_test_state(pg).await;
    state.workspace_root = dir.path().join("workspace");
    let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let _poll = (checkpoint == "sdk_exit")
        .then(|| EnvVarGuard::set("MDN_AGENTS_DELEGATED_CANCEL_POLL_MS", "5000"));
    let path = match checkpoint {
        "sdk_exit" => executable(
            dir.path(),
            "approve.py",
            &PROGRAM.replace(
                "time.sleep(30)",
                r#"
while not pathlib.Path("exit").exists():
    time.sleep(0.01)
pathlib.Path("exiting").touch()
raise SystemExit(1)
"#,
            ),
        ),
        "before_park" | "late_bridge" => executable(dir.path(), "approve.py", PROGRAM),
        "before_step" => answer_script(dir.path()),
        "before_requires_action" => executable(
            dir.path(),
            "failed",
            r#"#!/bin/sh
echo '{"type":"turn.failed","message":"upstream unavailable"}'
"#,
        ),
        _ => unreachable!(),
    };
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let program = ProgramRun::with_types(
        &state,
        "cancel-at-exit",
        &path,
        false,
        ("sdk_program", "sdk_program"),
        strategy,
        json!({"steps":[
            {"key":"write","type":"delegated_runtime","start":true},
            {"key":"next","type":"agent","depends_on":["write"]}
        ]}),
    )
    .await;
    let session = program.run.primary_session_id;
    let cancel = || {
        request_json::<WorkflowRun>(
            program.app.clone(),
            post(
                &format!("/api/workflow-runs/{}/cancel", program.run.id),
                json!({}),
                "operator",
            ),
        )
    };
    let cancel_live = async || {
        let approvals = state.list_approvals_for_sessions(&[session]).await.unwrap();
        assert_eq!(
            approvals.len(),
            usize::from(matches!(
                checkpoint,
                "before_park" | "sdk_exit" | "late_bridge"
            ))
        );
        assert!(approvals.iter().all(|a| a.status == "pending"));
        let requested = cancel().await;
        assert_eq!(
            requested.delegation_status.as_deref(),
            Some("cancel_requested")
        );
        assert!(
            !state
                .get_session(session)
                .await
                .unwrap()
                .status
                .is_terminal()
        );
        approvals
    };
    let mut linked = None;
    let (approvals, (status, body)) = if checkpoint == "late_bridge" {
        let (resume, turn, waiting) = fail_sdk_before_link(&state, &program).await;
        linked = Some(waiting);
        let approvals = cancel_live().await;
        resume.send(()).unwrap();
        (approvals, turn.await)
    } else if checkpoint == "sdk_exit" {
        // The bridge has returned approval_required. Let the SDK fail after
        // the cancel request, before the worker's next cancellation poll.
        let workspace = state.workspace_root.join(session.to_string());
        let turn = request_value(
            program.app.clone(),
            post(
                &format!("/api/workflow-step-runs/{}/run", program.step.id),
                json!({"agent_id":program.step.agent_id,"lease_seconds":300}),
                "operator",
            ),
        );
        tokio::pin!(turn);
        tokio::select! {
            result = &mut turn => panic!("SDK exited before approval: {result:?}"),
            ready = tokio::time::timeout(Duration::from_secs(15), async {
                while !workspace.join("started").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }) => ready.expect("SDK received approval_required"),
        }
        let approvals = cancel_live().await;
        fs::write(workspace.join("exit"), "").unwrap();
        let response = turn.await;
        assert!(workspace.join("exiting").exists());
        (approvals, response)
    } else {
        let (resume, turn) = pause_dispatch(&program, checkpoint, 300).await;
        let approvals = cancel_live().await;
        resume.send(()).unwrap();
        (approvals, turn.await)
    };
    assert_eq!(status, StatusCode::OK, "{body}");
    let reply: RunWorkflowStepRunResponse = serde_json::from_value(body).unwrap();
    let expected = if checkpoint == "sdk_exit" {
        "cancelled"
    } else {
        "canceled"
    };
    assert_eq!(reply.step.status, expected);
    assert_eq!(reply.session.status, SessionStatus::Terminated);
    assert_eq!(
        reply.session_loop_job.status,
        SessionLoopJobStatus::Completed
    );

    // The first request and the worker must finish cleanup without a retry.
    let run = state.get_workflow_run(program.run.id).await.unwrap();
    assert_eq!(run.status, "cancelled");
    assert_eq!(run.delegation_status.as_deref(), Some("cancelled"));
    let steps = state.list_workflow_step_runs(run.id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].status, expected);
    assert!(steps[0].lease_expires_at.is_none());
    assert_eq!(
        state.get_session(session).await.unwrap().status,
        SessionStatus::Terminated
    );
    for approval in approvals {
        assert_eq!(
            state.get_approval(approval.id).await.unwrap().status,
            "rejected"
        );
    }
    let jobs = state
        .list_session_loop_jobs_for_session(session)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status, SessionLoopJobStatus::Completed);
    let events = state.list_events(session).await.unwrap();
    for kind in [
        "session.status_terminated",
        "workflow.delegated_runtime.cancelled",
    ] {
        assert_eq!(
            events.iter().filter(|e| e.event_type == kind).count(),
            1,
            "{kind}"
        );
    }
    assert!(!events.iter().any(|e| matches!(
        e.event_type.as_str(),
        "workflow.delegated_runtime.waiting_approval"
            | "workflow.delegated_runtime.requires_action"
            | "workflow.delegated_runtime.completed"
    )));
    if let Some(linked) = linked {
        for step in [&steps[0], &reply.step] {
            assert_eq!(
                (
                    &step.approval_ids,
                    &step.tool_call_ids,
                    step.resume_after_event_seq
                ),
                (
                    &linked.approval_ids,
                    &linked.tool_call_ids,
                    linked.resume_after_event_seq
                )
            );
        }
        return;
    }
    assert_eq!(json!(cancel().await), json!(run));
    assert_eq!(
        state.list_events(session).await.unwrap().len(),
        events.len()
    );
}

both_stores!(
    cancel_at_mixed_park,
    postgres_cancel_at_mixed_park,
    cancel_at_exit,
    "native_steps",
    "before_park"
);
both_stores!(
    cancel_at_delegated_park,
    postgres_cancel_at_delegated_park,
    cancel_at_exit,
    "delegated_runtime",
    "before_park"
);
both_stores!(
    cancel_at_mixed_answer,
    postgres_cancel_at_mixed_answer,
    cancel_at_exit,
    "native_steps",
    "before_step"
);
both_stores!(
    cancel_at_mixed_error,
    postgres_cancel_at_mixed_error,
    cancel_at_exit,
    "native_steps",
    "before_requires_action"
);

both_stores!(
    cancel_waiting_mixed_sdk_error,
    postgres_cancel_waiting_mixed_sdk_error,
    cancel_at_exit,
    "native_steps",
    "sdk_exit"
);
both_stores!(
    cancel_waiting_delegated_sdk_error,
    postgres_cancel_waiting_delegated_sdk_error,
    cancel_at_exit,
    "delegated_runtime",
    "sdk_exit"
);

both_stores!(
    cancel_late_bridge_mixed_sdk_error,
    postgres_cancel_late_bridge_mixed_sdk_error,
    cancel_at_exit,
    "native_steps",
    "late_bridge"
);
both_stores!(
    cancel_late_bridge_delegated_sdk_error,
    postgres_cancel_late_bridge_delegated_sdk_error,
    cancel_at_exit,
    "delegated_runtime",
    "late_bridge"
);

async fn merge_claimed_links(pg: bool) {
    let lost = Lost::start(pg, false).await;
    let mut step = lost.step;
    let owner = step.claimed_by_worker.clone().unwrap();
    let [a, b, c, d] = std::array::from_fn(|_| Uuid::new_v4());
    step.approval_ids = vec![a, b];
    step.tool_call_ids = vec![c, d];
    step.resume_after_event_seq = Some(9);
    let mut step = lost
        .state
        .update_claimed_workflow_step_run(step, &owner)
        .await
        .unwrap();
    for (incoming, earliest) in [(12, 9), (4, 4)] {
        step.approval_ids = vec![b, c, c];
        step.tool_call_ids = vec![d, a, a];
        step.resume_after_event_seq = Some(incoming);
        step = lost
            .state
            .update_claimed_workflow_step_run(step, &owner)
            .await
            .unwrap();
        assert_eq!(step.approval_ids, [a, b, c]);
        assert_eq!(step.tool_call_ids, [c, d, a]);
        assert_eq!(step.resume_after_event_seq, Some(earliest));
    }
}

both_stores!(
    claimed_step_merges_bridge_links,
    postgres_claimed_step_merges_bridge_links,
    merge_claimed_links
);

// Simulate an error proposed before cancellation, while a bridge approval
// owns the stored step. Only the guarded write can observe the cancellation.
async fn cancel_waiting_before_error_write(pg: bool) {
    let lost = Lost::start(pg, true).await;
    let mut step = lost.step;
    let owner = step.claimed_by_worker.clone().unwrap();
    step.status = "requires_action".into();
    let run: WorkflowRun = request_json(
        lost.program.app,
        post(
            &format!("/api/workflow-runs/{}/cancel", lost.program.run.id),
            json!({}),
            "operator",
        ),
    )
    .await;
    assert_eq!(run.delegation_status.as_deref(), Some("cancel_requested"));
    let saved = lost
        .state
        .update_claimed_workflow_step_run(step, &owner)
        .await
        .unwrap();
    assert_eq!(saved.status, "canceled");
    assert!(saved.completed_at.is_some() && saved.lease_expires_at.is_none());
    assert!(saved.claimed_by_worker.is_none());
}

both_stores!(
    cancel_waiting_at_error_write,
    postgres_cancel_waiting_at_error_write,
    cancel_waiting_before_error_write
);

async fn race_workflow_writes(
    state: &AppState,
    first: impl Future<Output = (StatusCode, Value)>,
    second: impl Future<Output = (StatusCode, Value)>,
) {
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let first = crate::store_workflows::WORKFLOW_WRITE_BARRIER.scope(tx, first);
    tokio::pin!(first, second);
    let (pid, resume) = tokio::select! {
        result = &mut first => panic!("missed first write: {result:?}"),
        message = rx.recv() => message.unwrap(),
    };
    let blockers = [pid];
    tokio::select! {
        result = &mut second => panic!("second request did not wait: {result:?}"),
        _ = session_end_tests::waiter(pool, &blockers, 0) => {}
    }
    resume.send(()).unwrap();
    let (a, b) = tokio::join!(first, second);
    assert_eq!(
        (a.0, b.0),
        (StatusCode::OK, StatusCode::OK),
        "{} / {}",
        a.1,
        b.1
    );
}

async fn race_mixed_rejection_and_cancellation(reject_first: bool) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let mut state = worker_test_state(true).await;
    state.workspace_root = dir.path().join("workspace");
    let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let path = executable(
        dir.path(),
        "approve.py",
        &PROGRAM.replace("time.sleep(30)", "raise SystemExit(0)"),
    );
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let program = ProgramRun::with_types(
        &state,
        "mixed-rejection-order",
        &path,
        false,
        ("sdk_program", "sdk_program"),
        "native_steps",
        json!({"steps":[
            {"key":"write","type":"delegated_runtime","start":true},
            {"key":"next","type":"agent","depends_on":["write"]}
        ]}),
    )
    .await;
    let session = program.run.primary_session_id;
    let (resume, worker) = pause_dispatch(&program, "before_park", 300).await;
    let approvals = state.list_approvals_for_sessions(&[session]).await.unwrap();
    assert_eq!(approvals.len(), 1);
    let reject = request_value(
        program.app.clone(),
        post(
            &format!("/api/approvals/{}/reject", approvals[0].id),
            json!({"reason":"declined"}),
            "approver",
        ),
    );
    let cancel = request_value(
        program.app.clone(),
        post(
            &format!("/api/workflow-runs/{}/cancel", program.run.id),
            json!({}),
            "operator",
        ),
    );
    if reject_first {
        // Resolution while leased leaves the worker to requeue after parking.
        let (status, body) = reject.await;
        assert_eq!(status, StatusCode::OK, "{body}");
        resume.send(()).unwrap();
        race_workflow_writes(&state, worker, cancel).await;
    } else {
        // Once parked, rejection requeues in the session event trigger.
        resume.send(()).unwrap();
        let (status, body) = worker.await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["step"]["status"], "waiting_approval");
        race_workflow_writes(&state, cancel, reject).await;
    }
    let run = state.get_workflow_run(program.run.id).await.unwrap();
    assert_eq!(run.status, "cancelled");
    assert_eq!(run.delegation_status.as_deref(), Some("cancelled"));
    assert_eq!(
        state
            .get_workflow_step_run(program.step.id)
            .await
            .unwrap()
            .status,
        "cancelled"
    );
    assert_eq!(
        state.get_approval(approvals[0].id).await.unwrap().status,
        "rejected"
    );
    assert_eq!(
        state.get_session(session).await.unwrap().status,
        SessionStatus::Terminated
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_mixed_rearm_then_cancel() {
    race_mixed_rejection_and_cancellation(true).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_mixed_reject_during_cancel() {
    race_mixed_rejection_and_cancellation(false).await;
}

enum DispatchOrder {
    ReplacementQueued,
    OriginalStarted,
    ExpiredAlone,
}

async fn dispatch_race(pg: bool, order: DispatchOrder) {
    let dir = tempfile::tempdir().unwrap();
    let mut state = worker_test_state(pg).await;
    state.workspace_root = dir.path().join("workspace");
    let path = answer_script(dir.path());
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let program = ProgramRun::new(&state, "answer", &path, false).await;
    let session = program.run.primary_session_id;
    let starts = state
        .workspace_root
        .join(session.to_string())
        .join("starts");
    let started = matches!(order, DispatchOrder::OriginalStarted);
    let (resume_a, a) = if started {
        pause_dispatch(&program, "before_step", 300).await
    } else {
        pause_dispatch(&program, "queued", 1).await
    };
    let first = state.get_workflow_step_run(program.step.id).await.unwrap();
    let job = state
        .list_session_loop_jobs_for_session(session)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let (winner, response) = if started {
        assert_eq!(job.status, SessionLoopJobStatus::Running);
        let (status, body) = request_value(
            program.app.clone(),
            post(
                &format!("/api/workflow-step-runs/{}/run", program.step.id),
                json!({"agent_id":program.step.agent_id}),
                "operator",
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body["error"].as_str().unwrap().contains("already_claimed"));
        resume_a.send(()).unwrap();
        (first, a.await)
    } else {
        assert_eq!(job.status, SessionLoopJobStatus::Queued);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(first.lease_expires_at.unwrap() <= Utc::now());
        let b = if matches!(order, DispatchOrder::ReplacementQueued) {
            Some(pause_dispatch(&program, "queued", 300).await)
        } else {
            None
        };
        let queued = state.get_session_loop_job(job.id).await.unwrap();
        resume_a.send(()).unwrap();
        let (status, body) = a.await;
        let after = state.get_session_loop_job(job.id).await.unwrap();
        eprintln!(
            "old dispatch: status={status}, started={}, job={:?}, attempts={}",
            starts.exists(),
            after.status,
            after.attempt_count
        );
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(!starts.exists(), "expired dispatch started the program");
        assert_eq!(after.status, SessionLoopJobStatus::Queued);
        assert_eq!(after.attempt_count, 0);
        assert_eq!(after.trigger_event_id, queued.trigger_event_id);
        let (resume_b, b) = match b {
            Some(paused) => paused,
            None => pause_dispatch(&program, "queued", 300).await,
        };
        let second = state.get_workflow_step_run(first.id).await.unwrap();
        assert_eq!(first.claimed_by_worker, second.claimed_by_worker);
        assert_ne!(first.active_attempt_id, second.active_attempt_id);
        resume_b.send(()).unwrap();
        (second, b.await)
    };
    assert_eq!(response.0, StatusCode::OK, "{}", response.1);
    let step = state.get_workflow_step_run(winner.id).await.unwrap();
    assert_eq!(step.status, "completed");
    assert_eq!(step.active_attempt_id, winner.active_attempt_id);
    assert_eq!(
        state.get_workflow_run(program.run.id).await.unwrap().status,
        "completed"
    );
    let job = state.get_session_loop_job(job.id).await.unwrap();
    assert_eq!(job.status, SessionLoopJobStatus::Completed);
    assert_eq!(job.attempt_count, 1);
    assert!(job.last_error.is_none());
    let events = state.list_events(session).await.unwrap();
    let dispatch = events
        .iter()
        .find(|e| Some(e.id) == job.trigger_event_id)
        .unwrap();
    assert_eq!(
        dispatch.payload["attempt_id"],
        json!(winner.active_attempt_id)
    );
    assert!(
        !events
            .iter()
            .any(|e| e.event_type == "workflow.delegated_runtime.worker_lost")
    );
    assert_eq!(fs::read_to_string(starts).unwrap(), "start\n");
}

both_stores!(
    dispatch_start_after_reclaim,
    postgres_dispatch_start_after_reclaim,
    dispatch_race,
    DispatchOrder::ReplacementQueued
);
both_stores!(
    dispatch_start_before_reclaim,
    postgres_dispatch_start_before_reclaim,
    dispatch_race,
    DispatchOrder::OriginalStarted
);
both_stores!(
    dispatch_start_after_expiry,
    postgres_dispatch_start_after_expiry,
    dispatch_race,
    DispatchOrder::ExpiredAlone
);
