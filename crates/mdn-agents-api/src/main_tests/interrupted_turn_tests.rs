use super::*;

const WORKER: &str = "workflow-worker";

#[derive(Clone, Copy, Debug)]
enum Pause {
    ToolResponse,
    FinalResponse,
    BeforeApproval,
    AfterApproval,
}

async fn end_turn(state: &AppState, session: Uuid, workflow: Option<Uuid>) {
    let (url, body) = match workflow {
        Some(run) => (format!("/api/workflow-runs/{run}/cancel"), json!({})),
        None => (
            format!("/api/sessions/{session}/events"),
            json!({"events":[{"type":"user.interrupt","payload":{"reason":"finished"}}]}),
        ),
    };
    let _: Value = request_json(
        build_router(state.clone()),
        json_request_with_headers("POST", &url, body, &[("x-mdn-agents-roles", "admin")]),
    )
    .await;
}

// Hold the provider response until the interrupt or cancellation returns.
async fn delayed_response(
    state: &AppState,
    running: &SessionLoopJob,
    workflow: Option<Uuid>,
    pause: Pause,
) -> Result<Session, AppError> {
    let arrived = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    let (sent, wait) = (arrived.clone(), resume.clone());
    let provider = Router::new().route("/v1/chat/completions", axum::routing::post(move || {
        let (sent, wait) = (sent.clone(), wait.clone());
        async move {
            sent.notify_one();
            wait.notified().await;
            let message = if matches!(pause, Pause::FinalResponse) {
                json!({"role":"assistant","content":"A late answer"})
            } else {
                json!({"role":"assistant","tool_calls":[{"id":"late-call","type":"function",
                    "function":{"name":"file.write","arguments":json!({"path":"held.txt","content":"late"}).to_string()}}]})
            };
            Json(json!({"choices":[{"message":message}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    state
        .create_provider(CreateProviderRecord {
            name: "openai-compatible".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{addr}")),
            default_model: None,
            config: json!({"api_key_env":"MDN_AGENTS_TEST_INTERRUPTED_TURN_KEY"}),
        })
        .await
        .unwrap();
    let mut turn = Box::pin(run_session_loop(state, running));
    tokio::select! {
        result = &mut turn => panic!("Turn finished before the provider answered: {result:?}"),
        _ = arrived.notified() => {}
    }
    end_turn(state, running.session_id, workflow).await;
    resume.notify_one();
    let result = turn.await;
    server.abort();
    result
}

// Reproduce both sides of the approval insert without relying on scheduling.
async fn delayed_approval(
    state: &AppState,
    session: Uuid,
    workflow: Option<Uuid>,
    pause: Pause,
) -> Result<Session, AppError> {
    let call = state
        .insert_tool_call(waiting_approval_tool_call(session))
        .await
        .unwrap();
    let approval = pending_tool_approval(&call, None);
    let error = if matches!(pause, Pause::BeforeApproval) {
        end_turn(state, session, workflow).await;
        state.insert_approval(approval).await.unwrap_err()
    } else {
        let approval = state.insert_approval(approval).await.unwrap();
        end_turn(state, session, workflow).await;
        // The worker may still be recording the result after cleanup.
        let _ = state
            .update_tool_call_status(
                call.id,
                "waiting_approval",
                Some(json!({"status":"approval_required","approval_id":approval.id})),
                None,
            )
            .await;
        AppError::conflict("approval interrupted")
    };
    assert_eq!(
        state.get_tool_call(call.id).await.unwrap().status,
        "denied",
        "{pause:?}"
    );
    Err(error)
}

async fn interrupted_turn(pg: bool, cancel_run: bool, pause: Pause) {
    let (state, session) = if pg {
        postgres_harness_test_session().await
    } else {
        harness_test_session().await
    };
    let id = session.id;
    let workflow = if cancel_run {
        let (run, _, mut step) = shared_workflow_completion_fixture(&state, &session).await;
        step.lease_expires_at = Some(Utc::now() + chrono::Duration::minutes(5));
        state.update_workflow_step_run(step).await.unwrap();
        Some(run.id)
    } else {
        None
    };
    let event = append_user_message_event(&state, id, "Start now".into())
        .await
        .unwrap();
    let job = state
        .enqueue_session_loop_job(id, Some(event.id), "user.message")
        .await
        .unwrap();
    let running = state.start_session_loop_job(job.id, WORKER).await.unwrap();
    let result = match pause {
        Pause::ToolResponse | Pause::FinalResponse => {
            Box::pin(delayed_response(&state, &running, workflow, pause)).await
        }
        Pause::BeforeApproval | Pause::AfterApproval => {
            Box::pin(delayed_approval(&state, id, workflow, pause)).await
        }
    };
    Box::pin(settle_session_loop_attempt(
        &state, &running, WORKER, &result, None,
    ))
    .await
    .unwrap();
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Terminated,
        "{pause:?}"
    );
    assert!(
        !state
            .list_events(id)
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_type == "session.failed")
    );
    assert!(
        state
            .list_approvals_for_sessions(&[id])
            .await
            .unwrap()
            .iter()
            .all(|a| a.status != "pending")
    );
    assert!(
        state
            .execution_queue
            .list_for_session(id)
            .await
            .unwrap()
            .iter()
            .all(|j| j.status != ExecutionJobStatus::Queued)
    );
    assert!(
        state
            .list_session_loop_jobs_for_session(id)
            .await
            .unwrap()
            .iter()
            .all(|j| j.status != SessionLoopJobStatus::Queued)
    );
    if let Some(run) = workflow {
        let steps = state.list_workflow_step_runs(run).await.unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].status, "canceled");
        assert!(matches!(
            state.get_workflow_run(run).await.unwrap().status.as_str(),
            "cancelled" | "canceled"
        ));
    }
}

#[tokio::test]
async fn interrupt_while_the_provider_is_answering() {
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_INTERRUPTED_TURN_KEY", "local-test-only");
    for pause in [Pause::ToolResponse, Pause::FinalResponse] {
        Box::pin(interrupted_turn(false, false, pause)).await;
    }
}

#[tokio::test]
async fn cancel_running_workflow_while_the_provider_is_answering() {
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_INTERRUPTED_TURN_KEY", "local-test-only");
    for pause in [Pause::ToolResponse, Pause::FinalResponse] {
        Box::pin(interrupted_turn(false, true, pause)).await;
    }
}

#[tokio::test]
async fn interrupt_before_approval_insert() {
    for workflow in [false, true] {
        Box::pin(interrupted_turn(false, workflow, Pause::BeforeApproval)).await;
    }
}

#[tokio::test]
async fn interrupt_after_approval_insert() {
    for workflow in [false, true] {
        Box::pin(interrupted_turn(false, workflow, Pause::AfterApproval)).await;
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_interrupt_during_approval() {
    Box::pin(terminal_race(true)).await;
    for workflow in [false, true] {
        for pause in [Pause::BeforeApproval, Pause::AfterApproval] {
            Box::pin(interrupted_turn(true, workflow, pause)).await;
        }
    }
}

async fn terminal_race(pg: bool) {
    for (first, late) in [
        (SessionStatus::Terminated, SessionStatus::Failed),
        (SessionStatus::Failed, SessionStatus::Terminated),
    ] {
        let (state, session) = if pg {
            postgres_harness_test_session().await
        } else {
            harness_test_session().await
        };
        set_managed_session_status(&state, session.id, first.clone(), "first")
            .await
            .unwrap();
        // A stale worker can attempt this after its last status read.
        let _ = set_managed_session_status(&state, session.id, late, "late").await;
        assert_eq!(state.get_session(session.id).await.unwrap().status, first);
        let thread = state
            .primary_session_thread(session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(thread.status, first.as_str());
    }
}

#[tokio::test]
async fn a_late_terminal_transition_keeps_the_first_outcome() {
    Box::pin(terminal_race(false)).await;
}
