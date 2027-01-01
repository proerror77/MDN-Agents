use super::session_creator_tests::{ALICE, BOB, create_agent, created, send};
use super::*;

async fn check_direct_session_start(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let session = created(
        &app,
        "/api/sessions",
        json!({"agent_id":agent["id"],"title":"Direct conversation","message":"Read the brief"}),
        ALICE,
    )
    .await;
    let id: Uuid = serde_json::from_value(session["id"].clone()).unwrap();
    let (run, grant) = crate::workflow_task_grants::active_task_grant_for_session(&state, id)
        .await
        .unwrap()
        .expect("direct session must have a run and an active root grant");
    assert_eq!(run.primary_session_id, id);
    assert_eq!(run.root_task_grant_id, Some(grant.id));
    assert_eq!(run.execution_strategy, "native_steps");
    assert!(json!(run)["workflow_definition_id"].is_null());
    let defaults = state.policy_for_session(id).await.unwrap().defaults;
    assert_eq!(grant.max_turns, Some(defaults.max_turns));
    assert_eq!(grant.max_tool_calls, Some(defaults.max_tool_calls));
    assert_eq!(
        grant.max_runtime_seconds,
        Some(defaults.max_runtime_seconds)
    );
    assert_eq!(
        grant.max_cost_usd_micros,
        Some(defaults.max_cost_usd_micros)
    );
    assert_eq!(
        grant.external_effects,
        default_task_grant_external_effects()
    );
    assert_ne!(grant.connector_scope["mode"], "commit_write");
    assert_eq!(session["created_by"], "alice");
    assert_eq!(session["acts_for"], "alice");
    assert!(session["acts_for_session_id"].is_null());
    let path = format!("/api/workflow-runs/{}", run.id);
    let (status, body) = send(&app, "GET", &path, Value::Null, ALICE).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["root_task_grant_id"], json!(grant.id));
    for (method, uri) in [
        ("GET", path.clone()),
        ("GET", format!("{path}/steps")),
        ("GET", format!("{path}/task-grants")),
        ("GET", format!("/api/task-grants/{}", grant.id)),
        ("POST", format!("{path}/cancel")),
    ] {
        let (status, body) = send(&app, method, &uri, json!({}), BOB).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri} {body}");
    }
    let (status, rows) = send(&app, "GET", "/api/workflow-runs", Value::Null, ALICE).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .all(|row| row["id"] != json!(run.id))
    );
    let events = state.list_events(id).await.unwrap();
    let issued = events
        .iter()
        .find(|e| e.event_type == "task_grant.issued")
        .unwrap();
    assert_eq!(issued.payload["task_grant_id"], json!(grant.id));
    let mut messages = events.iter().filter(|e| e.event_type == "user.message");
    assert!(issued.seq < messages.next().unwrap().seq);
    assert!(messages.next().is_none());
}

#[tokio::test]
async fn direct_session_has_a_grant_before_its_first_message() {
    Box::pin(check_direct_session_start(test_state_with_worker(
        Arc::new(InlineExecutionWorker),
    )))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_session_has_a_grant_before_its_first_message() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_direct_session_start(state)).await;
}

async fn check_direct_end(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    for (cause, session_status, run_status, grant_status) in [
        ("complete", "terminated", "completed", "completed"),
        ("interrupt", "terminated", "cancelled", "cancelled"),
        ("failure", "failed", "failed", "cancelled"),
        ("cancel", "terminated", "cancelled", "cancelled"),
    ] {
        let session = created(
            &app,
            "/api/sessions",
            json!({"agent_id":agent["id"]}),
            ALICE,
        )
        .await;
        let id = serde_json::from_value(session["id"].clone()).unwrap();
        let (run, grant) = active_task_grant_for_session(&state, id)
            .await
            .unwrap()
            .expect("active root");
        match cause {
            "complete" => {
                apply_provider_completion(&state, id, Some(grant.id), "completed", "Done")
                    .await
                    .unwrap();
            }
            "interrupt" => {
                created(
                    &app,
                    &format!("/api/sessions/{id}/events"),
                    json!({"events":[{"type":"user.interrupt","payload":{}}]}),
                    ALICE,
                )
                .await;
            }
            "cancel" => {
                created(
                    &app,
                    &format!("/api/workflow-runs/{}/cancel", run.id),
                    json!({}),
                    ALICE,
                )
                .await;
            }
            _ => {
                set_managed_session_status(&state, id, SessionStatus::Failed, "failure")
                    .await
                    .unwrap();
            }
        }
        let ended = state.get_session(id).await.unwrap();
        assert_eq!(ended.status.as_str(), session_status, "{cause}");
        let saved_run = state.get_workflow_run(run.id).await.unwrap();
        let saved_grant = state.get_task_grant(grant.id).await.unwrap();
        assert_eq!(saved_run.status, run_status, "{cause}");
        assert!(saved_run.completed_at.is_some());
        assert_eq!(saved_grant.status, grant_status, "{cause}");
        set_managed_session_status(&state, id, SessionStatus::Terminated, "retry")
            .await
            .unwrap();
        assert_eq!(
            json!(state.get_workflow_run(run.id).await.unwrap()),
            json!(saved_run)
        );
        assert_eq!(
            json!(state.get_task_grant(grant.id).await.unwrap()),
            json!(saved_grant)
        );
    }
}

#[tokio::test]
async fn direct_session_end_closes_run_and_grants_once() {
    Box::pin(check_direct_end(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_session_end_closes_run_and_grants_once() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_direct_end(state)).await;
}

async fn check_direct_turns(mut state: AppState) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let mut policy = PolicyConfig::default();
    policy.defaults.max_turns = 2;
    state.policy = runtime_policy(policy);
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr, server) = wave1_budgets_and_brakes_tests::spawn_mock_openai_server(
        Arc::default(),
        calls.clone(),
        json!({
            "choices":[{"message":{"content":"Turn finished","tool_calls":[]}}],
            "usage":{"prompt_tokens":50,"completion_tokens":20,"total_tokens":70}
        }),
    )
    .await;
    let _base = EnvVarGuard::set("MDN_AGENTS_PROVIDER_BASE_URL", &format!("http://{addr}"));
    let _key = EnvVarGuard::set("MDN_AGENTS_PROVIDER_API_KEY", "test-env-key");
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let session = created(
        &app,
        "/api/sessions",
        json!({"agent_id":agent["id"],"message":"First"}),
        ALICE,
    )
    .await;
    let id = serde_json::from_value(session["id"].clone()).unwrap();
    let (run, grant) = active_task_grant_for_session(&state, id)
        .await
        .unwrap()
        .expect("active root");
    let mut last_snapshot = None;
    for turn in 1..=2 {
        if turn == 2 {
            created(
                &app,
                &format!("/api/sessions/{id}/messages"),
                json!({"message":"Second"}),
                ALICE,
            )
            .await;
        }
        run_next_session_loop_job(app.clone(), id, "direct-worker").await;
        let (active_run, active) = active_task_grant_for_session(&state, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((active_run.id, active.id), (run.id, grant.id));
        assert_eq!(active.turns_used, turn);
        let snapshot = active.context_packet_id.expect("turn must bind its packet");
        assert_ne!(Some(snapshot), last_snapshot);
        last_snapshot = Some(snapshot);
        assert_eq!(
            state.get_session(id).await.unwrap().status,
            SessionStatus::Idle
        );
        let events = state.list_events(id).await.unwrap();
        let request = events
            .iter()
            .rev()
            .find(|e| e.event_type == "llm.request")
            .unwrap();
        assert_eq!(request.payload["context"]["task_grant_id"], json!(grant.id));
        assert!(
            events
                .iter()
                .any(|e| e.event_type == "agent.final" && e.seq > request.seq)
        );
    }
    created(
        &app,
        &format!("/api/sessions/{id}/messages"),
        json!({"message":"Third"}),
        ALICE,
    )
    .await;
    let (status, body) = run_next_session_loop_job_value(app, id, "direct-worker").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"], "task grant turn budget exhausted");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Failed
    );
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "failed"
    );
    assert_eq!(state.get_task_grant(grant.id).await.unwrap().turns_used, 2);
    server.abort();
}

#[tokio::test]
async fn direct_final_messages_keep_one_grant_and_turn_budget() {
    Box::pin(check_direct_turns(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_final_messages_keep_one_grant_and_turn_budget() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_direct_turns(state)).await;
}

async fn check_grant_failure(mut state: AppState) {
    // Invalid policy budgets fail after the run has been created.
    let mut policy = PolicyConfig::default();
    policy.defaults.max_turns = 0;
    state.policy = runtime_policy(policy);
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let (status, error) = send(
        &app,
        "POST",
        "/api/sessions",
        json!({"agent_id":agent["id"],"message":"Must never run"}),
        ALICE,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["error"], "task grant max_turns must be positive");
    let session = state
        .list_sessions()
        .await
        .unwrap()
        .into_iter()
        .find(|s| json!(s.agent_id) == agent["id"])
        .unwrap();
    assert_eq!(session.status, SessionStatus::Failed);
    let run = workflow_run_for_session(&state, session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status, "failed");
    assert!(run.root_task_grant_id.is_none());
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .all(|e| e.event_type != "user.message")
    );
    assert!(
        state
            .list_session_loop_jobs_for_session(session.id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn direct_grant_failure_ends_the_session_before_dispatch() {
    Box::pin(check_grant_failure(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_grant_failure_ends_the_session_before_dispatch() {
    Box::pin(check_grant_failure(
        workflow_store_postgres_tests::postgres_workflow_store_state().await,
    ))
    .await;
}

// Both the pre-action check and semantic tools enforce the same packet.
async fn check_named_packet(
    state: &AppState,
    agent: &Agent,
    grant: &TaskGrant,
    packet_id: Uuid,
    allowed: bool,
) {
    let input = ExecuteTool {
        session_id: grant.grantee_session_id.unwrap(),
        task_grant_id: Some(grant.id),
        args: json!({"context_packet_id":packet_id}),
    };
    let semantic = context_packet_and_grant_for_tool_invocation(state, &input)
        .await
        .map(|_| ());
    let pre_action = evaluate_pre_action_dependency_gate_for_tool(
        state,
        input.session_id,
        agent,
        Some(grant),
        "semantic_object.fetch",
        &input.args,
    )
    .await
    .map(|_| ());
    for result in [semantic, pre_action] {
        if allowed {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().status, StatusCode::FORBIDDEN);
        }
    }
}

async fn check_packet_boundary(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let direct = created(
        &app,
        "/api/sessions",
        json!({"agent_id":agent["id"]}),
        ALICE,
    )
    .await;
    let workflow = created(
        &app,
        "/api/workflow-runs",
        session_person_tests::workflow(&app, &agent).await,
        ALICE,
    )
    .await;
    let agent = state
        .get_agent(serde_json::from_value(agent["id"].clone()).unwrap())
        .await
        .unwrap();
    let direct_id: Uuid = serde_json::from_value(direct["id"].clone()).unwrap();
    let defined_id: Uuid = serde_json::from_value(workflow["primary_session_id"].clone()).unwrap();
    let named = async |session_id: Uuid| {
        let packet = created(
            &app,
            &format!("/api/sessions/{session_id}/context-packet"),
            json!({}),
            ALICE,
        )
        .await;
        serde_json::from_value::<Uuid>(packet["id"].clone()).unwrap()
    };
    let workflow_packet = named(defined_id).await;
    let direct_packet = named(direct_id).await;
    let (run, root) = active_task_grant_for_session(&state, direct_id)
        .await
        .unwrap()
        .unwrap();
    let other_grant = state
        .create_task_grant(TaskGrant {
            id: Uuid::new_v4(),
            parent_grant_id: Some(root.id),
            ..root.clone()
        })
        .await
        .unwrap();
    let other_packet =
        build_context_packet_for_task_grant(&state, direct_id, Some((run, other_grant)), None)
            .await
            .unwrap();
    let other_packet = state.create_context_packet(other_packet).await.unwrap();
    check_named_packet(&state, &agent, &root, workflow_packet, false).await;
    check_named_packet(&state, &agent, &root, other_packet.id, false).await;
    check_named_packet(&state, &agent, &root, direct_packet, true).await;
    for (session_id, bind) in [(defined_id, false), (direct_id, false), (direct_id, true)] {
        if bind {
            // The next user turn refreshes and binds its own snapshot.
            build_provider_context_packet(&state, session_id, true)
                .await
                .unwrap();
        }
        let (_, grant) = active_task_grant_for_session(&state, session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(grant.context_packet_id.is_some(), bind);
        if session_id == defined_id {
            check_named_packet(&state, &agent, &grant, workflow_packet, false).await;
        } else if let Some(bound) = grant.context_packet_id {
            check_named_packet(&state, &agent, &grant, direct_packet, false).await;
            check_named_packet(&state, &agent, &grant, bound, true).await;
        }
        let gate = evaluate_semantic_context_gate(
            &state,
            &agent,
            Some(&grant),
            &ExecuteTool {
                session_id,
                task_grant_id: Some(grant.id),
                args: json!({"semantic_object_id":Uuid::new_v4()}),
            },
            "high",
            "require_approval",
        )
        .await
        .unwrap()
        .unwrap();
        if session_id == direct_id && !bind {
            assert_eq!(gate["boundary"], "agent_semantic_scope");
        } else {
            assert_eq!(gate["boundary"], "task_grant_context_packet");
            assert_eq!(gate["status"], "blocked");
            assert_eq!(
                gate["blockers"][0]["reasons"][0],
                if bind {
                    "outside_context_packet"
                } else {
                    "missing_context_packet"
                }
            );
        }
    }
}

#[tokio::test]
async fn only_unbound_direct_grants_use_live_semantic_scope() {
    Box::pin(check_packet_boundary(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_only_unbound_direct_grants_use_live_semantic_scope() {
    Box::pin(check_packet_boundary(
        workflow_store_postgres_tests::postgres_workflow_store_state().await,
    ))
    .await;
}
