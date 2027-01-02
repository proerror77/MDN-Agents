use super::*;

#[path = "session_origin_tests.rs"]
mod session_origin_tests;

const ADMIN: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "reviewer"),
    ("x-mdn-agents-roles", "admin"),
];
const VIEWER: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "reader"),
    ("x-mdn-agents-roles", "viewer"),
];

pub(super) fn contract() -> Value {
    json!({"states":["waiting","review","done"],"initial_state":"waiting",
        "context_types":{"adjustment":{"type":"object","required":["reason"],
            "properties":{"reason":{"type":"string","minLength":1}},"additionalProperties":false}},
        "events":{"quote.adjust":{"from":["waiting"],"to":"review","context_type":"adjustment"},
            "quote.review":{"from":["review"],"to":"done","context_type":"adjustment"}}})
}

#[tokio::test]
async fn session_interaction_uses_the_pinned_version_and_authenticated_original_session() {
    let state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    let app = build_router(state.clone());
    let agent: Agent = request_json(app.clone(), json_request_with_headers("POST","/api/agents",
        json!({"name":"Quote reviewer","provider":"mock","runtime_config":{"session_interaction":contract()}}),ADMIN)).await;
    let session: Session = request_json(
        app.clone(),
        json_request_with_headers("POST", "/api/sessions", json!({"agent_id":agent.id}), ADMIN),
    )
    .await;
    let view = format!("/api/sessions/{}/interaction", session.id);
    let inbox = format!("/api/sessions/{}/events", session.id);
    let request = |app: Router, method: &str, path: &str, body: Value, headers: &[(&str, &str)]| {
        request_value(app, json_request_with_headers(method, path, body, headers))
    };
    let (code, initial) = request(app.clone(), "GET", &view, Value::Null, ADMIN).await;
    assert!(code.is_success(), "{initial}");
    assert_eq!(initial["revision"], 0);
    assert_eq!(initial["state"], "waiting");
    assert_eq!(initial["allowed_events"], json!(["quote.adjust"]));
    let (_, viewer) = request(app.clone(), "GET", &view, Value::Null, VIEWER).await;
    assert_eq!(viewer["allowed_events"], json!([]), "{viewer}");

    let event = |key: Uuid, rev: i64, name: &str, input: Value| {
        json!({"events":[{
        "type":"user.interaction","payload":{"request_id":key,"expected_revision":rev,"event_name":name,"input":input}}]})
    };
    let key = Uuid::new_v4();
    let good = event(key, 0, "quote.adjust", json!({"reason":"updated volume"}));
    assert_eq!(
        request(app.clone(), "POST", &inbox, good.clone(), VIEWER)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert!(
        request(
            app.clone(),
            "POST",
            &inbox,
            event(key, 0, "quote.adjust", json!({"reason":19})),
            ADMIN
        )
        .await
        .0
        .is_client_error()
    );
    assert!(
        request(
            app.clone(),
            "POST",
            &inbox,
            json!({"events":[{"type":"session.interaction.applied","payload":{}}]}),
            ADMIN
        )
        .await
        .0
        .is_client_error()
    );
    let (code, accepted) = request(app.clone(), "POST", &inbox, good.clone(), ADMIN).await;
    assert!(code.is_success(), "{accepted}");
    let seq = accepted[0]["seq"].as_i64().unwrap();
    let (_, duplicate) = request(app.clone(), "POST", &inbox, good, ADMIN).await;
    assert_eq!(duplicate, accepted);
    assert_eq!(
        request(
            app.clone(),
            "POST",
            &inbox,
            event(key, 0, "quote.adjust", json!({"reason":"different"})),
            ADMIN
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        request(
            app.clone(),
            "POST",
            &inbox,
            event(Uuid::new_v4(), 0, "quote.review", json!({"reason":"late"})),
            ADMIN
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let (_, live) = request(app.clone(), "GET", &view, Value::Null, ADMIN).await;
    assert_eq!(live["state"], "review");
    assert_eq!(live["revision"], 1);
    assert_eq!(live["items"][0]["value"]["reason"], "updated volume");
    assert_eq!(live["items"][0]["actor_subject"], "reviewer");
    let jobs = state
        .list_session_loop_jobs_for_session(session.id)
        .await
        .unwrap();
    assert!(
        jobs.iter()
            .any(|job| job.pending_event_seq_end == Some(seq))
    );
    let model = build_harness_context(&state, session.id, Some(seq), Some(seq))
        .await
        .unwrap();
    let packet = serde_json::to_value(model).unwrap();
    assert_eq!(packet["interaction"]["items"][0]["request_id"], json!(key));

    let current = state.agent_version_for_session(session.id).await.unwrap();
    let mut next_version = serde_json::to_value(&current).unwrap();
    next_version["runtime_config"] = json!({});
    state
        .create_agent_version(agent.id, serde_json::from_value(next_version).unwrap())
        .await
        .unwrap();
    let (code, _) = request(
        app.clone(),
        "POST",
        &inbox,
        event(
            Uuid::new_v4(),
            1,
            "quote.review",
            json!({"reason":"reviewed"}),
        ),
        ADMIN,
    )
    .await;
    assert!(code.is_success());
    let events_before_replay = state.list_events(session.id).await.unwrap();
    let (_, past) = request(
        app.clone(),
        "GET",
        &format!("{view}?at_seq={seq}"),
        Value::Null,
        ADMIN,
    )
    .await;
    assert_eq!(past["revision"], 1);
    assert_eq!(past["state"], "review");
    assert_eq!(past["allowed_events"], json!([]));
    assert_eq!(past["items"].as_array().unwrap().len(), 1);
    assert_eq!(past["items"][0]["seq"], seq);
    assert_eq!(past["items"][0]["value"]["reason"], "updated volume");
    let (_, current) = request(app.clone(), "GET", &view, Value::Null, ADMIN).await;
    assert_eq!(current["revision"], 2);
    assert_eq!(current["items"][1]["value"]["reason"], "reviewed");
    assert_eq!(
        serde_json::to_value(state.list_events(session.id).await.unwrap()).unwrap(),
        serde_json::to_value(events_before_replay).unwrap()
    );
    // A provider turn that saw only revision one cannot close over revision two.
    let deferred = apply_provider_completion_with_step(
        &state,
        session.id,
        None,
        "completed",
        "Older turn",
        None,
        Some(1),
        None,
    )
    .await
    .unwrap();
    assert_eq!(deferred.status, SessionStatus::RequiresAction);
    assert!(
        state
            .list_tool_calls(Some(session.id))
            .await
            .unwrap()
            .iter()
            .all(|call| call.tool_name != "complete_task")
    );

    let new_session: Session = request_json(
        app.clone(),
        json_request_with_headers("POST", "/api/sessions", json!({"agent_id":agent.id}), ADMIN),
    )
    .await;
    let (_, new_view) = request(
        app,
        "GET",
        &format!("/api/sessions/{}/interaction", new_session.id),
        Value::Null,
        ADMIN,
    )
    .await;
    assert!(new_view["definition"].is_null());
    assert_ne!(new_view["agent_version_id"], live["agent_version_id"]);
}

#[tokio::test]
async fn coalesced_session_interactions_reach_the_model_in_order() {
    let _guard = env_lock().lock().unwrap();
    let _key = EnvVarGuard::set("MDN_TEST_INTERACTION_PROVIDER_KEY", "synthetic-only");
    let state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    let mut config = contract();
    config["events"]["quote.adjust"]["to"] = json!("waiting");
    let agent = state
        .create_agent(
            serde_json::from_value(json!({
                "name":"Burst reviewer","provider":"interaction-fixture","model":"local",
                "runtime_config":{"session_interaction":config}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "Burst".into(),
            message: None,
        })
        .await
        .unwrap();
    let definition = crate::session_interaction::InteractionContract::from_config(
        &state
            .agent_version_for_session(session.id)
            .await
            .unwrap()
            .runtime_config,
    )
    .unwrap()
    .unwrap();
    for i in 0..65 {
        state
            .commit_interaction(
                session.id,
                session.agent_version_id.unwrap(),
                Uuid::new_v4(),
                i,
                "operator",
                "quote.adjust",
                &json!({"reason":i.to_string()}),
                &definition,
            )
            .await
            .unwrap();
    }
    let jobs = state
        .list_session_loop_jobs_for_session(session.id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    let (send, mut observed) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let provider = Router::new().route("/v1/chat/completions",axum::routing::post(move |Json(body):Json<Value>| {
        let send=send.clone();
        async move {
            let context:Value = serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
            let items = &context["interaction"]["items"];
            send.send(items.clone()).unwrap();
            let count=items.as_array().unwrap().len();
            Json(json!({"choices":[{"message":{"role":"assistant","tool_calls":[{
                "id":"finish", "type":"function","function":{"name":"complete_task",
                "arguments":json!({"status":"completed","summary":format!("Reviewed {count} adjustments")}).to_string()}}]}}],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serve = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    state
        .create_provider(CreateProviderRecord {
            name: "interaction-fixture".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{addr}")),
            default_model: Some("local".into()),
            config: json!({"api_key_env":"MDN_TEST_INTERACTION_PROVIDER_KEY"}),
        })
        .await
        .unwrap();
    let claimed = state
        .start_session_loop_job(jobs[0].id, "interaction-test")
        .await
        .unwrap();
    let completed = run_session_loop(&state, &claimed).await.unwrap();
    serve.abort();
    assert_eq!(completed.status, SessionStatus::Terminated);
    let received = observed.try_recv().unwrap();
    let items = received.as_array().unwrap();
    assert_eq!(items.len(), 65);
    for (i, item) in items.iter().enumerate() {
        assert_eq!(item["value"]["reason"], i.to_string());
        assert_eq!(item["revision"], i + 1);
    }
    let calls = state.list_tool_calls(Some(session.id)).await.unwrap();
    assert!(calls.iter().any(|c| c.tool_name == "complete_task"
        && c.result.as_ref().unwrap()["summary"] == "Reviewed 65 adjustments"));
}

#[tokio::test]
async fn delegated_interaction_uses_its_bound_cli_input_capability() {
    check_delegated_interaction_profile(
        "opencode",
        json!({"env":{"MDN_AGENTS_CLI_INPUT_FILES":"1"}}),
        json!({"env":{}}),
    )
    .await;
}

#[tokio::test]
async fn pi_interaction_uses_the_bound_remote_and_governed_argument_checks() {
    check_delegated_interaction_profile(
        "pi",
        json!({"remote_computer_required":false}),
        json!({"default_args":["--tools","read"]}),
    )
    .await;
}

async fn check_delegated_interaction_profile(adapter: &str, enabled: Value, disabled: Value) {
    let state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    let app = build_router(state.clone());
    let profile: AgentRuntimeProfile = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({"name":adapter,"runtime_type":adapter,"command":adapter,"remote_computer_required":adapter == "pi"}),
            ADMIN,
        ),
    )
    .await;
    let environment: Environment = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({"name":"delegated-input","runtime_profile_id":profile.id}),
            ADMIN,
        ),
    )
    .await;
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({"name":"Interactive external reviewer","provider":"mock",
        "runtime_config":{"session_interaction":contract()}}),
            ADMIN,
        ),
    )
    .await;
    let definition: WorkflowDefinition = request_json(app.clone(), json_request_with_headers(
        "POST", "/api/workflow-definitions", json!({"name":"External review","entrypoint":"review",
        "default_agent_id":agent.id,"default_environment_id":environment.id,"release_state":"released",
        "execution_strategy":"delegated_runtime","runtime_adapter":adapter}), ADMIN,
    )).await;
    let run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id":definition.id}),
            ADMIN,
        ),
    )
    .await;
    let sid = run.primary_session_id;
    let read = || {
        request_value(
            app.clone(),
            json_request_with_headers(
                "GET",
                &format!("/api/sessions/{sid}/interaction"),
                Value::Null,
                ADMIN,
            ),
        )
    };
    let post = |payload: Value| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/sessions/{sid}/events"),
                payload,
                ADMIN,
            ),
        )
    };
    let first = json!({"events":[{"type":"user.interaction","payload":{"event_name":"quote.adjust","expected_revision":0,
        "request_id":Uuid::new_v4(),"input":{"reason":"typed quote"}}}]});
    let (_, unavailable) = read().await;
    assert_eq!(unavailable["allowed_events"], json!([]));
    assert_eq!(post(first.clone()).await.0, StatusCode::CONFLICT);

    let configure = |payload: Value| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "PATCH",
                &format!("/api/agent-runtime-profiles/{}", profile.id),
                payload,
                ADMIN,
            ),
        )
    };
    assert!(configure(enabled).await.0.is_success());
    let (_, available) = read().await;
    assert_eq!(
        available["allowed_events"],
        json!(["quote.adjust"]),
        "{available}"
    );
    let (status, receipt) = post(first.clone()).await;
    assert!(status.is_success(), "{receipt}");

    // A suspended delegated step keeps the same delivery requirements as its first queued turn.
    let mut step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    step.status = "waiting_approval".into();
    state.update_workflow_step_run(step).await.unwrap();
    assert!(configure(disabled).await.0.is_success());
    let (_, closed) = read().await;
    assert_eq!(closed["allowed_events"], json!([]));
    let (status, replay) = post(first).await;
    assert!(status.is_success());
    assert_eq!(receipt, replay);
    let next = json!({"events":[{"type":"user.interaction","payload":{"event_name":"quote.review","expected_revision":1,
        "request_id":Uuid::new_v4(),"input":{"reason":"missing transport"}}}]});
    assert_eq!(post(next).await.0, StatusCode::CONFLICT);
    assert_eq!(
        state.interaction_events(sid, None, 8).await.unwrap().len(),
        1
    );
}
