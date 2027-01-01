use super::session_creator_tests::{ALICE, send};
use super::*;

fn production() -> [EnvVarGuard; 3] {
    [
        EnvVarGuard::set("MDN_AGENTS_PROVIDER_RUNTIME_ENV", "production"),
        EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT", "required"),
        EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_ENVIRONMENT", "production"),
    ]
}

#[tokio::test]
async fn production_direct_session_defaults_to_the_only_matching_environment_and_pins_release() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let (version, environment, (status, session)) = {
        let _lock = env_lock().lock().unwrap();
        let _production = production();
        let (mut agent, version, environment) =
            seed_promoted_agent_for_test(&state, "production").await;
        agent.system_prompt = "A later draft".into();
        state
            .insert_agent_version(&agent, 2, json!({}))
            .await
            .unwrap();
        assert_ne!(
            state.current_agent_version(agent.id).await.unwrap().id,
            version.id
        );

        let StoreBackend::Memory(inner) = &state.store else {
            unreachable!()
        };
        for (status, release_state, release) in [
            ("disabled", "active", "production"),
            ("enabled", "staged", "production"),
            ("enabled", "active", "test"),
        ] {
            let mut other = environment.clone();
            other.id = Uuid::new_v4();
            other.status = status.into();
            other.release_state = release_state.into();
            other.worker_queue_binding["release_environment"] = json!(release);
            inner.write().await.environments.insert(other.id, other);
        }
        let app = build_router(state.clone());
        let result = send(
            &app,
            "POST",
            "/api/sessions",
            json!({"agent_id":agent.id}),
            ALICE,
        )
        .await;
        (version, environment, result)
    };
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["environment_id"], json!(environment.id));
    assert_eq!(session["agent_version_id"], json!(version.id));
    let id = serde_json::from_value(session["id"].clone()).unwrap();
    let (run, grant) = active_task_grant_for_session(&state, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.root_task_grant_id, Some(grant.id));
}

#[tokio::test]
async fn production_direct_session_rejects_missing_release_or_ambiguous_environment_before_writes()
{
    let results = {
        let _lock = env_lock().lock().unwrap();
        let _production = production();
        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        let (agent, _, environment) = seed_promoted_agent_for_test(&state, "production").await;
        let StoreBackend::Memory(inner) = &state.store else {
            unreachable!()
        };
        let app = build_router(state.clone());
        let input = json!({"agent_id":agent.id});
        let mut other = environment.clone();
        other.id = Uuid::new_v4();
        inner.write().await.environments.insert(other.id, other);
        let ambiguous = send(&app, "POST", "/api/sessions", input.clone(), ALICE).await;
        inner.write().await.environments.clear();
        let missing = send(&app, "POST", "/api/sessions", input.clone(), ALICE).await;
        inner
            .write()
            .await
            .environments
            .insert(environment.id, environment);
        inner.write().await.agent_releases.clear();
        let unreleased = send(&app, "POST", "/api/sessions", input, ALICE).await;
        let store = inner.read().await;
        assert!(store.sessions.is_empty());
        assert!(store.workflow_runs.is_empty());
        assert!(store.task_grants.is_empty());
        [
            (ambiguous, "specify environment_id"),
            (missing, "no enabled and active environment"),
            (unreleased, "no promoted release"),
        ]
    };
    for ((status, error), reason) in results {
        assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
        assert!(error["error"].as_str().unwrap().contains(reason), "{error}");
    }
}

async fn release_states(state: &AppState, id: Uuid) -> (String, String) {
    let app = build_router(state.clone());
    let (status, agents) = send(&app, "GET", "/api/agents", Value::Null, ALICE).await;
    assert_eq!(status, StatusCode::OK, "{agents}");
    let listed = agents
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["id"] == json!(id))
        .unwrap();
    (
        listed["release_state"].as_str().unwrap().to_owned(),
        state.get_agent(id).await.unwrap().release_state,
    )
}

#[tokio::test]
async fn enforced_agent_list_and_store_require_an_independent_promotion_for_the_target() {
    let (pack, unenforced, wrong_target, promoted) = {
        let _lock = env_lock().lock().unwrap();
        let _production = production();
        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        let (agent, version, _) = seed_promoted_agent_for_test(&state, "production").await;
        let StoreBackend::Memory(inner) = &state.store else {
            unreachable!()
        };
        for release in inner.write().await.agent_releases.values_mut() {
            release.automation_policy = json!({"source":"workflow_pack_release"});
        }
        let pack = release_states(&state, agent.id).await;
        let unenforced = {
            let _runtime = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
            let _enforcement = EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT");
            release_states(&state, agent.id).await
        };
        insert_promoted_agent_version_for_test(&state, &version, "test").await;
        let wrong_target = release_states(&state, agent.id).await;
        insert_promoted_agent_version_for_test(&state, &version, "production").await;
        let promoted = release_states(&state, agent.id).await;
        (pack, unenforced, wrong_target, promoted)
    };
    assert_eq!(pack, ("staged".into(), "staged".into()));
    assert_eq!(wrong_target, pack);
    assert_eq!(promoted, ("active".into(), "active".into()));
    assert_eq!(unenforced, promoted);
}

#[tokio::test]
async fn production_direct_session_accepts_an_explicit_choice_and_stops_on_withdrawal() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (agent, environment, (status, session)) = {
        let _lock = env_lock().lock().unwrap();
        let _production = production();
        let (agent, _, mut environment) = seed_promoted_agent_for_test(&state, "production").await;
        environment.id = Uuid::new_v4();
        let StoreBackend::Memory(inner) = &state.store else {
            unreachable!()
        };
        inner
            .write()
            .await
            .environments
            .insert(environment.id, environment.clone());
        let result = send(
            &app,
            "POST",
            "/api/sessions",
            json!({"agent_id": agent.id, "environment_id": environment.id}),
            ALICE,
        )
        .await;
        (agent, environment, result)
    };
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["environment_id"], json!(environment.id));
    let id: Uuid = serde_json::from_value(session["id"].clone()).unwrap();
    let _lock = env_lock().lock().unwrap();
    let _production = production();
    let release = state
        .list_agent_releases(agent.id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    state
        .rollback_agent_release(agent.id, release.id)
        .await
        .unwrap();
    let (status, body) = send(
        &app,
        "POST",
        &format!("/api/sessions/{id}/messages"),
        json!({"message": "Continue"}),
        ALICE,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, error) = run_released_job(&app, id, environment.id).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    assert_eq!(
        error["error"],
        "pinned agent version no longer has a promoted release"
    );
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Failed
    );
    let run = state.workflow_run_for_session(id).await.unwrap().unwrap();
    assert_eq!(run.status, "failed");
    let grant = state
        .get_task_grant(run.root_task_grant_id.unwrap())
        .await
        .unwrap();
    assert_eq!(grant.status, "cancelled");
}

async fn run_released_job(app: &Router, id: Uuid, environment_id: Uuid) -> (StatusCode, Value) {
    let job = session_loop_jobs_for_session(app.clone(), id)
        .await
        .pop()
        .unwrap();
    send(
        app,
        "POST",
        &format!("/api/session-loop-jobs/{}/run", job.id),
        Value::Null,
        &[
            ("x-mdn-agents-worker-id", "direct-worker"),
            ("x-mdn-agents-subject", "mdn-agents-test-worker"),
            ("x-mdn-agents-roles", "admin"),
            ("x-mdn-agents-environment-id", &environment_id.to_string()),
        ],
    )
    .await
}

async fn released_tool_session(
    state: &AppState,
    app: &Router,
    message: Option<&str>,
) -> (Uuid, Uuid, AgentRelease) {
    let (agent, _, environment) = seed_promoted_agent_for_test(state, "production").await;
    let session = super::session_creator_tests::created(
        app,
        "/api/sessions",
        json!({"agent_id":agent.id,"message":message}),
        ALICE,
    )
    .await;
    let id = serde_json::from_value(session["id"].clone()).unwrap();
    let release = state
        .list_agent_releases(agent.id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    (id, environment.id, release)
}

fn artifact_args() -> Value {
    json!({"name":"report.json","artifact_type":"json","content":{"ready":true}})
}

async fn assert_refused_tool(state: &AppState, id: Uuid, result: (StatusCode, Value)) {
    let calls = state.list_tool_calls(Some(id)).await.unwrap();
    let artifacts = state.list_artifacts(id).await.unwrap();
    assert_eq!(
        (result.0, calls.len(), artifacts.len()),
        (StatusCode::FORBIDDEN, 0, 0),
        "{}",
        result.1
    );
    assert_eq!(
        result.1["error"],
        "pinned agent version no longer has a promoted release"
    );
}

#[tokio::test]
async fn withdrawn_release_blocks_manual_tool_on_idle_session() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _production = production();
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (id, _, release) = released_tool_session(&state, &app, None).await;
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Idle
    );
    state
        .rollback_agent_release(release.agent_id, release.id)
        .await
        .unwrap();
    let result = send(
        &app,
        "POST",
        "/api/tools/artifact.create/execute",
        json!({"session_id":id, "args":artifact_args()}),
        ALICE,
    )
    .await;
    assert_refused_tool(&state, id, result).await;
}

#[tokio::test]
async fn withdrawn_release_blocks_tool_returned_by_inflight_provider() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _production = production();
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_RELEASE_KEY", "fixture");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (id, environment, release) =
        released_tool_session(&state, &app, Some("Create a report")).await;
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let waiting = gate.clone();
    let provider = Router::new().route("/v1/chat/completions", axum::routing::post(move || {
        let gate = waiting.clone();
        async move {
            gate.wait().await;
            gate.wait().await;
            Json(json!({
                "choices":[{"message":{"role":"assistant","tool_calls":[{
                    "id":"create-report","type":"function",
                    "function":{"name":"artifact__create","arguments":artifact_args().to_string()}
                }]}}],
                "usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}
            }))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    state
        .create_provider(CreateProviderRecord {
            name: "openai-compatible".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{address}")),
            default_model: None,
            config: json!({"api_key_env":"MDN_AGENTS_TEST_RELEASE_KEY"}),
        })
        .await
        .unwrap();

    let job = run_released_job(&app, id, environment);
    tokio::pin!(job);
    tokio::select! {
        response = &mut job => panic!("job ended before the provider request: {response:?}"),
        _ = gate.wait() => {}
    }
    state
        .rollback_agent_release(release.agent_id, release.id)
        .await
        .unwrap();
    gate.wait().await;
    let result = job.await;
    server.abort();
    assert_refused_tool(&state, id, result).await;
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Failed
    );
}
