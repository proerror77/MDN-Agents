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
    let job = session_loop_jobs_for_session(app.clone(), id)
        .await
        .pop()
        .unwrap();
    let (status, error) = send(
        &app,
        "POST",
        &format!("/api/session-loop-jobs/{}/run", job.id),
        Value::Null,
        &[
            ("x-mdn-agents-worker-id", "direct-worker"),
            ("x-mdn-agents-subject", "mdn-agents-test-worker"),
            ("x-mdn-agents-roles", "admin"),
            ("x-mdn-agents-environment-id", &environment.id.to_string()),
        ],
    )
    .await;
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
