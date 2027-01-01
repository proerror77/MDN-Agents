use super::session_creator_tests::{
    ADMIN, ALICE, BOB, create_agent, created, handler_paths, send, team_for_alice,
};
use super::*;

const RUNS: &str = "/api/workflow-runs";
const KEY: &str = "idempotency-key";

async fn definition(app: &Router, agent: &Value, options: Value) -> Value {
    let mut body = json!({
        "name": "Keyed workflow", "entrypoint": "keyed", "default_agent_id": agent["id"],
        "release_state": "released", "trigger_type": "api",
        "step_graph": {"steps": [{"key":"first", "type":"agent", "start":true}]}
    });
    body.as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    let def = created(app, "/api/workflow-definitions", body, ADMIN).await;
    json!({"workflow_definition_id":def["id"]})
}

fn id(value: &Value) -> Uuid {
    Uuid::parse_str(value.as_str().unwrap()).unwrap()
}

async fn counts(state: &AppState, run: Uuid) -> [usize; 6] {
    [
        state.list_workflow_runs().await.unwrap().len(),
        state.list_sessions().await.unwrap().len(),
        state
            .list_task_grants_for_workflow_run(run)
            .await
            .unwrap()
            .len(),
        state.list_workflow_step_runs(run).await.unwrap().len(),
        state.list_all_events().await.unwrap().len(),
        state.list_audit_logs(None).await.unwrap().len(),
    ]
}

async fn keyed(app: &Router, body: &Value, key: &str) -> (StatusCode, Value) {
    send(
        app,
        "POST",
        RUNS,
        body.clone(),
        &[ALICE[0], ALICE[1], (KEY, key)],
    )
    .await
}

#[tokio::test]
async fn keys_are_single_visible_ascii_values_and_optional_for_ordinary_callers() {
    let app = test_app().await;
    let agent = create_agent(&app, json!({})).await;
    let body = definition(&app, &agent, json!({})).await;
    for key in ["", "a b", "a\tb", "é", &"a".repeat(201)] {
        assert_eq!(
            keyed(&app, &body, key).await.0,
            StatusCode::BAD_REQUEST,
            "{key:?}"
        );
    }
    let repeated = [ALICE[0], ALICE[1], (KEY, "a"), (KEY, "a")];
    assert_eq!(
        send(&app, "POST", RUNS, body.clone(), &repeated).await.0,
        StatusCode::BAD_REQUEST
    );
    for key in ["~", &"!".repeat(200)] {
        assert_eq!(keyed(&app, &body, key).await.0, StatusCode::OK);
    }
    let first = created(&app, RUNS, body.clone(), ALICE).await;
    let second = created(&app, RUNS, body, ALICE).await;
    assert_ne!(first["id"], second["id"]);
}

pub(super) async fn in_another_tenant(mut state: AppState) -> AppState {
    state.tenant_id = Uuid::new_v4();
    if let StoreBackend::Postgres(pool) = &state.store {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, 'Workflow start', $2)")
            .bind(state.tenant_id)
            .bind(state.tenant_id.to_string())
            .execute(pool)
            .await
            .unwrap();
    }
    state
}

async fn assert_replay(state: &AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let mut body = definition(&app, &agent, json!({})).await;
    body["input_payload"] = json!({"a":1,"b":2});
    let key = Uuid::new_v4().to_string();
    let (status, first) = keyed(&app, &body, &key).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let run = id(&first["id"]);
    let definition_id = id(&body["workflow_definition_id"]);
    let before = counts(state, run).await;
    assert!(before.iter().all(|n| *n > 0), "{before:?}");
    let raw = format!(
        r#"{{"workflow_definition_id":"{definition_id}","runtime_envelope":{{}},"input_payload":{{"b":2,"a":1}}}}"#
    );
    let mut retry = json_request_with_headers(
        "POST",
        RUNS,
        Value::Null,
        &[ALICE[0], ALICE[1], (KEY, &key)],
    );
    *retry.body_mut() = Body::from(raw);
    let (status, again) = request_value(app.clone(), retry).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["id"], first["id"]);
    assert_eq!(counts(state, run).await, before);

    let mut changed = body.clone();
    changed["title"] = json!("changed");
    let (status, error) = keyed(&app, &changed, &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(error["code"], "idempotency_key_reused");
    assert_eq!(counts(state, run).await, before);
    let outsider = [BOB[0], BOB[1], (KEY, &key)];
    let other = created(&app, RUNS, body.clone(), &outsider).await;
    assert_ne!(other["id"], first["id"]);
    let other_app = build_router(in_another_tenant(state.clone()).await);
    let agent = create_agent(&other_app, json!({})).await;
    let other_body = definition(&other_app, &agent, json!({})).await;
    let (status, other) = keyed(&other_app, &other_body, &key).await;
    assert_eq!(status, StatusCode::OK, "{other}");
    assert_ne!(other["id"], first["id"]);

    state
        .update_workflow_run_status(run, "completed".into(), None, Some(Utc::now()))
        .await
        .unwrap();
    for withdrawn in ["rolled_back", "archived"] {
        let (status, updated) = send(
            &app,
            "PATCH",
            &format!("/api/workflow-definitions/{definition_id}"),
            json!({"release_state":withdrawn}),
            ADMIN,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{updated}");
        let before = counts(state, run).await;
        let (status, replay) = keyed(&app, &body, &key).await;
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(replay["id"], first["id"]);
        assert_eq!(replay["status"], "completed");
        assert_eq!(counts(state, run).await, before);
        assert!(!keyed(&app, &body, "withdrawn").await.0.is_success());
    }
}

#[tokio::test]
async fn keyed_inputs_distinguish_adjacent_large_integers() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mut body = definition(&app, &create_agent(&app, json!({})).await, json!({})).await;
    for (key, sign) in [("large", 1_i64), ("negative", -1_i64)] {
        body["input_payload"] = json!({"items": [{"id": sign * 9_007_199_254_740_992_i64}]});
        let (status, first) = keyed(&app, &body, key).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        let before = counts(&state, id(&first["id"])).await;
        body["input_payload"]["items"][0]["id"] = json!(sign * 9_007_199_254_740_993_i64);
        let (status, error) = keyed(&app, &body, key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
        assert_eq!(error["code"], "idempotency_key_reused");
        assert_eq!(counts(&state, id(&first["id"])).await, before);
    }
}

#[tokio::test]
async fn replay_requires_scope_on_the_original_agent_after_a_default_change() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (base, team) = team_for_alice(&app).await;
    let original = create_agent(&app, json!({"team_id":team["id"]})).await;
    let body = definition(&app, &original, json!({})).await;
    let first = created(
        &app,
        RUNS,
        body.clone(),
        &[ALICE[0], ALICE[1], (KEY, "move")],
    )
    .await;
    let run = id(&first["id"]);
    let (_, new_team) = team_for_alice(&app).await;
    let other = create_agent(&app, json!({"team_id":new_team["id"]})).await;
    let (status, updated) = send(
        &app,
        "PATCH",
        &format!(
            "/api/workflow-definitions/{}",
            id(&body["workflow_definition_id"])
        ),
        json!({"default_agent_id":other["id"]}),
        ADMIN,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(keyed(&app, &body, "move").await.1["id"], first["id"]);
    let org = Uuid::parse_str(base.rsplit('/').next().unwrap()).unwrap();
    let membership = state
        .list_memberships(org)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.user_id == "alice")
        .unwrap();
    state.delete_membership(membership.id).await.unwrap();
    let path = format!("{RUNS}/{run}");
    assert_eq!(
        send(&app, "GET", &path, Value::Null, ALICE).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(keyed(&app, &body, "new").await.0, StatusCode::OK);
    let before = counts(&state, run).await;
    assert_eq!(keyed(&app, &body, "move").await.0, StatusCode::FORBIDDEN);
    let mut changed = body.clone();
    changed["title"] = json!("Changed");
    assert_eq!(keyed(&app, &changed, "move").await.0, StatusCode::FORBIDDEN);
    assert_eq!(counts(&state, run).await, before);
}

async fn assert_concurrent_starts(state: &AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let body = definition(&app, &agent, json!({})).await;
    let key = Uuid::new_v4().to_string();
    let before = state.list_workflow_runs().await.unwrap().len();
    let (one, two) = tokio::join!(keyed(&app, &body, &key), keyed(&app, &body, &key));
    assert_eq!(one.0, StatusCode::OK, "{one:?}");
    assert_eq!(two.0, StatusCode::OK, "{two:?}");
    assert_eq!(one.1["id"], two.1["id"]);
    let run = id(&one.1["id"]);
    let after = counts(state, run).await;
    assert_eq!(after[0], before + 1);
    assert_eq!((after[2], after[3]), (1, 1));
    let reference = body["workflow_definition_id"].as_str();
    let sessions = state.list_sessions().await.unwrap();
    let mut orphans = sessions.iter().filter(|s| {
        s.origin_ref.as_deref() == reference && s.id != id(&one.1["primary_session_id"])
    });
    assert!(orphans.all(|s| s.status == SessionStatus::Failed));
}

async fn assert_failed_start(state: &AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let body = definition(
        &app,
        &agent,
        json!({"handoff_rules":{"root_task_grant":{"max_turns":0}}}),
    )
    .await;
    let key = Uuid::new_v4().to_string();
    let (status, error) = keyed(&app, &body, &key).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert!(error["error"].as_str().unwrap().contains("max_turns"));
    let run = state
        .list_workflow_runs()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.workflow_definition_id == Some(id(&body["workflow_definition_id"])))
        .unwrap();
    let before = counts(state, run.id).await;
    let (status, replay) = keyed(&app, &body, &key).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["id"], json!(run.id));
    assert_eq!(replay["status"], "failed");
    assert_eq!(counts(state, run.id).await, before);
}

enum InterruptedStart {
    RunFailed,
    SessionClosed,
    ThreadEventWritten,
}

async fn assert_interrupted_initialization_cleanup(state: &AppState) {
    for stop in [
        InterruptedStart::RunFailed,
        InterruptedStart::SessionClosed,
        InterruptedStart::ThreadEventWritten,
    ] {
        Box::pin(assert_interrupted_start(state, stop)).await;
    }
}

async fn assert_interrupted_start(state: &AppState, stop: InterruptedStart) {
    let app = build_router(state.clone());
    let body = definition(&app, &create_agent(&app, json!({})).await, json!({})).await;
    let key = Uuid::new_v4().to_string();
    let first = keyed(&app, &body, &key).await.1;
    let run = id(&first["id"]);
    let session = id(&first["primary_session_id"]);
    let saved = state
        .update_workflow_run_status(run, "initializing".into(), None, None)
        .await
        .unwrap();
    state
        .finish_workflow_initialization(&saved, Err("start interrupted"))
        .await
        .unwrap()
        .unwrap();
    // Stop after the status transaction, or after just the thread event.
    let thread = ensure_primary_session_thread(state, session).await.unwrap();
    if !matches!(stop, InterruptedStart::RunFailed) {
        state
            .close_active_task_grants_for_workflow_run(run, "cancelled")
            .await
            .unwrap();
        let (_, changed) = state
            .set_session_and_primary_thread_status(
                session,
                thread.id,
                SessionStatus::Failed,
                "failed",
            )
            .await
            .unwrap();
        if matches!(stop, InterruptedStart::ThreadEventWritten) {
            state
                .append_event(
                    "system",
                    Some(thread.id),
                    session,
                    "thread.status_changed",
                    session_thread_event_payload(&changed.unwrap()),
                )
                .await
                .unwrap();
        }
    }
    let (one, two) = tokio::join!(keyed(&app, &body, &key), keyed(&app, &body, &key));
    for (status, replay) in [one, two] {
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(replay["id"], first["id"]);
        assert_eq!(replay["status"], "failed");
    }
    assert_eq!(
        state.get_session(session).await.unwrap().status,
        SessionStatus::Failed
    );
    let grants = state.list_task_grants_for_workflow_run(run).await.unwrap();
    assert!(!grants.is_empty() && grants.iter().all(|g| g.status == "cancelled"));
    let events = state.list_events(session).await.unwrap();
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
            .filter(|e| e.actor_id == Some(thread.id)
                && e.event_type == "thread.status_changed"
                && e.payload["status"] == "failed")
            .count(),
        1
    );
    let logs = state.list_audit_logs(Some(session)).await.unwrap();
    assert_eq!(
        logs.iter()
            .filter(|a| a.action == "workflow_run.initialization_failed")
            .count(),
        1
    );
    let before = counts(state, run).await;
    assert_eq!(keyed(&app, &body, &key).await.1["status"], "failed");
    assert_eq!(counts(state, run).await, before);
}

#[tokio::test]
async fn retry_finishes_interrupted_initialization_cleanup_once() {
    assert_interrupted_initialization_cleanup(&test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    )))
    .await;
}

async fn assert_cancelled_claim(state: &AppState, delegated: bool) {
    let app = build_router(state.clone());
    let options = if delegated {
        json!({"execution_strategy":"delegated_runtime", "runtime_adapter":"pi", "runtime_mode":"normal"})
    } else {
        json!({})
    };
    let body = definition(&app, &create_agent(&app, json!({})).await, options).await;
    let key = Uuid::new_v4().to_string();
    let (status, first) = keyed(&app, &body, &key).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let run = id(&first["id"]);
    let session = id(&first["primary_session_id"]);
    let mut step = state.list_workflow_step_runs(run).await.unwrap().remove(0);
    let now = Utc::now();
    step.status = "running".into();
    step.claimed_by_worker = Some("claimed-worker".into());
    step.claim_owner_version = crate::WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    step.lease_expires_at = Some(now + chrono::Duration::minutes(3));
    step.started_at = Some(now);
    let claimed = state
        .claim_workflow_step_run_if_available(step, now)
        .await
        .unwrap();
    let (status, ended) = send(
        &app,
        "POST",
        &format!("{RUNS}/{run}/cancel"),
        json!({}),
        ALICE,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ended}");
    assert_eq!(ended["status"], "cancelled");
    assert!(ended["started_at"].is_null());
    if delegated {
        assert_eq!(ended["delegation_status"], "cancel_requested");
    }
    let after_cancel = state.get_session(session).await.unwrap().status;
    if delegated {
        assert!(!after_cancel.is_terminal());
    } else {
        // Managed cancellation ends the session immediately. The worker
        // still owns its claim until it settles the step.
        assert_eq!(after_cancel, SessionStatus::Terminated);
    }
    let before = counts(state, run).await;
    let (status, replay) = keyed(&app, &body, &key).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, ended);
    assert_eq!(
        state.get_session(session).await.unwrap().status,
        after_cancel
    );
    let after = state.get_workflow_step_run(claimed.id).await.unwrap();
    assert_eq!(after.status, "running");
    assert_eq!(after.claimed_by_worker, claimed.claimed_by_worker);
    assert_eq!(after.lease_expires_at, claimed.lease_expires_at);
    assert_eq!(counts(state, run).await, before);
}

#[tokio::test]
async fn replay_leaves_a_cancelled_managed_claim_alone() {
    assert_cancelled_claim(
        &test_state_with_worker(Arc::new(InlineExecutionWorker)),
        false,
    )
    .await;
}

#[tokio::test]
async fn replay_leaves_a_cancelled_delegated_claim_alone() {
    assert_cancelled_claim(
        &test_state_with_worker(Arc::new(InlineExecutionWorker)),
        true,
    )
    .await;
}

enum DuringStart {
    Timeout,
    Cancel,
    Cancelling,
    StepAdvanced,
}

async fn assert_late_start(state: &AppState, outcome: DuringStart, graph: Value) {
    use super::workflow_store_postgres_tests::postgres_workflow_run;
    use crate::handlers::workflows::{start_granted_workflow_run, workflow_start_key};
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let body = definition(&app, &agent, json!({"step_graph":graph})).await;
    let definition = state
        .get_workflow_definition(id(&body["workflow_definition_id"]))
        .await
        .unwrap();
    let session = state
        .create_workflow_session(
            CreateSession {
                agent_id: definition.default_agent_id,
                environment_id: None,
                title: "Delayed start".into(),
                message: None,
            },
            definition.id,
            None,
            None,
        )
        .await
        .unwrap();
    ensure_primary_session_thread(state, session.id)
        .await
        .unwrap();
    let key = Uuid::new_v4().to_string();
    let request = json_request_with_headers(
        "POST",
        RUNS,
        body.clone(),
        &[ALICE[0], ALICE[1], (KEY, &key)],
    );
    let principal = crate::workflow_start_principal(state, request.headers())
        .await
        .unwrap();
    let indexed = workflow_start_key(
        request.headers(),
        &principal,
        &serde_json::from_value(body.clone()).unwrap(),
    )
    .unwrap()
    .unwrap();
    let saved = postgres_workflow_run(
        definition.id,
        session.id,
        "initializing",
        Utc::now() - chrono::Duration::minutes(6),
    );
    let saved = state
        .insert_workflow_run(saved, Some(&indexed))
        .await
        .unwrap()
        .unwrap();
    // The grant write checks the locked run. Only the subsequent link can be late.
    let root = issue_root_task_grant_for_workflow_run(state, &saved, &definition, &session)
        .await
        .unwrap();
    use crate::handlers::workflows::finish_workflow_start;
    if matches!(outcome, DuringStart::StepAdvanced) {
        let linked = state
            .update_workflow_run_root_task_grant(saved.id, root.id)
            .await
            .unwrap();
        let step = materialize_workflow_graph_step(
            state,
            &definition,
            &linked,
            &session,
            &root,
            &definition.step_graph["steps"][0],
        )
        .await
        .unwrap();
        let (status, reply) = send(
            &app,
            "PATCH",
            &format!("/api/workflow-step-runs/{}", step.id),
            json!({"status":"running"}),
            ADMIN,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(
            state.get_workflow_run(saved.id).await.unwrap().status,
            "running"
        );
        let initialized = state
            .finish_workflow_initialization(&linked, Ok("queued"))
            .await
            .unwrap()
            .ok_or_else(|| AppError::conflict("workflow initialization has already ended"));
        assert!(initialized.is_err());
        let receipt = finish_workflow_start(state, &saved, Some(root.id), initialized)
            .await
            .unwrap()
            .0;
        assert_eq!(receipt.id, saved.id);
        assert_eq!(receipt.status, "running");
        assert_eq!(
            state.get_task_grant(root.id).await.unwrap().status,
            "active"
        );
        assert_eq!(
            state
                .list_events(session.id)
                .await
                .unwrap()
                .iter()
                .filter(|e| e.event_type == "workflow.run.created")
                .count(),
            1
        );
        assert_eq!(
            state
                .list_audit_logs(Some(session.id))
                .await
                .unwrap()
                .iter()
                .filter(|a| a.action == "workflow_run.created")
                .count(),
            1
        );
        return;
    }
    let cancel = !matches!(outcome, DuringStart::Timeout);
    let cancelling = matches!(outcome, DuringStart::Cancelling);
    if cancelling {
        // The operator saved the cancellation but has not ended the session yet.
        state
            .request_workflow_run_cancellation(saved.id)
            .await
            .unwrap();
    }
    let (status, terminal) = if cancel && !cancelling {
        send(
            &app,
            "POST",
            &format!("{RUNS}/{}/cancel", saved.id),
            json!({}),
            ALICE,
        )
        .await
    } else {
        keyed(&app, &body, &key).await
    };
    assert_eq!(status, StatusCode::OK, "{terminal}");
    let expected = if cancel { "cancelled" } else { "failed" };
    assert_eq!(terminal["status"], expected);
    // The first request resumes after the retry or cancellation has finished.
    let result = start_granted_workflow_run(state, &saved, &definition, &session, &root).await;
    let result = finish_workflow_start(state, &saved, Some(root.id), result).await;
    if cancelling {
        set_managed_session_status(
            state,
            session.id,
            SessionStatus::Terminated,
            "workflow run cancelled",
        )
        .await
        .unwrap();
    }
    if cancel {
        assert_eq!(
            state
                .list_events(session.id)
                .await
                .unwrap()
                .iter()
                .filter(|e| e.event_type == "session.status_terminated")
                .count(),
            1
        );
    }
    let stored = state.get_workflow_run(saved.id).await.unwrap();
    assert_eq!(stored.status, expected);
    assert_eq!(result.unwrap_err().status, StatusCode::CONFLICT);
    assert!(
        state
            .list_workflow_step_runs(saved.id)
            .await
            .unwrap()
            .is_empty()
    );
    let grants = state
        .list_task_grants_for_workflow_run(saved.id)
        .await
        .unwrap();
    assert!(
        grants.iter().all(|g| g.status == "cancelled"),
        "late grant stayed active"
    );
    assert_eq!(
        state.get_session(session.id).await.unwrap().status,
        if cancel {
            SessionStatus::Terminated
        } else {
            SessionStatus::Failed
        }
    );
    let logs = state.list_audit_logs(Some(session.id)).await.unwrap();
    assert_eq!(
        logs.iter()
            .filter(|log| log.action == "workflow_run.initialization_failed")
            .count(),
        usize::from(!cancel)
    );
    assert_eq!(
        state.get_task_grant(root.id).await.unwrap().status,
        "cancelled"
    );
    assert!(
        issue_root_task_grant_for_workflow_run(state, &saved, &definition, &session)
            .await
            .is_err()
    );
    let before = counts(state, saved.id).await;
    assert_eq!(keyed(&app, &body, &key).await.1["status"], expected);
    assert_eq!(counts(state, saved.id).await, before);
}

async fn assert_delayed_starts(state: &AppState) {
    for cancel in [false, true] {
        for graph in [
            json!({}),
            json!({"steps":[{"key":"first","type":"agent","start":true}]}),
        ] {
            let outcome = if cancel {
                DuringStart::Cancel
            } else {
                DuringStart::Timeout
            };
            Box::pin(assert_late_start(state, outcome, graph)).await;
        }
    }
}

#[tokio::test]
async fn late_initialization_cannot_queue_work_or_leave_active_grants() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    assert_delayed_starts(&state).await;
}

fn first_graph() -> Value {
    json!({"steps":[{"key":"first","type":"agent","start":true}]})
}

#[tokio::test]
async fn first_caller_returns_the_run_advanced_by_a_step() {
    assert_late_start(
        &test_state_with_worker(Arc::new(InlineExecutionWorker)),
        DuringStart::StepAdvanced,
        first_graph(),
    )
    .await;
}

#[tokio::test]
async fn cancellation_owns_the_session_end_during_initialization() {
    assert_late_start(
        &test_state_with_worker(Arc::new(InlineExecutionWorker)),
        DuringStart::Cancelling,
        first_graph(),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_replay_preserves_worker_claims_and_the_first_outcome() {
    let state =
        in_another_tenant(workflow_store_postgres_tests::postgres_workflow_store_state().await)
            .await;
    for delegated in [false, true] {
        Box::pin(assert_cancelled_claim(&state, delegated)).await;
    }
    for outcome in [DuringStart::StepAdvanced, DuringStart::Cancelling] {
        Box::pin(assert_late_start(&state, outcome, first_graph())).await;
    }
}

async fn assert_stale_initialization(state: &AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let body = definition(&app, &agent, json!({})).await;
    let key = Uuid::new_v4().to_string();
    let first = keyed(&app, &body, &key).await.1;
    let run = id(&first["id"]);
    let session = id(&first["primary_session_id"]);
    state
        .update_workflow_run_status(run, "initializing".into(), None, None)
        .await
        .unwrap();
    let before = counts(state, run).await;
    let young = keyed(&app, &body, &key).await.1;
    assert_eq!(young["id"], first["id"]);
    assert_eq!(young["status"], "initializing");
    assert_eq!(counts(state, run).await, before);
    let old = Utc::now() - chrono::Duration::minutes(6);
    match &state.store {
        StoreBackend::Memory(inner) => {
            inner
                .write()
                .await
                .workflow_runs
                .get_mut(&run)
                .unwrap()
                .created_at = old
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query(
                "UPDATE workflow_runs SET created_at = $1 WHERE id = $2 AND tenant_id = $3",
            )
            .bind(old)
            .bind(run)
            .bind(state.tenant_id)
            .execute(pool)
            .await
            .unwrap();
        }
    }
    let (one, two) = tokio::join!(keyed(&app, &body, &key), keyed(&app, &body, &key));
    for (status, replay) in [one, two] {
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(replay["id"], first["id"]);
        assert_eq!(replay["status"], "failed");
        assert!(replay["completed_at"].is_string());
    }
    assert_eq!(
        state.get_session(session).await.unwrap().status,
        SessionStatus::Failed
    );
    let grants = state.list_task_grants_for_workflow_run(run).await.unwrap();
    assert!(!grants.is_empty() && grants.iter().all(|g| g.status == "cancelled"));
    let events = state.list_events(session).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "session.status_failed")
            .count(),
        1
    );
    let logs = state.list_audit_logs(Some(session)).await.unwrap();
    assert_eq!(
        logs.iter()
            .filter(|a| a.action == "workflow_run.initialization_failed")
            .count(),
        1
    );
    let before = counts(state, run).await;
    assert_eq!(keyed(&app, &body, &key).await.1["status"], "failed");
    assert_eq!(counts(state, run).await, before);
}

#[tokio::test]
async fn replay_is_scoped_current_and_side_effect_free() {
    assert_replay(&test_state_with_worker(Arc::new(InlineExecutionWorker))).await;
}
#[tokio::test]
async fn concurrent_requests_start_one_run() {
    assert_concurrent_starts(&test_state_with_worker(Arc::new(InlineExecutionWorker))).await;
}
#[tokio::test]
async fn failed_start_keeps_its_key() {
    assert_failed_start(&test_state_with_worker(Arc::new(InlineExecutionWorker))).await;
}
#[tokio::test]
async fn retry_only_fails_stale_initialization_once() {
    assert_stale_initialization(&test_state_with_worker(Arc::new(InlineExecutionWorker))).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_keyed_workflow_starts() {
    let state =
        in_another_tenant(workflow_store_postgres_tests::postgres_workflow_store_state().await)
            .await;
    assert_replay(&state).await;
    assert_concurrent_starts(&state).await;
    assert_failed_start(&state).await;
    assert_stale_initialization(&state).await;
    assert_interrupted_initialization_cleanup(&state).await;
    assert_delayed_starts(&state).await;
}

const SERVICE: &str = "workflow-start-test";
const SUBJECT: (&str, &str) = ("x-mdn-agents-subject", SERVICE);
const SECRET: &str = "dedicated-workflow-start-test-ingress";
const BEARER: (&str, &str) = (
    "authorization",
    "Bearer dedicated-workflow-start-test-ingress",
);

async fn starter_fixture(app: &Router) -> (Value, String, Value) {
    let (base, team) = team_for_alice(app).await;
    let agent = create_agent(app, json!({"team_id":team["id"]})).await;
    let path = format!("{base}/memberships");
    created(
        app,
        &path,
        json!({"user_id":SERVICE,"team_id":team["id"],"role":"run_starter"}),
        ADMIN,
    )
    .await;
    (agent, base, team)
}

#[tokio::test]
async fn run_starter_requires_ingress_scope_api_and_an_explicit_request() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _admin = EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN");
    let _token = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (agent, base, team) = starter_fixture(&app).await;
    let mut body = definition(&app, &agent, json!({})).await;
    body["title"] = json!("From a rule");
    body["input_payload"] = json!({"title":"data", "runtime_adapter":"data"});
    let manual = definition(&app, &agent, json!({"trigger_type":"manual"})).await;
    let draft = definition(&app, &agent, json!({"release_state":"draft"})).await;
    let (_, other_team) = team_for_alice(&app).await;
    let other = create_agent(&app, json!({"team_id":other_team["id"]})).await;
    let outside = definition(&app, &other, json!({})).await;
    let (status, reason) = send(
        &app,
        "POST",
        &format!("{base}/invitations"),
        json!({"role":"run_starter","email":"rule@example.invalid"}),
        ADMIN,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        reason["error"]
            .as_str()
            .unwrap()
            .contains("cannot be invited"),
        "{reason}"
    );
    let _secure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "false");
    let _trusted = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "true");
    let post = |body, headers: &'static [(&'static str, &'static str)]| {
        send(&app, "POST", RUNS, body, headers)
    };
    assert_eq!(
        post(body.clone(), &[SUBJECT, (KEY, "run")]).await.0,
        StatusCode::FORBIDDEN
    );
    let _token = EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", SECRET);
    const HEADERS: &[(&str, &str)] = &[SUBJECT, BEARER, (KEY, "run")];
    assert_eq!(
        post(body.clone(), &[SUBJECT, (KEY, "run")]).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(body.clone(), &[SUBJECT, BEARER]).await.0,
        StatusCode::BAD_REQUEST
    );
    // Do not accept a positional representation of the typed request.
    assert_eq!(
        post(json!([body["workflow_definition_id"]]), HEADERS)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    for (field, value) in [
        ("runtime_adapter", Value::Null),
        ("environment_id", json!(42)),
        ("runtime_envelope", json!({})),
        ("extra", json!(false)),
    ] {
        let mut invalid = body.clone();
        invalid[field] = value;
        let (status, error) = post(invalid, HEADERS).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {error}");
        assert!(error["error"].as_str().unwrap().contains(field), "{error}");
    }
    assert_eq!(post(manual, HEADERS).await.0, StatusCode::FORBIDDEN);
    assert_eq!(post(draft, HEADERS).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(post(outside, HEADERS).await.0, StatusCode::FORBIDDEN);
    assert!(state.list_workflow_runs().await.unwrap().is_empty());
    let first = created(&app, RUNS, body.clone(), HEADERS).await;
    let session = state
        .get_session(id(&first["primary_session_id"]))
        .await
        .unwrap();
    assert_eq!(session.created_by, None);
    let primary = serde_json::to_value(session).unwrap();
    assert_eq!(primary["acts_for"], Value::Null);
    assert_eq!(primary["acts_for_session_id"], Value::Null);
    assert!(first.get("started_by").is_none());
    let again = created(&app, RUNS, body.clone(), HEADERS).await;
    assert_eq!(first["id"], again["id"]);
    let mut invalid = body.clone();
    invalid["source_event_id"] = Value::Null;
    assert_eq!(post(invalid, HEADERS).await.0, StatusCode::BAD_REQUEST);
    let org = Uuid::parse_str(base.rsplit('/').next().unwrap()).unwrap();
    state
        .create_membership(
            org,
            CreateMembership {
                user_id: SERVICE.into(),
                role: "operator".into(),
                team_id: Some(id(&team["id"])),
                project_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(post(body, HEADERS).await.0, StatusCode::FORBIDDEN);
    assert_eq!(
        send(&app, "GET", RUNS, Value::Null, HEADERS).await.0,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn run_starter_is_refused_on_every_other_handler_route() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _admin = EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN");
    let _token = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
    let app = test_app().await;
    let (agent, _, _) = starter_fixture(&app).await;
    let body = definition(&app, &agent, json!({})).await;
    let _secure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "false");
    let _trusted = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "true");
    let _token = EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", SECRET);
    let headers = &[SUBJECT, BEARER, (KEY, "route")];
    let run = created(&app, RUNS, body, headers).await;
    let id = run["id"].as_str().unwrap();
    let routes = handler_paths();
    assert!(routes.contains(RUNS));
    for route in routes {
        let path = route
            .split('/')
            .map(|part| if part.starts_with('{') { id } else { part })
            .collect::<Vec<_>>()
            .join("/");
        for method in ["GET", "HEAD", "POST", "PATCH", "DELETE", "PUT"] {
            if method == "POST" && path == RUNS {
                continue;
            }
            let request = json_request_with_headers(method, &path, json!({}), headers);
            let status = app.clone().oneshot(request).await.unwrap().status();
            assert!(
                matches!(
                    status,
                    StatusCode::FORBIDDEN | StatusCode::METHOD_NOT_ALLOWED
                ),
                "{method} {route}: {status}"
            );
        }
    }
}
