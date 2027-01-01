use super::*;

const ITEMS: &str = "/api/work-items";

async fn stored(f: &Fixture, item: Uuid) -> ([usize; 7], [usize; 6]) {
    let state = &f.state;
    (
        f.counts().await,
        [
            state.list_work_items().await.unwrap().len(),
            state.list_work_item_assignments(item).await.unwrap().len(),
            state.list_work_item_reviews(item).await.unwrap().len(),
            state.list_work_item_activity(item).await.unwrap().len(),
            state.list_manager_agent_plans(None).await.unwrap().len(),
            state.list_semantic_objects().await.unwrap().len(),
        ],
    )
}

async fn check_writes(f: &Fixture) {
    let team = Some(f.team);
    f.member("desk", "operator", team, Some(f.a)).await;
    f.member("desk", "viewer", team, Some(f.b)).await;
    f.member("team", "operator", team, None).await;
    f.member("org", "operator", None, None).await;
    let manager = created(
        &f.app,
        "/api/agents",
        json!({
            "name":"Manager", "agent_role":"manager", "provider":"mock", "model":"mock-1",
            "team_id":f.team, "project_id":f.a
        }),
        &as_user("owner"),
    )
    .await;
    let definition = f.workflow(id(&manager["id"])).await;
    // The shared session and the workflow agent are in A in every case.
    let run = created(&f.app, RUNS, definition.clone(), &as_user("owner")).await;
    let session = id(&run["primary_session_id"]);
    let plans = format!("/api/sessions/{session}/manager-plans");
    let a = json!({"project_id":f.a, "title":"A"});
    let b = json!({"team_id":f.team, "project_id":f.b, "title":"B"});
    let team_only = json!({"team_id":f.team, "title":"Team"});
    let unscoped = json!({"title":"Shared"});
    for (user, item, expected) in [
        ("desk", &b, StatusCode::FORBIDDEN),
        ("desk", &team_only, StatusCode::FORBIDDEN),
        ("desk", &a, StatusCode::OK),
        ("team", &b, StatusCode::OK),
        ("org", &b, StatusCode::OK),
        ("desk", &unscoped, StatusCode::OK),
        ("team", &team_only, StatusCode::OK),
        ("owner", &b, StatusCode::OK),
        ("desk", &a, StatusCode::NOT_FOUND),
        ("owner", &a, StatusCode::NOT_FOUND),
    ] {
        let headers = as_user(user);
        let existing = created(&f.app, ITEMS, item.clone(), &as_user("owner")).await;
        let existing = id(&existing["id"]);
        let before = stored(f, existing).await;
        let mut statuses = Vec::new();
        let target = if expected == StatusCode::NOT_FOUND {
            Uuid::new_v4()
        } else {
            statuses.push(send(&f.app, "POST", ITEMS, item.clone(), &headers).await.0);
            existing
        };
        let mut start = definition.clone();
        start["source_work_item_id"] = json!(target);
        for (path, body) in [
            (
                format!("{ITEMS}/{target}/assignments"),
                json!({"assignee_kind":"agent","assignee_id":"desk"}),
            ),
            (
                format!("{ITEMS}/{target}/reviews"),
                json!({"reviewer_kind":"agent","reviewer_id":"reviewer"}),
            ),
            (
                plans.clone(),
                json!({"work_item_id":target,"task_intake":{},"decomposition":{},
                "specialist_selection":{},"risk_classification":"low"}),
            ),
            (RUNS.into(), start),
        ] {
            let (status, _) = send(&f.app, "POST", &path, body, &headers).await;
            statuses.push(status);
        }
        assert_eq!(statuses, vec![expected; statuses.len()], "{user}: {item}");
        if expected != StatusCode::OK {
            assert_eq!(stored(f, existing).await, before);
        }
        if expected == StatusCode::FORBIDDEN {
            let saved = f.state.get_session(session).await.unwrap();
            assert_eq!(saved.acts_for.as_deref(), Some("owner"));
        }
    }
}

async fn check_projection(f: &Fixture) {
    let operator = as_user("operator");
    let owner = as_user("owner");
    f.member("operator", "operator", Some(f.team), Some(f.a))
        .await;
    let mut body = json!({"title":"Context", "project_id":f.a});
    let plain = created(&f.app, ITEMS, body.clone(), &operator).await;
    created(&f.app, ITEMS, body.clone(), &owner).await;
    let item = id(&plain["id"]);
    let before = stored(f, item).await;
    body["metadata"] = json!({"semantic_scopes":{
        "project_scope":"project", "repo_scope":"repo", "service_scope":"api",
        "workflow_scope":"review", "policy_scope":"approved", "memory_scope":"operations"
    }});
    let (status, result) = send(&f.app, "POST", ITEMS, body.clone(), &operator).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{result}");
    assert_eq!(stored(f, item).await, before);
    let scoped = created(&f.app, ITEMS, body, &owner).await;
    let objects = f.state.list_semantic_objects().await.unwrap();
    assert!(
        objects
            .iter()
            .any(|o| o.content["work_item_id"] == scoped["id"])
    );
}

async fn check_replay(f: &Fixture) {
    f.member("desk", "operator", Some(f.team), Some(f.a)).await;
    f.member("desk", "operator", Some(f.team), Some(f.b)).await;
    f.member("desk", "viewer", Some(f.team), Some(f.b)).await;
    let agent = f.agent(Some(f.team), Some(f.a)).await;
    let mut body = f.workflow(agent).await;
    let item = created(
        &f.app,
        ITEMS,
        json!({"title":"Review","project_id":f.b}),
        &as_user("owner"),
    )
    .await;
    body["source_work_item_id"] = item["id"].clone();
    let mut headers = as_user("desk").to_vec();
    headers.push(("idempotency-key", "work-item-review"));
    let first = created(&f.app, RUNS, body.clone(), &headers).await;
    let before = f.counts().await;
    let replay = created(&f.app, RUNS, body.clone(), &headers).await;
    assert_eq!(first["id"], replay["id"]);
    assert_eq!(f.counts().await, before);

    let membership = f
        .state
        .list_memberships(f.org)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.project_id == Some(f.b) && m.role == "operator")
        .unwrap();
    f.state.delete_membership(membership.id).await.unwrap();
    let (status, _) = send(&f.app, "POST", RUNS, body, &headers).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(f.counts().await, before);
}

macro_rules! both_stores {
    ($test:ident, $postgres:ident, $check:ident) => {
        #[tokio::test]
        async fn $test() {
            let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
            let _env = ingress();
            $check(&memory().await).await;
        }

        #[tokio::test]
        #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
        async fn $postgres() {
            let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
            let _env = ingress();
            let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
            let fixture = Fixture::new(workflow_start_tests::in_another_tenant(state).await).await;
            $check(&fixture).await;
        }
    };
}

both_stores!(
    writes_require_work_item_scope,
    postgres_writes_require_work_item_scope,
    check_writes
);
both_stores!(
    projection_requires_agents_write,
    postgres_projection_requires_agents_write,
    check_projection
);
both_stores!(
    run_replay_checks_work_item_scope,
    postgres_run_replay_checks_work_item_scope,
    check_replay
);
