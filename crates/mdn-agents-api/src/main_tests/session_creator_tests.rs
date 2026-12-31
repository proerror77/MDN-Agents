use super::*;

const ADMIN: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "admin-1"),
    ("x-mdn-agents-roles", "admin"),
];
const ALICE: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "alice"),
    ("x-mdn-agents-roles", "operator"),
];
const BOB: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "bob"),
    ("x-mdn-agents-roles", "operator"),
];

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    body: Value,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    request_value(
        app.clone(),
        json_request_with_headers(method, path, body, headers),
    )
    .await
}

async fn created(app: &Router, path: &str, body: Value, headers: &[(&str, &str)]) -> Value {
    let (status, created) = send(app, "POST", path, body, headers).await;
    assert_eq!(status, StatusCode::OK, "{path}: {created}");
    created
}

async fn create_agent(app: &Router, overrides: Value) -> Value {
    let mut body = json!({
        "name": format!("Session desk {}", Uuid::new_v4()),
        "provider": "mock",
        "model": "mock-1",
        "tools": ["file.read", "approval.request"]
    });
    for (key, value) in overrides.as_object().expect("overrides object") {
        body[key] = value.clone();
    }
    created(app, "/api/agents", body, ADMIN).await
}

async fn can_read(app: &Router, session_id: &Value, headers: &[(&str, &str)]) -> bool {
    let id = session_id.as_str().expect("session id");
    let path = format!("/api/sessions/{id}");
    let (status, session) = send(app, "GET", &path, Value::Null, headers).await;
    assert!(
        [StatusCode::OK, StatusCode::FORBIDDEN].contains(&status),
        "{status}: {session}"
    );
    status == StatusCode::OK
}

/// The ids in this field of every row of a list route.
async fn ids(app: &Router, path: &str, field: &str, headers: &[(&str, &str)]) -> Vec<Value> {
    let (status, rows) = send(app, "GET", path, Value::Null, headers).await;
    assert_eq!(status, StatusCode::OK, "{path}: {rows}");
    let rows = rows.as_array().expect("list of rows");
    rows.iter().map(|row| row[field].clone()).collect()
}

async fn assert_direct_sessions_are_private(state: AppState) {
    let app = build_router(state);
    let agent = create_agent(&app, json!({})).await;
    let body = json!({"agent_id": agent["id"], "title": "Alice asks", "created_by": "bob"});
    let session = created(&app, "/api/sessions", body, ALICE).await;
    assert_eq!(session["created_by"], "alice");
    let id = &session["id"];
    let base = format!("/api/sessions/{}", id.as_str().expect("session id"));
    let body = json!({"session_id": id, "args": {"action": "manual.review"}});
    created(&app, "/api/tools/approval.request/execute", body, ALICE).await;

    let message = json!({"message": "Continue"});
    let tool = json!({"session_id": id, "args": {"path": "README.md"}});
    for (method, path, body) in [
        ("GET", base.clone(), Value::Null),
        ("GET", format!("{base}/events"), Value::Null),
        ("GET", format!("{base}/tool-calls"), Value::Null),
        ("GET", format!("{base}/audit-logs"), Value::Null),
        ("POST", format!("{base}/messages"), message.clone()),
        (
            "POST",
            "/api/tools/file.read/execute".to_string(),
            tool.clone(),
        ),
    ] {
        let (status, body) = send(&app, method, &path, body, BOB).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {body}");
    }
    assert!(!ids(&app, "/api/sessions", "id", BOB).await.contains(id));
    for path in ["/api/tool-calls", "/api/approvals", "/api/audit-logs"] {
        let rows = ids(&app, path, "session_id", BOB).await;
        assert!(!rows.contains(id), "{path}");
    }

    // The creator, and every role that reads for the team.
    for (subject, roles) in [
        ("alice", "operator"),
        ("viewer-1", "viewer"),
        ("approver-1", "approver"),
        ("worker-1", "worker"),
        ("admin-1", "admin"),
        ("bob", "operator,viewer"),
    ] {
        let headers = [
            ("x-mdn-agents-subject", subject),
            ("x-mdn-agents-roles", roles),
        ];
        assert!(can_read(&app, id, &headers).await, "{roles}");
        assert!(
            ids(&app, "/api/sessions", "id", &headers)
                .await
                .contains(id),
            "{roles}"
        );
    }

    // The viewer role lets Bob read the session. It does not let Bob continue it.
    let bob_reads = [
        ("x-mdn-agents-subject", "bob"),
        ("x-mdn-agents-roles", "operator,viewer"),
    ];
    for (path, body) in [
        (format!("{base}/messages"), message),
        ("/api/tools/file.read/execute".to_string(), tool),
    ] {
        let (status, body) = send(&app, "POST", &path, body, &bob_reads).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {body}");
    }

    let by_alice = ids(&app, "/api/sessions?created_by=alice", "id", ADMIN).await;
    assert!(by_alice.contains(id));
    let by_bob = ids(&app, "/api/sessions?created_by=bob", "id", ADMIN).await;
    assert!(!by_bob.contains(id));
}

#[tokio::test]
async fn a_direct_session_is_private_to_the_operator_who_created_it() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    assert_direct_sessions_are_private(state).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_a_direct_session_is_private_to_the_operator_who_created_it() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    assert_direct_sessions_are_private(state).await;
}

/// The Foundry AI FDE proxy creates sessions with a shared token and names no person.
#[tokio::test]
async fn a_request_that_names_no_person_creates_a_session_without_a_creator() {
    let app = test_app().await;
    let agent = create_agent(&app, json!({})).await;
    let body = json!({"agent_id": agent["id"], "title": "Shared client"});
    let shared_client = [("x-mdn-agents-roles", "operator")];
    let session = created(&app, "/api/sessions", body, &shared_client).await;
    assert_eq!(session["created_by"], Value::Null);
    assert!(can_read(&app, &session["id"], BOB).await);
}

/// The sender of a Foundry change wake is an allowed service, never the creator of the session.
#[tokio::test]
async fn a_foundry_wake_reaches_a_direct_session_but_gives_its_sender_no_other_access() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allowed = EnvVarGuard::set(FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV, "foundry-bridge");
    let bridge = [
        ("x-mdn-agents-subject", "foundry-bridge"),
        ("x-mdn-agents-roles", "operator"),
    ];
    let app = test_app().await;
    let agent = create_agent(&app, json!({})).await;
    let body = json!({"agent_id": agent["id"], "title": "Alice watches orders"});
    let session = created(&app, "/api/sessions", body, ALICE).await;
    let path = format!(
        "/api/sessions/{}/events",
        session["id"].as_str().expect("session id")
    );

    let subscription = Uuid::new_v4();
    let (_, wake) = provider_harness_tests::sample_foundry_ontology_changes_event(
        subscription,
        "orders",
        "1",
        "2",
        &format!("subscription:{subscription}:1"),
        None,
    );
    let message = json!({"type": "user.message", "payload": {"message": "Continue"}});
    for (sender, events, expected) in [
        (BOB, json!([wake]), StatusCode::FORBIDDEN),
        (&bridge[..], json!([message]), StatusCode::FORBIDDEN),
        (&bridge[..], json!([wake, message]), StatusCode::FORBIDDEN),
        (&bridge[..], json!([wake]), StatusCode::OK),
    ] {
        let (status, body) = send(&app, "POST", &path, json!({"events": events}), sender).await;
        assert_eq!(status, expected, "{events}: {body}");
    }
    assert!(!can_read(&app, &session["id"], &bridge).await);
}

#[tokio::test]
async fn a_workflow_session_stays_visible_to_every_operator() {
    let app = test_app().await;
    let agent = create_agent(&app, json!({})).await;
    let body = json!({
        "name": "Shared work",
        "entrypoint": "shared-work",
        "default_agent_id": agent["id"],
        "release_state": "released"
    });
    let definition = created(&app, "/api/workflow-definitions", body, ADMIN).await;
    let body = json!({"workflow_definition_id": definition["id"]});
    let run = created(&app, "/api/workflow-runs", body, ALICE).await;
    assert!(can_read(&app, &run["primary_session_id"], BOB).await);
}

#[tokio::test]
async fn a_handoff_session_has_the_creator_of_its_source_session() {
    let app = test_app().await;
    let target = create_agent(&app, json!({"agent_role": "specialist"})).await;
    let rule = json!({
        "target_agent_id": target["id"],
        "intents": ["review"],
        "schema_versions": ["handoff.v1"],
        "risk_levels": ["low"],
        "approval_required": false
    });
    let source = json!({
        "agent_role": "manager",
        "runtime_config": {"handoffs": {"allowed_targets": [rule]}}
    });
    let source = create_agent(&app, source).await;
    let body = json!({"agent_id": source["id"], "title": "Alice delegates"});
    let session = created(&app, "/api/sessions", body, ALICE).await;

    let path = format!(
        "/api/sessions/{}",
        session["id"].as_str().expect("session id")
    );
    let body = json!({
        "specialist_agent_id": target["id"],
        "task_intake": {"goal": "Review a quote"},
        "decomposition": {"steps": ["review"]},
        "specialist_selection": {"selected_agent_id": target["id"]},
        "risk_classification": "low"
    });
    let plan = created(&app, &format!("{path}/manager-plans"), body, ALICE).await;
    let review = format!(
        "/api/manager-plans/{}/review",
        plan["id"].as_str().expect("plan id")
    );
    let body = json!({"status": "approved", "review": {"status": "approved"}});
    created(&app, &review, body, ALICE).await;

    let path = format!("{path}/agent-handoffs");
    let body = json!({
        "target_agent_id": target["id"],
        "manager_plan_id": plan["id"],
        "intent": "review",
        "payload": {},
        "schema_version": "handoff.v1",
        "risk_level": "low"
    });
    let handoff = created(&app, &path, body, ALICE).await;
    let base = format!(
        "/api/agent-handoffs/{}",
        handoff["id"].as_str().expect("handoff id")
    );
    created(&app, &format!("{base}/accept"), json!({}), ALICE).await;
    let assignment = created(&app, &format!("{base}/assignment"), json!({}), ALICE).await;

    let specialist = &assignment["specialist_session_id"];
    assert!(can_read(&app, specialist, ALICE).await);
    assert!(!can_read(&app, specialist, BOB).await);
}

async fn team_for_alice(app: &Router) -> (String, Value) {
    let slug = || format!("session-creator-{}", Uuid::new_v4());
    let body = json!({"name": "Session Org", "slug": slug()});
    let organization = created(app, "/api/organizations", body, ADMIN).await;
    let base = format!(
        "/api/organizations/{}",
        organization["id"].as_str().expect("id")
    );
    let body = json!({"name": "Session Team", "slug": slug()});
    let team = created(app, &format!("{base}/teams"), body, ADMIN).await;
    let path = format!(
        "/api/teams/{}/provider-access",
        team["id"].as_str().expect("id")
    );
    let body = json!({"provider_name": "mock", "model_allowlist": ["mock-1"]});
    created(app, &path, body, ADMIN).await;
    let body = json!({"user_id": "alice", "team_id": team["id"], "role": "operator"});
    created(app, &format!("{base}/memberships"), body, ADMIN).await;

    (base, team)
}

#[tokio::test]
async fn a_person_can_start_a_session_only_for_an_agent_that_they_can_use() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (_, team) = team_for_alice(&app).await;
    let agent = create_agent(&app, json!({"team_id": team["id"]})).await;
    let body = json!({"agent_id": agent["id"], "title": "Team work", "message": "Start"});
    let (status, error) = send(&app, "POST", "/api/sessions", body.clone(), BOB).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    assert!(state.list_sessions().await.expect("sessions").is_empty());
    created(&app, "/api/sessions", body, ALICE).await;
}

async fn session_records(app: &Router) -> (Value, Value, Value) {
    let (base, team) = team_for_alice(app).await;
    let body = json!({"user_id": "bob", "team_id": team["id"], "role": "operator"});
    created(app, &format!("{base}/memberships"), body, ADMIN).await;
    let agent = create_agent(app, json!({"team_id": team["id"]})).await;
    let body = json!({"agent_id": agent["id"], "title": "Private review"});
    let session = created(app, "/api/sessions", body, ALICE).await;
    (session, team, agent)
}

async fn check_private_record(app: &Router, path: &str, id: &Value) {
    let item = format!("{path}/{}", id.as_str().unwrap());
    let viewer = [
        ("x-mdn-agents-subject", "bob"),
        ("x-mdn-agents-roles", "operator,viewer"),
    ];
    for (headers, allowed) in [(ALICE, true), (&viewer[..], true), (BOB, false)] {
        let (status, body) = send(app, "GET", &item, Value::Null, headers).await;
        let listed = ids(app, path, "id", headers).await.contains(id);
        let expected = if allowed {
            StatusCode::OK
        } else {
            StatusCode::FORBIDDEN
        };
        assert_eq!((status, listed), (expected, allowed), "{item}: {body}");
    }
}

#[tokio::test]
async fn session_owned_sources_and_their_objects_follow_the_session() {
    let app = test_app().await;
    let (session, _, _) = session_records(&app).await;
    let source = created(
        &app,
        "/api/semantic-sources",
        json!({
            "source_type": "memory", "source_uri": "memory://private",
            "display_name": "Private", "owner_type": "session", "owner_id": session["id"]
        }),
        ADMIN,
    )
    .await;
    let object = created(
        &app,
        "/api/semantic-objects",
        json!({
            "source_id": source["id"], "object_type": "memory", "object_key": "private",
            "title": "Decision", "summary": "Private to this review"
        }),
        ADMIN,
    )
    .await;
    check_private_record(&app, "/api/semantic-sources", &source["id"]).await;
    check_private_record(&app, "/api/semantic-objects", &object["id"]).await;
}

#[tokio::test]
async fn a_session_owned_source_is_only_available_to_the_agent_in_that_session() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (session, team, agent) = session_records(&app).await;
    let second = created(
        &app,
        "/api/sessions",
        json!({
            "agent_id": agent["id"], "title": "Another review"
        }),
        ALICE,
    )
    .await;
    let source = created(
        &app,
        "/api/semantic-sources",
        json!({
            "source_type": "memory", "source_uri": "memory://session",
            "display_name": "Private", "owner_type": "session", "owner_id": session["id"]
        }),
        ADMIN,
    )
    .await;
    let id = |row: &Value| Uuid::parse_str(row["id"].as_str().unwrap()).unwrap();
    let cache = semantic_source_scope_cache(&state).await.unwrap();
    for scopes in [None, Some(&cache)] {
        for (target, visible) in [(&session, true), (&second, false)] {
            assert_eq!(
                semantic_fields_visible_to_session_agent(
                    &state,
                    Some(id(&source)),
                    &json!({}),
                    scopes,
                    id(target),
                    Some(id(&team)),
                    None,
                )
                .await
                .unwrap(),
                visible
            );
        }
    }
}

#[tokio::test]
async fn a_semantic_object_keeps_its_session_scope_inside_a_team_source() {
    let app = test_app().await;
    let (session, team, _) = session_records(&app).await;
    let source = created(
        &app,
        "/api/semantic-sources",
        json!({
            "source_type": "memory", "source_uri": "memory://team",
            "display_name": "Shared", "owner_type": "team", "owner_id": team["id"]
        }),
        ADMIN,
    )
    .await;
    let objects = format!(
        "/api/semantic-sources/{}/objects",
        source["id"].as_str().unwrap()
    );
    for (key, source_id, scopes) in [
        (
            "team-source",
            source["id"].clone(),
            json!({"session_id": session["id"]}),
        ),
        (
            "two-keys",
            Value::Null,
            json!({"team_id":team["id"], "session_id":session["id"]}),
        ),
        ("one-key", Value::Null, json!({"session_id":session["id"]})),
    ] {
        let object = created(
            &app,
            "/api/semantic-objects",
            json!({
                "source_id": source_id, "source_uri": "memory://team",
                "object_type": "memory", "object_key": key,
                "title": "Decision", "summary": "Private to this review", "semantic_scopes": scopes
            }),
            ADMIN,
        )
        .await;
        check_private_record(&app, "/api/semantic-objects", &object["id"]).await;
        if !source_id.is_null() {
            assert!(
                ids(&app, &objects, "id", ALICE)
                    .await
                    .contains(&object["id"])
            );
            assert!(!ids(&app, &objects, "id", BOB).await.contains(&object["id"]));
        }
    }
}

#[tokio::test]
async fn a_semantic_link_checks_the_session_at_either_end() {
    let app = test_app().await;
    let (session, _, agent) = session_records(&app).await;
    for (from, to) in [("agent", "session"), ("session", "agent")] {
        let endpoint = |kind| {
            if kind == "session" {
                &session["id"]
            } else {
                &agent["id"]
            }
        };
        let link = created(
            &app,
            "/api/semantic-links",
            json!({
                "from_entity_type": from, "from_entity_id": endpoint(from),
                "relation_type": "depends_on", "to_entity_type": to, "to_entity_id": endpoint(to)
            }),
            ADMIN,
        )
        .await;
        check_private_record(&app, "/api/semantic-links", &link["id"]).await;
    }
}
