use super::*;

pub(super) const ADMIN: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "admin-1"),
    ("x-mdn-agents-roles", "admin"),
];
pub(super) const ALICE: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "alice"),
    ("x-mdn-agents-roles", "operator"),
];
pub(super) const BOB: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "bob"),
    ("x-mdn-agents-roles", "operator"),
];

pub(super) async fn send(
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

pub(super) async fn created(
    app: &Router,
    path: &str,
    body: Value,
    headers: &[(&str, &str)],
) -> Value {
    let (status, created) = send(app, "POST", path, body, headers).await;
    assert_eq!(status, StatusCode::OK, "{path}: {created}");
    created
}

pub(super) async fn create_agent(app: &Router, overrides: Value) -> Value {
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
    assert_eq!(session["acts_for"], "alice");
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
    assert_eq!(session["acts_for"], Value::Null);
    assert_eq!(session["acts_for_session_id"], Value::Null);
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
    assert_handoff_person("none").await;
}

#[tokio::test]
async fn a_second_manager_cannot_delegate_the_creator() {
    for route in ["plan", "handoff", "assignment"] {
        assert_handoff_person(route).await;
    }
}

async fn assert_handoff_person(different: &str) {
    let app = test_app().await;
    let actor = |route: &str| if route == different { ADMIN } else { ALICE };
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
    let plan = created(&app, &format!("{path}/manager-plans"), body, actor("plan")).await;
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
    let handoff = created(&app, &path, body, actor("handoff")).await;
    let base = format!(
        "/api/agent-handoffs/{}",
        handoff["id"].as_str().expect("handoff id")
    );
    created(&app, &format!("{base}/accept"), json!({}), ALICE).await;
    let assignment = created(
        &app,
        &format!("{base}/assignment"),
        json!({"message":"Review the quote"}),
        actor("assignment"),
    )
    .await;

    let specialist = &assignment["specialist_session_id"];
    let path = format!("/api/sessions/{}", specialist.as_str().unwrap());
    let (_, assigned) = send(&app, "GET", &path, Value::Null, ALICE).await;
    let expected = if different == "none" {
        json!("alice")
    } else {
        Value::Null
    };
    assert_eq!(assigned["created_by"], "alice");
    assert_eq!(assigned["acts_for"], Value::Null, "{different}");
    assert_eq!(
        assigned["acts_for_session_id"], session["id"],
        "{different}"
    );
    let (_, root) = send(
        &app,
        "GET",
        &format!("/api/sessions/{}", session["id"].as_str().unwrap()),
        Value::Null,
        ALICE,
    )
    .await;
    assert_eq!(root["acts_for"], expected, "{different}");
    let (_, events) = send(
        &app,
        "GET",
        &format!("/api/sessions/{}/events", session["id"].as_str().unwrap()),
        Value::Null,
        ALICE,
    )
    .await;
    let rows = events.as_array().unwrap();
    assert_eq!(
        rows.iter()
            .filter(|e| e["event_type"] == "session.acts_for_cleared")
            .count(),
        usize::from(different != "none"),
        "{different}"
    );
    assert!(can_read(&app, specialist, ALICE).await);
    assert!(!can_read(&app, specialist, BOB).await);
}

pub(super) async fn team_for_alice(app: &Router) -> (String, Value) {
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

// Axum exposes no route iterator. Exercise every literal handler route with GET,
// including routes added after this test. POST-only routes return 405.
pub(super) fn handler_paths() -> std::collections::BTreeSet<String> {
    let mut paths = std::collections::BTreeSet::new();
    let handlers = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/handlers");
    for entry in fs::read_dir(handlers).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|ext| ext != "rs") {
            continue;
        }
        let source = fs::read_to_string(path).unwrap();
        for route in source.split(".route(").skip(1) {
            let literal = route.trim_start().strip_prefix('"').expect("literal route");
            paths.insert(literal.split_once('"').unwrap().0.to_owned());
        }
    }
    assert!(paths.contains("/api/sessions/{id}/events"));
    paths
}

#[tokio::test]
async fn private_session_content_stays_out_of_other_team_operators_get_responses() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (base, team) = team_for_alice(&app).await;
    created(
        &app,
        &format!("{base}/memberships"),
        json!({
            "user_id": "bob", "team_id": team["id"], "role": "operator"
        }),
        ADMIN,
    )
    .await;
    let agent = create_agent(
        &app,
        json!({
            "team_id":team["id"], "agent_role":"manager", "kind":"manager"
        }),
    )
    .await;
    let private = created(
        &app,
        "/api/sessions",
        json!({
            "agent_id":agent["id"], "title":"marker-private-session"
        }),
        ALICE,
    )
    .await;
    let session_id = Uuid::parse_str(private["id"].as_str().unwrap()).unwrap();
    let session = state.get_session(session_id).await.unwrap();
    let manager = state.get_agent(session.agent_id).await.unwrap();
    let shared = state
        .create_session(CreateSession {
            agent_id: manager.id,
            environment_id: None,
            title: "Team session".into(),
            message: None,
        })
        .await
        .unwrap();
    assert!(can_read(&app, &json!(shared.id), BOB).await);
    assert!(!can_read(&app, &private["id"], BOB).await);
    let work = created(
        &app,
        "/api/work-items",
        json!({
            "team_id":team["id"], "title":"Team work"
        }),
        ADMIN,
    )
    .await;
    let work_id = Uuid::parse_str(work["id"].as_str().unwrap()).unwrap();
    let plan = created(
        &app,
        &format!("/api/sessions/{session_id}/manager-plans"),
        json!({
            "work_item_id":work_id, "task_intake":{"goal":"marker-private-plan"},
            "decomposition":{}, "specialist_selection":{}, "risk_classification":"low",
            "review":{"notes":"marker-private-activity"}
        }),
        ALICE,
    )
    .await;
    let event = state
        .append_event(
            "user",
            None,
            session_id,
            "user.message",
            json!({"message":"marker-private-event"}),
        )
        .await
        .unwrap();
    let tool = state
        .insert_tool_call(ToolCall {
            id: Uuid::new_v4(),
            session_id,
            event_id: Some(event.id),
            tool_name: "file.read".into(),
            args: json!({}),
            task_grant_id: None,
            normalized_args_hash: None,
            target_binding: json!({}),
            status: "completed".into(),
            risk_level: "low".into(),
            policy_decision: json!({}),
            result: Some(json!({"text":"marker-private-tool"})),
            error: None,
            started_at: None,
            completed_at: None,
            created_at: Utc::now(),
        })
        .await
        .unwrap();
    let artifact = state
        .insert_artifact(Artifact {
            id: Uuid::new_v4(),
            session_id,
            artifact_type: "text".into(),
            name: "marker-private-artifact".into(),
            content: json!({}),
            path: None,
            created_at: Utc::now(),
        })
        .await
        .unwrap();
    let mut candidate = memory_candidate_from_artifact(&session, &manager, &artifact);
    candidate.title = "marker-private-candidate".into();
    let candidate = state
        .create_memory_writeback_candidate(candidate)
        .await
        .unwrap();
    let object = created(
        &app,
        "/api/semantic-objects",
        json!({
            "object_type":"memory","object_key":"mixed","source_uri":"memory://review",
            "title":"marker-private-object","summary":"Review",
            "semantic_scopes":{"session_id":session_id, "domain_scope":"marker-private-partition"},
            "content":{"related_session_id":shared.id}
        }),
        ADMIN,
    )
    .await;
    // Old inbox entries identify the step, without an explicit session field.
    let run = state
        .create_workflow_run(workflow_store_postgres_tests::postgres_workflow_run(
            Uuid::new_v4(),
            shared.id,
            "running",
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut step =
        workflow_store_postgres_tests::postgres_workflow_step(run.id, "review", Utc::now());
    step.session_id = Some(session_id);
    let step = state.create_workflow_step_run(step).await.unwrap();
    state.append_work_item_activity_entry(work_id,"agent_inbox.claimed",None,
        Some("workflow_step_run"),Some(step.id),"Claimed step".into(),
        json!({"workflow_run_id":run.id,"workflow_step_run_id":step.id,"worker_id":"marker-private-claim"})
    ).await.unwrap();

    let partition = "/api/memory-governance/partitions?partition_key=domain%3Dmarker-private-partition%7Cworkflow%3Dunspecified%7Cmemory%3Dunspecified";
    for (path, marker) in [
        (format!("/api/sessions/{session_id}"), "session"),
        (format!("/api/sessions/{session_id}/events"), "event"),
        (format!("/api/sessions/{session_id}/tool-calls"), "tool"),
        (format!("/api/sessions/{session_id}/artifacts"), "artifact"),
        (format!("/api/work-items/{work_id}/manager-plans"), "plan"),
        (format!("/api/work-items/{work_id}/activity"), "activity"),
        (format!("/api/work-items/{work_id}/activity"), "claim"),
        ("/api/memory-governance/writebacks".to_owned(), "candidate"),
        (partition.to_owned(), "object"),
    ] {
        let (status, body) = send(&app, "GET", &path, Value::Null, ALICE).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert!(
            body.to_string()
                .contains(&format!("marker-private-{marker}")),
            "{path}: {body}"
        );
    }
    let thread = state.list_session_threads(Some(session_id)).await.unwrap();
    let mut failures = Vec::new();
    for route in handler_paths() {
        let resource = route.split('/').nth(2).unwrap_or_default();
        let id = match resource {
            "organizations" => base.rsplit('/').next().unwrap().to_owned(),
            "teams" => team["id"].as_str().unwrap().to_owned(),
            "agents" => manager.id.to_string(),
            "session-threads" => thread[0].id.to_string(),
            "manager-plans" => plan["id"].as_str().unwrap().to_owned(),
            "work-items" => work_id.to_string(),
            "semantic-objects" => object["id"].as_str().unwrap().to_owned(),
            "memory-writeback-candidates" => candidate.id.to_string(),
            "tool-calls" => tool.id.to_string(),
            "artifacts" => artifact.id.to_string(),
            "events" => event.id.to_string(),
            "workflow-runs" => run.id.to_string(),
            _ => session_id.to_string(),
        };
        let mut path = route
            .split('/')
            .map(|part| match part {
                "{version}" => "1",
                "{team_id}" => team["id"].as_str().unwrap(),
                // Bind other IDs too, including placeholders on POST-only routes.
                part if part.starts_with('{') && part.ends_with('}') => id.as_str(),
                part => part,
            })
            .collect::<Vec<_>>()
            .join("/");
        match route.as_str() {
            "/api/memory-governance/partitions" => path = partition.to_owned(),
            "/api/semantic-search" => path.push_str("?q=Review"),
            _ => {}
        }
        let response = app
            .clone()
            .oneshot(json_request_with_headers("GET", &path, Value::Null, BOB))
            .await
            .unwrap();
        let status = response.status();
        if route.ends_with("/stream") {
            assert_eq!(status, StatusCode::FORBIDDEN, "{route}");
        }
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let text = String::from_utf8_lossy(&bytes);
        if text.contains("marker-private-") {
            failures.push(route.clone());
        }
        if route == "/api/work-items/{id}/activity" {
            assert!(text.contains("work_item.created"), "keep public activity");
        }
    }
    assert!(
        failures.is_empty(),
        "private session material on {failures:?}"
    );
}

#[tokio::test]
async fn memory_governance_requires_every_referenced_session() {
    let app = test_app().await;
    let (private, _, _) = session_records(&app).await;
    let id = Uuid::parse_str(private["id"].as_str().unwrap()).unwrap();
    let shared = Uuid::new_v4();
    let mut object: SemanticObject = serde_json::from_value(created(&app, "/api/semantic-objects",
        json!({"object_type":"memory","object_key":"scope-only","title":"Scoped","summary":"Note",
        "source_uri":"memory://scope","semantic_scopes":{"session_id":id}}),ADMIN).await).unwrap();
    let both = [id, shared].into_iter().collect();
    let one = [shared].into_iter().collect();
    assert!(semantic_object_visible_to_sessions(&object, &both));
    object.content = json!({"source_session_id":shared});
    assert!(!semantic_object_visible_to_sessions(&object, &one));
    object.semantic_scopes = json!({});
    object.provenance = json!({"origin":{"session_id":id}});
    assert!(semantic_object_visible_to_sessions(&object, &both));
    assert!(!semantic_object_visible_to_sessions(&object, &one));
    object.provenance = json!({});
    object.source_uri = Some(format!("session://{id}/review"));
    assert!(!semantic_object_visible_to_sessions(&object, &one));
    object.source_uri = None;
    object.content = json!({});
    assert!(!semantic_object_visible_to_sessions(&object, &both));
}
