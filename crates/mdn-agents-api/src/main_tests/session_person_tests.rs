use super::session_creator_tests::{ADMIN, ALICE, BOB, create_agent, created, send};
use super::*;

pub(super) fn id(value: &Value) -> Uuid {
    Uuid::parse_str(value.as_str().unwrap()).unwrap()
}

pub(super) async fn workflow(app: &Router, agent: &Value) -> Value {
    let definition = created(
        app,
        "/api/workflow-definitions",
        json!({
            "name":"Shared work","entrypoint":"review","release_state":"released",
            "default_agent_id":agent["id"],
            "handoff_rules":{"root_task_grant":{"tool_scope":{
                "read":[],"write":["approval.request","file.write"],"external_write":[]
            }}}
        }),
        ADMIN,
    )
    .await;
    json!({"workflow_definition_id": definition["id"], "started_by":"mallory"})
}

async fn session_person(state: &AppState, session_id: Uuid) -> Value {
    let session = state.get_session(session_id).await.unwrap();
    let root = session.acts_for_session_id.unwrap_or(session.id);
    json!(state.get_session(root).await.unwrap().acts_for)
}

async fn check_instructions(state: &AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let body = workflow(&app, &agent).await;
    for (route, payload, event) in [
        ("messages", json!({"message":"New work"}), "user.message"),
        ("run", json!({}), "user.message"),
        (
            "events",
            json!({"events":[{"type":"user.message","payload":{"message":"New work"}}]}),
            "user.message",
        ),
        (
            "events",
            json!({"events":[{"type":"user.custom_tool_result","payload":{"content":"Done"}}]}),
            "user.custom_tool_result",
        ),
        (
            "events",
            json!({"events":[{"type":"session.goal.created","payload":{"objective":"Review"}}]}),
            "session.goal.created",
        ),
        (
            "task-grants",
            json!({"objective":"Review the invoice"}),
            "task_grant.issued",
        ),
        (
            "steps",
            json!({"step_key":"extra","step_type":"agent","input_payload":{"task":"Review"}}),
            "workflow.step.created",
        ),
        (
            "tool",
            json!({"args":{"action":"manual.review"}}),
            "tool.call",
        ),
    ] {
        for actor in [ALICE, BOB, &[("x-mdn-agents-roles", "operator")]] {
            let run = created(&app, "/api/workflow-runs", body.clone(), ALICE).await;
            let session = id(&run["primary_session_id"]);
            assert!(run.get("started_by").is_none());
            assert_eq!(session_person(state, session).await, "alice");
            assert_eq!(state.get_session(session).await.unwrap().created_by, None);
            let mut data = payload.clone();
            let path = match route {
                "task-grants" => {
                    data["parent_grant_id"] = run["root_task_grant_id"].clone();
                    format!("/api/workflow-runs/{}/task-grants", id(&run["id"]))
                }
                "steps" => format!("/api/workflow-runs/{}/steps", id(&run["id"])),
                "tool" => {
                    data["session_id"] = json!(session);
                    data["task_grant_id"] = run["root_task_grant_id"].clone();
                    "/api/tools/approval.request/execute".into()
                }
                _ => format!("/api/sessions/{session}/{route}"),
            };
            let before = state.list_events(session).await.unwrap().len();
            created(&app, &path, data, actor).await;
            let events = state.list_events(session).await.unwrap();
            let recent = &events[before..];
            let cleared = recent
                .iter()
                .find(|e| e.event_type == "session.acts_for_cleared");
            let logs = state.list_audit_logs(Some(session)).await.unwrap();
            let audits: Vec<_> = logs
                .iter()
                .filter(|a| a.action == "session.acts_for_cleared")
                .collect();
            if actor == ALICE {
                assert_eq!(session_person(state, session).await, "alice", "{path}");
                assert!(cleared.is_none() && audits.is_empty());
            } else {
                assert_eq!(session_person(state, session).await, Value::Null, "{path}");
                let cleared = cleared.expect("session event");
                assert_eq!(audits.len(), 1);
                assert_eq!(audits[0].details, cleared.payload);
                assert!(cleared.payload["route"].is_string());
                if actor == BOB {
                    assert_eq!(cleared.payload["subject"], "bob");
                }
                let instruction = recent
                    .iter()
                    .find(|e| e.event_type == event)
                    .unwrap_or_else(|| panic!("missing {event} in {recent:?}"));
                assert!(cleared.seq < instruction.seq);
                let _: Value = created(
                    &app,
                    &format!("/api/sessions/{session}/messages"),
                    json!({"message":"Continue"}),
                    ALICE,
                )
                .await;
                assert_eq!(session_person(state, session).await, Value::Null);
            }
        }
    }
}

#[tokio::test]
async fn shared_session_instructions_detach_the_person_before_writing() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_instructions(&state)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_shared_session_instructions_detach_the_person_before_writing() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_instructions(&state)).await;
}

#[tokio::test]
async fn approval_changes_the_person_only_when_somebody_else_changes_args() {
    Box::pin(check_approval_identity(test_state_with_worker(Arc::new(
        QueueBackedExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_approval_preserves_or_clears_the_person() {
    let mut state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    state.execution_worker = Arc::new(QueueBackedExecutionWorker);
    Box::pin(check_approval_identity(state)).await;
}

async fn check_approval_identity(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({"tools":["file.write"]})).await;
    let body = workflow(&app, &agent).await;
    for (who, decision, expected) in [
        ("alice", "modify", json!("alice")),
        ("bob", "modify", Value::Null),
        ("bob", "approve", json!("alice")),
        ("bob", "reject", json!("alice")),
    ] {
        let run = created(&app, "/api/workflow-runs", body.clone(), ALICE).await;
        let session = id(&run["primary_session_id"]);
        let call = created(
            &app,
            "/api/tools/file.write/execute",
            json!({
                "session_id":session,"task_grant_id":run["root_task_grant_id"],
                "args":{"path":"before.md","content":"before"}
            }),
            ALICE,
        )
        .await;
        let approval = id(&call["approval_id"]);
        let path = format!("/api/approvals/{approval}/{decision}");
        let headers = [
            ("x-mdn-agents-subject", who),
            ("x-mdn-agents-roles", "approver"),
        ];
        let data = json!({"args":{"path":"after.md","content":"after"},"comment":"review"});
        let (status, result) = send(&app, "POST", &path, data, &headers).await;
        assert!(status.is_success(), "{result}");
        assert_eq!(
            session_person(&state, session).await,
            expected,
            "{who} {decision}"
        );
    }
}

async fn check_workflow_person(state: &AppState) {
    let app = build_router(state.clone());
    let source = create_agent(&app, json!({})).await;
    let target = create_agent(&app, json!({})).await;
    let version = state
        .current_agent_version(id(&target["id"]))
        .await
        .unwrap();
    let def = created(
        &app,
        "/api/workflow-definitions",
        json!({
            "name":"Work for another agent","entrypoint":"shared","release_state":"released",
            "default_agent_id":source["id"],
            "step_graph":{"steps":[{"key":"review","start":true,"type":"agent",
                "agent_id":target["id"],"agent_version_id":version.id}]}
        }),
        ADMIN,
    )
    .await;
    let body = json!({"workflow_definition_id":def["id"]});
    let user = created(&app, "/api/workflow-runs", body, ALICE).await;
    let definition = state.get_workflow_definition(id(&def["id"])).await.unwrap();
    let background = create_workflow_run_from_definition(
        state,
        &definition,
        "Automation".into(),
        json!({"started_by":"alice"}),
        json!({}),
    )
    .await
    .unwrap();
    for (run, expected) in [
        (id(&user["id"]), json!("alice")),
        (background.id, Value::Null),
    ] {
        let stored = state.get_workflow_run(run).await.unwrap();
        let primary = stored.primary_session_id;
        assert!(
            serde_json::to_value(&stored)
                .unwrap()
                .get("started_by")
                .is_none()
        );
        let steps = state.list_workflow_step_runs(run).await.unwrap();
        let child = steps
            .iter()
            .find(|s| s.step_key == "review")
            .unwrap()
            .session_id
            .unwrap();
        assert_ne!(primary, child);
        let child_row = serde_json::to_value(state.get_session(child).await.unwrap()).unwrap();
        assert_eq!(child_row["acts_for"], Value::Null);
        assert_eq!(
            child_row["acts_for_session_id"],
            if expected.is_null() {
                Value::Null
            } else {
                json!(primary)
            }
        );
        for session in [primary, child] {
            assert_eq!(session_person(state, session).await, expected);
            assert_eq!(state.get_session(session).await.unwrap().created_by, None);
        }
    }
}

#[tokio::test]
async fn workflow_steps_keep_the_person_of_the_run_only_for_user_starts() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_workflow_person(&state)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_workflow_steps_keep_the_person_of_the_run_only_for_user_starts() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_workflow_person(&state)).await;
}

#[tokio::test]
async fn another_person_can_end_the_session_without_giving_it_an_instruction() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let run = created(
        &app,
        "/api/workflow-runs",
        workflow(&app, &agent).await,
        ALICE,
    )
    .await;
    let session = id(&run["primary_session_id"]);
    let path = format!("/api/sessions/{session}/events");
    created(
        &app,
        &path,
        json!({"events":[{"type":"user.interrupt","payload":{}}]}),
        BOB,
    )
    .await;
    assert_eq!(session_person(&state, session).await, "alice");
}

const MACHINE: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "runner"),
    ("x-mdn-agents-roles", "worker"),
];

async fn check_signing(state: &AppState, session: Uuid, delegated: bool) {
    // Ask the real MCP resolver at call time, independently of the storage checks.
    let v: Value = serde_json::from_str(include_str!(
        "../../../../contracts/on-behalf-of/mdn-on-behalf-of-v1.json"
    ))
    .unwrap();
    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config_with_lookup(
        &json!({
            "endpoint":"http://127.0.0.1/mcp","auth_secret_ref":"vault:test#bearer",
            "on_behalf_of":{"key_id":v["keyId"],"signing_key_ref":"vault:test#signing"}
        }),
        &|key| (key == "MDN_AGENTS_MCP_ALLOWED_HOSTS").then(|| "127.0.0.1".to_owned()),
    )
    .unwrap();
    let secrets = crate::ResolvedMcpRuntimeSecrets {
        resolved_count: 2,
        bearer_token: Some(crate::secrets::SecretValue::from_plaintext(
            v["token"].as_str().unwrap(),
        )),
        signing_key: Some(crate::secrets::SecretValue::from_plaintext(
            v["privateKeyPem"].as_str().unwrap(),
        )),
    };
    let result =
        crate::mcp_identity::McpIdentity::for_session(state, session, None, &cfg, &secrets).await;
    if delegated {
        assert_eq!(result.unwrap().subject(), Some("alice"));
    } else {
        let error = result.err().expect("no delegation after another writer");
        assert_eq!(
            error.error_code.as_deref(),
            Some("on_behalf_of_person_required")
        );
        assert!(
            error.message.contains("lost its person"),
            "{}",
            error.message
        );
    }
}

async fn check_loss(state: &AppState, root: Uuid, instructed: Uuid, route: &str) {
    let events = state.list_events(root).await.unwrap();
    let lost: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "session.acts_for_cleared")
        .collect();
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].payload["instructed_session_id"], json!(instructed));
    assert_eq!(lost[0].payload["route"], route);
    let logs = state.list_audit_logs(Some(root)).await.unwrap();
    let audits: Vec<_> = logs
        .iter()
        .filter(|a| a.action == "session.acts_for_cleared")
        .collect();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].details, lost[0].payload);
    if root != instructed {
        assert!(
            !state
                .list_events(instructed)
                .await
                .unwrap()
                .iter()
                .any(|e| e.event_type == "session.acts_for_cleared")
        );
    }
}

async fn check_step_instructions(state: AppState, output: bool) {
    let app = build_router(state.clone());
    let source = create_agent(&app, json!({})).await;
    let target = create_agent(&app, json!({})).await;
    let version = state
        .current_agent_version(id(&target["id"]))
        .await
        .unwrap();
    let definition = created(&app, "/api/workflow-definitions", json!({
        "name":"Two reviews","entrypoint":"review","release_state":"released",
        "default_agent_id":source["id"],
        "step_graph":{"steps":[
            {"key":"first","type":"agent","start":true,"agent_id":target["id"],"agent_version_id":version.id},
            {"key":"next","type":"agent","depends_on":["first"],"agent_id":target["id"],"agent_version_id":version.id}
        ]}
    }), ADMIN).await;
    let mixed = &[
        ("x-mdn-agents-subject", "bob"),
        ("x-mdn-agents-roles", "worker,operator"),
    ];
    for actor in [BOB, MACHINE, ALICE, mixed] {
        let run = created(
            &app,
            "/api/workflow-runs",
            json!({"workflow_definition_id":definition["id"]}),
            ALICE,
        )
        .await;
        let root = id(&run["primary_session_id"]);
        let run_id = id(&run["id"]);
        let first = state
            .list_workflow_step_runs(run_id)
            .await
            .unwrap()
            .remove(0);
        let child = first.session_id.unwrap();
        assert_ne!(root, child);
        assert_eq!(session_person(&state, child).await, "alice");
        check_signing(&state, child, true).await;
        let path = format!("/api/workflow-step-runs/{}", first.id);
        let mut patch = json!({"status":"completed"});
        if output {
            patch["output_payload"] = json!({"result":{"text":"A decision"}});
        } else if actor == MACHINE {
            // A worker may run the session but cannot post a user message.
            assert_eq!(
                send(
                    &app,
                    "POST",
                    &format!("/api/sessions/{child}/messages"),
                    json!({"message":"New instruction"}),
                    actor
                )
                .await
                .0,
                StatusCode::FORBIDDEN
            );
            created(
                &app,
                &format!("/api/sessions/{child}/run"),
                json!({}),
                actor,
            )
            .await;
        } else {
            created(
                &app,
                &format!("/api/sessions/{child}/messages"),
                json!({"message":"New instruction"}),
                actor,
            )
            .await;
        }
        // Bob's status-only update must preserve an otherwise intact unit.
        let (status, result) = send(
            &app,
            "PATCH",
            &path,
            patch,
            if output { actor } else { BOB },
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        let steps = state.list_workflow_step_runs(run_id).await.unwrap();
        let next = steps
            .iter()
            .find(|s| s.step_key == "next")
            .unwrap()
            .session_id
            .unwrap();
        assert_ne!(next, root);
        assert_ne!(next, child);
        let keep = actor == ALICE || actor == MACHINE;
        let expected = if keep { json!("alice") } else { Value::Null };
        for session in [root, child, next] {
            assert_eq!(
                session_person(&state, session).await,
                expected,
                "actor {actor:?} session {session}"
            );
        }
        for session in [child, next] {
            let stored = serde_json::to_value(state.get_session(session).await.unwrap()).unwrap();
            assert_eq!(stored["acts_for"], Value::Null);
            assert_eq!(stored["acts_for_session_id"], json!(root));
        }
        check_signing(&state, child, keep).await;
        check_signing(&state, next, keep).await;
        if !keep {
            check_loss(
                &state,
                root,
                child,
                if output {
                    "/api/workflow-step-runs/{id}"
                } else {
                    "/api/sessions/{id}/messages"
                },
            )
            .await;
        }
    }
}

pub(super) fn delegation(role: &str, target: &Value) -> Value {
    json!({"agent_role":role,"runtime_config":{"handoffs":{"allowed_targets":[{
        "target_agent_id":target["id"],"intents":["review"],"schema_versions":["handoff.v1"],
        "risk_levels":["low"],"approval_required":false
    }]}}})
}

pub(super) async fn accepted_handoff(
    app: &Router,
    source: Uuid,
    target: &Value,
    plan: Uuid,
) -> Uuid {
    let handoff = created(
        app,
        &format!("/api/sessions/{source}/agent-handoffs"),
        json!({
            "target_agent_id":target["id"],"manager_plan_id":plan,"intent":"review",
            "payload":{},"schema_version":"handoff.v1","risk_level":"low"
        }),
        ALICE,
    )
    .await;
    let handoff = id(&handoff["id"]);
    let base = format!("/api/agent-handoffs/{handoff}");
    created(
        app,
        &format!("{base}/accept"),
        json!({"reason":"ready"}),
        ADMIN,
    )
    .await;
    handoff
}

pub(super) async fn assign(
    app: &Router,
    source: Uuid,
    target: &Value,
    plan: Uuid,
    reuse: Option<Uuid>,
) -> (Uuid, Uuid) {
    let handoff = accepted_handoff(app, source, target, plan).await;
    let base = format!("/api/agent-handoffs/{handoff}");
    let body = if let Some(session) = reuse {
        json!({"specialist_session_id":session})
    } else {
        json!({"message":"Review a quote"})
    };
    let assignment = created(app, &format!("{base}/assignment"), body, ALICE).await;
    (handoff, id(&assignment["specialist_session_id"]))
}

enum HandoffCase {
    Message,
    Complete,
    Nested,
    Reuse,
    ReuseByStarter,
}

// Existing units from before direct runs can still be reused. A shared
// specialist may have a different person from the assigning operator.
pub(super) async fn legacy_session(state: &AppState, agent: &Value, person: &str) -> Uuid {
    let mut origin = crate::types::session::SessionOrigin::api();
    origin.acts_for = Some(person.into());
    let session = state
        .create_session_with_scope(
            CreateSession {
                agent_id: id(&agent["id"]),
                environment_id: None,
                title: "Existing specialist".into(),
                message: None,
            },
            None,
            None,
            None,
            origin,
        )
        .await
        .unwrap();
    assert!(
        workflow_run_for_session(state, session.id)
            .await
            .unwrap()
            .is_none()
    );
    session.id
}

pub(super) async fn review_plan(app: &Router, root: Uuid, middle: &Value) -> Uuid {
    let plan=created(app,&format!("/api/sessions/{root}/manager-plans"),json!({
        "specialist_agent_id":middle["id"],"task_intake":{"goal":"Review"},
        "decomposition":{"steps":["review"]},"specialist_selection":{"selected_agent_id":middle["id"]},
        "risk_classification":"low"
    }),ALICE).await;
    let plan = id(&plan["id"]);
    created(
        app,
        &format!("/api/manager-plans/{plan}/review"),
        json!({"status":"approved","review":{"status":"approved"}}),
        ADMIN,
    )
    .await;
    plan
}

async fn check_handoff_unit(state: AppState, case: HandoffCase) {
    let app = build_router(state.clone());
    let last = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let middle = create_agent(&app, delegation("specialist", &last)).await;
    let manager = create_agent(&app, delegation("manager", &middle)).await;
    let root = if matches!(case, HandoffCase::Reuse | HandoffCase::ReuseByStarter) {
        legacy_session(&state, &manager, "alice").await
    } else {
        let source = created(
            &app,
            "/api/sessions",
            json!({"agent_id":manager["id"],"title":"Review"}),
            ALICE,
        )
        .await;
        id(&source["id"])
    };
    let plan = review_plan(&app, root, &middle).await;
    let reuse = match case {
        HandoffCase::Reuse => Some(legacy_session(&state, &middle, "bob").await),
        HandoffCase::ReuseByStarter => Some(legacy_session(&state, &middle, "alice").await),
        _ => None,
    };
    let (handoff, child) = assign(&app, root, &middle, plan, reuse).await;
    if let Some(other) = reuse {
        assert_eq!(other, child);
        for session in [root, other] {
            assert_eq!(session_person(&state, session).await, Value::Null);
            check_loss(
                &state,
                session,
                session,
                "/api/agent-handoffs/{id}/assignment",
            )
            .await;
        }
        return;
    }
    assert_eq!(session_person(&state, root).await, "alice");
    assert_eq!(session_person(&state, child).await, "alice");
    // Connecting two sessions of this unit keeps its one person.
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-mdn-agents-subject", "alice".parse().unwrap());
    crate::session_person::before_reuse(&state, root, child, &headers)
        .await
        .unwrap();
    assert_eq!(session_person(&state, child).await, "alice");
    let bob_admin = &[
        ("x-mdn-agents-subject", "bob"),
        ("x-mdn-agents-roles", "admin"),
    ];
    let (instructed, route) = match case {
        HandoffCase::Complete => {
            created(
                &app,
                &format!("/api/agent-handoffs/{handoff}/complete"),
                json!({"result":{"answer":"Ready"}}),
                bob_admin,
            )
            .await;
            (root, "/api/agent-handoffs/{id}/complete")
        }
        HandoffCase::Message | HandoffCase::Nested => {
            let recipient = if matches!(case, HandoffCase::Nested) {
                // Only a manager may create a plan through HTTP. Seed the approved
                // second plan and exercise both assignments through the real route.
                let mut second = state.get_manager_agent_plan(plan).await.unwrap();
                second.id = Uuid::new_v4();
                second.session_id = child;
                second.manager_agent_id = id(&middle["id"]);
                second.specialist_agent_id = Some(id(&last["id"]));
                second.audit_trace_id = None;
                let second = state.create_manager_agent_plan(second).await.unwrap();
                let (_, grandchild) = assign(&app, child, &last, second.id, None).await;
                let row =
                    serde_json::to_value(state.get_session(grandchild).await.unwrap()).unwrap();
                assert_eq!(row["acts_for_session_id"], json!(root));
                assert_eq!(row["acts_for"], Value::Null);
                assert_eq!(session_person(&state, grandchild).await, "alice");
                grandchild
            } else {
                child
            };
            created(
                &app,
                &format!("/api/sessions/{recipient}/messages"),
                json!({"message":"Check again"}),
                bob_admin,
            )
            .await;
            (recipient, "/api/sessions/{id}/messages")
        }
        HandoffCase::Reuse | HandoffCase::ReuseByStarter => unreachable!(),
    };
    for session in [root, child, instructed] {
        assert_eq!(session_person(&state, session).await, Value::Null);
    }
    check_loss(&state, root, instructed, route).await;
    let run = workflow_run_for_session(&state, root)
        .await
        .unwrap()
        .unwrap();
    let expected = match case {
        HandoffCase::Complete => "completed",
        HandoffCase::Message => {
            set_managed_session_status(&state, child, SessionStatus::Failed, "specialist failed")
                .await
                .unwrap();
            "failed"
        }
        HandoffCase::Nested => {
            set_managed_session_status(&state, root, SessionStatus::Terminated, "manager stopped")
                .await
                .unwrap();
            for grant in state
                .list_task_grants_for_workflow_run(run.id)
                .await
                .unwrap()
            {
                assert_eq!(grant.status, "cancelled");
            }
            "cancelled"
        }
        _ => unreachable!(),
    };
    let steps = state.list_workflow_step_runs(run.id).await.unwrap();
    assert_eq!(
        steps.len(),
        if matches!(case, HandoffCase::Nested) {
            2
        } else {
            1
        }
    );
    for step in steps {
        assert_eq!(step.status, expected);
        assert!(step.completed_at.is_some());
    }
}

#[tokio::test]
async fn a_step_instruction_clears_the_whole_run() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_step_instructions(state, false)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_a_step_instruction_clears_the_whole_run() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_step_instructions(state, false)).await;
}

#[tokio::test]
async fn a_step_output_checks_the_writer_for_all_sessions() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_step_instructions(state, true)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_a_step_output_checks_the_writer_for_all_sessions() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_step_instructions(state, true)).await;
}

#[tokio::test]
async fn a_specialist_instruction_clears_the_source() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_handoff_unit(state, HandoffCase::Message)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_a_specialist_instruction_clears_the_source() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_handoff_unit(state, HandoffCase::Message)).await;
}

#[tokio::test]
async fn a_handoff_result_checks_the_writer() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_handoff_unit(state, HandoffCase::Complete)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_a_handoff_result_checks_the_writer() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_handoff_unit(state, HandoffCase::Complete)).await;
}

#[tokio::test]
async fn nested_handoffs_point_to_the_original_root() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_handoff_unit(state, HandoffCase::Nested)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_nested_handoffs_point_to_the_original_root() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_handoff_unit(state, HandoffCase::Nested)).await;
}

#[tokio::test]
async fn reusing_another_persons_specialist_clears_both_units() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_handoff_unit(state, HandoffCase::Reuse)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_reusing_another_persons_specialist_clears_both_units() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_handoff_unit(state, HandoffCase::Reuse)).await;
}

#[tokio::test]
async fn reusing_the_starters_other_session_clears_both_units_at_assignment() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_handoff_unit(state, HandoffCase::ReuseByStarter)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_reusing_the_starters_other_session_clears_both_units_at_assignment() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_handoff_unit(state, HandoffCase::ReuseByStarter)).await;
}

async fn check_assignment_ownership(state: &AppState, defined: bool) {
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = if defined {
        let run = created(
            &app,
            "/api/workflow-runs",
            workflow(&app, &manager).await,
            ALICE,
        )
        .await;
        id(&run["primary_session_id"])
    } else {
        let source = created(
            &app,
            "/api/sessions",
            json!({"agent_id": manager["id"]}),
            ALICE,
        )
        .await;
        id(&source["id"])
    };
    let plan = review_plan(&app, root, &target).await;
    let handoff = accepted_handoff(&app, root, &target, plan).await;
    let path = format!("/api/agent-handoffs/{handoff}/assignment");
    let direct = created(
        &app,
        "/api/sessions",
        json!({"agent_id":target["id"]}),
        ALICE,
    )
    .await;
    let other = created(
        &app,
        "/api/workflow-runs",
        workflow(&app, &target).await,
        BOB,
    )
    .await;
    let run = workflow_run_for_session(state, root)
        .await
        .unwrap()
        .unwrap();
    for candidate in [
        legacy_session(state, &target, "bob").await,
        id(&direct["id"]),
        id(&other["primary_session_id"]),
    ] {
        let person = session_person(state, candidate).await;
        let before = state.list_events(root).await.unwrap().len();
        let existing = state.list_events(candidate).await.unwrap().len();
        let (status, error) = send(
            &app,
            "POST",
            &path,
            json!({"specialist_session_id":candidate}),
            ALICE,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
        assert_eq!(error["code"], "specialist_session_in_other_run");
        assert!(
            state
                .get_agent_handoff_assignment_for_handoff(handoff)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(state.list_events(root).await.unwrap().len(), before);
        assert_eq!(state.list_events(candidate).await.unwrap().len(), existing);
        assert_eq!(session_person(state, root).await, "alice");
        assert_eq!(session_person(state, candidate).await, person);
    }

    let same = legacy_session(state, &target, "alice").await;
    let mut step =
        workflow_store_postgres_tests::postgres_workflow_step(run.id, "existing", Utc::now());
    step.session_id = Some(same);
    state.create_workflow_step_run(step).await.unwrap();
    let assigned = created(&app, &path, json!({"specialist_session_id":same}), ALICE).await;
    assert_eq!(assigned["specialist_session_id"], json!(same));
    assert_eq!(
        workflow_run_for_session(state, same)
            .await
            .unwrap()
            .unwrap()
            .id,
        run.id
    );
}

async fn check_native_specialist(state: &AppState) {
    let app = build_router(state.clone());
    let specialist = create_agent(&app, json!({
        "agent_role":"specialist","tools":["file.read"],"semantic_scopes":{"domain_scope":"finance"}
    })).await;
    let mut spec = delegation("manager", &specialist);
    spec["tools"] = json!(["approval.request"]);
    spec["semantic_scopes"] = json!({"domain_scope":"legal"});
    let manager = create_agent(&app, spec).await;
    let source = created(
        &app,
        "/api/sessions",
        json!({"agent_id":manager["id"]}),
        ALICE,
    )
    .await;
    let root = id(&source["id"]);
    let plan = review_plan(&app, root, &specialist).await;
    let (handoff, child) = assign(&app, root, &specialist, plan, None).await;
    let (run, parent) = active_task_grant_for_session(state, root)
        .await
        .unwrap()
        .unwrap();
    let (owner, grant) = active_task_grant_for_session(state, child)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.id, run.id);
    assert_eq!(grant.parent_grant_id, Some(parent.id));
    assert_eq!(parent.memory_scope["writeback_allowed"], true);
    assert_eq!(grant.memory_scope["writeback_allowed"], false);
    let step = state
        .get_workflow_step_run(grant.workflow_step_run_id.unwrap())
        .await
        .unwrap();
    assert_eq!(step.handoff_id, Some(handoff));
    assert_eq!(step.session_id, Some(child));
    let assignment = state
        .get_agent_handoff_assignment_for_handoff(handoff)
        .await
        .unwrap()
        .unwrap();
    let jobs = state
        .list_session_loop_jobs_for_session(child)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    crate::session_handoff_runtime::start_assigned_handoff_work(state, &assignment, false)
        .await
        .unwrap();
    for (uri, body) in [
        (
            format!("/api/workflow-step-runs/{}/claim", step.id),
            json!({"agent_id":specialist["id"]}),
        ),
        (
            format!("/api/workflow-runs/{}/scheduled-steps/run-due", run.id),
            json!({}),
        ),
    ] {
        let (status, body) = send(&app, "POST", &uri, body, ALICE).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}");
    }
    let after = state
        .list_session_loop_jobs_for_session(child)
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(jobs[0].id, after[0].id);
    for uri in [
        "/api/task-board".into(),
        format!("/api/agents/{}/inbox", id(&specialist["id"])),
    ] {
        let (status, body) = send(&app, "GET", &uri, Value::Null, ADMIN).await;
        assert_eq!(status, StatusCode::OK, "{uri} {body}");
        assert!(!body.to_string().contains(&run.id.to_string()));
        assert!(!body.to_string().contains(&step.id.to_string()));
    }
    let context = build_harness_context(state, child, None, None)
        .await
        .unwrap();
    assert_eq!(context.task_grant_id, Some(grant.id));
    assert!(
        context
            .provider_tool_names
            .iter()
            .any(|name| name == "file.read")
    );
    assert!(
        !context
            .provider_tool_names
            .iter()
            .any(|name| name == "approval.request")
    );
    let packet = state
        .get_context_packet(context.context_packet_id.unwrap())
        .await
        .unwrap();
    assert_eq!(packet.semantic_scopes["domain_scope"], "finance");
    let result = created(
        &app,
        "/api/tools/file.read/execute",
        json!({"session_id":child, "args":{"path":"README.md"}}),
        ALICE,
    )
    .await;
    assert!(result.get("files").is_some(), "{result}");
    for id in [grant.id, parent.id] {
        assert_eq!(state.get_task_grant(id).await.unwrap().tool_calls_used, 1);
    }
    created(
        &app,
        &format!("/api/workflow-runs/{}/cancel", run.id),
        json!({}),
        ALICE,
    )
    .await;
    assert_eq!(
        state.get_workflow_step_run(step.id).await.unwrap().status,
        "cancelled"
    );
    assert_eq!(
        state.get_session(child).await.unwrap().status,
        SessionStatus::Terminated
    );
    for id in [grant.id, parent.id] {
        assert_eq!(state.get_task_grant(id).await.unwrap().status, "cancelled");
    }
}

#[tokio::test]
async fn direct_specialist_uses_one_native_job_and_its_own_version() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(check_native_specialist(&state)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_specialist_uses_one_native_job_and_its_own_version() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_native_specialist(&state)).await;
}

#[tokio::test]
async fn handoff_may_reuse_only_same_run_sessions() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    for defined in [false, true] {
        Box::pin(check_assignment_ownership(&state, defined)).await;
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_handoff_may_reuse_only_same_run_sessions() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    for defined in [false, true] {
        Box::pin(check_assignment_ownership(&state, defined)).await;
    }
}
