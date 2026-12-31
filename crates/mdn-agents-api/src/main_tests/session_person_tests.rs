use super::session_creator_tests::{ADMIN, ALICE, BOB, create_agent, created, send};
use super::*;

fn id(value: &Value) -> Uuid {
    Uuid::parse_str(value.as_str().unwrap()).unwrap()
}

async fn workflow(app: &Router, agent: &Value) -> Value {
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
    serde_json::to_value(state.get_session(session_id).await.unwrap()).unwrap()["acts_for"].clone()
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
            assert_eq!(run["started_by"], "alice");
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
        assert_eq!(
            serde_json::to_value(&stored).unwrap()["started_by"],
            expected
        );
        let steps = state.list_workflow_step_runs(run).await.unwrap();
        let child = steps
            .iter()
            .find(|s| s.step_key == "review")
            .unwrap()
            .session_id
            .unwrap();
        assert_ne!(primary, child);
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
