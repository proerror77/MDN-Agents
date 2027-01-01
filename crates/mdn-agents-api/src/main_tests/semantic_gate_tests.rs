use super::session_creator_tests::{ADMIN, ALICE, create_agent, created, send};
use super::session_person_tests::{id, legacy_session};
use super::*;

const SHELL: &str = "/api/tools/shell.exec/execute";

async fn postgres() -> AppState {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    workflow_start_tests::in_another_tenant(state).await
}

async fn session(app: &Router, overrides: Value) -> Uuid {
    let agent = create_agent(app, overrides).await;
    let body = json!({"agent_id":agent["id"]});
    id(&created(app, "/api/sessions", body, ALICE).await["id"])
}

async fn object(app: &Router, scopes: Value) -> Uuid {
    let body = json!({
        "object_type":"runbook", "object_key":Uuid::new_v4(), "source_uri":"repo://runbook",
        "title":"Runbook", "summary":"Current instructions", "semantic_scopes":scopes,
        "freshness":"current", "trust_level":"human_verified"
    });
    id(&created(app, "/api/semantic-objects", body, ADMIN).await["id"])
}

async fn pending(app: &Router, session_id: Uuid, args: &Value) -> Uuid {
    let body = json!({"session_id":session_id, "args":args});
    let result = created(app, SHELL, body, ALICE).await;
    assert_eq!(result["status"], "approval_required");
    id(&result["approval_id"])
}

async fn check_objects(state: AppState, modify: bool) {
    let app = build_router(state.clone());
    let visible = object(&app, json!({"project_scope":"release"})).await;
    let hidden = object(&app, json!({"project_scope":"other"})).await;
    // This object matches the agent's labels but belongs to another session.
    let private = json!({"project_scope":"release", "session_id":Uuid::new_v4()});
    let other_session = object(&app, private.clone()).await;
    let agent = json!({"tools":["shell.exec"], "semantic_scopes":private});

    let legacy = legacy_session(&state, &create_agent(&app, agent.clone()).await, "alice").await;
    for (session_id, bound) in [
        (session(&app, agent.clone()).await, true),
        (session(&app, agent).await, false),
        (legacy, false),
    ] {
        let reason = if bound {
            build_provider_context_packet(&state, session_id, false)
                .await
                .unwrap();
            "outside_context_packet"
        } else {
            "outside_agent_scope"
        };
        let plain = json!({"command":"pwd"});
        let named = json!({"command":"pwd", "semantic_object_id":visible});
        let approval_id = pending(&app, session_id, &plain).await;
        let approval = state.get_approval(approval_id).await.unwrap();
        let call_id = approval.tool_call_id.unwrap();
        let path = format!("/api/approvals/{approval_id}/modify");
        let original = state.get_tool_call(call_id).await.unwrap();
        let gate = &original.policy_decision["semantic_context_gate"];
        assert_eq!(gate["status"], "passed");
        assert_eq!(gate["evaluated_object_count"], 1, "{gate}");
        assert_eq!(gate["context_packet_id"].is_string(), bound);

        for outside in [hidden, other_session, Uuid::new_v4()] {
            let args = json!({"command":"pwd", "semantic_refs":[visible, outside, outside]});
            let before = state.list_audit_logs(Some(session_id)).await.unwrap().len();
            let (status, error) = if modify {
                send(&app, "POST", &path, json!({"args":args}), ADMIN).await
            } else {
                let body = json!({"session_id":session_id, "args":args});
                send(&app, "POST", SHELL, body, ALICE).await
            };
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "bound={bound} modify={modify} {error}"
            );
            let logs = state.list_audit_logs(Some(session_id)).await.unwrap();
            let log = logs
                .iter()
                .find(|log| {
                    log.action == "semantic_context.gate_failed"
                        && log.details["semantic_context_gate"]["blockers"][0]["id"]
                            == json!(outside)
                })
                .expect("gate failure on the named object");
            let gate = &log.details["semantic_context_gate"];
            assert_eq!(gate["referenced_object_count"], 2);
            assert_eq!(gate["evaluated_object_count"], 1);
            assert_eq!(
                gate["blockers"],
                json!([{"id":outside, "reasons":[reason]}])
            );
            assert_eq!(error["error"], semantic_context_gate_block_reason(gate));
            if modify {
                assert_eq!(logs.len(), before + 1);
                assert_eq!(log.resource_id, Some(call_id));
                assert_eq!(
                    json!(state.get_approval(approval_id).await.unwrap()),
                    json!(approval)
                );
                assert_eq!(
                    json!(state.get_tool_call(call_id).await.unwrap()),
                    json!(original)
                );
                assert_eq!(
                    state
                        .get_session(session_id)
                        .await
                        .unwrap()
                        .acts_for
                        .as_deref(),
                    Some("alice")
                );
            }
        }
        if modify {
            for args in [named, plain] {
                let updated = created(&app, &path, json!({"args":args}), ADMIN).await;
                assert_eq!(updated["status"], "pending");
                assert_eq!(state.get_tool_call(call_id).await.unwrap().args, args);
            }
        } else {
            pending(&app, session_id, &named).await;
        }
    }
}

#[tokio::test]
async fn initial_calls_check_named_objects() {
    Box::pin(check_objects(
        test_state_with_worker(Arc::new(InlineExecutionWorker)),
        false,
    ))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_initial_calls_check_named_objects() {
    Box::pin(check_objects(postgres().await, false)).await;
}

#[tokio::test]
async fn changed_arguments_check_named_objects() {
    Box::pin(check_objects(
        test_state_with_worker(Arc::new(InlineExecutionWorker)),
        true,
    ))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_changed_arguments_check_named_objects() {
    Box::pin(check_objects(postgres().await, true)).await;
}

async fn check_stale(state: AppState) {
    let app = build_router(state.clone());
    let scopes = json!({"project_scope":"release"});
    let visible = object(&app, scopes.clone()).await;
    let other = object(&app, scopes.clone()).await;
    let session_id = session(
        &app,
        json!({"tools":["shell.exec"], "semantic_scopes":scopes}),
    )
    .await;
    let original = json!({"command":"pwd", "object_id":visible});
    let approval_id = pending(&app, session_id, &original).await;
    let path = format!("/api/semantic-objects/{visible}");
    let (status, result) = send(&app, "PATCH", &path, json!({"freshness":"stale"}), ADMIN).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    let path = format!("/api/approvals/{approval_id}");
    // The live gate still considers stale objects even if the new arguments omit them.
    for object_id in [visible, other] {
        let body = json!({"args":{"command":"pwd", "object_id":object_id, "changed":true}});
        let (status, error) = send(&app, "POST", &format!("{path}/modify"), body, ADMIN).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("freshness_not_current")
        );
    }
    let approval = state.get_approval(approval_id).await.unwrap();
    assert_eq!(
        state
            .get_tool_call(approval.tool_call_id.unwrap())
            .await
            .unwrap()
            .args,
        original
    );
    let rejected = created(&app, &format!("{path}/reject"), json!({}), ADMIN).await;
    assert_eq!(rejected["status"], "rejected");
}

#[tokio::test]
async fn modification_rechecks_freshness() {
    Box::pin(check_stale(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_modification_rechecks_freshness() {
    Box::pin(check_stale(postgres().await)).await;
}

async fn check_decision_race(mut state: AppState) {
    state.execution_worker = Arc::new(QueueBackedExecutionWorker);
    let app = build_router(state.clone());
    let scopes = json!({"project_scope":"release"});
    let visible = object(&app, scopes.clone()).await;
    let approver = &[
        ("x-mdn-agents-subject", "second-admin"),
        ("x-mdn-agents-roles", "admin"),
    ];
    for allowed in [true, false] {
        let session_id = session(
            &app,
            json!({"tools":["shell.exec"],"semantic_scopes":scopes}),
        )
        .await;
        let original = json!({"command":"pwd"});
        let approval_id = pending(&app, session_id, &original).await;
        let modify = format!("/api/approvals/{approval_id}/modify");
        let approve = format!("/api/approvals/{approval_id}/approve");
        let object_id = if allowed { visible } else { Uuid::new_v4() };
        let changed = json!({"command":"pwd", "object_id":object_id});
        let ((status, body), approved) = tokio::join!(
            send(&app, "POST", &modify, json!({"args":changed}), ADMIN),
            created(&app, &approve, json!({}), approver)
        );
        assert_eq!(approved["status"], "approved");
        let expected = match status {
            StatusCode::OK if allowed => {
                assert_eq!(approved["decision_payload"]["modified_args"], changed);
                changed
            }
            StatusCode::BAD_REQUEST => original,
            StatusCode::FORBIDDEN if !allowed => original,
            _ => panic!("unexpected modify response: {status} {body}"),
        };
        // Even a request that passed its preflight before the decision loses the store race.
        let error = state
            .modify_approval(approval_id, json!({}), None)
            .await
            .unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        let call = state
            .get_tool_call(id(&approved["tool_call_id"]))
            .await
            .unwrap();
        assert_eq!(call.args, expected);
    }
}

#[tokio::test]
async fn approval_freezes_arguments_during_modification() {
    Box::pin(check_decision_race(test_state_with_worker(Arc::new(
        QueueBackedExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_approval_freezes_arguments_during_modification() {
    Box::pin(check_decision_race(postgres().await)).await;
}

#[tokio::test]
async fn changed_arguments_use_the_tool_risk_even_with_a_low_risk_approval() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mut policy = json!(PolicyConfig::default());
    policy["approval_required"] = json!([
        {"tool":"file.read", "risk":"low"}, {"tool":"query_ontology", "risk":"low"}
    ]);
    state
        .activate_runtime_policy(Uuid::new_v4(), serde_json::from_value(policy).unwrap(), 100)
        .await;
    let agent = json!({"tools":["file.read","mcp.call"]});
    for (tool, mut args, expected) in [
        ("file.read", json!({"path":"README.md"}), StatusCode::OK),
        (
            "mcp.call",
            json!({"server":"records", "tool":"query_ontology"}),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let session_id = session(&app, agent.clone()).await;
        let body = json!({"session_id":session_id, "args":args});
        let result = created(&app, &format!("/api/tools/{tool}/execute"), body, ALICE).await;
        let approval_id = id(&result["approval_id"]);
        assert_eq!(
            state.get_approval(approval_id).await.unwrap().risk_level,
            "low"
        );
        let path = format!("/api/approvals/{approval_id}/modify");
        args["object_id"] = json!(Uuid::new_v4());
        let (status, result) = send(&app, "POST", &path, json!({"args":args}), ADMIN).await;
        assert_eq!(status, expected, "{tool} {result}");
        if status == StatusCode::OK {
            assert_eq!(result["decision_payload"]["modified_args"], args);
        } else {
            assert!(
                result["error"]
                    .as_str()
                    .unwrap()
                    .contains("outside_agent_scope")
            );
        }
    }
}

async fn check_commit_write(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({"tools":["mcp.call"]})).await;
    // A commit grant can cover both a read and a write. Classify the proposed MCP tool.
    state.policy.write().await.baseline.oag_policy = crate::policy::OagPolicy {
        require_foundry_pinned_mcp: false,
        ..crate::policy::OagPolicy::strict()
    };
    let definition = created(
        &app,
        "/api/workflow-definitions",
        json!({
            "name":"Records", "entrypoint":"records", "default_agent_id":agent["id"],
            "release_state":"released", "handoff_rules":{"root_task_grant":{
                "tool_scope":{"read":[], "write":[], "external_write":["mcp.call"]},
                "connector_scope":{"mode":"commit_write", "allowed_connector_ids":["records"],
                    "allowed_tool_names":["query_ontology","apply_ontology_action"],
                    "side_effect_classes":[], "tenant_scope":{}}
            }}
        }),
        ADMIN,
    )
    .await;
    let run = created(
        &app,
        "/api/workflow-runs",
        json!({"workflow_definition_id":definition["id"]}),
        ALICE,
    )
    .await;
    let session_id = id(&run["primary_session_id"]);
    build_provider_context_packet(&state, session_id, false)
        .await
        .unwrap();
    let mut args = json!({"server":"records", "tool":"query_ontology", "args":{}});
    let body =
        json!({"session_id":session_id,"task_grant_id":run["root_task_grant_id"],"args":args});
    let result = created(&app, "/api/tools/mcp.call/execute", body, ALICE).await;
    let path = format!("/api/approvals/{}/modify", id(&result["approval_id"]));
    args["args"]["object_id"] = json!(Uuid::new_v4());
    let updated = created(&app, &path, json!({"args":args}), ADMIN).await;
    let call_id = id(&updated["tool_call_id"]);
    let call = state.get_tool_call(call_id).await.unwrap();
    assert_eq!(call.args, args);
    assert_eq!(
        call.normalized_args_hash,
        Some(normalized_json_sha256(&args))
    );
    args["tool"] = json!("apply_ontology_action");
    let (status, error) = send(&app, "POST", &path, json!({"args":args}), ADMIN).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("outside_context_packet")
    );
    assert_eq!(
        json!(state.get_tool_call(call_id).await.unwrap()),
        json!(call)
    );
    let logs = state.list_audit_logs(Some(session_id)).await.unwrap();
    let failure = logs
        .iter()
        .find(|log| log.action == "semantic_context.gate_failed")
        .unwrap();
    assert_eq!(
        failure.details["semantic_context_gate"]["risk_level"],
        "high"
    );
}

#[tokio::test]
async fn commit_write_skips_the_gate_except_for_strict_oag_writes() {
    Box::pin(check_commit_write(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_commit_write_skips_the_gate_except_for_strict_oag_writes() {
    Box::pin(check_commit_write(postgres().await)).await;
}
