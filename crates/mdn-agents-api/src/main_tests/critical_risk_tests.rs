use super::*;

const ADMIN: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "admin-1"),
    ("x-mdn-agents-roles", "admin"),
];
const OPERATOR: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "operator-1"),
    ("x-mdn-agents-roles", "operator"),
];

/// `critical` needs every control that `high` needs.
const LEVELS: [&str; 2] = ["high", "critical"];

async fn send(
    app: &Router,
    path: &str,
    body: Value,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    request_value(
        app.clone(),
        json_request_with_headers("POST", path, body, headers),
    )
    .await
}

async fn create_agent(app: &Router, name: &str, tools: Value, tool_policy: Value) -> Agent {
    let body = json!({
        "name": name,
        "provider": "mock",
        "model": "mock-1",
        "tools": tools,
        "tool_policy": tool_policy
    });
    request_json(
        app.clone(),
        json_request_with_headers("POST", "/api/agents", body, ADMIN),
    )
    .await
}

/// Starts a released workflow. The answer is the run or the error.
async fn start_workflow(app: &Router, definition: Value) -> (StatusCode, Value) {
    let (status, definition) = send(app, "/api/workflow-definitions", definition, ADMIN).await;
    assert_eq!(status, StatusCode::OK, "{definition}");
    let body = json!({"workflow_definition_id": definition["id"]});
    send(app, "/api/workflow-runs", body, OPERATOR).await
}

#[tokio::test]
async fn a_critical_approval_needs_an_admin_or_a_named_approver() {
    let app = test_app().await;
    let agent = create_agent(
        &app,
        "Approval desk",
        json!(["approval.request"]),
        json!({}),
    )
    .await;
    let body = json!({"agent_id": agent.id, "title": "critical approvals"});
    let (_, session) = send(&app, "/api/sessions", body, OPERATOR).await;

    for level in LEVELS {
        let request = async |args: Value| {
            let mut args = args;
            args["risk_level"] = json!(level);
            let body = json!({"session_id": session["id"], "args": args});
            let path = "/api/tools/approval.request/execute";
            let (status, result) = send(&app, path, body, OPERATOR).await;
            assert_eq!(status, StatusCode::OK, "{level}: {result}");
            result["approval_id"]
                .as_str()
                .expect("approval id")
                .to_string()
        };
        let approve = async |approval_id: &str, subject: &str, role: &str| {
            let path = format!("/api/approvals/{approval_id}/approve");
            let headers = [
                ("x-mdn-agents-subject", subject),
                ("x-mdn-agents-roles", role),
            ];
            send(&app, &path, json!({}), &headers).await
        };

        let unnamed = request(json!({"action": "manual.payment"})).await;
        let (status, error) = approve(&unnamed, "approver-1", "approver").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{level}: {error}");
        let (status, approval) = approve(&unnamed, "admin-1", "admin").await;
        assert_eq!(status, StatusCode::OK, "{level}: {approval}");

        let named = json!({"action": "manual.payment", "approver_subject": "approver-1"});
        let named = request(named).await;
        let (status, error) = approve(&named, "approver-2", "approver").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{level}: {error}");
        let (status, approval) = approve(&named, "approver-1", "approver").await;
        assert_eq!(status, StatusCode::OK, "{level}: {approval}");
    }
}

#[tokio::test]
async fn a_critical_tool_call_passes_the_semantic_context_gate() {
    let app = test_app().await;
    for level in LEVELS {
        let rules = json!({"approval_required": [{"tool": "shell.exec", "risk": level}]});
        let agent = create_agent(&app, "Shell desk", json!(["shell.exec"]), rules).await;
        let (status, run) = start_workflow(
            &app,
            json!({
                "name": format!("Shell work with {level} risk"),
                "entrypoint": format!("shell-work-{level}"),
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {"read": [], "write": ["shell.exec"], "external_write": []}
                    }
                },
                "release_state": "released"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{level}: {run}");

        // The root grant has no context packet.
        let body = json!({
            "session_id": run["primary_session_id"],
            "task_grant_id": run["root_task_grant_id"],
            "args": {"command": "pwd"}
        });
        let (status, error) = send(&app, "/api/tools/shell.exec/execute", body, OPERATOR).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{level}: {error}");
        assert!(
            error["error"]
                .as_str()
                .unwrap_or_default()
                .contains("semantic context gate"),
            "{level}: {error}"
        );
    }
}

#[tokio::test]
async fn a_critical_step_for_another_agent_must_need_approval() {
    let app = test_app().await;
    let primary = create_agent(&app, "Primary desk", json!(["file.read"]), json!({})).await;
    let specialist = create_agent(&app, "Specialist desk", json!(["file.read"]), json!({})).await;
    let versions: Vec<AgentVersion> = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/agents/{}/versions", specialist.id),
            Value::Null,
            ADMIN,
        ),
    )
    .await;
    for level in LEVELS {
        for approval_required in [false, true] {
            let (status, run) = start_workflow(
                &app,
                json!({
                    "name": format!("Specialist work with {level} risk"),
                    "entrypoint": format!("specialist-work-{level}-{approval_required}"),
                    "default_agent_id": primary.id,
                    "step_graph": {"steps": [{
                        "key": "specialist",
                        "type": "agent",
                        "agent_id": specialist.id,
                        "agent_version_id": versions[0].id,
                        "start": true,
                        "risk_level": level,
                        "approval_required": approval_required
                    }]},
                    "release_state": "released"
                }),
            )
            .await;
            if approval_required {
                assert_eq!(status, StatusCode::OK, "{level}: {run}");
                assert_eq!(run["status"], "requires_action", "{level}");
            } else {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{level}: {run}");
            }
        }
    }
}
