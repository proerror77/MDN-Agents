use super::*;

struct BridgeFixture {
    state: AppState,
    app: Router,
    run_id: Uuid,
    step_id: Uuid,
    session_id: Uuid,
    task_grant_id: Uuid,
    context_packet_id: Uuid,
    attempt_id: Uuid,
    worker_id: String,
    raw_token: String,
}

async fn setup_active_bridge_fixture(
    agent_tools: Vec<&str>,
    grant_tool_scope: Value,
    event_ingestion_policy: &str,
) -> BridgeFixture {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Bridge Scoped Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": agent_tools,
                "system_prompt": "Bridge test agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bridge governance workflow",
                "entrypoint": format!("bridge-gov-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_mode": "normal",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "require_subagent_grant_attenuation": true
                },
                "event_ingestion_policy": event_ingestion_policy,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": grant_tool_scope,
                        "max_tool_calls": 10,
                        "max_turns": 8
                    }
                },
                "release_state": "released"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert!(
        definition["id"].is_string(),
        "expected workflow definition id, got: {definition}"
    );

    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"goal": "Execute bridge governance checks"}
            }),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("run uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");

    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");

    let worker_id = "bridge-test-worker".to_string();
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({
                "agent_id": agent.id,
                "worker_id": worker_id,
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    let task_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let attempt_id = Uuid::new_v4();

    // Claimed steps owned by a subject are normalized as "subject:<subject_id>" by claim handler.
    let actual_owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("claimed owner")
        .to_string();

    state
        .update_workflow_step_delegation_state(
            step_id,
            &actual_owner,
            Some(attempt_id),
            None,
            None,
            None,
        )
        .await
        .expect("bind active_attempt_id");
    state
        .update_workflow_run_delegation_state(run_id, Some("running".to_string()), None, None)
        .await
        .expect("mark delegation running");

    let (_token_record, raw_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: actual_owner.clone(),
            adapter_name: "claude_code".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 600,
        })
        .await
        .expect("create runtime bridge token");

    BridgeFixture {
        state,
        app,
        run_id,
        step_id,
        session_id,
        task_grant_id,
        context_packet_id,
        attempt_id,
        worker_id: actual_owner,
        raw_token,
    }
}

#[tokio::test]
async fn runtime_bridge_auth_isolation_and_authoritative_context_override() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _worker_tok = EnvVarGuard::set("MANDOFORGE_WORKER_TOKEN", "worker-secret-token");
    let _dev_tok = EnvVarGuard::set("MANDOFORGE_DEV_ADMIN_TOKEN", "admin-secret-token");

    let fixture = setup_active_bridge_fixture(
        vec!["file.read", "semantic_object.fetch"],
        json!({ "read": ["file.read", "semantic_object.fetch"], "write": [], "external_write": [] }),
        "normalized",
    )
    .await;

    // 1. Bridge token (mf_rtb_*) MUST be rejected on normal /api/* routes even under insecure dev auth.
    let auth_header = format!("Bearer {}", fixture.raw_token);
    let (status, body) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri("/api/sessions")
            .header("authorization", &auth_header)
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "expected 401, got: {body}"
    );

    // 2. Worker token, dev admin token, and operator role headers MUST be rejected on /api/runtime-bridge/*.
    for bad_auth in [
        Some("Bearer worker-secret-token"),
        Some("Bearer admin-secret-token"),
        None,
    ] {
        let mut req = Request::builder()
            .method("POST")
            .uri("/api/runtime-bridge/mcp")
            .header("content-type", "application/json")
            .header("x-mandoforge-roles", "admin");
        if let Some(val) = bad_auth {
            req = req.header("authorization", val);
        }
        let (status, body) = request_value(
            fixture.app.clone(),
            req.body(Body::from(
                json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
                    .to_string(),
            ))
            .expect("valid request"),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "non-bridge credential {bad_auth:?} must be rejected, got: {body}"
        );
    }

    // 3. Valid bridge token succeeds on initialize & forge_context_read while ignoring forged session/grant/packet IDs.
    let forged_session_id = Uuid::new_v4();
    let forged_grant_id = Uuid::new_v4();
    let workspace = fixture
        .state
        .workspace_root
        .join(fixture.session_id.to_string());
    fs::create_dir_all(&workspace).expect("create session workspace");
    fs::write(workspace.join("authoritative.txt"), "bound-session-content").expect("write file");

    let (status, resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "call-read-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_read",
                    "arguments": {
                        "path": "authoritative.txt",
                        "session_id": forged_session_id,
                        "task_grant_id": forged_grant_id,
                        "idempotency_key": "read-auth-1"
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected response: {resp}");
    assert_eq!(resp["result"]["isError"], json!(false));
    assert!(
        resp["result"]["structuredContent"]["result"]["files"]
            .as_array()
            .is_some_and(|files| !files.is_empty()),
        "expected file.read files summary, got: {resp}"
    );

    // Confirm tool call was recorded under authoritative session_id & task_grant_id, NOT forged IDs.
    let tool_calls = fixture
        .state
        .list_tool_calls(Some(fixture.session_id))
        .await
        .expect("list tool calls");
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_calls[0].session_id, fixture.session_id);
    assert_eq!(tool_calls[0].task_grant_id, Some(fixture.task_grant_id));
}

#[tokio::test]
async fn runtime_bridge_tools_list_intersects_agent_version_and_task_grant_and_excludes_nested_cli()
{
    let fixture = setup_active_bridge_fixture(
        vec![
            "file.read",
            "file.write",
            "semantic_object.fetch",
            "sql.query",
            "agent_cli.exec",
            "codex.exec",
        ],
        json!({
            "read": ["file.read", "semantic_object.fetch", "agent_cli.exec", "codex.exec"],
            "write": ["file.write"],
            "external_write": []
        }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    let (status, list_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected response: {list_resp}");
    let tool_names: Vec<String> = list_resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_string))
        .collect();

    assert!(tool_names.contains(&"forge_context_read".to_string()));
    assert!(tool_names.contains(&"forge_semantic_fetch".to_string()));
    assert!(tool_names.contains(&"forge_tool_file_read".to_string()));
    assert!(tool_names.contains(&"forge_tool_file_write".to_string()));
    assert!(tool_names.contains(&"forge_subtask_request_grant".to_string()));

    // sql.query is NOT in TaskGrant.tool_scope -> must be excluded.
    assert!(!tool_names.contains(&"forge_tool_sql_query".to_string()));
    // agent_cli.exec and codex.exec MUST NEVER be exposed via bridge.
    assert!(
        !tool_names
            .iter()
            .any(|name| name.contains("agent_cli") || name.contains("codex")),
        "nested harness tools must never appear in bridge tools/list: {tool_names:?}"
    );

    // Direct call to out-of-scope sql.query fails closed (403).
    let (status, _body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_sql_query",
                    "arguments": {"sql": "SELECT 1"}
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn runtime_bridge_idempotent_duplicate_call_and_waiting_approval_write_block() {
    let fixture = setup_active_bridge_fixture(
        vec!["file.read", "file.write", "artifact.create"],
        json!({
            "read": ["file.read"],
            "write": ["file.write", "artifact.create"],
            "external_write": []
        }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);
    let workspace = fixture
        .state
        .workspace_root
        .join(fixture.session_id.to_string());
    fs::create_dir_all(&workspace).expect("create workspace");
    fs::write(workspace.join("doc.txt"), "hello-idempotent").expect("write file");

    // 1. Duplicate read call with same idempotency_key creates only 1 tool_call and replays cached result.
    for attempt in 0..2 {
        let (status, resp) = request_value(
            fixture.app.clone(),
            json_request_with_headers(
                "POST",
                "/api/runtime-bridge/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": format!("read-{attempt}"),
                    "method": "tools/call",
                    "params": {
                        "name": "forge_tool_file_read",
                        "arguments": {"path": "doc.txt"},
                        "_meta": {"idempotency_key": "idem-read-1"}
                    }
                }),
                &[("authorization", &auth_header)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            resp["result"]["structuredContent"]["result"]["files"]
                .as_array()
                .is_some_and(|files| !files.is_empty()),
            "expected file.read files summary, got: {resp}"
        );
        if attempt == 1 {
            assert_eq!(
                resp["result"]["structuredContent"]["idempotent_replay"],
                json!(true)
            );
        }
    }
    assert_eq!(
        fixture
            .state
            .list_tool_calls(Some(fixture.session_id))
            .await
            .expect("list calls")
            .len(),
        1
    );

    // 2. Approval-gated write call (file.write) triggers waiting_approval + action_directive.
    let (status, write_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "write-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "arguments": {
                        "path": "quote.md",
                        "content": "Approved quote v1",
                        "idempotency_key": "idem-write-1"
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected response: {write_resp}");
    let sc = &write_resp["result"]["structuredContent"];
    assert_eq!(sc["status"], json!("approval_required"));
    assert_eq!(sc["action_directive"], json!("suspend_and_await_resume"));
    assert!(sc["approval_id"].is_string());
    assert!(sc["tool_call_id"].is_string());

    // 3. While step is waiting_approval, new write calls are blocked with 409 Conflict...
    let (status, conflict_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "write-2",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_artifact_create",
                    "arguments": {
                        "name": "blocked.txt",
                        "content": "should not write",
                        "idempotency_key": "idem-artifact-blocked"
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "expected 409 Conflict during waiting_approval, got: {conflict_body}"
    );
    assert!(
        conflict_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("step_waiting_approval")
    );

    // ...while read-only forge_context_read remains permitted.
    let (status, ctx_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "ctx-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_context_read",
                    "arguments": {}
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "expected read ok, got: {ctx_resp}");
    assert_eq!(
        ctx_resp["result"]["structuredContent"]["context_packet_id"],
        json!(fixture.context_packet_id)
    );
}

#[tokio::test]
async fn runtime_bridge_active_cancel_instantly_revokes_token_and_attempt_fencing_blocks_stale_token()
 {
    let fixture = setup_active_bridge_fixture(
        vec!["file.read"],
        json!({ "read": ["file.read"], "write": [], "external_write": [] }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    // 1. Attempt fencing: advancing active_attempt_id immediately fences the old attempt's token.
    let new_attempt_id = Uuid::new_v4();
    fixture
        .state
        .update_workflow_step_delegation_state(
            fixture.step_id,
            &fixture.worker_id,
            Some(new_attempt_id),
            None,
            None,
            None,
        )
        .await
        .expect("advance active_attempt_id");

    let (status, fenced_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({"jsonrpc": "2.0", "id": 10, "method": "ping", "params": {}}),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "stale attempt token must be fenced (403), got: {fenced_body}"
    );
    assert!(
        fenced_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("fenced")
    );

    // 2. Issue fresh token for new_attempt_id, then cancel workflow run -> immediate 401 revocation.
    let (_rec, active_token) = fixture
        .state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: fixture.run_id,
            workflow_step_run_id: fixture.step_id,
            session_id: fixture.session_id,
            task_grant_id: fixture.task_grant_id,
            context_packet_id: fixture.context_packet_id,
            parent_bridge_token_id: None,
            attempt_id: new_attempt_id,
            worker_id: fixture.worker_id.clone(),
            adapter_name: "claude_code".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 600,
        })
        .await
        .expect("create active token");
    let active_auth = format!("Bearer {active_token}");

    let (status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({"jsonrpc": "2.0", "id": 11, "method": "ping", "params": {}}),
            &[("authorization", &active_auth)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (cancel_status, cancel_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/cancel", fixture.run_id),
            json!({"reason": "immediate bridge revocation check"}),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        cancel_status,
        StatusCode::OK,
        "cancel failed: {cancel_body}"
    );

    let (post_cancel_status, post_cancel_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({"jsonrpc": "2.0", "id": 12, "method": "ping", "params": {}}),
            &[("authorization", &active_auth)],
        ),
    )
    .await;
    assert_eq!(
        post_cancel_status,
        StatusCode::UNAUTHORIZED,
        "cancelled run token must immediately return 401 revoked, got: {post_cancel_body}"
    );
    assert!(
        post_cancel_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("revoked")
    );
}

#[tokio::test]
async fn runtime_bridge_subgrant_attenuation_enforces_non_escalation_and_restricts_child_token() {
    let fixture = setup_active_bridge_fixture(
        vec!["file.read", "file.write", "semantic_object.fetch"],
        json!({
            "read": ["file.read", "semantic_object.fetch"],
            "write": ["file.write"],
            "external_write": []
        }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    // 1. Attempting to expand tool_scope (adding sql.query) or max_tool_calls (10 -> 50) fails closed.
    let (status, err_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/v1/subgrants",
            json!({
                "objective": "Escalated subtask",
                "max_tool_calls": 50,
                "tool_scope": {
                    "read": ["file.read", "sql.query"],
                    "write": [],
                    "external_write": []
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "escalating subgrant must fail closed, got: {err_body}"
    );
    assert!(
        err_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("cannot expand parent grant")
    );

    // 2. Narrowed child subgrant succeeds and produces a child mf_rtb_ token restricted to subset.
    let (status, issued) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/v1/subgrants",
            json!({
                "objective": "Read-only child subtask",
                "max_tool_calls": 2,
                "max_turns": 2,
                "tool_scope": {
                    "read": ["file.read"],
                    "write": [],
                    "external_write": []
                },
                "idempotency_key": "subgrant-readonly-1"
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "narrowed subgrant failed: {issued}");
    let child_token = issued["bridge_token"]["token"]
        .as_str()
        .expect("child raw token");
    assert!(child_token.starts_with("mf_rtb_"));
    assert_eq!(
        issued["task_grant"]["parent_grant_id"],
        json!(fixture.task_grant_id)
    );

    let child_auth = format!("Bearer {child_token}");
    let (status, child_tools_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({"jsonrpc": "2.0", "id": 20, "method": "tools/list", "params": {}}),
            &[("authorization", &child_auth)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let child_tool_names: Vec<String> = child_tools_resp["result"]["tools"]
        .as_array()
        .expect("child tools")
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_string))
        .collect();
    assert!(child_tool_names.contains(&"forge_tool_file_read".to_string()));
    assert!(!child_tool_names.contains(&"forge_tool_file_write".to_string()));
    assert!(!child_tool_names.contains(&"forge_semantic_fetch".to_string()));
}

#[tokio::test]
async fn runtime_bridge_outcome_unknown_never_auto_rearms_or_wakes_native_loop() {
    let fixture = setup_active_bridge_fixture(
        vec!["file.write"],
        json!({ "read": [], "write": ["file.write"], "external_write": [] }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    // 1. Trigger approval_required via bridge -> step becomes waiting_approval.
    let (status, write_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "ou-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "arguments": {
                        "path": "uncertain.txt",
                        "content": "side effect",
                        "idempotency_key": "ou-write-1"
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let approval_id = Uuid::parse_str(
        write_resp["result"]["structuredContent"]["approval_id"]
            .as_str()
            .expect("approval id"),
    )
    .expect("uuid");
    let tool_call_id = Uuid::parse_str(
        write_resp["result"]["structuredContent"]["tool_call_id"]
            .as_str()
            .expect("tool call id"),
    )
    .expect("uuid");

    // Park step cleanly as if worker released lease.
    fixture
        .state
        .park_workflow_step_for_approval(
            fixture.step_id,
            &fixture.worker_id,
            fixture.attempt_id,
            1,
            Some("claude-ou-1".to_string()),
            Some("event:1".to_string()),
            json!({"status": "waiting_approval"}),
        )
        .await
        .expect("park step");

    // 2. Simulate an ExecutionJob entering OutcomeUnknown after approval.
    let job = fixture
        .state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: fixture.session_id,
            environment_id: None,
            approval_id,
            tool_call_id,
            tool_name: "file.write".to_string(),
            max_attempts: None,
        })
        .await
        .expect("enqueue job");
    let started = fixture
        .state
        .execution_queue
        .start(job.id, "worker-ou")
        .await
        .expect("start job");
    let executing = fixture
        .state
        .execution_queue
        .begin_executing_started(started.id, "worker-ou", started.claim_generation)
        .await
        .expect("mark executing");
    fixture
        .state
        .execution_queue
        .mark_outcome_unknown_started(
            executing.id,
            "worker-ou",
            executing.claim_generation,
            "network timeout after external commit",
        )
        .await
        .expect("mark outcome_unknown");

    // Mark approval approved & tool_call unknown so only OutcomeUnknown execution blocks re-arm.
    fixture
        .state
        .decide_approval(approval_id, "approved")
        .await
        .expect("approve");
    fixture
        .state
        .update_tool_call_status(
            tool_call_id,
            "failed",
            None,
            Some(json!({"outcome": "unknown"})),
        )
        .await
        .expect("update tool call");
    let event = fixture
        .state
        .append_event(
            "user",
            Some(approval_id),
            fixture.session_id,
            "approval.approved",
            json!({"approval_id": approval_id, "decision": "approved"}),
        )
        .await
        .expect("append event");

    let projected = project_session_event_to_loop(&fixture.state, &event)
        .await
        .expect("project");
    assert!(
        projected.is_none(),
        "delegated session must never enqueue native LLM SessionLoopJob"
    );

    let step = fixture
        .state
        .get_workflow_step_run(fixture.step_id)
        .await
        .expect("get step");
    assert_eq!(
        step.status, "waiting_approval",
        "OutcomeUnknown must NOT auto-rearm delegated step"
    );
    let run = fixture
        .state
        .get_workflow_run(fixture.run_id)
        .await
        .expect("get run");
    assert_eq!(run.delegation_status.as_deref(), Some("outcome_unknown"));
}

#[tokio::test]
async fn runtime_bridge_events_endpoint_honors_ingestion_policy_and_redacts_secrets() {
    let fixture = setup_active_bridge_fixture(
        vec!["file.read"],
        json!({ "read": ["file.read"], "write": [], "external_write": [] }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    let (status, resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/v1/events",
            json!({
                "external_run_ref": "bridge-ext-42",
                "cursor": "bridge-cursor:2",
                "events": [
                    {
                        "event_type": "runtime.item",
                        "cursor": "bridge-cursor:1",
                        "payload": {
                            "note": format!("leaked token {}", fixture.raw_token),
                            "api_key": "super-secret"
                        }
                    }
                ]
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected response: {resp}");
    assert_eq!(resp["accepted"], json!(1));
    assert_eq!(resp["recorded_events"], json!(1));

    let events = fixture
        .state
        .list_events(fixture.session_id)
        .await
        .expect("list events");
    let raw_event = events
        .iter()
        .find(|e| e.event_type == "runtime_adapter.event")
        .expect("raw runtime_adapter.event");
    assert_eq!(raw_event.payload["event"]["api_key"], json!("[REDACTED]"));
    assert_eq!(raw_event.payload["event"]["note"], json!("[REDACTED]"));

    let updated_run = fixture
        .state
        .get_workflow_run(fixture.run_id)
        .await
        .expect("get run");
    assert_eq!(
        updated_run.external_run_ref.as_deref(),
        Some("bridge-ext-42")
    );
    assert_eq!(
        updated_run.runtime_event_cursor.as_deref(),
        Some("bridge-cursor:2")
    );
}

#[tokio::test]
async fn runtime_bridge_approval_suspend_simulated_restart_and_zero_split_brain_resume() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _worker_secret = EnvVarGuard::set("MANDOFORGE_WORKER_TOKEN", "must-not-leak-worker");
    let _db_url = EnvVarGuard::set("DATABASE_URL", "postgres://must-not-leak-db");

    // 1. Start an ephemeral real HTTP server so the mock CLI harness talks to Forge Bridge over HTTP.
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let server_state = state.clone();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(server_state)).await;
    });

    let dir = test_workspace_root().join(format!("bridge-e2e-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create temp test dir");
    let resume_capture_file = dir.join("resume_env_capture.json");
    let shim_path = dir.join("mock-bridge-claude.sh");
    fs::write(
        &shim_path,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail

# Verify zero platform secrets leaked into harness environment
if [ -n "${{MANDOFORGE_WORKER_TOKEN:-}}" ] || [ -n "${{DATABASE_URL:-}}" ]; then
  echo "LEAKED PLATFORM SECRET" >&2
  exit 99
fi

if [ -z "${{MANDOFORGE_RESUME_DELTA_EVENTS:-}}" ]; then
  # Phase A: initial start -> emit external handle, call approval-gated forge_tool_file_write via Bridge
  printf '{{"type":"system","subtype":"init","session_id":"claude-bridge-e2e-1"}}\n'
  resp=$(curl -sS -X POST "${{MANDOFORGE_BRIDGE_MCP_URL}}" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${{MANDOFORGE_BRIDGE_TOKEN}}" \
    -d '{{"jsonrpc":"2.0","id":"w1","method":"tools/call","params":{{"name":"forge_tool_file_write","arguments":{{"path":"deliverable.txt","content":"Approved enterprise quote","idempotency_key":"quote-write-1"}}}}}}')
  echo "$resp" | grep -q '"suspend_and_await_resume"'
  printf '{{"type":"assistant","message":"suspended_for_approval"}}\n'
  exit 0
else
  # Phase B: resumed after restart + approval -> capture resume env, verify idempotent replay of quote-write-1, complete
  printf '{{"external_ref":"%s","delta":%s}}\n' "${{MANDOFORGE_RESUME_EXTERNAL_REF:-}}" "${{MANDOFORGE_RESUME_DELTA_EVENTS}}" > '{}'
  replay=$(curl -sS -X POST "${{MANDOFORGE_BRIDGE_MCP_URL}}" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${{MANDOFORGE_BRIDGE_TOKEN}}" \
    -d '{{"jsonrpc":"2.0","id":"w1-retry","method":"tools/call","params":{{"name":"forge_tool_file_write","arguments":{{"path":"deliverable.txt","content":"Approved enterprise quote","idempotency_key":"quote-write-1"}}}}}}')
  echo "$replay" | grep -q '"idempotent_replay":true'
  printf '{{"type":"result","subtype":"success","session_id":"claude-bridge-e2e-1","result":"Resumed and delivered after approval."}}\n'
  exit 0
fi
"#,
            resume_capture_file.display()
        ),
    )
    .expect("write mock bridge harness");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&shim_path, fs::Permissions::from_mode(0o755))
            .expect("chmod mock bridge harness");
    }

    let _bridge_base = EnvVarGuard::set("MANDOFORGE_BRIDGE_BASE_URL", &format!("http://{addr}"));
    let _allow = EnvVarGuard::set("MANDOFORGE_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MANDOFORGE_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MANDOFORGE_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MANDOFORGE_AGENT_CLI_CLAUDE_CODE_ARGS");

    // 2. Create agent, delegated workflow requiring McpBridge pre-action interception, and run.
    let app_before_restart = build_router(state.clone());
    let agent: Agent = request_json(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Bridge E2E Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.write", "file.read"],
                "system_prompt": "Bridge e2e agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bridge E2E Suspend Resume",
                "entrypoint": format!("bridge-e2e-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["file.read"],
                            "write": ["file.write"],
                            "external_write": []
                        }
                    }
                },
                "release_state": "released"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"goal": "Write quote after approval"}
            }),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app_before_restart.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();

    // 3. Worker #1 runs step -> Harness hits Bridge -> approval_required -> step parked & lease released.
    let first_run: Value = request_json(
        app_before_restart,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "worker-before-restart",
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(first_run["step"]["status"], json!("waiting_approval"));
    assert_eq!(first_run["step"]["claimed_by_worker"], Value::Null);
    assert_eq!(first_run["step"]["claim_owner_version"], json!(0));
    assert_eq!(first_run["step"]["lease_expires_at"], Value::Null);
    assert_eq!(
        first_run["step"]["external_run_ref"],
        json!("claude-bridge-e2e-1")
    );
    assert!(first_run["step"]["resume_after_event_seq"].is_i64());

    let run_while_parked = state.get_workflow_run(run_id).await.expect("get run");
    assert_eq!(
        run_while_parked.delegation_status.as_deref(),
        Some("waiting_approval")
    );

    // 4. Simulated API + Worker restart: build a brand-new router over the durable store.
    let app_after_restart = build_router(state.clone());
    let approvals = state.list_approvals().await.expect("list approvals");
    let pending_approval = approvals
        .iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending approval");
    let approval_id = pending_approval.id;

    let jobs_before_approve = state
        .list_session_loop_jobs()
        .await
        .expect("list jobs before approve")
        .into_iter()
        .filter(|job| job.session_id == session_id)
        .count();

    // 5. Operator approves -> approved file.write executes -> Delegated Wakeup Guard re-arms step WITHOUT waking native LLM loop!
    let approved: Value = request_json(
        app_after_restart.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/approvals/{approval_id}/approve"),
            json!({}),
            &[("x-mandoforge-roles", "approver")],
        ),
    )
    .await;
    assert_eq!(approved["status"], json!("approved"));

    // Verify ZERO native LLM SessionLoopJob was enqueued!
    let jobs_after_approve: Vec<_> = state
        .list_session_loop_jobs()
        .await
        .expect("list jobs after approve")
        .into_iter()
        .filter(|job| job.session_id == session_id)
        .collect();
    assert_eq!(
        jobs_after_approve.len(),
        jobs_before_approve,
        "approval resolution on delegated_runtime step must NOT enqueue a native LLM SessionLoopJob"
    );
    assert!(
        !jobs_after_approve
            .iter()
            .any(|job| job.status == SessionLoopJobStatus::Queued),
        "no queued native LLM SessionLoopJob may exist"
    );

    // Verify step was atomically re-armed to queued and workflow run marked resumable.
    let step_uuid = Uuid::parse_str(&step_id).expect("step uuid");
    let rearmed_step = state
        .get_workflow_step_run(step_uuid)
        .await
        .expect("get rearmed step");
    assert_eq!(rearmed_step.status, "queued");
    assert!(rearmed_step.claimed_by_worker.is_none());
    let resumable_run = state.get_workflow_run(run_id).await.expect("get run");
    assert_eq!(
        resumable_run.delegation_status.as_deref(),
        Some("resumable")
    );

    // Verify approved file.write side effect happened once.
    let written_file = state
        .workspace_root
        .join(session_id.to_string())
        .join("deliverable.txt");
    assert_eq!(
        fs::read_to_string(&written_file).expect("read written deliverable"),
        "Approved enterprise quote"
    );

    // 6. Worker #2 after restart claims & resumes the step -> receives delta events + idempotency replay -> completes!
    let second_run: Value = request_json(
        app_after_restart,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "worker-after-restart",
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        second_run["step"]["status"],
        json!("completed"),
        "expected resumed step completed, got: {second_run}"
    );
    assert_eq!(
        second_run["step"]["output_payload"]["delegated_runtime"]["resumed"],
        json!(true)
    );

    // Verify resume captured external_run_ref AND structured ApprovalDecision + ToolResult delta events.
    let captured: Value = serde_json::from_str(
        &fs::read_to_string(&resume_capture_file).expect("read resume capture"),
    )
    .expect("parse captured resume env");
    assert_eq!(captured["external_ref"], json!("claude-bridge-e2e-1"));
    let delta = captured["delta"].as_array().expect("delta array");
    assert!(
        delta
            .iter()
            .any(|item| item["kind"] == json!("approval_decision")
                && item["decision"] == json!("approved")),
        "expected approval_decision delta event, got: {delta:?}"
    );
    assert!(
        delta
            .iter()
            .any(|item| item["kind"] == json!("tool_result")
                && item["tool_name"] == json!("file.write")),
        "expected tool_result delta event, got: {delta:?}"
    );

    // Verify idempotent retry during resume created ZERO duplicate tool calls or approvals!
    let final_tool_calls = state
        .list_tool_calls(Some(session_id))
        .await
        .expect("list final tool calls");
    assert_eq!(final_tool_calls.len(), 1);
    let final_approvals: Vec<_> = state
        .list_approvals()
        .await
        .expect("list final approvals")
        .into_iter()
        .filter(|a| a.session_id == session_id)
        .collect();
    assert_eq!(final_approvals.len(), 1);

    server_handle.abort();
    let _ = fs::remove_dir_all(dir);
}
