use super::*;

#[path = "parallel_delegated_tests.rs"]
mod parallel_delegated_tests;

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
    setup_active_bridge_fixture_with_state(
        test_state_with_worker(Arc::new(InlineExecutionWorker)),
        agent_tools,
        grant_tool_scope,
        event_ingestion_policy,
    )
    .await
}

async fn setup_active_bridge_fixture_with_state(
    state: AppState,
    agent_tools: Vec<&str>,
    grant_tool_scope: Value,
    event_ingestion_policy: &str,
) -> BridgeFixture {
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
            &[("x-mdn-agents-roles", "admin")],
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
            &[("x-mdn-agents-roles", "admin")],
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
            &[("x-mdn-agents-roles", "operator")],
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
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");

    claim_bridge(
        state,
        app,
        run_id,
        step_id,
        session_id,
        agent.id,
        "claude_code",
    )
    .await
}

async fn claim_bridge(
    state: AppState,
    app: Router,
    run_id: Uuid,
    step_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
    adapter: &str,
) -> BridgeFixture {
    let worker_id = "bridge-test-worker".to_string();
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({
                "agent_id": agent_id,
                "worker_id": worker_id,
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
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
            adapter_name: adapter.to_string(),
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
    let _worker_tok = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "worker-secret-token");
    let _dev_tok = EnvVarGuard::set("MDN_AGENTS_DEV_ADMIN_TOKEN", "admin-secret-token");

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
            .header("x-mdn-agents-roles", "admin")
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
            .header("x-mdn-agents-roles", "admin");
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

impl BridgeFixture {
    async fn calls(&self) -> Vec<ToolCall> {
        self.state
            .list_tool_calls(Some(self.session_id))
            .await
            .unwrap()
    }

    fn tool_request(token: &str, id: Value, params: &Value) -> Request<Body> {
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({"jsonrpc":"2.0", "id":id, "method":"tools/call", "params":params}),
            &[("authorization", &format!("Bearer {token}"))],
        )
    }

    async fn call(&self, token: &str, id: Value, params: &Value) -> Value {
        let (status, mut body) =
            request_value(self.app.clone(), Self::tool_request(token, id, params)).await;
        assert_eq!(status, StatusCode::OK, "{}", body["error"]);
        assert!(body["result"]["structuredContent"].is_object());
        body["result"]["structuredContent"].take()
    }
}

async fn key_fixture(state: AppState) -> BridgeFixture {
    setup_active_bridge_fixture_with_state(
        state,
        vec!["file.read", "file.write"],
        json!({"read":["file.read"], "write":["file.write"], "external_write":[]}),
        "normalized",
    )
    .await
}

macro_rules! bridge_key_test {
    ($memory:ident, $postgres:ident, $check:ident) => {
        #[tokio::test]
        async fn $memory() {
            let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
            Box::pin($check(key_fixture(state).await)).await;
        }

        #[tokio::test]
        #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
        async fn $postgres() {
            let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
            Box::pin($check(key_fixture(state).await)).await;
        }
    };
}

bridge_key_test!(
    runtime_bridge_default_key_distinguishes_tools,
    postgres_runtime_bridge_default_key_distinguishes_tools,
    check_distinguishes_tools
);
async fn check_distinguishes_tools(f: BridgeFixture) {
    let args = json!({"path":"a", "content":"x"});
    let read = json!({"name":"forge_tool_file_read", "arguments":args});
    let write = json!({"name":"forge_tool_file_write", "arguments":args});
    let first = f.call(&f.raw_token, json!(1), &read).await;
    assert_eq!(first["tool"], "file.read");
    let second = f.call(&f.raw_token, json!(1), &write).await;
    assert_eq!(second["status"], "approval_required", "{second}");
    assert_ne!(first["tool_call_id"], second["tool_call_id"]);
    assert_eq!(f.calls().await.len(), 2);
}

bridge_key_test!(
    runtime_bridge_default_key_distinguishes_arguments_and_replays_retries,
    postgres_runtime_bridge_default_key_distinguishes_arguments_and_replays_retries,
    check_distinguishes_arguments_and_replays_retries
);
async fn check_distinguishes_arguments_and_replays_retries(f: BridgeFixture) {
    let mut read =
        json!({"name":"forge_tool_file_read", "arguments":{"path":"a","options":{"z":1,"a":"é"}}});
    let first = f.call(&f.raw_token, json!(1), &read).await;
    // Shared with the SDK mock tests.
    assert!(
        first["idempotency_key"]
            .as_str()
            .unwrap()
            .ends_with("fd0265dccd437db82e50d2b758482173c05adc6323c6bb2cfc755024a44ba3d0")
    );
    let replay = f.call(&f.raw_token, json!(1), &read).await;
    assert_eq!(replay["idempotent_replay"], true);
    assert_eq!(first["tool_call_id"], replay["tool_call_id"]);
    let string_id = f.call(&f.raw_token, json!("1"), &read).await;
    assert_ne!(first["tool_call_id"], string_id["tool_call_id"]);
    read["arguments"]["path"] = json!("b");
    let other = f.call(&f.raw_token, json!(1), &read).await;
    assert_ne!(first["tool_call_id"], other["tool_call_id"]);

    read["_meta"] = json!({"idempotency_key":"my-read"});
    let keyed = f.call(&f.raw_token, json!(2), &read).await;
    let retry = f.call(&f.raw_token, json!(3), &read).await;
    assert_eq!(keyed["idempotency_key"], "my-read");
    assert_eq!(retry["idempotent_replay"], true);
    assert_eq!(keyed["tool_call_id"], retry["tool_call_id"]);
    assert_eq!(f.calls().await.len(), 4);
}

bridge_key_test!(
    runtime_bridge_default_key_isolates_child_token,
    postgres_runtime_bridge_default_key_isolates_child_token,
    check_isolates_child_token
);
async fn check_isolates_child_token(f: BridgeFixture) {
    let mut grant = json!({"name":"forge_subtask_request_grant", "arguments":{
        "objective":"Read a file", "max_tool_calls":2, "max_turns":2,
        "tool_scope":{"read":["file.read"], "write":[], "external_write":[]}
    }});
    let issued = f.call(&f.raw_token, json!(0), &grant).await;
    let token = issued["bridge_token"]["token"].as_str().unwrap();
    let replay = f.call(&f.raw_token, json!(0), &grant).await;
    assert_eq!(replay["idempotent_replay"], true);
    assert_eq!(replay["task_grant"]["id"], issued["task_grant"]["id"]);
    assert!(replay["bridge_token"]["token"].is_null());
    grant["arguments"]["objective"] = json!("Read another file");
    let other = f.call(&f.raw_token, json!(0), &grant).await;
    assert!(other["task_grant"]["id"].is_string());
    assert_ne!(other["task_grant"]["id"], issued["task_grant"]["id"]);

    let read = json!({"name":"forge_tool_file_read", "arguments":{"path":"a"}});
    let parent = f.call(&f.raw_token, json!(1), &read).await;
    let child = f.call(token, json!(1), &read).await;
    assert_ne!(parent["tool_call_id"], child["tool_call_id"]);
    let calls = f.calls().await;
    assert_eq!(calls.len(), 2);
    for (response, grant) in [
        (parent, json!(f.task_grant_id)),
        (child, issued["task_grant"]["id"].clone()),
    ] {
        let call = calls
            .iter()
            .find(|c| json!(c.id) == response["tool_call_id"])
            .unwrap();
        assert_eq!(json!(call.task_grant_id), grant);
    }
}

bridge_key_test!(
    runtime_bridge_default_key_replays_pending_approval,
    postgres_runtime_bridge_default_key_replays_pending_approval,
    check_replays_pending_approval
);
async fn check_replays_pending_approval(f: BridgeFixture) {
    let write = json!({"name":"forge_tool_file_write", "arguments":{"path":"b", "content":"x"}});
    let first = f.call(&f.raw_token, json!(1), &write).await;
    assert_eq!(first["status"], "approval_required");
    let replay = f.call(&f.raw_token, json!(1), &write).await;
    assert_eq!(replay["idempotent_replay"], true);
    assert_eq!(replay["approval_id"], first["approval_id"]);
    assert_eq!(replay["tool_call_id"], first["tool_call_id"]);
    let mut changed = write.clone();
    changed["arguments"]["content"] = json!("y");
    let mut explicit = write.clone();
    explicit["_meta"] = json!({"idempotency_key": first["idempotency_key"]});
    for other in [
        changed,
        explicit,
        json!({"name":"forge_subtask_request_grant"}),
    ] {
        let req = BridgeFixture::tool_request(&f.raw_token, json!(1), &other);
        let (status, body) = request_value(f.app.clone(), req).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("step_waiting_approval")
        );
    }
    let actions = f
        .state
        .list_runtime_delegated_actions_for_workflow_run(f.run_id)
        .await
        .unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(
        f.state
            .list_approvals_for_sessions(&[f.session_id])
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(f.calls().await.len(), 1);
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
            &[("x-mdn-agents-roles", "operator")],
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
    let _worker_secret = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "must-not-leak-worker");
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
if [ -n "${{MDN_AGENTS_WORKER_TOKEN:-}}" ] || [ -n "${{DATABASE_URL:-}}" ]; then
  echo "LEAKED PLATFORM SECRET" >&2
  exit 99
fi

if [ -z "${{MDN_AGENTS_RESUME_DELTA_EVENTS:-}}" ]; then
  # Phase A: initial start -> emit external handle, call approval-gated forge_tool_file_write via Bridge
  printf '{{"type":"system","subtype":"init","session_id":"claude-bridge-e2e-1"}}\n'
  resp=$(curl -sS -X POST "${{MDN_AGENTS_BRIDGE_MCP_URL}}" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${{MDN_AGENTS_BRIDGE_TOKEN}}" \
    -d '{{"jsonrpc":"2.0","id":"w1","method":"tools/call","params":{{"name":"forge_tool_file_write","arguments":{{"path":"deliverable.txt","content":"Approved enterprise quote","idempotency_key":"quote-write-1"}}}}}}')
  echo "$resp" | grep -q '"suspend_and_await_resume"'
  printf '{{"type":"assistant","message":"suspended_for_approval"}}\n'
  exit 0
else
  # Phase B: resumed after restart + approval -> capture resume env, verify idempotent replay of quote-write-1, complete
  printf '{{"external_ref":"%s","delta":%s}}\n' "${{MDN_AGENTS_RESUME_EXTERNAL_REF:-}}" "${{MDN_AGENTS_RESUME_DELTA_EVENTS}}" > '{}'
  replay=$(curl -sS -X POST "${{MDN_AGENTS_BRIDGE_MCP_URL}}" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${{MDN_AGENTS_BRIDGE_TOKEN}}" \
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

    let _bridge_base = EnvVarGuard::set("MDN_AGENTS_BRIDGE_BASE_URL", &format!("http://{addr}"));
    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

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
            &[("x-mdn-agents-roles", "admin")],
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
            &[("x-mdn-agents-roles", "admin")],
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
            &[("x-mdn-agents-roles", "operator")],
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
            .header("x-mdn-agents-roles", "admin")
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
            &[("x-mdn-agents-roles", "operator")],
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
            &[("x-mdn-agents-roles", "approver")],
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
            &[("x-mdn-agents-roles", "operator")],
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

#[tokio::test]
async fn runtime_bridge_semantic_tools_inject_bound_context_packet_and_ignore_forged_id() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "repo_doc",
                "source_uri": "repo://docs/finance-policy.md",
                "display_name": "Finance Policy",
                "metadata": {},
                "freshness": {"state": "workspace_current"}
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let semantic_obj: SemanticObject = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-objects",
            json!({
                "source_id": source.id,
                "object_type": "policy",
                "object_key": "policy:finance-limit",
                "title": "Finance spend policy",
                "summary": "All spend above $1000 requires CFO approval.",
                "content": {"limit_usd": 1000},
                "semantic_scopes": {"domain": "finance"},
                "provenance": {"source_ref": "docs/finance-policy.md"},
                "trust_level": "human_verified",
                "freshness": "current"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Bridge Semantic Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["semantic_object.fetch", "semantic_object.search"],
                "semantic_scopes": {"domain": "finance"},
                "system_prompt": "Semantic bridge test"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bridge semantic injection workflow",
                "entrypoint": format!("bridge-sem-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "handoff_rules": {
                    "root_task_grant": {
                        "semantic_scopes": {"domain": "finance"},
                        "memory_scope": {
                            "mode": "snapshot_only",
                            "allowed_scope_keys": [],
                            "allowed_object_types": ["policy"],
                            "allowed_source_types": [],
                            "allowed_object_ids": [],
                            "minimum_trust_level": "human_verified",
                            "max_objects": 10,
                            "approval_memory_allowed": false,
                            "handoff_memory_allowed": false,
                            "writeback_allowed": false
                        },
                        "tool_scope": {
                            "read": ["semantic_object.fetch", "semantic_object.search"],
                            "write": [],
                            "external_write": []
                        }
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition["id"], "input_payload": {}}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({"agent_id": agent.id, "worker_id": "sem-worker", "lease_seconds": 600}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let task_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let actual_owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("owner")
        .to_string();
    let attempt_id = Uuid::new_v4();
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
        .expect("bind attempt");
    state
        .update_workflow_run_delegation_state(run_id, Some("running".to_string()), None, None)
        .await
        .expect("mark running");
    let (_, raw_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: actual_owner,
            adapter_name: "claude_code".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 600,
        })
        .await
        .expect("create token");
    let auth_header = format!("Bearer {raw_token}");

    // 1. forge_semantic_search succeeds WITHOUT caller supplying context_packet_id.
    let (status, search_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "sem-search-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_semantic_search",
                    "idempotency_key": "sem-search-1",
                    "arguments": { "query": "CFO" }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "search response: {search_body}");
    assert_eq!(search_body["result"]["isError"], json!(false));
    assert_eq!(
        search_body["result"]["structuredContent"]["result"]["results"][0]["id"],
        json!(semantic_obj.id)
    );

    // 2. forge_semantic_fetch ignores forged context_packet_id and injects token-bound context_packet_id.
    let (status, fetch_body) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "sem-fetch-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_semantic_fetch",
                    "idempotency_key": "sem-fetch-1",
                    "arguments": {
                        "context_packet_id": Uuid::new_v4(),
                        "object_id": semantic_obj.id,
                        "include_content": true
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "fetch response: {fetch_body}");
    assert_eq!(fetch_body["result"]["isError"], json!(false));
    assert_eq!(
        fetch_body["result"]["structuredContent"]["result"]["object"]["id"],
        json!(semantic_obj.id)
    );
    assert_eq!(
        fetch_body["result"]["structuredContent"]["result"]["object"]["content"]["limit_usd"],
        json!(1000)
    );
}

#[tokio::test]
async fn runtime_bridge_subgrant_recompiles_narrowed_context_packet_for_child_scope() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "repo_doc",
                "source_uri": "repo://docs/subgrant-scope.md",
                "display_name": "Subgrant Scope Docs",
                "metadata": {},
                "freshness": {"state": "workspace_current"}
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let shared_policy: SemanticObject = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-objects",
            json!({
                "source_id": source.id,
                "object_type": "policy",
                "object_key": "policy:shared-finance",
                "title": "Shared finance policy",
                "summary": "Visible to parent and narrowed child.",
                "content": {"tier": "shared"},
                "semantic_scopes": {"domain": "finance"},
                "provenance": {"source_ref": "docs/shared.md"},
                "trust_level": "human_verified",
                "freshness": "current"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let alpha_secret: SemanticObject = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-objects",
            json!({
                "source_id": source.id,
                "object_type": "memory",
                "object_key": "memory:project-alpha-secret",
                "title": "Project Alpha restricted memo",
                "summary": "Must NOT leak to narrowed child subgrant.",
                "content": {"secret": "alpha-only"},
                "semantic_scopes": {"domain": "finance", "project": "alpha"},
                "provenance": {"source_ref": "docs/alpha.md"},
                "trust_level": "human_verified",
                "freshness": "current"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Bridge Subgrant Scope Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["semantic_object.fetch", "semantic_object.search", "file.read"],
                "semantic_scopes": {"domain": "finance", "project": "alpha"},
                "system_prompt": "Subgrant context isolation"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bridge subgrant context isolation",
                "entrypoint": format!("bridge-sub-ctx-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "handoff_rules": {
                    "root_task_grant": {
                        "semantic_scopes": {"domain": "finance", "project": "alpha"},
                        "memory_scope": {
                            "mode": "snapshot_only",
                            "allowed_scope_keys": [],
                            "allowed_object_types": ["policy", "memory"],
                            "allowed_source_types": [],
                            "allowed_object_ids": [],
                            "minimum_trust_level": "human_verified",
                            "max_objects": 10,
                            "approval_memory_allowed": false,
                            "handoff_memory_allowed": false,
                            "writeback_allowed": false
                        },
                        "tool_scope": {
                            "read": ["semantic_object.fetch", "semantic_object.search", "file.read"],
                            "write": [],
                            "external_write": []
                        }
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition["id"], "input_payload": {}}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({"agent_id": agent.id, "worker_id": "sub-ctx-worker", "lease_seconds": 600}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let parent_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let parent_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let actual_owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("owner")
        .to_string();
    let attempt_id = Uuid::new_v4();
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
        .expect("bind attempt");
    state
        .update_workflow_run_delegation_state(run_id, Some("running".to_string()), None, None)
        .await
        .expect("mark running");
    let (_, parent_raw_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id: parent_grant_id,
            context_packet_id: parent_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: actual_owner,
            adapter_name: "claude_code".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 600,
        })
        .await
        .expect("create parent token");
    let parent_auth = format!("Bearer {parent_raw_token}");

    // Parent context packet sees BOTH semantic objects.
    let (status, parent_ctx) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "parent-ctx-1",
                "method": "tools/call",
                "params": {"name": "forge_context_read", "arguments": {}}
            }),
            &[("authorization", &parent_auth)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parent_objects =
        parent_ctx["result"]["structuredContent"]["rendered_context"]["relevant_objects"]
            .as_array()
            .expect("parent relevant_objects");
    assert_eq!(parent_objects.len(), 2, "parent should see both objects");

    // Issue child subgrant narrowing BOTH semantic_scopes (dropping project=alpha) and memory_scope.
    let (status, child_subgrant) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/v1/subgrants",
            json!({
                "idempotency_key": "narrow-ctx-child-1",
                "objective": "Finance-only read",
                "semantic_scopes": {"domain": "finance"},
                "memory_scope": {
                    "mode": "snapshot_only",
                    "allowed_scope_keys": [],
                    "allowed_object_types": ["policy"],
                    "allowed_source_types": [],
                    "allowed_object_ids": [],
                    "minimum_trust_level": "human_verified",
                    "max_objects": 10,
                    "approval_memory_allowed": false,
                    "handoff_memory_allowed": false,
                    "writeback_allowed": false
                },
                "tool_scope": {"read": ["semantic_object.fetch"], "write": [], "external_write": []}
            }),
            &[("authorization", &parent_auth)],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "subgrant response: {child_subgrant}"
    );
    let child_packet_id = Uuid::parse_str(
        child_subgrant["context_packet_id"]
            .as_str()
            .expect("child context_packet_id"),
    )
    .expect("uuid");
    assert_ne!(
        child_packet_id, parent_packet_id,
        "child subgrant must compile and bind a distinct ContextPacket"
    );
    assert_eq!(
        child_subgrant["task_grant"]["context_packet_id"],
        json!(child_packet_id)
    );
    let child_raw_token = child_subgrant["bridge_token"]["token"]
        .as_str()
        .expect("child token");
    let child_auth = format!("Bearer {child_raw_token}");

    // Child forge_context_read MUST render ONLY the shared policy object, NOT alpha_secret!
    let (status, child_ctx) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "child-ctx-1",
                "method": "tools/call",
                "params": {"name": "forge_context_read", "arguments": {}}
            }),
            &[("authorization", &child_auth)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        child_ctx["result"]["structuredContent"]["context_packet_id"],
        json!(child_packet_id)
    );
    let child_objects =
        child_ctx["result"]["structuredContent"]["rendered_context"]["relevant_objects"]
            .as_array()
            .expect("child relevant_objects");
    assert_eq!(
        child_objects.len(),
        1,
        "child must see only 1 object: {child_objects:?}"
    );
    assert_eq!(child_objects[0]["id"], json!(shared_policy.id));
    let child_fetchable =
        child_ctx["result"]["structuredContent"]["rendered_context"]["fetchable_object_ids"]
            .as_array()
            .expect("child fetchable_object_ids");
    assert_eq!(child_fetchable, &vec![json!(shared_policy.id)]);
    assert!(
        !child_ctx
            .to_string()
            .contains("Project Alpha restricted memo"),
        "parent-only semantic object must not leak into child context"
    );

    // Child forge_semantic_fetch on alpha_secret MUST be rejected even if child guesses its ID.
    let (status, denied_fetch) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "child-fetch-secret",
                "method": "tools/call",
                "params": {
                    "name": "forge_semantic_fetch",
                    "idempotency_key": "child-fetch-secret",
                    "arguments": {"object_id": alpha_secret.id, "include_content": true}
                }
            }),
            &[("authorization", &child_auth)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        denied_fetch["result"]["isError"],
        json!(true),
        "child must not be able to fetch parent-only semantic object: {denied_fetch}"
    );
}

#[tokio::test]
async fn runtime_bridge_rearm_waits_for_worker_to_park_before_releasing_claim() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let fixture = setup_active_bridge_fixture(
        vec!["file.write"],
        json!({ "read": [], "write": ["file.write"], "external_write": [] }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    // 1. Harness calls approval-gated file.write via bridge while worker STILL holds claim.
    let (status, body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "early-approve-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "idempotency_key": "early-approve-write",
                    "arguments": {"path": "early.txt", "content": "approved early"}
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["result"]["structuredContent"]["status"],
        json!("approval_required")
    );
    let approval_id = body["result"]["structuredContent"]["approval_id"]
        .as_str()
        .expect("approval id");

    // Step is waiting_approval, STILL leased by the running worker.
    let step_before_approve = fixture
        .state
        .get_workflow_step_run(fixture.step_id)
        .await
        .expect("get step");
    assert_eq!(step_before_approve.status, "waiting_approval");
    assert_eq!(
        step_before_approve.claimed_by_worker.as_deref(),
        Some(fixture.worker_id.as_str())
    );
    assert_eq!(
        step_before_approve.claim_owner_version,
        WORKFLOW_STEP_CLAIM_OWNER_VERSION
    );

    // 2. Operator approves BEFORE original worker parks & releases claim!
    let approved: Value = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/approvals/{approval_id}/approve"),
            json!({}),
            &[("x-mdn-agents-roles", "approver")],
        ),
    )
    .await;
    assert_eq!(approved["status"], json!("approved"));

    // Step MUST remain waiting_approval with original worker's claim intact (NOT stolen)!
    let step_while_worker_still_active = fixture
        .state
        .get_workflow_step_run(fixture.step_id)
        .await
        .expect("get step after early approve");
    assert_eq!(step_while_worker_still_active.status, "waiting_approval");
    assert_eq!(
        step_while_worker_still_active.claimed_by_worker.as_deref(),
        Some(fixture.worker_id.as_str()),
        "early approval must NOT clear claimed_by_worker while original worker still holds lease"
    );
    assert_eq!(
        step_while_worker_still_active.claim_owner_version,
        WORKFLOW_STEP_CLAIM_OWNER_VERSION
    );

    // 3. Original worker now finishes exiting, parks cleanly, and invokes race-safe rearm.
    let parked = fixture
        .state
        .park_workflow_step_for_approval(
            fixture.step_id,
            &fixture.worker_id,
            fixture.attempt_id,
            step_while_worker_still_active
                .resume_after_event_seq
                .unwrap_or(0),
            Some("ext-early-1".to_string()),
            Some("cursor-early-1".to_string()),
            json!({"parked": true}),
        )
        .await
        .expect("original worker parking must succeed without claim theft");
    assert_eq!(parked.status, "waiting_approval");
    assert!(parked.claimed_by_worker.is_none());
    assert_eq!(parked.claim_owner_version, 0);

    let rearmed = fixture
        .state
        .rearm_delegated_step_after_resolution(fixture.session_id)
        .await
        .expect("rearm after park")
        .expect("step should immediately rearm once claim is released");
    assert_eq!(rearmed.status, "queued");
    assert!(rearmed.claimed_by_worker.is_none());
    let run = fixture
        .state
        .get_workflow_run(fixture.run_id)
        .await
        .expect("get run");
    assert_eq!(run.delegation_status.as_deref(), Some("resumable"));
}

#[tokio::test]
async fn runtime_bridge_explicit_approval_request_tool_suspends_delegated_step() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let fixture = setup_active_bridge_fixture(
        vec!["approval.request", "file.write"],
        json!({ "read": [], "write": ["approval.request", "file.write"], "external_write": [] }),
        "normalized",
    )
    .await;
    let auth_header = format!("Bearer {}", fixture.raw_token);

    let (status, body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "explicit-approval-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_approval_request",
                    "idempotency_key": "explicit-approval-req",
                    "arguments": {
                        "action": "publish_report",
                        "risk_level": "high",
                        "reason": "Need human sign-off before publishing",
                        "evidence": {"draft": "v1"}
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "response: {body}");
    assert_eq!(body["result"]["isError"], json!(false));
    let structured = &body["result"]["structuredContent"];
    assert_eq!(structured["status"], json!("approval_required"));
    assert_eq!(structured["tool_status"], json!("approval_requested"));
    assert_eq!(
        structured["action_directive"],
        json!("suspend_and_await_resume")
    );
    let approval_id =
        Uuid::parse_str(structured["approval_id"].as_str().expect("approval_id")).expect("uuid");
    let tool_call_id =
        Uuid::parse_str(structured["tool_call_id"].as_str().expect("tool_call_id")).expect("uuid");

    let step = fixture
        .state
        .get_workflow_step_run(fixture.step_id)
        .await
        .expect("get step");
    assert_eq!(step.status, "waiting_approval");
    assert!(step.approval_ids.contains(&approval_id));
    assert!(step.tool_call_ids.contains(&tool_call_id));

    // Subsequent write calls MUST be blocked with 409 Conflict while waiting_approval.
    let (write_status, _) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "blocked-write-after-explicit-approval",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "idempotency_key": "blocked-write-after-explicit-approval",
                    "arguments": {"path": "blocked.txt", "content": "nope"}
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(write_status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn runtime_bridge_sequential_tool_calls_bind_exact_executed_tool_call_id() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let fixture = setup_active_bridge_fixture(
        vec!["file.read"],
        json!({ "read": ["file.read"], "write": [], "external_write": [] }),
        "normalized",
    )
    .await;
    let session_dir = fixture
        .state
        .workspace_root
        .join(fixture.session_id.to_string());
    fs::create_dir_all(&session_dir).expect("create session dir");
    fs::write(session_dir.join("a.txt"), "alpha").expect("write a.txt");
    fs::write(session_dir.join("b.txt"), "beta").expect("write b.txt");
    let auth_header = format!("Bearer {}", fixture.raw_token);

    let (status1, body1) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "seq-read-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_read",
                    "idempotency_key": "seq-read-1",
                    "arguments": {"path": "a.txt"}
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status1, StatusCode::OK);
    let tc1 = Uuid::parse_str(
        body1["result"]["structuredContent"]["tool_call_id"]
            .as_str()
            .expect("first tool_call_id"),
    )
    .expect("uuid");

    let (status2, body2) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "seq-read-2",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_read",
                    "idempotency_key": "seq-read-2",
                    "arguments": {"path": "b.txt"}
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert_eq!(status2, StatusCode::OK);
    let tc2 = Uuid::parse_str(
        body2["result"]["structuredContent"]["tool_call_id"]
            .as_str()
            .expect("second tool_call_id"),
    )
    .expect("uuid");

    assert_ne!(
        tc1, tc2,
        "second sequential tool call must bind to its own tool_call_id, not the first"
    );
    let tool_calls = fixture
        .state
        .list_tool_calls(Some(fixture.session_id))
        .await
        .expect("list tool calls");
    let first_call = tool_calls.iter().find(|c| c.id == tc1).expect("find tc1");
    let second_call = tool_calls.iter().find(|c| c.id == tc2).expect("find tc2");
    assert_eq!(first_call.args["path"], json!("a.txt"));
    assert_eq!(second_call.args["path"], json!("b.txt"));
}

#[tokio::test]
async fn runtime_bridge_worker_spawns_ephemeral_loopback_bridge_when_url_unset() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");

    let dir = test_workspace_root().join(format!("mf-ephemeral-bridge-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create temp dir");
    let capture_file = dir.join("bridge_probe.json");
    let script_path = dir.join("mock-ephemeral-claude.py");
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, urllib.request

mcp_url = os.environ["MDN_AGENTS_BRIDGE_MCP_URL"]
token = os.environ["MDN_AGENTS_BRIDGE_TOKEN"]
req = urllib.request.Request(
    mcp_url,
    data=json.dumps({{
        "jsonrpc": "2.0",
        "id": "ephemeral-ctx-1",
        "method": "tools/call",
        "params": {{"name": "forge_context_read", "arguments": {{}}}}
    }}).encode("utf-8"),
    headers={{
        "Content-Type": "application/json",
        "Authorization": f"Bearer {{token}}",
    }},
    method="POST",
)
with urllib.request.urlopen(req, timeout=10) as resp:
    body = json.loads(resp.read().decode("utf-8"))
with open({capture:?}, "w") as fh:
    json.dump({{"mcp_url": mcp_url, "context_packet_id": body["result"]["structuredContent"]["context_packet_id"]}}, fh)
print(json.dumps({{"type": "result", "subtype": "success", "session_id": "ephemeral-worker-1", "result": "ephemeral bridge reached"}}), flush=True)
"#,
        capture = capture_file.to_string_lossy(),
    );
    fs::write(&script_path, script).expect("write fake claude");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
            .expect("chmod fake claude");
    }

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        script_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

    // Simulate a Worker process (no external mdn-agents-api server running on 127.0.0.1:8787).
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Worker;
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Worker Ephemeral Bridge Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read"],
                "system_prompt": "Worker ephemeral bridge test"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Worker Ephemeral Bridge Workflow",
                "entrypoint": format!("worker-ephemeral-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {"read": ["file.read"], "write": [], "external_write": []}
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition["id"], "input_payload": {"goal": "probe"}}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");

    let run_resp: Value = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "k8s-worker-1",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_resp["step"]["status"], json!("completed"));

    let probe: Value =
        serde_json::from_str(&fs::read_to_string(&capture_file).expect("read capture"))
            .expect("parse capture");
    let mcp_url = probe["mcp_url"].as_str().expect("mcp_url");
    assert!(
        mcp_url.starts_with("http://127.0.0.1:") && mcp_url.ends_with("/api/runtime-bridge/mcp"),
        "expected ephemeral loopback bridge URL, got: {mcp_url}"
    );
    assert_ne!(
        mcp_url, "http://127.0.0.1:8787/api/runtime-bridge/mcp",
        "must not fall back to unreachable default 127.0.0.1:8787"
    );
    assert_eq!(probe["context_packet_id"], run_resp["context_packet"]["id"]);

    // Ephemeral listener must shut down cleanly after attempt finishes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let client = reqwest::Client::new();
    let after_exit = client.post(mcp_url).json(&json!({})).send().await;
    assert!(
        after_exit.is_err(),
        "ephemeral loopback bridge listener should be closed after step finishes"
    );

    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_delegated_wakeup_guard_rearms_after_approval_without_native_loop_or_outcome_unknown_rearm()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations");

    let tenant_id = Uuid::new_v4();
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind("Delegated Wakeup Guard Tenant")
        .bind(format!("deleg-wakeup-{}", tenant_id.simple()))
        .execute(&bootstrap_pool)
        .await
        .expect("insert test tenant");
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_id}'");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .after_connect(move |connection, _| {
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .before_acquire(move |connection, _| {
            Box::pin(async move {
                let active_tenant = current_request_tenant_id(tenant_id);
                connection
                    .execute(format!("SET mandoforge.tenant_id = '{active_tenant}'").as_str())
                    .await?;
                Ok(true)
            })
        })
        .connect(&database_url)
        .await
        .expect("connect tenant-routed postgres");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state.clone());

    let tenant_req = |method: &str, uri: &str, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mdn-agents-subject", "pg-wakeup-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid tenant request")
    };

    let agent: Agent = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/agents",
            json!({
                "name": "PG Wakeup Guard Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.write"],
                "system_prompt": "PG wakeup guard test"
            }),
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "PG Wakeup Guard Workflow",
                "entrypoint": format!("pg-wakeup-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {"read": [], "write": ["file.write"], "external_write": []},
                        "max_tool_calls": 10,
                        "max_turns": 8
                    }
                },
                "release_state": "released"
            }),
        ),
    )
    .await;

    let spawn_parked_run = |idempotency_key: &'static str, filename: &'static str| {
        let app = app.clone();
        let state = state.clone();
        let definition_id = definition["id"].clone();
        let agent_id = agent.id;
        async move {
            let run: Value = request_json(
                app.clone(),
                Request::builder()
                    .method("POST")
                    .uri("/api/workflow-runs")
                    .header("content-type", "application/json")
                    .header("x-mdn-agents-subject", "pg-wakeup-admin")
                    .header("x-mdn-agents-roles", "admin")
                    .header("x-mdn-agents-tenant-id", tenant_id.to_string())
                    .body(Body::from(
                        json!({
                            "workflow_definition_id": definition_id,
                            "input_payload": {"goal": idempotency_key}
                        })
                        .to_string(),
                    ))
                    .expect("valid request"),
            )
            .await;
            let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
            let session_id =
                Uuid::parse_str(run["primary_session_id"].as_str().expect("sid")).expect("uuid");
            let steps: Vec<Value> = request_json(
                app.clone(),
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/workflow-runs/{run_id}/steps"))
                    .header("x-mdn-agents-subject", "pg-wakeup-admin")
                    .header("x-mdn-agents-roles", "admin")
                    .header("x-mdn-agents-tenant-id", tenant_id.to_string())
                    .body(Body::empty())
                    .expect("valid request"),
            )
            .await;
            let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");
            let claimed: Value = request_json(
                app.clone(),
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/workflow-step-runs/{step_id}/claim"))
                    .header("content-type", "application/json")
                    .header("x-mdn-agents-subject", "pg-wakeup-admin")
                    .header("x-mdn-agents-roles", "admin")
                    .header("x-mdn-agents-tenant-id", tenant_id.to_string())
                    .body(Body::from(
                        json!({
                            "agent_id": agent_id,
                            "worker_id": "pg-wakeup-worker",
                            "lease_seconds": 600
                        })
                        .to_string(),
                    ))
                    .expect("valid request"),
            )
            .await;
            let task_grant_id =
                Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant")).expect("u");
            let context_packet_id =
                Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("pkt")).expect("u");
            let owner = claimed["step"]["claimed_by_worker"]
                .as_str()
                .expect("owner")
                .to_string();
            let attempt_id = Uuid::new_v4();

            let raw_token = scope_request_tenant_id(tenant_id, async {
                state
                    .update_workflow_step_delegation_state(
                        step_id,
                        &owner,
                        Some(attempt_id),
                        None,
                        None,
                        None,
                    )
                    .await
                    .expect("bind attempt");
                state
                    .update_workflow_run_delegation_state(
                        run_id,
                        Some("running".to_string()),
                        None,
                        None,
                    )
                    .await
                    .expect("mark running");
                let (_tok, raw) = state
                    .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
                        workflow_run_id: run_id,
                        workflow_step_run_id: step_id,
                        session_id,
                        task_grant_id,
                        context_packet_id,
                        parent_bridge_token_id: None,
                        attempt_id,
                        worker_id: owner.clone(),
                        adapter_name: "pi".to_string(),
                        allowed_surface: "mcp_bridge".to_string(),
                        ttl_seconds: 600,
                    })
                    .await
                    .expect("create token");
                raw
            })
            .await;

            let (mcp_status, write_resp) = request_value(
                app,
                Request::builder()
                    .method("POST")
                    .uri("/api/runtime-bridge/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {raw_token}"))
                    .header("x-mdn-agents-tenant-id", tenant_id.to_string())
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": idempotency_key,
                            "method": "tools/call",
                            "params": {
                                "name": "forge_tool_file_write",
                                "arguments": {
                                    "path": filename,
                                    "content": "pg wakeup guard payload",
                                    "idempotency_key": idempotency_key
                                }
                            }
                        })
                        .to_string(),
                    ))
                    .expect("valid bridge request"),
            )
            .await;
            assert_eq!(
                mcp_status,
                StatusCode::OK,
                "bridge write failed: {write_resp}"
            );
            let approval_id = Uuid::parse_str(
                write_resp["result"]["structuredContent"]["approval_id"]
                    .as_str()
                    .expect("approval_id"),
            )
            .expect("uuid");
            let tool_call_id = Uuid::parse_str(
                write_resp["result"]["structuredContent"]["tool_call_id"]
                    .as_str()
                    .expect("tool_call_id"),
            )
            .expect("uuid");

            scope_request_tenant_id(tenant_id, async {
                state
                    .park_workflow_step_for_approval(
                        step_id,
                        &owner,
                        attempt_id,
                        1,
                        Some("pi-pg-ref".to_string()),
                        Some("seq:1".to_string()),
                        json!({"status": "waiting_approval"}),
                    )
                    .await
                    .expect("park step for approval");
            })
            .await;

            (run_id, step_id, session_id, approval_id, tool_call_id)
        }
    };

    // Sub-case A: Delegated bridge tool.result and approval settlement re-arm step cleanly
    // in PostgreSQL without ever enqueueing a native session_loop_job.
    let (run_a, step_a, session_a, approval_a, _tool_call_a) =
        spawn_parked_run("pg-wakeup-approve-1", "pg-approved.txt").await;

    scope_request_tenant_id(tenant_id, async {
        state
            .append_event(
                "tool",
                None,
                session_a,
                "tool.result",
                json!({"origin": "delegated_bridge", "status": "ok"}),
            )
            .await
            .expect("append delegated_bridge tool.result");
    })
    .await;

    let (approve_status, approve_body) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/approvals/{approval_a}/approve"),
            json!({"reason": "approved in live Postgres wakeup guard test"}),
        ),
    )
    .await;
    assert_eq!(
        approve_status,
        StatusCode::OK,
        "approve failed: {approve_body}"
    );

    let loop_jobs_rows: Vec<(Uuid, String, String, Option<Uuid>)> = sqlx::query_as(
        "SELECT id, status, reason, trigger_event_id FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2",
    )
    .bind(tenant_id)
    .bind(session_a)
    .fetch_all(&pool)
    .await
    .expect("list session_loop_jobs A");
    let event_rows: Vec<(i64, String, Value)> = sqlx::query_as(
        "SELECT seq, event_type, payload FROM session_events WHERE tenant_id = $1 AND session_id = $2 ORDER BY seq",
    )
    .bind(tenant_id)
    .bind(session_a)
    .fetch_all(&pool)
    .await
    .expect("list session_events A");
    assert_eq!(
        loop_jobs_rows.len(),
        0,
        "Delegated Wakeup Guard SQL trigger must suppress native session_loop_jobs; jobs={loop_jobs_rows:?}, events={event_rows:?}"
    );

    let step_status_a: String = sqlx::query_scalar(
        "SELECT status FROM workflow_step_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(step_a)
    .fetch_one(&pool)
    .await
    .expect("step A status");
    assert_eq!(
        step_status_a, "queued",
        "SQL trigger must re-arm parked waiting_approval step back to queued"
    );

    let delegation_status_a: Option<String> = sqlx::query_scalar(
        "SELECT delegation_status FROM workflow_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(run_a)
    .fetch_one(&pool)
    .await
    .expect("run A delegation_status");
    assert_eq!(
        delegation_status_a.as_deref(),
        Some("resumable"),
        "SQL trigger must mark workflow run delegation_status='resumable'"
    );

    // Sub-case B: ExecutionJob entering outcome_unknown transitions delegation_status='outcome_unknown'
    // and MUST NEVER re-arm the parked step or wake the native session loop.
    let (run_b, step_b, session_b, approval_b, tool_call_b) =
        spawn_parked_run("pg-wakeup-unknown-1", "pg-unknown.txt").await;

    scope_request_tenant_id(tenant_id, async {
        let job_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO execution_jobs
                (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, environment_id, status, attempt_count, max_attempts)
             VALUES ($1, $2, $3, $4, $5, 'file.write', NULL, 'outcome_unknown', 1, 1)",
        )
        .bind(job_id)
        .bind(tenant_id)
        .bind(session_b)
        .bind(approval_b)
        .bind(tool_call_b)
        .execute(&pool)
        .await
        .expect("insert outcome_unknown execution_job");

        state
            .append_event(
                "user",
                Some(approval_b),
                session_b,
                "approval.rejected",
                json!({"approval_id": approval_b, "status": "rejected"}),
            )
            .await
            .expect("append approval.rejected while outcome_unknown exists");
    })
    .await;

    let loop_jobs_b: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2",
    )
    .bind(tenant_id)
    .bind(session_b)
    .fetch_one(&pool)
    .await
    .expect("count session_loop_jobs B");
    assert_eq!(
        loop_jobs_b, 0,
        "outcome_unknown session must never wake native session_loop_jobs"
    );

    let step_status_b: String = sqlx::query_scalar(
        "SELECT status FROM workflow_step_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(step_b)
    .fetch_one(&pool)
    .await
    .expect("step B status");
    assert_eq!(
        step_status_b, "waiting_approval",
        "outcome_unknown must never auto re-arm parked step to queued"
    );

    let delegation_status_b: Option<String> = sqlx::query_scalar(
        "SELECT delegation_status FROM workflow_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(run_b)
    .fetch_one(&pool)
    .await
    .expect("run B delegation_status");
    assert_eq!(
        delegation_status_b.as_deref(),
        Some("outcome_unknown"),
        "SQL trigger must mark workflow run delegation_status='outcome_unknown'"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn agent_cli_and_shell_exec_env_clear_blocks_platform_secrets_and_preserves_explicit_env() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _openai = EnvVarGuard::set("OPENAI_API_KEY", "sk-must-never-leak-openai");
    let _anthropic = EnvVarGuard::set("ANTHROPIC_API_KEY", "sk-ant-must-never-leak");
    let _vault = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "hvs.must-never-leak-vault");
    let _sched = EnvVarGuard::set("MDN_AGENTS_SCHEDULER_TOKEN", "sched-must-never-leak");
    let _db = EnvVarGuard::set("DATABASE_URL", "postgres://must-never-leak-db");
    let _ctrl = EnvVarGuard::set(
        "MDN_AGENTS_KUBERNETES_CONTROLLER_TOKEN",
        "ctrl-must-never-leak",
    );
    let _unlisted = EnvVarGuard::set("CUSTOM_UNLISTED_HOST_SECRET", "unlisted-host-secret");

    let dir = test_workspace_root().join(format!("env-clear-e2e-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create temp test dir");

    // (a) Verify local host shell.exec runs with env_clear() + safe allowlist
    let shell_out = crate::shell_runner::run_shell_command(
        "host",
        &dir,
        "env",
        std::time::Duration::from_secs(5),
    )
    .await
    .expect("run host shell")
    .expect("host shell output");
    assert!(shell_out.status.success());
    let shell_env_text = String::from_utf8_lossy(&shell_out.stdout);
    for leaked_val in [
        "sk-must-never-leak-openai",
        "sk-ant-must-never-leak",
        "hvs.must-never-leak-vault",
        "sched-must-never-leak",
        "postgres://must-never-leak-db",
        "ctrl-must-never-leak",
        "unlisted-host-secret",
    ] {
        assert!(
            !shell_env_text.contains(leaked_val),
            "shell.exec leaked secret value '{leaked_val}' in env output:\n{shell_env_text}"
        );
    }
    assert!(
        shell_env_text.lines().any(|l| l.starts_with("PATH=")),
        "shell.exec must preserve PATH in safe allowlist"
    );

    // (b) Verify agent_cli.exec runs with env_clear() + safe allowlist + explicit config.env & extra_env
    let shim_path = dir.join("env-audit-cli.sh");
    let dump_file = dir.join("cli-env-dump.txt");
    fs::write(
        &shim_path,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\nenv > '{}'\nprintf '{{\"type\":\"result\",\"status\":\"ok\"}}\\n'\n",
            dump_file.display()
        ),
    )
    .expect("write shim");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&shim_path, fs::Permissions::from_mode(0o755)).expect("chmod shim");
    }

    // Direct unit check that strip_platform_secrets_from_command preserves explicit config.env while blocking smuggled platform secrets
    let mut unit_cmd = tokio::process::Command::new("env");
    unit_cmd.env("EXPLICIT_ADAPTER_CONFIG_VAR", "allowed-config-value");
    unit_cmd.env("MDN_AGENTS_VAULT_TOKEN", "attempted-config-smuggle-vault");
    crate::execution::strip_platform_secrets_from_command(&mut unit_cmd);
    let unit_envs: std::collections::HashMap<String, String> = unit_cmd
        .as_std()
        .get_envs()
        .filter_map(|(k, v)| {
            v.map(|val| {
                (
                    k.to_string_lossy().to_string(),
                    val.to_string_lossy().to_string(),
                )
            })
        })
        .collect();
    assert_eq!(
        unit_envs
            .get("EXPLICIT_ADAPTER_CONFIG_VAR")
            .map(String::as_str),
        Some("allowed-config-value")
    );
    assert!(!unit_envs.contains_key("MDN_AGENTS_VAULT_TOKEN"));
    assert!(!unit_envs.contains_key("OPENAI_API_KEY"));

    let _allow_req = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _allowed_profiles =
        EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cli_cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 shim path"),
    );
    let _cli_args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let agents = state.list_agents().await.expect("list agents");
    let session = state
        .create_session(CreateSession {
            agent_id: agents[0].id,
            environment_id: None,
            title: "Env Isolation Test".to_string(),
            message: None,
        })
        .await
        .expect("create session");

    let opts = crate::execution::AgentCliExecutionOptions {
        extra_env: vec![
            (
                "EXPLICIT_ADAPTER_CONFIG_VAR".to_string(),
                "allowed-config-value".to_string(),
            ),
            (
                "EXPLICIT_EXTRA_BRIDGE_VAR".to_string(),
                "allowed-extra-value".to_string(),
            ),
            (
                "MDN_AGENTS_VAULT_TOKEN".to_string(),
                "attempted-config-smuggle-vault".to_string(),
            ),
        ],
        ..Default::default()
    };
    let outcome = crate::execution::run_agent_cli_streaming(
        &state,
        session.id,
        AgentCliRequest {
            profile: "claude_code".to_string(),
            task: "verify-env".to_string(),
            args: vec![],
            timeout_seconds: Some(10),
        },
        opts,
    )
    .await
    .expect("run agent_cli_streaming");
    assert!(matches!(
        outcome,
        crate::execution::AgentCliStreamingOutcome::Completed { .. }
    ));

    let cli_env_text = fs::read_to_string(&dump_file).expect("read cli env dump");
    for leaked_val in [
        "sk-must-never-leak-openai",
        "sk-ant-must-never-leak",
        "hvs.must-never-leak-vault",
        "attempted-config-smuggle-vault",
        "sched-must-never-leak",
        "postgres://must-never-leak-db",
        "ctrl-must-never-leak",
        "unlisted-host-secret",
    ] {
        assert!(
            !cli_env_text.contains(leaked_val),
            "agent_cli.exec leaked secret value '{leaked_val}':\n{cli_env_text}"
        );
    }
    assert!(
        cli_env_text.contains("EXPLICIT_ADAPTER_CONFIG_VAR=allowed-config-value"),
        "agent_cli.exec must preserve explicit config.env"
    );
    assert!(
        cli_env_text.contains("EXPLICIT_EXTRA_BRIDGE_VAR=allowed-extra-value"),
        "agent_cli.exec must preserve explicit extra_env"
    );
    assert!(
        cli_env_text.lines().any(|l| l.starts_with("PATH=")),
        "agent_cli.exec must preserve PATH from safe allowlist"
    );

    let _ = fs::remove_dir_all(&dir);
}
