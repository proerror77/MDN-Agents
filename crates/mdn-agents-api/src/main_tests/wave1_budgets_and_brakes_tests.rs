use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::policy::{
    DEFAULT_POLICY_MAX_CONTEXT_BYTES, DEFAULT_POLICY_MAX_COST_USD_MICROS,
    DEFAULT_POLICY_MAX_DELEGATION_DEPTH, DEFAULT_POLICY_MAX_FAN_OUT_PARALLEL,
    DEFAULT_POLICY_MAX_OUTPUT_TOKENS, DEFAULT_POLICY_MAX_RETRY_ATTEMPTS,
    DEFAULT_POLICY_MAX_RUNTIME_SECONDS, DEFAULT_POLICY_MAX_TOOL_CALLS,
    DEFAULT_POLICY_MAX_TOTAL_TOKENS, DEFAULT_POLICY_MAX_TURNS,
    DEFAULT_POLICY_REPEATED_ERROR_THRESHOLD, HARD_CEILING_MAX_OUTPUT_TOKENS, PolicyDefaults,
};

#[tokio::test]
async fn stage1_policy_yaml_deserializes_with_zero_dropped_fields_and_populated_defaults() {
    let policy_path = format!(
        "{}/../../config/policy.stage1.yaml",
        env!("CARGO_MANIFEST_DIR")
    );
    let policy = load_policy_config(&policy_path)
        .await
        .expect("stage1 policy must deserialize");
    assert_eq!(policy.version, 1);
    assert_eq!(policy.defaults.max_turns, 20);
    assert_eq!(policy.defaults.max_tool_calls, 30);
    assert_eq!(policy.defaults.max_runtime_seconds, 600);
    assert_eq!(policy.defaults.max_rows_returned, 500);
    assert_eq!(policy.defaults.max_shell_runtime_seconds, 120);
    assert_eq!(policy.defaults.max_codex_runtime_seconds, 300);
    assert_eq!(
        policy.defaults.max_output_tokens,
        DEFAULT_POLICY_MAX_OUTPUT_TOKENS
    );
    assert_eq!(
        policy.defaults.max_context_bytes,
        DEFAULT_POLICY_MAX_CONTEXT_BYTES
    );
    assert_eq!(
        policy.defaults.max_cost_usd_micros,
        DEFAULT_POLICY_MAX_COST_USD_MICROS
    );
    assert_eq!(
        policy.defaults.max_total_tokens,
        DEFAULT_POLICY_MAX_TOTAL_TOKENS
    );
    assert_eq!(
        policy.defaults.repeated_error_threshold,
        DEFAULT_POLICY_REPEATED_ERROR_THRESHOLD
    );
    assert_eq!(
        policy.defaults.max_retry_attempts,
        DEFAULT_POLICY_MAX_RETRY_ATTEMPTS
    );
    assert_eq!(
        policy.defaults.max_fan_out_parallel,
        DEFAULT_POLICY_MAX_FAN_OUT_PARALLEL
    );
    assert_eq!(
        policy.defaults.max_delegation_depth,
        DEFAULT_POLICY_MAX_DELEGATION_DEPTH
    );
    assert_eq!(policy.sql_policy.default_mode, "read_only");
    assert_eq!(policy.sql_policy.max_rows, 500);
    assert_eq!(policy.sql_policy.timeout_seconds, 10);
    assert_eq!(policy.sql_policy.allowed_schemas, vec!["generic_demo"]);
    assert_eq!(policy.sandbox_policy.default_mode, "workspace_write");
    assert_eq!(policy.sandbox_policy.network, "disabled");
    assert!(!policy.sandbox_policy.allow_host_mounts);
    assert!(!policy.sandbox_policy.allow_secret_mounts);

    // Legacy policy revisions can carry metadata at the top level.
    let legacy: PolicyConfig = serde_json::from_value(json!({
        "approval_tools": ["shell.exec"],
        "defaults": {"max_turns": 9}
    }))
    .expect("legacy policy revision metadata remains readable");
    assert_eq!(legacy.defaults.max_turns, 9);

    // Unknown budget fields must fail closed rather than silently dropping a limit.
    let unknown_default =
        serde_yaml::from_str::<PolicyConfig>("defaults:\n  silently_ignored: 42\n");
    assert!(
        unknown_default.is_err(),
        "unknown defaults key must fail closed"
    );

    // Non-positive or ceiling-exceeding policy values must fail validate().
    let mut bad_policy = PolicyConfig::default();
    bad_policy.defaults.max_output_tokens = HARD_CEILING_MAX_OUTPUT_TOKENS + 1;
    assert!(bad_policy.validate().is_err());
    bad_policy.defaults.max_output_tokens = DEFAULT_POLICY_MAX_OUTPUT_TOKENS;
    bad_policy.defaults.max_turns = 0;
    assert!(bad_policy.validate().is_err());
}

#[tokio::test]
async fn task_grant_and_standalone_session_inherit_and_enforce_policy_defaults() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("seeded agent");

    // 1. Workflow definition omitting all budget fields inherits PolicyConfig.defaults on root TaskGrant.
    let def_default: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Implicit defaults workflow",
                "entrypoint": "implicit-defaults-workflow",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run_default: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def_default["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let grant_default = state
        .get_task_grant(run_default.root_task_grant_id.expect("root grant"))
        .await
        .expect("grant");
    assert_eq!(grant_default.max_turns, Some(DEFAULT_POLICY_MAX_TURNS));
    assert_eq!(
        grant_default.max_tool_calls,
        Some(DEFAULT_POLICY_MAX_TOOL_CALLS)
    );
    assert_eq!(
        grant_default.max_runtime_seconds,
        Some(DEFAULT_POLICY_MAX_RUNTIME_SECONDS)
    );
    assert_eq!(
        grant_default.max_cost_usd_micros,
        Some(DEFAULT_POLICY_MAX_COST_USD_MICROS)
    );

    // 2. Oversized explicit root_task_grant values are clamped by PolicyConfig.defaults.
    let def_oversized: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Oversized budget workflow",
                "entrypoint": "oversized-budget-workflow",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "max_turns": 9999,
                        "max_tool_calls": 9999,
                        "max_runtime_seconds": 999999,
                        "max_cost_usd_micros": 999999999
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run_oversized: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def_oversized["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let grant_clamped = state
        .get_task_grant(run_oversized.root_task_grant_id.expect("root grant"))
        .await
        .expect("grant");
    assert_eq!(grant_clamped.max_turns, Some(DEFAULT_POLICY_MAX_TURNS));
    assert_eq!(
        grant_clamped.max_tool_calls,
        Some(DEFAULT_POLICY_MAX_TOOL_CALLS)
    );
    assert_eq!(
        grant_clamped.max_runtime_seconds,
        Some(DEFAULT_POLICY_MAX_RUNTIME_SECONDS)
    );
    assert_eq!(
        grant_clamped.max_cost_usd_micros,
        Some(DEFAULT_POLICY_MAX_COST_USD_MICROS)
    );

    // 3. Standalone session (no TaskGrant) still enforces tightened PolicyConfig.defaults turns & tool calls.
    let mut tight_policy = PolicyConfig::default();
    tight_policy.defaults.max_turns = 1;
    tight_policy.defaults.max_tool_calls = 1;
    state
        .activate_runtime_policy(Uuid::new_v4(), tight_policy, 100)
        .await;

    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "standalone policy cap".to_string(),
            message: Some("read README".to_string()),
        })
        .await
        .expect("session");
    // Tool call 1 succeeds; tool call 2 fails closed with policy default tool call cap.
    let _ = execute_tool_invocation(
        &state,
        "file.read",
        ExecuteTool {
            session_id: session.id,
            task_grant_id: None,
            args: json!({"path": "README.md"}),
        },
        ToolInvocationOrigin::ManualRoute,
    )
    .await
    .expect("first tool call allowed");
    let tool_err = execute_tool_invocation(
        &state,
        "file.read",
        ExecuteTool {
            session_id: session.id,
            task_grant_id: None,
            args: json!({"path": "README.md"}),
        },
        ToolInvocationOrigin::ManualRoute,
    )
    .await
    .expect_err("second tool call must exceed policy default");
    assert_eq!(tool_err.status, StatusCode::FORBIDDEN);
    assert!(tool_err.message.contains("tool call budget exceeded"));

    // Turn 1 succeeds (with enough tool-call budget for MockProviderClient's initial turn), Turn 2 fails closed.
    let mut turn_policy = PolicyConfig::default();
    turn_policy.defaults.max_turns = 1;
    turn_policy.defaults.max_tool_calls = 10;
    state
        .activate_runtime_policy(Uuid::new_v4(), turn_policy, 100)
        .await;
    let turn_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "standalone turn cap".to_string(),
            message: Some("just summarize".to_string()),
        })
        .await
        .expect("session");
    let job1 = enqueue_session_loop(&state, turn_session.id, None, "turn 1")
        .await
        .expect("job 1");
    let _ = run_session_loop(&state, &job1)
        .await
        .expect("first turn succeeds");
    let _ = state
        .complete_session_loop_job(job1.id, "session-loop-worker")
        .await;
    // Re-open or ensure idle to attempt a second turn.
    let _ = state
        .set_session_and_primary_thread_status(
            turn_session.id,
            ensure_primary_session_thread(&state, turn_session.id)
                .await
                .unwrap()
                .id,
            SessionStatus::Idle,
            "idle",
        )
        .await;
    let job2 = enqueue_session_loop(&state, turn_session.id, None, "turn 2")
        .await
        .expect("job 2");
    let turn_err = run_session_loop(&state, &job2)
        .await
        .expect_err("second turn must exceed policy default");
    assert_eq!(turn_err.status, StatusCode::FORBIDDEN);
    assert!(turn_err.message.contains("turn budget exceeded"));
}

#[test]
fn workflow_pack_projects_observability_budget_into_root_task_grant_clamped_by_platform_caps() {
    let package_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("packs/ecommerce-tmall");
    let manifest_input =
        std::fs::read_to_string(package_dir.join("package.yaml")).expect("fixture manifest");
    let manifest = workflow_pack::WorkflowPackManifest::from_yaml_str(&manifest_input)
        .expect("manifest parses");
    let workflow = manifest
        .workflows
        .iter()
        .find(|workflow| workflow.id == "product-knowledge-sync")
        .expect("product-knowledge-sync workflow");
    let workflow_file =
        workflow_pack_load_workflow_file(&package_dir, workflow).expect("workflow file");
    let semantic_scopes =
        workflow_pack_workflow_semantic_scopes(&manifest, &workflow_file).expect("semantic scopes");

    let rules = workflow_pack_workflow_handoff_rules(
        &manifest,
        workflow,
        &workflow_file,
        &semantic_scopes,
        &package_dir,
    )
    .expect("handoff rules");
    let root_grant = &rules["root_task_grant"];
    // Pack declares max_turns=12, max_tool_calls=24, max_runtime_seconds=900, max_cost_usd_micros=5_000_000.
    // Platform default max_runtime_seconds=600 clamps 900 -> 600!
    assert_eq!(root_grant["max_turns"], json!(12));
    assert_eq!(root_grant["max_tool_calls"], json!(24));
    assert_eq!(root_grant["max_runtime_seconds"], json!(600));
    assert_eq!(root_grant["max_cost_usd_micros"], json!(5_000_000));

    // Also verify max_tokens projection and tightening by stricter platform defaults.
    let mut custom_file = workflow_file.clone();
    if let Some(obs) = custom_file.observability.as_mut()
        && let Some(budget) = obs.budget.as_mut()
    {
        budget.max_turns = Some(999);
        budget.max_tokens = Some(42_000);
    }
    let strict_defaults = PolicyDefaults {
        max_turns: 8,
        max_total_tokens: 30_000,
        ..PolicyDefaults::default()
    };
    let clamped_rules = workflow_pack_workflow_handoff_rules_with_policy_defaults(
        &manifest,
        workflow,
        &custom_file,
        &semantic_scopes,
        &package_dir,
        &strict_defaults,
    )
    .expect("clamped handoff rules");
    assert_eq!(clamped_rules["root_task_grant"]["max_turns"], json!(8));
    assert_eq!(
        clamped_rules["root_task_grant"]["max_tokens"],
        json!(30_000)
    );
}

async fn spawn_mock_openai_server(
    captured_bodies: Arc<tokio::sync::Mutex<Vec<Value>>>,
    call_counter: Arc<AtomicUsize>,
    response_body: Value,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let router = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |axum::Json(payload): axum::Json<Value>| {
            let captured = captured_bodies.clone();
            let counter = call_counter.clone();
            let body = response_body.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                captured.lock().await.push(payload);
                axum::Json(body)
            }
        }),
    );
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    (addr, handle)
}

#[tokio::test]
async fn env_fallback_provider_enforces_budgets_and_injects_bounded_max_tokens() {
    let _lock = env_lock().lock().expect("env lock");
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let response_body = json!({
        "choices": [{
            "message": {
                "content": "all done",
                "tool_calls": []
            }
        }],
        "usage": {
            "prompt_tokens": 50,
            "completion_tokens": 20,
            "total_tokens": 70
        }
    });
    let (addr, server) =
        spawn_mock_openai_server(captured.clone(), calls.clone(), response_body).await;
    let _base_url = EnvVarGuard::set("MDN_AGENTS_PROVIDER_BASE_URL", &format!("http://{addr}"));
    let _api_key = EnvVarGuard::set("MDN_AGENTS_PROVIDER_API_KEY", "test-env-key");
    let _daily_limit = EnvVarGuard::set("MDN_AGENTS_PROVIDER_DAILY_REQUEST_LIMIT", "1");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("seeded agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "env fallback budget test".to_string(),
            message: Some("hello".to_string()),
        })
        .await
        .expect("session");

    let job1 = enqueue_session_loop(&state, session.id, None, "turn 1")
        .await
        .expect("job 1");
    let _ = run_session_loop(&state, &job1)
        .await
        .expect("turn 1 succeeds");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Verify outgoing OpenAI request included bounded max_tokens.
    let bodies = captured.lock().await;
    assert_eq!(bodies.len(), 1);
    assert_eq!(
        bodies[0]["max_tokens"],
        json!(DEFAULT_POLICY_MAX_OUTPUT_TOKENS)
    );
    drop(bodies);

    // Turn 2 must be blocked by env-fallback daily request budget BEFORE calling mock OpenAI!
    let job2 = enqueue_session_loop(&state, session.id, None, "turn 2")
        .await
        .expect("job 2");
    let err = run_session_loop(&state, &job2)
        .await
        .expect_err("env fallback daily budget must block second call");
    assert_eq!(err.status, StatusCode::FORBIDDEN);
    assert!(err.message.contains("exceeded daily request budget 1"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "upstream mock OpenAI must NOT receive a second request"
    );

    // Also verify pre-call serialized prompt byte budget fails closed before issuing HTTP request.
    let client =
        OpenAiCompatibleProviderClient::from_parts(format!("http://{addr}"), "test-key", "gpt-5.5")
            .expect("client")
            .with_budget_limits(99_999, 1024);
    let mut oversized_ctx = build_harness_context(&state, session.id, None, None)
        .await
        .expect("context");
    oversized_ctx.last_user_message = Some("x".repeat(4096));
    oversized_ctx.max_context_bytes = Some(1024);
    let err = client
        .complete(oversized_ctx)
        .await
        .expect_err("oversized context must fail closed pre-call");
    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("exceeded byte budget"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "oversized prompt must never hit upstream HTTP"
    );

    server.abort();
}

#[tokio::test]
async fn utf8_truncation_and_harness_context_byte_cap_fuzz_cjk_and_4byte_emoji() {
    let mixed = "abcé中文测试数据🚀🔥🧪💥日本語テスト🎉🌟end";
    for max_bytes in 0..=mixed.len() + 32 {
        let boundary = crate::session_loop_runtime::utf8_floor_char_boundary(mixed, max_bytes);
        assert!(mixed.is_char_boundary(boundary));
        assert!(boundary <= max_bytes);

        let (truncated, _) = crate::session_loop_runtime::truncate_utf8_str_bytes(mixed, max_bytes);
        assert!(
            truncated.len() <= max_bytes,
            "max_bytes={max_bytes}, got len={}",
            truncated.len()
        );
        assert!(std::str::from_utf8(truncated.as_bytes()).is_ok());

        let (bounded_json, _) = crate::session_loop_runtime::bound_harness_json_value(
            &json!({"msg": mixed}),
            max_bytes,
        );
        let roundtrip = serde_json::to_string(&bounded_json).expect("valid json");
        assert!(std::str::from_utf8(roundtrip.as_bytes()).is_ok());
    }

    // End-to-end build_harness_context with huge multi-byte payloads across ALL previously unbounded fields.
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let mut tight_policy = PolicyConfig::default();
    tight_policy.defaults.max_context_bytes = 16 * 1024;
    state
        .activate_runtime_policy(Uuid::new_v4(), tight_policy, 100)
        .await;
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");
    let huge_utf8 = "中文数据🚀🔥🧪".repeat(8000);
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "utf8 context truncation".to_string(),
            message: Some(huge_utf8.clone()),
        })
        .await
        .expect("session");
    for i in 0..12 {
        state
            .append_event(
                "user",
                None,
                session.id,
                "user.custom_tool_result",
                json!({"idx": i, "blob": huge_utf8}),
            )
            .await
            .expect("custom tool result");
        state
            .append_event(
                "user",
                None,
                session.id,
                "session.goal.updated",
                json!({"idx": i, "goal": huge_utf8}),
            )
            .await
            .expect("goal event");
    }

    let ctx = build_harness_context(&state, session.id, None, None)
        .await
        .expect("build bounded context");
    let serialized = serde_json::to_string(&ctx).expect("valid JSON");
    assert!(
        serialized.len() <= 16 * 1024,
        "serialized HarnessContext len {} exceeded 16 KiB cap",
        serialized.len()
    );
    assert!(
        ctx.truncation_metadata
            .as_ref()
            .and_then(|m| m.get("truncated"))
            .and_then(Value::as_bool)
            == Some(true),
        "expected explicit truncation_metadata"
    );
}

#[tokio::test]
async fn session_loop_stall_circuit_breaker_trips_at_threshold_3_and_blocks_call_4() {
    let _lock = env_lock().lock().expect("env lock");
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    // Return 4 identical failing tool calls in one turn (with reordered keys to verify canonical hashing!).
    let response_body = json!({
        "choices": [{
            "message": {
                "content": null,
                "tool_calls": [
                    {"id": "c1", "type": "function", "function": {"name": "sql.query", "arguments": "{\"sql\":\"DROP TABLE users\",\"a\":1,\"b\":2}"}},
                    {"id": "c2", "type": "function", "function": {"name": "sql.query", "arguments": "{\"b\":2,\"sql\":\"DROP TABLE users\",\"a\":1}"}},
                    {"id": "c3", "type": "function", "function": {"name": "sql.query", "arguments": "{\"a\":1,\"b\":2,\"sql\":\"DROP TABLE users\"}"}},
                    {"id": "c4", "type": "function", "function": {"name": "sql.query", "arguments": "{\"sql\":\"DROP TABLE users\",\"a\":1,\"b\":2}"}}
                ]
            }
        }],
        "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30}
    });
    let (addr, server) =
        spawn_mock_openai_server(captured.clone(), calls.clone(), response_body).await;
    let _base_url = EnvVarGuard::set("MDN_AGENTS_PROVIDER_BASE_URL", &format!("http://{addr}"));
    let _api_key = EnvVarGuard::set("MDN_AGENTS_PROVIDER_API_KEY", "test-key");
    let _daily_limit = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_DAILY_REQUEST_LIMIT");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "session loop stall breaker".to_string(),
            message: Some("read missing file".to_string()),
        })
        .await
        .expect("session");

    // Pre-populate 2 prior identical failures (simulating turns 1 & 2); turn 3 must trip at 3 and block call #4.
    for _ in 0..2 {
        let _ = execute_tool_invocation(
            &state,
            "sql.query",
            ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({"b": 2, "a": 1, "sql": "DROP TABLE users"}),
            },
            ToolInvocationOrigin::SessionLoop,
        )
        .await
        .expect_err("non-readonly SQL fails");
    }

    let job = enqueue_session_loop(&state, session.id, None, "turn 3")
        .await
        .expect("job");
    let err = run_session_loop(&state, &job)
        .await
        .expect_err("3rd consecutive identical failure must trip stall breaker");
    assert_eq!(err.status, StatusCode::CONFLICT);
    assert!(err.message.contains("loop_stall_circuit_broken"));

    // Only 3 tool calls total (2 prior + 1 on turn 3); call #4 was never executed!
    let recorded_calls = state
        .list_tool_calls(Some(session.id))
        .await
        .expect("calls");
    assert_eq!(recorded_calls.len(), 3);
    assert_eq!(
        state.get_session(session.id).await.expect("session").status,
        SessionStatus::Failed
    );
    let events = state.list_events(session.id).await.expect("events");
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "loop_stall_circuit_broken"),
        "must emit loop_stall_circuit_broken event"
    );

    server.abort();
}

#[tokio::test]
async fn runtime_bridge_mcp_repeated_failure_breaker_short_circuits_with_incrementing_rpc_ids() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");

    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bridge stall breaker workflow",
                "entrypoint": "bridge-stall-breaker",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "max_turns": 10,
                        "max_tool_calls": 20,
                        "tool_scope": {"read": ["sql.query"], "write": [], "external_write": []}
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let root_grant_id = run.root_task_grant_id.expect("root grant");
    let context_packet: ContextPacket = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/sessions/{}/context-packet",
                run.primary_session_id
            ))
            .header("x-mdn-agents-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step = state
        .create_workflow_step_run(WorkflowStepRun {
            id: Uuid::new_v4(),
            workflow_run_id: run.id,
            step_key: "delegated".to_string(),
            step_type: "agent".to_string(),
            agent_id: Some(agent.id),
            agent_version_id: None,
            session_id: Some(run.primary_session_id),
            thread_id: None,
            handoff_id: None,
            task_grant_id: Some(root_grant_id),
            environment_id: None,
            status: "running".to_string(),
            input_payload: json!({}),
            output_payload: json!({}),
            artifact_ids: Vec::new(),
            approval_ids: Vec::new(),
            tool_call_ids: Vec::new(),
            claimed_by_worker: Some("bridge-worker-1".to_string()),
            claim_owner_version: 1,
            lease_expires_at: Some(Utc::now() + chrono::Duration::minutes(5)),
            context_packet_id: Some(context_packet.id),
            external_run_ref: None,
            runtime_event_cursor: None,
            resume_after_event_seq: None,
            active_attempt_id: Some(Uuid::new_v4()),
            started_at: Some(Utc::now()),
            completed_at: None,
            scheduled_at: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        })
        .await
        .expect("step");
    let attempt_id = step.active_attempt_id.unwrap();
    let (_token, raw_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run.id,
            workflow_step_run_id: step.id,
            session_id: run.primary_session_id,
            task_grant_id: root_grant_id,
            context_packet_id: context_packet.id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: "bridge-worker-1".to_string(),
            adapter_name: "pi".to_string(),
            allowed_surface: "mcp".to_string(),
            ttl_seconds: 300,
        })
        .await
        .expect("bridge token");
    let auth_header = format!("Bearer {raw_token}");

    for rpc_id in 1..=4 {
        // Alternate argument key order & increment JSON-RPC req.id each time!
        let arguments = if rpc_id % 2 == 0 {
            json!({"extra": 1, "sql": "DROP TABLE users"})
        } else {
            json!({"sql": "DROP TABLE users", "extra": 1})
        };
        let resp: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/runtime-bridge/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "method": "tools/call",
                    "params": {
                        "name": "forge_tool_sql_query",
                        "arguments": arguments
                    }
                }),
                &[("authorization", &auth_header)],
            ),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let structured = &resp["result"]["structuredContent"];
        if rpc_id < 3 {
            assert_eq!(structured["circuit_broken"], json!(false));
        } else {
            assert_eq!(structured["circuit_broken"], json!(true));
            assert_eq!(structured["retryable"], json!(false));
            assert_eq!(structured["reason"], json!("repeated_identical_tool_error"));
        }
    }

    // Crucial proof: call #4 was short-circuited BEFORE execute_tool_invocation_with_id!
    let tool_calls = state
        .list_tool_calls(Some(run.primary_session_id))
        .await
        .expect("tool calls");
    assert_eq!(
        tool_calls.len(),
        3,
        "call #4 must NOT hit underlying tool execution"
    );
}

#[tokio::test]
async fn workflow_retry_classifier_and_hard_ceilings_fail_closed() {
    // 1. Unit tests for strict retryable error allowlist.
    for transient in [
        json!({"http_status": 503, "error": "Service Unavailable"}),
        json!({"http_status": 502, "error": "Bad Gateway"}),
        json!({"http_status": 408, "error": "Request Timeout"}),
    ] {
        assert!(
            workflow_step_failure_is_transient(&transient),
            "expected retryable for {transient}"
        );
    }
    for deterministic in [
        json!({"http_status": 429, "error": "Too Many Requests"}),
        json!({"error": "upstream timeout waiting for response"}),
        json!({"http_status": 503, "retryable": false}),
        json!({"http_status": 503, "circuit_broken": true}),
        json!({"http_status": 400, "error": "Bad Request"}),
        json!({"http_status": 401, "error": "Unauthorized"}),
        json!({"http_status": 403, "error": "Forbidden"}),
        json!({"http_status": 404, "error": "Not Found"}),
        json!({"http_status": 409, "error": "Conflict: link cardinality exceeded"}),
        json!({"http_status": 422, "error": "Unprocessable Entity"}),
        json!({"error": "task grant turn budget exhausted"}),
        json!({"error": "kill_switch engaged"}),
        json!({"error": "loop_stall_circuit_broken: repeated identical tool error"}),
        json!({"error": "approval rejected by reviewer"}),
        json!({"error": "schema validation failed"}),
        json!({"error": "something unspecified went wrong"}),
    ] {
        assert!(
            !workflow_step_failure_is_transient(&deterministic),
            "expected non-retryable for {deterministic}"
        );
    }

    // 2. Hard ceilings on workflow definitions (max_attempts > 5, max_parallel > 16).
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");

    let (status_retry, err_retry) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Excessive retries",
                "entrypoint": "excessive-retries",
                "default_agent_id": agent.id,
                "step_graph": {
                    "steps": [{"key": "s1", "type": "agent", "start": true, "retry": {"max_attempts": 6}}]
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status_retry, StatusCode::BAD_REQUEST);
    assert!(
        err_retry["error"]
            .as_str()
            .unwrap_or_default()
            .contains("cannot exceed platform ceiling 5")
    );

    let (status_fanout, err_fanout) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Excessive fanout",
                "entrypoint": "excessive-fanout",
                "default_agent_id": agent.id,
                "step_graph": {
                    "fan_out": {"max_parallel": 17},
                    "steps": [{"key": "s1", "type": "agent", "start": true}]
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status_fanout, StatusCode::BAD_REQUEST);
    assert!(
        err_fanout["error"]
            .as_str()
            .unwrap_or_default()
            .contains("cannot exceed platform ceiling 16")
    );

    // 3. Integration: 409 fails terminally with 0 retries while 503 retries up to max_attempts.
    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Classified retry workflow",
                "entrypoint": "classified-retry-workflow",
                "default_agent_id": agent.id,
                "step_graph": {
                    "fan_out": {"max_parallel": 16},
                    "steps": [{"key": "work", "type": "agent", "start": true, "retry": {"max_attempts": 3}}]
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Run A: HTTP 409 Conflict -> 0 retries, immediate terminal failure.
    let run_409: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let steps_409 = state
        .list_workflow_step_runs(run_409.id)
        .await
        .expect("steps");
    let _: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/workflow-step-runs/{}", steps_409[0].id),
            json!({
                "status": "failed",
                "output_payload": {"http_status": 409, "error": "409 Conflict"}
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let steps_after_409 = state
        .list_workflow_step_runs(run_409.id)
        .await
        .expect("steps");
    assert_eq!(
        steps_after_409.len(),
        1,
        "409 must NOT spawn any retry step"
    );
    assert_eq!(
        state
            .get_workflow_run(run_409.id)
            .await
            .expect("run")
            .status,
        "failed"
    );

    // A 503 from a started attempt is ambiguous and must not replay.
    let started_run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let started_step = state
        .list_workflow_step_runs(started_run.id)
        .await
        .unwrap()
        .remove(0);
    let path = format!("/api/workflow-step-runs/{}", started_step.id);
    for input in [
        json!({"status": "running"}),
        json!({"status": "failed", "output_payload": {
            "http_status": 503, "retryable": true, "error": "upstream response lost"
        }}),
    ] {
        let _: Value = request_json(
            app.clone(),
            json_request_with_headers("PATCH", &path, input, &[("x-mdn-agents-roles", "operator")]),
        )
        .await;
    }
    assert_eq!(
        state
            .list_workflow_step_runs(started_run.id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        state.get_workflow_run(started_run.id).await.unwrap().status,
        "failed"
    );

    // Attach a single valid reference per failure so each evidence field independently blocks replay.
    for field in [
        "artifact_ids",
        "approval_ids",
        "tool_call_ids",
        "worker_execution",
    ] {
        let run: WorkflowRun = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-runs",
                json!({"workflow_definition_id": def["id"]}),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        let mut step = state
            .list_workflow_step_runs(run.id)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(step.status, "queued");
        let evidence_id = Uuid::new_v4();
        let mut input = json!({"status": "failed", "output_payload": {"http_status": 503}});
        let now = Utc::now();
        match field {
            "artifact_ids" => {
                state
                    .insert_artifact(Artifact {
                        id: evidence_id,
                        session_id: run.primary_session_id,
                        artifact_type: "json".into(),
                        name: "attempt.json".into(),
                        path: None,
                        content: json!({}),
                        created_at: now,
                    })
                    .await
                    .unwrap();
            }
            "approval_ids" => {
                state
                    .insert_approval(Approval {
                        id: evidence_id,
                        session_id: run.primary_session_id,
                        tool_call_id: None,
                        action: "manual.review".into(),
                        risk_level: "low".into(),
                        reason: "synthetic review".into(),
                        evidence: json!({}),
                        decision_payload: json!({}),
                        status: "pending".into(),
                        expires_at: None,
                        created_at: now,
                        decided_at: None,
                    })
                    .await
                    .unwrap();
            }
            "tool_call_ids" => {
                state
                    .insert_tool_call(ToolCall {
                        id: evidence_id,
                        session_id: run.primary_session_id,
                        event_id: None,
                        tool_name: "file.read".into(),
                        args: json!({}),
                        task_grant_id: run.root_task_grant_id,
                        normalized_args_hash: None,
                        target_binding: json!({}),
                        status: "completed".into(),
                        risk_level: "low".into(),
                        policy_decision: json!({}),
                        result: Some(json!({})),
                        error: None,
                        started_at: Some(now),
                        completed_at: Some(now),
                        created_at: now,
                    })
                    .await
                    .unwrap();
            }
            "worker_execution" => {
                step.output_payload[field] = json!({"worker_id": "synthetic-worker"});
                state.update_workflow_step_run(step.clone()).await.unwrap();
            }
            _ => unreachable!(),
        }
        if field != "worker_execution" {
            input[field] = json!([evidence_id]);
        }
        let updated: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "PATCH",
                &format!("/api/workflow-step-runs/{}", step.id),
                input,
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        let persisted = state.list_workflow_step_runs(run.id).await.unwrap();
        assert_eq!(persisted.len(), 1, "{field} must prevent a retry");
        assert_eq!(persisted[0].status, "failed");
        assert_eq!(
            state.get_workflow_run(run.id).await.unwrap().status,
            "failed"
        );
        let persisted = serde_json::to_value(&persisted[0]).unwrap();
        if field == "worker_execution" {
            let marker = &step.output_payload[field];
            assert_eq!(&updated["output_payload"][field], marker);
            assert_eq!(&persisted["output_payload"][field], marker);
        } else {
            assert_eq!(updated[field], json!([evidence_id]));
            assert_eq!(persisted[field], json!([evidence_id]));
        }
    }

    // A 503 before a native step was claimed can safely schedule another attempt.
    let run_503: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let steps_503 = state
        .list_workflow_step_runs(run_503.id)
        .await
        .expect("steps");
    let _: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/workflow-step-runs/{}", steps_503[0].id),
            json!({
                "status": "failed",
                "output_payload": {"http_status": 503, "error": "503 Service Unavailable"}
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let steps_after_503 = state
        .list_workflow_step_runs(run_503.id)
        .await
        .expect("steps");
    assert_eq!(steps_after_503.len(), 2, "503 must spawn retry attempt 2");
    assert_eq!(
        state
            .get_workflow_run(run_503.id)
            .await
            .expect("run")
            .status,
        "running"
    );
}

#[tokio::test]
async fn delegation_depth_cap_and_limit_within_parent_clamp_none_parent() {
    // Legacy omitted limits inherit the platform ceiling. A tighter parent still denies expansion.
    assert!(limit_within_parent_or_default::<i32>(None, None, 20));
    assert!(!limit_within_parent_or_default::<i32>(None, Some(21), 20));
    assert!(limit_within_parent_or_default::<i32>(None, Some(20), 20));
    assert!(limit_within_parent_or_default::<i32>(
        Some(10),
        Some(10),
        20
    ));
    assert!(!limit_within_parent_or_default::<i32>(
        Some(10),
        Some(11),
        20
    ));

    // 2. Delegation depth cap (default = 3): depth 1, 2, 3 succeed; depth 4 fails closed (403).
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");

    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Delegation depth test",
                "entrypoint": "delegation-depth-test",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let mut parent_id = run.root_task_grant_id.expect("root grant");
    let mut legacy = state.get_task_grant(parent_id).await.unwrap();
    legacy.max_turns = None;
    legacy.turns_used = 2;
    let defaults = PolicyDefaults::default();
    let remaining = task_grant_remaining_budgets(&legacy, legacy.created_at, &defaults).unwrap();
    assert_eq!(remaining.max_turns, Some(defaults.max_turns - 2));
    assert!(!limit_within_parent_or_default(
        remaining.max_turns,
        None,
        defaults.max_turns
    ));
    for depth in 1..=3 {
        let child: TaskGrant = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-runs/{}/task-grants", run.id),
                json!({
                    "parent_grant_id": parent_id,
                    "session_id": run.primary_session_id,
                    "grantee_agent_id": agent.id,
                    "objective": format!("depth {depth}"),
                    "risk_level": "low"
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert!(child.max_turns.is_some());
        parent_id = child.id;
    }
    let (status_4, err_4) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/task-grants", run.id),
            json!({
                "parent_grant_id": parent_id,
                "session_id": run.primary_session_id,
                "grantee_agent_id": agent.id,
                "objective": "depth 4 must fail",
                "risk_level": "low"
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(status_4, StatusCode::FORBIDDEN);
    assert!(
        err_4["error"]
            .as_str()
            .unwrap_or_default()
            .contains("delegation depth 4 exceeds maximum allowed depth 3")
    );
}

#[tokio::test]
async fn session_loop_job_expired_lease_respects_max_attempts_and_transitions_to_failed() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "lease reclaim exhaustion".to_string(),
            message: None,
        })
        .await
        .expect("session");
    let job = state
        .enqueue_session_loop_job(session.id, None, "test reclaim")
        .await
        .expect("enqueue");
    assert_eq!(job.max_attempts, 3);

    // Claim 3 times by expiring the lease after each attempt.
    for attempt in 1..=3 {
        let running = state
            .start_session_loop_job(job.id, &format!("worker-{attempt}"))
            .await
            .expect("claim attempt");
        assert_eq!(running.attempt_count, attempt);
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store");
        };
        inner
            .write()
            .await
            .session_loop_jobs
            .get_mut(&job.id)
            .expect("job")
            .lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(5));
    }

    // 4th reclaim attempt MUST NOT resurrect the job; it must transition cleanly to Failed!
    let err = state
        .start_session_loop_job(job.id, "worker-4")
        .await
        .expect_err("exhausted expired job must not be reclaimed");
    assert_eq!(err.status, StatusCode::NOT_FOUND);
    assert!(
        err.message
            .contains("session_loop_job_max_attempts_exceeded")
    );

    let failed = state.get_session_loop_job(job.id).await.expect("job");
    assert_eq!(failed.status, SessionLoopJobStatus::Failed);
    assert_eq!(failed.attempt_count, 3);
    assert_eq!(
        failed.last_error.as_deref(),
        Some("session_loop_job_max_attempts_exceeded")
    );
    assert!(failed.completed_at.is_some());
    assert!(failed.lease_expires_at.is_none());
}

#[tokio::test]
async fn execution_job_retry_sets_exponential_backoff_and_prevents_early_claim() {
    let _lock = env_lock().lock().expect("env lock");
    assert_eq!(
        execution_queue::execution_job_retry_backoff_duration_with_bounds(1, 2_000, 300_000),
        chrono::Duration::milliseconds(2_000)
    );
    assert_eq!(
        execution_queue::execution_job_retry_backoff_duration_with_bounds(2, 2_000, 300_000),
        chrono::Duration::milliseconds(4_000)
    );
    assert_eq!(
        execution_queue::execution_job_retry_backoff_duration_with_bounds(3, 2_000, 300_000),
        chrono::Duration::milliseconds(8_000)
    );
    assert_eq!(
        execution_queue::execution_job_retry_backoff_duration_with_bounds(20, 2_000, 300_000),
        chrono::Duration::milliseconds(300_000)
    );

    let _base = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_BASE_MS", "200");
    let _max = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_MAX_MS", "5000");
    let queue = ExecutionQueue::default();
    let job = queue
        .enqueue(ExecutionJobRequest {
            session_id: Uuid::new_v4(),
            environment_id: None,
            approval_id: Uuid::new_v4(),
            tool_call_id: Uuid::new_v4(),
            tool_name: "shell.exec".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue");
    assert!(job.available_at.is_none());

    let started = queue.start(job.id, "worker-1").await.expect("start");
    let finalizing = queue
        .begin_finalizing_started(
            job.id,
            "worker-1",
            started.claim_generation,
            Some("transient 503"),
            json!({"stage": "tool_execution"}),
        )
        .await
        .expect("begin finalizing");
    let requeued = queue
        .finish_finalizing_started(job.id, "worker-1", finalizing.claim_generation, true)
        .await
        .expect("requeue with backoff");
    assert_eq!(requeued.status, ExecutionJobStatus::Queued);
    assert!(
        requeued.available_at.is_some_and(|at| at > Utc::now()),
        "requeued retryable job must have future available_at"
    );

    // Early claim BEFORE available_at MUST fail closed!
    let early_err = queue
        .start(job.id, "worker-2")
        .await
        .expect_err("backed-off execution job must not be claimed early");
    assert_eq!(early_err.status, StatusCode::NOT_FOUND);

    // Wait past the 200ms backoff window and verify claim succeeds cleanly.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let reclaimed = queue
        .start(job.id, "worker-2")
        .await
        .expect("claim after backoff expires");
    assert_eq!(reclaimed.attempt_count, 2);
    assert!(reclaimed.available_at.is_none());
}

#[tokio::test]
#[ignore]
async fn postgres_session_loop_job_lease_reclaim_and_execution_job_retry_backoff() {
    let _lock = env_lock().lock().expect("env lock");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect test postgres");
    run_migrations(&pool).await.expect("run migrations");
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id)
        .await
        .expect("seed tenant");
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "postgres wave1 lease and backoff".to_string(),
            message: None,
        })
        .await
        .expect("session");

    // 1. Verify session_loop_jobs lease reclaim stops at max_attempts and transitions to failed.
    let loop_job = state
        .enqueue_session_loop_job(session.id, None, "pg lease test")
        .await
        .expect("enqueue loop job");
    for attempt in 1..=3 {
        let running = state
            .start_session_loop_job(loop_job.id, &format!("pg-worker-{attempt}"))
            .await
            .expect("claim loop job");
        assert_eq!(running.attempt_count, attempt);
        sqlx::query(
            "UPDATE session_loop_jobs SET lease_expires_at = now() - interval '10 seconds' WHERE id = $1",
        )
        .bind(loop_job.id)
        .execute(&pool)
        .await
        .expect("expire lease");
    }
    let err = state
        .start_session_loop_job(loop_job.id, "pg-worker-4")
        .await
        .expect_err("exhausted expired session_loop_job must not be reclaimed");
    assert!(
        err.message
            .contains("session_loop_job_max_attempts_exceeded")
    );
    let failed_loop = state
        .get_session_loop_job(loop_job.id)
        .await
        .expect("loop job");
    assert_eq!(failed_loop.status, SessionLoopJobStatus::Failed);
    assert_eq!(failed_loop.attempt_count, 3);
    assert_eq!(
        failed_loop.last_error.as_deref(),
        Some("session_loop_job_max_attempts_exceeded")
    );

    // 2. Verify execution_jobs 0099 available_at exponential backoff blocks premature claim in Postgres.
    let _base = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_BASE_MS", "300");
    let _max = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_MAX_MS", "5000");
    let approval_id = Uuid::new_v4();
    let tool_call_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, status, risk_level, policy_decision)
         VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, 'waiting_approval', 'high', '{}'::jsonb)",
    )
    .bind(tool_call_id)
    .bind(state.tenant_id)
    .bind(session.id)
    .execute(&pool)
    .await
    .expect("insert tool_call");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'shell.exec', 'high', 'test', 'approved')",
    )
    .bind(approval_id)
    .bind(state.tenant_id)
    .bind(session.id)
    .bind(tool_call_id)
    .execute(&pool)
    .await
    .expect("insert approval");

    let exec_job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: session.id,
            environment_id: None,
            approval_id,
            tool_call_id,
            tool_name: "shell.exec".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue exec job");
    let started = state
        .execution_queue
        .start(exec_job.id, "pg-exec-worker-1")
        .await
        .expect("start exec job");
    let finalizing = state
        .execution_queue
        .begin_finalizing_started(
            exec_job.id,
            "pg-exec-worker-1",
            started.claim_generation,
            Some("transient 503"),
            json!({"stage": "tool_execution"}),
        )
        .await
        .expect("begin finalizing");
    let requeued = state
        .execution_queue
        .finish_finalizing_started(
            exec_job.id,
            "pg-exec-worker-1",
            finalizing.claim_generation,
            true,
        )
        .await
        .expect("requeue with backoff");
    assert_eq!(requeued.status, ExecutionJobStatus::Queued);
    assert!(
        requeued.available_at.is_some_and(|at| at > Utc::now()),
        "Postgres requeued execution_job must have future available_at"
    );

    let early_err = state
        .execution_queue
        .start(exec_job.id, "pg-exec-worker-2")
        .await
        .expect_err("Postgres backed-off execution_job must not be claimed early");
    assert_eq!(early_err.status, StatusCode::NOT_FOUND);

    tokio::time::sleep(Duration::from_millis(350)).await;
    let reclaimed = state
        .execution_queue
        .start(exec_job.id, "pg-exec-worker-2")
        .await
        .expect("Postgres execution_job claimable after backoff");
    assert_eq!(reclaimed.attempt_count, 2);
    assert!(reclaimed.available_at.is_none());

    sqlx::query("UPDATE execution_jobs SET attempt_count=max_attempts, lease_expires_at=now()-interval '1 second' WHERE id=$1")
        .bind(exec_job.id).execute(&pool).await.unwrap();
    let app = build_router(state.clone());
    let request = || {
        json_request_with_headers(
            "POST",
            &format!("/api/execution-jobs/{}/run", exec_job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin,operator,worker"),
                ("x-mdn-agents-worker-id", "pg-http-recovery"),
            ],
        )
    };
    let settled: execution_queue::ExecutionJob = request_json(app.clone(), request()).await;
    assert_eq!(settled.status, ExecutionJobStatus::Failed);
    assert_eq!(settled.attempt_count, settled.max_attempts);
    assert_eq!(request_value(app, request()).await.0, StatusCode::NOT_FOUND);
    let events = state.list_events(session.id).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| execution_failure_event_matches_job(event, &settled))
            .count(),
        1
    );
}

#[tokio::test]
async fn stored_session_pricing_and_missing_provider_usage_fail_closed() {
    let _lock = env_lock().lock().unwrap();
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_STORED_BUDGET_KEY", "synthetic");
    let _env_price = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_REQUEST_CENTS", "0");
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr, server) = spawn_mock_openai_server(
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
        calls.clone(),
        json!({"choices":[{"message":{"content":"uncounted output"}}], "usage":null}),
    )
    .await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    state.create_provider(CreateProviderRecord {
        name: "openai-compatible".into(), provider_type: "openai_compatible".into(),
        base_url: Some(format!("http://{addr}")), default_model: None,
        config: json!({"api_key_env":"MDN_AGENTS_TEST_STORED_BUDGET_KEY","pricing":{"per_request_cents":6}}),
    }).await.unwrap();
    let mut policy = PolicyConfig::default();
    policy.defaults.max_cost_usd_micros = 100_000;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
    let agent = state.list_agents().await.unwrap().remove(0);
    let new_session = || {
        state.create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "priced standalone".into(),
            message: Some("read the fixture".into()),
        })
    };

    let session = new_session().await.unwrap();
    state
        .append_event(
            "agent",
            None,
            session.id,
            "llm.request",
            json!({
                "provider":"openai-compatible", "client":"openai-compatible-http"
            }),
        )
        .await
        .unwrap();
    let job = enqueue_session_loop(&state, session.id, None, "historical charge")
        .await
        .unwrap();
    let error = run_session_loop(&state, &job).await.unwrap_err();
    assert!(error.message.contains("session cost budget"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let session = new_session().await.unwrap();
    let job = enqueue_session_loop(&state, session.id, None, "missing usage")
        .await
        .unwrap();
    let error = run_session_loop(&state, &job).await.unwrap_err();
    assert!(error.message.contains("requires provider token usage"));
    let events = state.list_events(session.id).await.unwrap();
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "llm.response" && event.payload["usage"].is_null())
    );
    assert!(!events.iter().any(|event| event.event_type == "agent.plan"));
    assert!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap()
            .iter()
            .any(|audit| audit.action == "provider.usage_missing")
    );

    let error = run_session_loop(&state, &job).await.unwrap_err();
    assert!(
        error
            .message
            .contains("historical provider token usage is unavailable")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn grant_reservations_use_their_session_rollout_cohort() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let app = build_router(state.clone());
    let agent = state.list_agents().await.unwrap().remove(0);
    let mut active = PolicyConfig::default();
    active.defaults.max_turns = 1;
    active.defaults.max_tool_calls = 1;
    let mut staged = active.clone();
    staged.defaults.max_turns = 2;
    staged.defaults.max_tool_calls = 2;
    state
        .activate_runtime_policy(Uuid::new_v4(), active, 100)
        .await;
    state
        .activate_runtime_policy(Uuid::new_v4(), staged, 99)
        .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({"name":"Rollout reservations","entrypoint":"rollout-reservations",
            "default_agent_id":agent.id,"release_state":"released"}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let mut enrolled_grant = None;
    for _ in 0..16 {
        let run: WorkflowRun = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-runs",
                json!({"workflow_definition_id":definition["id"]}),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        if state
            .policy_for_session(run.primary_session_id)
            .await
            .unwrap()
            .defaults
            .max_turns
            == 2
        {
            enrolled_grant = run.root_task_grant_id;
            break;
        }
    }
    let id = enrolled_grant.expect("session in the staged policy cohort");
    assert_eq!(state.get_task_grant(id).await.unwrap().max_turns, Some(2));
    for expected in [1, 2] {
        assert_eq!(
            state.reserve_task_grant_turn(id).await.unwrap().turns_used,
            expected
        );
        assert_eq!(
            state
                .reserve_task_grant_tool_call(id)
                .await
                .unwrap()
                .tool_calls_used,
            expected
        );
    }
    assert_eq!(
        state.reserve_task_grant_turn(id).await.unwrap_err().status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        state
            .reserve_task_grant_tool_call(id)
            .await
            .unwrap_err()
            .status,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn harness_context_reserves_the_full_rendered_prompt_wrapper() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let agent = state.list_agents().await.unwrap().remove(0);
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "tight prompt".into(),
            message: Some("文🙂".repeat(600)),
        })
        .await
        .unwrap();
    let base = build_harness_context(&state, session.id, None, None)
        .await
        .unwrap();
    let wire_bytes = |context: &HarnessContext| {
        serde_json::to_vec(context).unwrap().len()
            + crate::provider::render_harness_system_prompt(&context.system_prompt).len()
    };
    let mut policy = PolicyConfig::default();
    let cap = wire_bytes(&base) - 20;
    policy.defaults.max_context_bytes = cap;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
    let bounded = build_harness_context(&state, session.id, None, None)
        .await
        .unwrap();
    assert!(wire_bytes(&bounded) <= cap);
    assert!(bounded.truncation_metadata.is_some());
}
