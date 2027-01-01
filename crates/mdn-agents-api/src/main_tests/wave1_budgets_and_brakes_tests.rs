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
        .complete_session_loop_job(job1.id, "session-loop-worker", job1.attempt_count)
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
    let package_dir = std::env::temp_dir().join(format!("mdn-budget-pack-{}", Uuid::new_v4()));
    std::fs::create_dir_all(package_dir.join("workflows")).expect("create temp pack dir");
    std::fs::write(
        package_dir.join("package.yaml"),
        r#"
schema_version: workflowpack.mdn-agents.dev/v1
kind: DomainPack
id: synthetic-budget-pack
name: Synthetic Budget Pack
version: 0.1.0
description: verifies observability budget clamping into root TaskGrant
capabilities:
  - budget-sync
semantic_scopes:
  domain_scope: synthetic
  workflow_scope: budget
  share_policy: isolated
workflows:
  - id: knowledge-sync
    path: workflows/knowledge-sync.workflow.yaml
    entry_agent: reader
agents:
  - id: reader
    path: agents/reader.agent.yaml
    role: reader
    tool_scope:
      read: [file.read]
connectors: []
evals: []
release_gates: []
"#,
    )
    .expect("write package.yaml");
    std::fs::write(
        package_dir.join("workflows/knowledge-sync.workflow.yaml"),
        r#"
id: knowledge-sync
entry_agent: reader
semantic_scopes:
  lane_scope: sync
observability:
  owner_team: platform
  slo:
    max_latency_seconds: 120
    success_rate_min: 0.95
  budget:
    max_turns: 12
    max_tool_calls: 24
    max_runtime_seconds: 900
    max_cost_usd_micros: 5000000
steps:
  - agent: reader
    observability:
      step_key: sync-read
      sla_seconds: 60
      emit_metrics: [duration_ms]
"#,
    )
    .expect("write workflow yaml");

    let manifest_input =
        std::fs::read_to_string(package_dir.join("package.yaml")).expect("fixture manifest");
    let manifest = workflow_pack::WorkflowPackManifest::from_yaml_str(&manifest_input)
        .expect("manifest parses");
    let workflow = manifest
        .workflows
        .iter()
        .find(|workflow| workflow.id == "knowledge-sync")
        .expect("knowledge-sync workflow");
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
    let _ = std::fs::remove_dir_all(&package_dir);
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
        if max_bytes >= 1 {
            assert!(
                roundtrip.len() <= max_bytes,
                "bound_harness_json_value exceeded max_bytes={max_bytes}: len={} val={roundtrip}",
                roundtrip.len()
            );
        } else {
            assert_eq!(bounded_json, Value::Null);
        }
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

#[tokio::test]
async fn p0_1_stored_unpriced_openai_compatible_provider_uses_conservative_fallback_pricing() {
    assert_stored_pricing(None, "gpt-5.5-mini", 10_000, 25_000, false).await;
}

#[tokio::test]
async fn r2_model_pricing_and_incomplete_rates_enforce_all_session_budgets() {
    let models = json!({"per_request_cents": 0.0, "models": {
        "gpt-5.5": {"per_1k_prompt_tokens_cents": 0.30, "per_1k_completion_tokens_cents": 1.20}
    }});
    // The pinned model takes precedence even when the provider default has a price.
    assert_stored_pricing(Some(models.clone()), "gpt-5.5", 10_000, 90_000, true).await;
    for pricing in [
        models,
        json!({"per_request_cents": 0.0}),
        json!({"per_1k_prompt_tokens_cents": 0.0}),
        json!({"per_1k_prompt_tokens_cents": 0.0, "per_1k_completion_tokens_cents": 0.0}),
    ] {
        assert_stored_pricing(Some(pricing), "gpt-5.5-mini", 10_000, 25_000, false).await;
    }
    let partial = json!({"per_1k_prompt_tokens_cents": 0.5});
    assert_stored_pricing(Some(partial.clone()), "gpt-5.5-mini", 0, 15_000, false).await;
    assert_stored_pricing(Some(partial), "gpt-5.5-mini", 10_000, 65_000, false).await;
    // Merge model overrides per field, including an intentional free dimension.
    assert_stored_pricing(
        Some(json!({
            "per_1k_prompt_tokens_cents": 0.5, "per_1k_completion_tokens_cents": 1.0,
            "models": {"gpt-5.5-mini": {"per_1k_prompt_tokens_cents": 0.0}}
        })),
        "gpt-5.5-mini",
        10_000,
        50_000,
        true,
    )
    .await;
}

async fn assert_stored_pricing(
    pricing: Option<Value>,
    model: &str,
    prompt_tokens: i64,
    expected_micros: i64,
    configured: bool,
) {
    let _lock = env_lock().lock().expect("env lock");
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_UNPRICED_OPENAI_KEY", "synthetic-key");
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let response_body = json!({
        "choices": [{
            "message": {
                "content": "stored provider turn",
                "tool_calls": []
            }
        }],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": 5_000,
            "total_tokens": prompt_tokens + 5_000
        }
    });
    let (addr, server) =
        spawn_mock_openai_server(captured.clone(), calls.clone(), response_body).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let per_request_micros = pricing
        .as_ref()
        .and_then(|value| value.get("per_request_cents"))
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value > 0.0)
        .map(|cents| (cents * 10_000.0).ceil() as i64)
        .unwrap_or(0);
    let mut config = json!({"api_key_env": "MDN_AGENTS_TEST_UNPRICED_OPENAI_KEY"});
    if let Some(pricing) = pricing {
        config["pricing"] = pricing;
    }
    state
        .create_provider(CreateProviderRecord {
            provider_type: "openai_compatible".to_string(),
            name: "openai-compatible".to_string(),
            base_url: Some(format!("http://{addr}")),
            default_model: Some("gpt-5.5".to_string()),
            config,
        })
        .await
        .expect("create stored provider");
    let default_max_cost_usd_micros = per_request_micros.max(1);
    let mut policy = PolicyConfig::default();
    policy.defaults.max_cost_usd_micros = default_max_cost_usd_micros;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
    let app = build_router(state.clone());
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Pricing test agent", "provider": "openai-compatible", "model": model,
                "tools": ["file.read"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let standalone = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "standalone pricing".to_string(),
            message: Some("run standalone".to_string()),
        })
        .await
        .expect("standalone session");
    let job1 = enqueue_session_loop(&state, standalone.id, None, "turn 1")
        .await
        .expect("job 1");
    let err1 = run_session_loop(&state, &job1)
        .await
        .expect_err("standalone provider must enforce cost cap");
    assert_eq!(err1.status, StatusCode::FORBIDDEN);
    assert!(err1.message.contains("session cost budget exceeded"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Turn 2 must fail closed pre-flight via prior_session_cost_usd_micros without calling upstream.
    let job2 = enqueue_session_loop(&state, standalone.id, None, "turn 2")
        .await
        .expect("job 2");
    let err2 = run_session_loop(&state, &job2)
        .await
        .expect_err("standalone turn 2 must be blocked pre-flight by prior provider cost");
    assert_eq!(err2.status, StatusCode::FORBIDDEN);
    assert!(
        err2.message
            .contains("session cost budget exceeded policy default")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Default-budget workflows charge the same resolved rates to the grant.
    let wf_default: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "P0-1 default budget workflow",
                "entrypoint": "p0-1-default-budget",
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
            json!({"workflow_definition_id": wf_default["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let grant_id = run.root_task_grant_id.expect("root grant");
    assert_eq!(
        state
            .get_task_grant(grant_id)
            .await
            .unwrap()
            .max_cost_usd_micros,
        Some(default_max_cost_usd_micros)
    );
    let wf_job1 = enqueue_session_loop(&state, run.primary_session_id, None, "wf turn 1")
        .await
        .expect("wf job 1");
    let wf_err1 = run_session_loop(&state, &wf_job1)
        .await
        .expect_err("default-budget workflow must debit cost and exceed cap");
    assert_eq!(wf_err1.status, StatusCode::FORBIDDEN);
    assert!(
        wf_err1
            .message
            .contains("task grant cost budget exceeded by provider response")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let grant_after = state.get_task_grant(grant_id).await.unwrap();
    assert_eq!(grant_after.cost_usd_micros_used, expected_micros);

    let wf_job2 = enqueue_session_loop(&state, run.primary_session_id, None, "wf turn 2")
        .await
        .expect("wf job 2");
    let wf_err2 = run_session_loop(&state, &wf_job2)
        .await
        .expect_err("workflow turn 2 must be blocked pre-flight by exhausted grant cost");
    assert_eq!(wf_err2.status, StatusCode::FORBIDDEN);
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    // Explicit budgets reject incomplete rates before a request is sent.
    let wf_explicit: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "P0-1 explicit budget workflow",
                "entrypoint": "p0-1-explicit-budget",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "max_cost_usd_micros": 1
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run_explicit: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": wf_explicit["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let explicit_id = run_explicit.root_task_grant_id.unwrap();
    for turn in 1..=2 {
        let job = enqueue_session_loop(
            &state,
            run_explicit.primary_session_id,
            None,
            "explicit turn",
        )
        .await
        .unwrap();
        let err = run_session_loop(&state, &job).await.unwrap_err();
        assert_eq!(err.status, StatusCode::FORBIDDEN);
        if !configured {
            assert_eq!(
                err.message,
                "task grant cost budget requires a stored provider with pricing"
            );
        } else if turn == 1 {
            assert_eq!(
                err.message,
                "task grant cost budget exceeded by provider response"
            );
        }
        assert_eq!(
            state
                .get_task_grant(explicit_id)
                .await
                .unwrap()
                .cost_usd_micros_used,
            if configured { expected_micros } else { 0 }
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2 + usize::from(configured));
    }
    assert!(
        captured
            .lock()
            .await
            .iter()
            .all(|body| body["model"] == model)
    );
    server.abort();
}

#[tokio::test]
async fn p1_1_http_session_loop_jobs_list_expires_exhausted_lease_and_unblocks_session() {
    let _lock = env_lock().lock().expect("env lock");
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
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
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "p1-1 http worker deadlock regression".to_string(),
            message: Some("run second job".to_string()),
        })
        .await
        .expect("session");

    let job1 = state
        .enqueue_session_loop_job(session.id, None, "exhausted job")
        .await
        .expect("enqueue job1");
    let running1 = state
        .start_session_loop_job(job1.id, "worker-dead")
        .await
        .expect("start job1");
    assert_eq!(running1.attempt_count, 1);
    let job2 = state
        .enqueue_session_loop_job(session.id, None, "queued sibling job")
        .await
        .expect("enqueue job2");
    assert_ne!(job1.id, job2.id);

    // Exhaust job1 at 3/3 attempts with an expired lease.
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store expected");
        };
        let mut guard = inner.write().await;
        let stored = guard.session_loop_jobs.get_mut(&job1.id).unwrap();
        stored.attempt_count = stored.max_attempts;
        stored.lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(60));
    }

    // Polling GET /api/session-loop-jobs as worker must expire job1 to failed so HTTP worker never deadlocks.
    let listed: Vec<SessionLoopJob> = request_json(
        app.clone(),
        Request::builder()
            .uri("/api/session-loop-jobs")
            .header("x-mdn-agents-roles", "worker")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let listed_job1 = listed
        .iter()
        .find(|job| job.id == job1.id)
        .expect("job1 present in list");
    assert_eq!(listed_job1.status, SessionLoopJobStatus::Failed);
    assert_eq!(
        listed_job1.last_error.as_deref(),
        Some("session_loop_job_max_attempts_exceeded")
    );
    assert!(listed_job1.lease_expires_at.is_none());

    // Job 2 must now be claimable and runnable via HTTP POST /api/session-loop-jobs/{id}/run.
    let run_resp: SessionLoopJob = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/session-loop-jobs/{}/run", job2.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin,operator,worker"),
                ("x-mdn-agents-worker-id", "http-worker-2"),
            ],
        ),
    )
    .await;
    assert_eq!(run_resp.id, job2.id);
    assert_eq!(run_resp.status, SessionLoopJobStatus::Completed);

    // Also verify direct start_session_loop_job(job_b) without prior list expires an exhausted sibling.
    let session2 = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "p1-1 direct sibling expiry".to_string(),
            message: Some("direct".to_string()),
        })
        .await
        .expect("session2");
    let job_a = state
        .enqueue_session_loop_job(session2.id, None, "job a")
        .await
        .expect("job_a");
    let _ = state
        .start_session_loop_job(job_a.id, "worker-a")
        .await
        .expect("start job_a");
    let job_b = state
        .enqueue_session_loop_job(session2.id, None, "job b")
        .await
        .expect("job_b");
    assert_ne!(job_a.id, job_b.id);
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store expected");
        };
        let mut guard = inner.write().await;
        let stored = guard.session_loop_jobs.get_mut(&job_a.id).unwrap();
        stored.attempt_count = stored.max_attempts;
        stored.lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(60));
    }
    let started_b = state
        .start_session_loop_job(job_b.id, "worker-b")
        .await
        .expect("direct start of job_b must settle expired exhausted sibling job_a");
    assert_eq!(started_b.status, SessionLoopJobStatus::Running);
    assert_eq!(
        state.get_session_loop_job(job_a.id).await.unwrap().status,
        SessionLoopJobStatus::Failed
    );
}

#[tokio::test]
async fn p1_2_negative_provider_pricing_rejected_and_token_exceeded_debits_grant_cost() {
    let _lock = env_lock().lock().expect("env lock");
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_P1_2_KEY", "synthetic-key");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    // 1. Negative pricing components must be rejected at provider create/update API boundary.
    for bad_pricing in [
        json!({"per_request_cents": -0.5}),
        json!({"per_request_cents": 10.0, "per_1k_prompt_tokens_cents": -1.0}),
        json!({"per_1k_completion_tokens_cents": -0.01}),
        json!({"models": {"gpt-5.5": {"per_1k_prompt_tokens_cents": -0.5}}}),
        json!({"models": {"valid": {"per_request_cents": 1.0}, "unused": {"per_request_cents": -1}}}),
        json!({"models": {"unused": {"per_1k_completion_tokens_cents": "NaN"}}}),
        json!("not-an-object"),
    ] {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/providers",
                json!({
                    "provider_type": "openai_compatible",
                    "name": "bad-pricing-provider",
                    "base_url": "http://127.0.0.1:9999",
                    "config": {
                        "api_key_env": "MDN_AGENTS_TEST_P1_2_KEY",
                        "pricing": bad_pricing
                    }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "invalid pricing {bad_pricing} must be rejected: {body}"
        );
    }

    let valid: ProviderRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/providers",
            json!({
                "provider_type": "openai_compatible",
                "name": "valid-pricing-provider",
                "base_url": "http://127.0.0.1:9999",
                "config": {
                    "api_key_env": "MDN_AGENTS_TEST_P1_2_KEY",
                    "pricing": {"per_request_cents": 1.0}
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (patch_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/providers/{}", valid.id),
            json!({
                "provider_type": "openai_compatible",
                "name": "valid-pricing-provider",
                "base_url": "http://127.0.0.1:9999",
                "config": {
                    "api_key_env": "MDN_AGENTS_TEST_P1_2_KEY",
                    "pricing": {
                        "per_request_cents": 10.0,
                        "per_1k_prompt_tokens_cents": -1.0
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(patch_status, StatusCode::BAD_REQUEST);

    // Direct parser/calculator boundary checks: negative component, NaN, Inf, and i64::MAX as f64 (P2-2).
    let usage = crate::provider::ProviderTokenUsage {
        prompt_tokens: 9_000,
        completion_tokens: 1_000,
        total_tokens: 10_000,
    };
    assert_eq!(
        crate::session_loop_runtime::provider_cost_usd_micros(
            crate::session_loop_runtime::ProviderPricing {
                per_request_cents: 10.0,
                per_1k_prompt_tokens_cents: Some(-1.0),
                per_1k_completion_tokens_cents: None,
            },
            Some(&usage),
        )
        .expect_err("negative token rate cannot offset positive request charge")
        .status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        crate::session_loop_runtime::provider_cost_usd_micros(
            crate::session_loop_runtime::ProviderPricing {
                per_request_cents: f64::NAN,
                per_1k_prompt_tokens_cents: None,
                per_1k_completion_tokens_cents: None,
            },
            None,
        )
        .expect_err("NaN pricing rejected")
        .status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        crate::session_loop_runtime::provider_cost_usd_micros(
            crate::session_loop_runtime::ProviderPricing {
                per_request_cents: (i64::MAX as f64) / 10_000.0,
                per_1k_prompt_tokens_cents: None,
                per_1k_completion_tokens_cents: None,
            },
            None,
        )
        .expect_err("i64::MAX as f64 boundary must be rejected cleanly")
        .status,
        StatusCode::BAD_REQUEST
    );

    // 2. Token-limit exceed must still debit grant cost (PROBE_1B_TOKEN_EXCEEDED_LEAK).
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr, server) = spawn_mock_openai_server(
        captured,
        calls.clone(),
        json!({
            "choices": [{
                "message": {
                    "content": "expensive response over token limit",
                    "tool_calls": []
                }
            }],
            "usage": {
                "prompt_tokens": 80,
                "completion_tokens": 50,
                "total_tokens": 130
            }
        }),
    )
    .await;
    state
        .create_provider(CreateProviderRecord {
            provider_type: "openai_compatible".to_string(),
            name: "openai-compatible".to_string(),
            base_url: Some(format!("http://{addr}")),
            default_model: Some("gpt-5.5".to_string()),
            config: json!({
                "api_key_env": "MDN_AGENTS_TEST_P1_2_KEY",
                "pricing": {
                    "per_request_cents": 50.0
                }
            }),
        })
        .await
        .expect("create metered provider");
    let mut policy = PolicyConfig::default();
    policy.defaults.max_total_tokens = 100;
    policy.defaults.max_cost_usd_micros = 10_000_000;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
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
                "name": "P1-2 token exceed cost debit",
                "entrypoint": "p1-2-token-exceed",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let grant_id = run.root_task_grant_id.expect("root grant");
    let job = enqueue_session_loop(&state, run.primary_session_id, None, "token exceed turn")
        .await
        .expect("enqueue");
    let err = run_session_loop(&state, &job)
        .await
        .expect_err("response exceeding max_total_tokens must fail");
    assert_eq!(err.status, StatusCode::FORBIDDEN);
    assert_eq!(
        err.message,
        "session token budget exceeded by provider response"
    );
    let events = state.list_events(run.primary_session_id).await.unwrap();
    assert!(events.iter().any(|e| e.event_type == "llm.response"));
    let updated_grant = state.get_task_grant(grant_id).await.unwrap();
    assert_eq!(
        updated_grant.cost_usd_micros_used, 500_000,
        "upstream spend ($0.50 = 500_000 micros) must be debited even when token limit rejects turn"
    );
    server.abort();
}

#[tokio::test]
async fn p1_3_harness_context_hard_cap_includes_rendered_system_prompt_and_tiny_json_bounds() {
    let _lock = env_lock().lock().expect("env lock");
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_P1_3_KEY", "synthetic-key");

    // 1. Tiny max_bytes boundary for bound_harness_json_value (PROBE_3C_BOUND_JSON).
    let sample = json!({"payload": "abcdefghijklmnopqrstuvwxyz".repeat(4)});
    for max_bytes in [0usize, 1, 2, 10, 18, 30, 50, 64] {
        let (bounded, truncated) =
            crate::session_loop_runtime::bound_harness_json_value(&sample, max_bytes);
        assert!(
            truncated,
            "expected truncated=true for max_bytes={max_bytes}"
        );
        let serialized = serde_json::to_string(&bounded).expect("valid json");
        if max_bytes == 0 {
            assert_eq!(bounded, Value::Null);
        } else {
            assert!(
                serialized.len() <= max_bytes,
                "max_bytes={max_bytes} exceeded: actual_len={} val={serialized}",
                serialized.len()
            );
        }
    }

    // 2. build_harness_context at max_context_bytes=2048 must reject before llm.request (PROBE_3A_2048_CAP).
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr, server) = spawn_mock_openai_server(
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
        calls.clone(),
        json!({
            "choices": [{"message": {"content": "should never be called", "tool_calls": []}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        }),
    )
    .await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    state
        .create_provider(CreateProviderRecord {
            provider_type: "openai_compatible".to_string(),
            name: "openai-compatible".to_string(),
            base_url: Some(format!("http://{addr}")),
            default_model: Some("gpt-5.5".to_string()),
            config: json!({
                "api_key_env": "MDN_AGENTS_TEST_P1_3_KEY",
                "pricing": {"per_request_cents": 1.0}
            }),
        })
        .await
        .expect("provider");
    let mut policy = PolicyConfig::default();
    policy.defaults.max_context_bytes = 2048;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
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
            title: "p1-3 tight 2048 context cap".to_string(),
            message: Some("hello".to_string()),
        })
        .await
        .expect("session");

    let build_err = build_harness_context(&state, session.id, None, None)
        .await
        .expect_err("wire bytes including rendered system prompt exceed 2048 and must fail");
    assert_eq!(build_err.status, StatusCode::BAD_REQUEST);
    assert!(
        build_err
            .message
            .contains("required harness context exceeds the configured byte budget")
    );

    let job = enqueue_session_loop(&state, session.id, None, "oversized prompt check")
        .await
        .expect("enqueue");
    let loop_err = run_session_loop(&state, &job)
        .await
        .expect_err("run_session_loop must fail before persisting llm.request");
    assert_eq!(loop_err.status, StatusCode::BAD_REQUEST);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let events = state.list_events(session.id).await.unwrap();
    assert!(
        !events.iter().any(|e| e.event_type == "llm.request"),
        "oversized harness context must fail BEFORE persisting llm.request"
    );

    // 3. P2-5: enforce_harness_context_byte_budget drops truncation_metadata / trims <=64B scalar fields
    // when budget is slightly below empty-prompt + metadata size.
    let mut relaxed = PolicyConfig::default();
    relaxed.defaults.max_context_bytes = 64 * 1024;
    state
        .activate_runtime_policy(Uuid::new_v4(), relaxed, 100)
        .await;
    let mut ctx = build_harness_context(&state, session.id, None, None)
        .await
        .expect("relaxed context");
    ctx.system_prompt = "s".repeat(50);
    ctx.last_user_message = Some("u".repeat(50));
    let mut minimal_ctx = ctx.clone();
    minimal_ctx.system_prompt.clear();
    minimal_ctx.last_user_message = None;
    let bare_len = serde_json::to_string(&minimal_ctx).unwrap().len();
    let tight_budget = bare_len + 10; // Fits bare context, NOT {"truncated": true} + 50B fields.
    crate::session_loop_runtime::enforce_harness_context_byte_budget(
        &mut ctx,
        tight_budget,
        std::collections::BTreeSet::from(["last_user_message".to_string()]),
        std::collections::BTreeMap::new(),
    );
    let final_len = serde_json::to_string(&ctx).unwrap().len();
    assert!(
        final_len <= tight_budget,
        "enforce_harness_context_byte_budget left serialized len {final_len} > tight_budget {tight_budget}"
    );
    server.abort();
}

#[tokio::test]
async fn p1_4_policy_tightening_clamps_inflight_workflow_retry_and_fanout_without_wedging() {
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

    // 1. Create workflow definition under default policy (max_retry_attempts=5, max_fan_out_parallel=16).
    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "P1-4 policy tightening workflow",
                "entrypoint": "p1-4-tighten",
                "default_agent_id": agent.id,
                "release_state": "released",
                "step_graph": {
                    "fan_out": { "max_parallel": 8 },
                    "steps": [
                        { "key": "s1", "retry": { "max_attempts": 4 } },
                        { "key": "p1", "depends_on": ["s1"] },
                        { "key": "p2", "depends_on": ["s1"] },
                        { "key": "p3", "depends_on": ["s1"] },
                        { "key": "p4", "depends_on": ["s1"] },
                        { "key": "p5", "depends_on": ["s1"] },
                        { "key": "p6", "depends_on": ["s1"] }
                    ]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Start two in-flight runs BEFORE tightening policy.
    let run_retry: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_fanout: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;

    // 2. Tighten active policy: max_retry_attempts=2, max_fan_out_parallel=4.
    let mut tightened = PolicyConfig::default();
    tightened.defaults.max_retry_attempts = 2;
    tightened.defaults.max_fan_out_parallel = 4;
    state
        .activate_runtime_policy(Uuid::new_v4(), tightened, 100)
        .await;

    // Authoring a NEW definition exceeding the tightened policy must STILL be rejected with 400.
    let (new_def_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Exceeds tightened caps",
                "entrypoint": "p1-4-new-rejected",
                "default_agent_id": agent.id,
                "release_state": "released",
                "step_graph": {
                    "fan_out": { "max_parallel": 8 },
                    "steps": [{ "key": "s1", "retry": { "max_attempts": 4 } }]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(new_def_status, StatusCode::BAD_REQUEST);

    // 3. PROBE_4A_RETRY_TIGHTEN: in-flight run clamps retry.max_attempts from 4 -> 2 cleanly.
    let s1_attempt1 = state
        .list_workflow_step_runs(run_retry.id)
        .await
        .unwrap()
        .remove(0);
    let (status1, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/workflow-step-runs/{}", s1_attempt1.id),
            json!({
                "status": "failed",
                "output_payload": { "http_status": 503 }
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        status1,
        StatusCode::OK,
        "retry tightening must clamp instead of returning 400"
    );
    let steps_after_1 = state.list_workflow_step_runs(run_retry.id).await.unwrap();
    assert_eq!(steps_after_1.len(), 2, "attempt 2 retry must materialize");
    let s1_attempt2 = steps_after_1
        .iter()
        .find(|step| step.id != s1_attempt1.id)
        .expect("retry step");
    let (status2, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/workflow-step-runs/{}", s1_attempt2.id),
            json!({
                "status": "failed",
                "output_payload": { "http_status": 503 }
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(status2, StatusCode::OK);
    let steps_after_2 = state.list_workflow_step_runs(run_retry.id).await.unwrap();
    let s1_attempts = steps_after_2
        .iter()
        .filter(|step| step.step_key == "s1")
        .count();
    assert_eq!(s1_attempts, 2, "retries must stop at tightened ceiling 2");
    assert_eq!(
        state.get_workflow_run(run_retry.id).await.unwrap().status,
        "failed",
        "workflow run must transition cleanly to failed instead of wedging in queued"
    );

    // 4. PROBE_4B_FANOUT_TIGHTEN: in-flight run clamps fan_out.max_parallel from 8 -> 4 cleanly.
    let fanout_s1 = state
        .list_workflow_step_runs(run_fanout.id)
        .await
        .unwrap()
        .remove(0);
    let (complete_s1_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/workflow-step-runs/{}", fanout_s1.id),
            json!({ "status": "completed", "output_payload": {} }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        complete_s1_status,
        StatusCode::OK,
        "fan-out tightening must clamp instead of returning 400"
    );
    let wave1_steps = state.list_workflow_step_runs(run_fanout.id).await.unwrap();
    assert_eq!(
        wave1_steps.len(),
        5, // s1 + 4 materialized fan-out steps (p1..p4), with p5..p6 deferred under tightened cap 4.
        "tightened fan_out cap 4 must materialize exactly 4 parallel downstream steps"
    );
    // Complete wave 1 -> p5 and p6 materialize and run finishes cleanly.
    for step in wave1_steps.into_iter().filter(|s| s.id != fanout_s1.id) {
        let (st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "PATCH",
                &format!("/api/workflow-step-runs/{}", step.id),
                json!({ "status": "completed", "output_payload": {} }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    let wave2_steps: Vec<_> = state
        .list_workflow_step_runs(run_fanout.id)
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.status != "completed")
        .collect();
    assert_eq!(wave2_steps.len(), 2, "deferred p5 and p6 must materialize");
    for step in wave2_steps {
        let (st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "PATCH",
                &format!("/api/workflow-step-runs/{}", step.id),
                json!({ "status": "completed", "output_payload": {} }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    assert_eq!(
        state.get_workflow_run(run_fanout.id).await.unwrap().status,
        "completed"
    );

    // Starting a new run of the already-released definition also works under clamped cap.
    let run_after_tighten: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_after_tighten.status, "queued");
}

#[tokio::test]
async fn p1_5_session_loop_job_lease_fencing_blocks_expired_renew_and_stale_attempt_overwrite() {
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
            title: "p1-5 lease fencing".to_string(),
            message: Some("fence".to_string()),
        })
        .await
        .expect("session");

    // 1. PROBE_6A_EXPIRED_RENEW: expired 3/3 job cannot be renewed, completed, or failed.
    let job_a = state
        .enqueue_session_loop_job(session.id, None, "expired 3/3")
        .await
        .expect("enqueue job_a");
    let _ = state
        .start_session_loop_job(job_a.id, "worker-a")
        .await
        .expect("start job_a");
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store expected");
        };
        let mut guard = inner.write().await;
        let stored = guard.session_loop_jobs.get_mut(&job_a.id).unwrap();
        stored.attempt_count = 3;
        stored.max_attempts = 3;
        stored.lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(60));
    }
    assert_eq!(
        state
            .renew_session_loop_job_lease(job_a.id, "worker-a", 3, 300)
            .await
            .expect_err("expired 3/3 lease must not be renewable")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .complete_session_loop_job(job_a.id, "worker-a", 3)
            .await
            .expect_err("expired lease must not be completable")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .fail_session_loop_job(job_a.id, "worker-a", 3, "stale")
            .await
            .expect_err("expired lease must not be failable")
            .status,
        StatusCode::NOT_FOUND
    );
    let expired = state.expire_exhausted_session_loop_jobs().await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].status, SessionLoopJobStatus::Failed);

    // 2. PROBE_6B_STALE_SAME_WORKER_COMPLETE: same worker_id stale attempt 1 cannot touch attempt 2.
    let job_b = state
        .enqueue_session_loop_job(session.id, None, "stale same-worker attempt")
        .await
        .expect("enqueue job_b");
    let attempt1 = state
        .start_session_loop_job(job_b.id, "worker-same")
        .await
        .expect("start attempt 1");
    assert_eq!(attempt1.attempt_count, 1);
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store expected");
        };
        inner
            .write()
            .await
            .session_loop_jobs
            .get_mut(&job_b.id)
            .unwrap()
            .lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(60));
    }
    let attempt2 = state
        .start_session_loop_job(job_b.id, "worker-same")
        .await
        .expect("same worker reclaims as attempt 2");
    assert_eq!(attempt2.attempt_count, 2);

    assert_eq!(
        state
            .renew_session_loop_job_lease(job_b.id, "worker-same", 1, 300)
            .await
            .expect_err("stale attempt 1 must not renew attempt 2")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .complete_session_loop_job(job_b.id, "worker-same", 1)
            .await
            .expect_err("stale attempt 1 must not complete attempt 2")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .fail_session_loop_job(job_b.id, "worker-same", 1, "stale err")
            .await
            .expect_err("stale attempt 1 must not fail attempt 2")
            .status,
        StatusCode::NOT_FOUND
    );
    let live = state.get_session_loop_job(job_b.id).await.unwrap();
    assert_eq!(live.status, SessionLoopJobStatus::Running);
    assert_eq!(live.attempt_count, 2);

    let completed = state
        .complete_session_loop_job(job_b.id, "worker-same", 2)
        .await
        .expect("current attempt 2 completes cleanly");
    assert_eq!(completed.status, SessionLoopJobStatus::Completed);
}

#[tokio::test]
async fn p2_1_cross_session_rollout_lineage_evaluates_each_grant_against_own_cohort() {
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

    let mut active = PolicyConfig::default();
    active.defaults.max_turns = 2;
    let mut staged = active.clone();
    staged.defaults.max_turns = 5;
    state
        .activate_runtime_policy(Uuid::new_v4(), active, 100)
        .await;
    state
        .activate_runtime_policy(Uuid::new_v4(), staged, 50)
        .await;

    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "P2-1 cross-session rollout",
                "entrypoint": "p2-1-cross-session-rollout",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Find a workflow run whose primary_session_id lands in the staged cohort (max_turns=5).
    let mut staged_run = None;
    for _ in 0..64 {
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
        if state
            .policy_for_session(run.primary_session_id)
            .await
            .unwrap()
            .defaults
            .max_turns
            == 5
        {
            staged_run = Some(run);
            break;
        }
    }
    let run = staged_run.expect("found run in staged cohort");
    let root_grant_id = run.root_task_grant_id.expect("root grant");
    // Use 2 turns on root grant (leaving 3/5 remaining in staged cohort).
    state.reserve_task_grant_turn(root_grant_id).await.unwrap();
    state.reserve_task_grant_turn(root_grant_id).await.unwrap();

    // Find a child session in the active cohort (max_turns=2).
    let mut active_child_session = None;
    for _ in 0..64 {
        let sess = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "active cohort child".to_string(),
                message: None,
            })
            .await
            .unwrap();
        if state
            .policy_for_session(sess.id)
            .await
            .unwrap()
            .defaults
            .max_turns
            == 2
        {
            active_child_session = Some(sess);
            break;
        }
    }
    let child_session = active_child_session.expect("found child session in active cohort");
    let root_grant = state.get_task_grant(root_grant_id).await.unwrap();
    let now = Utc::now();
    let child_grant = TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: run.id,
        workflow_step_run_id: None,
        session_id: Some(child_session.id),
        parent_grant_id: Some(root_grant.id),
        source_event_id: None,
        source_handoff_id: None,
        issuer_subject: "system".to_string(),
        grantee_agent_id: Some(agent.id),
        grantee_session_id: Some(child_session.id),
        agent_class: None,
        objective: "child step".to_string(),
        risk_level: "low".to_string(),
        status: "active".to_string(),
        expires_at: root_grant.expires_at,
        max_turns: Some(2),
        max_tool_calls: root_grant.max_tool_calls,
        max_runtime_seconds: root_grant.max_runtime_seconds,
        max_cost_usd_micros: root_grant.max_cost_usd_micros,
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: json!({}),
        memory_scope: json!({}),
        tool_scope: json!({}),
        connector_scope: json!({}),
        approval_policy: json!({}),
        external_effects: json!({}),
        context_packet_id: None,
        policy_revision_id: None,
        immutable_args_hash: None,
        audit_trace_id: root_grant.audit_trace_id,
        created_at: now,
        updated_at: now,
    };
    let created_child = state
        .create_task_grant(child_grant)
        .await
        .expect("child grant creation must evaluate parent against parent cohort");
    let reserved = state
        .reserve_task_grant_turn(created_child.id)
        .await
        .expect("child reservation must evaluate root grant under staged cohort (2/5 -> 3/5)");
    assert_eq!(reserved.turns_used, 1);
    assert_eq!(
        state
            .get_task_grant(root_grant_id)
            .await
            .unwrap()
            .turns_used,
        3
    );
}

#[tokio::test]
async fn p2_3_p2_4_p2_6_tool_call_atomic_budget_tiebreaker_step_optimistic_lock_and_backoff_jitter()
{
    // P2-6: jitter stays within [90%, 100%] of exponential delay, >= 1ms, <= max_ms.
    let base_delay =
        execution_queue::execution_job_retry_backoff_duration_with_bounds(2, 2_000, 300_000);
    assert_eq!(base_delay, chrono::Duration::milliseconds(4_000));
    let mut observed = std::collections::BTreeSet::new();
    for entropy in [0u128, 1, 17, 199, 400, 999_999] {
        let jittered = execution_queue::execution_job_retry_backoff_duration_with_jitter(
            2, 2_000, 300_000, entropy,
        );
        let ms = jittered.num_milliseconds();
        assert!(
            (3_600..=4_000).contains(&ms),
            "jittered backoff {ms}ms must stay in [3600, 4000]"
        );
        observed.insert(ms);
    }
    assert!(observed.len() > 1, "jitter must spread retry delays");
    assert_eq!(
        execution_queue::execution_job_retry_backoff_duration_with_jitter(1, 0, 300_000, 42),
        chrono::Duration::zero()
    );

    // P2-3: atomic standalone max_tool_calls check inside commit_tool_invocation_start
    // + deterministic list_tool_calls secondary tie-breaker when created_at matches.
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let mut policy = PolicyConfig::default();
    policy.defaults.max_tool_calls = 2;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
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
            title: "p2-3 atomic tool calls".to_string(),
            message: None,
        })
        .await
        .expect("session");
    let version = state.agent_version_for_session(session.id).await.unwrap();
    let same_ts = Utc::now();
    let id_low = Uuid::from_u128(1);
    let id_high = Uuid::from_u128(2);
    for id in [id_low, id_high] {
        state
            .commit_tool_invocation_start(
                ToolCall {
                    id,
                    session_id: session.id,
                    event_id: Some(Uuid::new_v4()),
                    tool_name: "file.read".to_string(),
                    args: json!({"path": "README.md"}),
                    task_grant_id: None,
                    normalized_args_hash: None,
                    target_binding: json!({}),
                    status: "running".to_string(),
                    risk_level: "low".to_string(),
                    policy_decision: json!({"decision": "allowed"}),
                    result: None,
                    error: None,
                    started_at: Some(same_ts),
                    completed_at: None,
                    created_at: same_ts,
                },
                version.id,
                version.version,
            )
            .await
            .expect("commit within standalone cap");
    }
    let overflow_err = state
        .commit_tool_invocation_start(
            ToolCall {
                id: Uuid::from_u128(3),
                session_id: session.id,
                event_id: Some(Uuid::new_v4()),
                tool_name: "file.read".to_string(),
                args: json!({"path": "README.md"}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "running".to_string(),
                risk_level: "low".to_string(),
                policy_decision: json!({"decision": "allowed"}),
                result: None,
                error: None,
                started_at: Some(same_ts),
                completed_at: None,
                created_at: same_ts,
            },
            version.id,
            version.version,
        )
        .await
        .expect_err("3rd standalone tool call must fail atomically inside store lock");
    assert_eq!(overflow_err.status, StatusCode::FORBIDDEN);

    let listed = state.list_tool_calls(Some(session.id)).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].id, id_high);
    assert_eq!(listed[1].id, id_low);

    // P2-4: save_workflow_step_run optimistic lock catches concurrent evidence attachment even
    // when updated_at is identical.
    let app = build_router(state.clone());
    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "P2-4 evidence optimistic lock",
                "entrypoint": "p2-4-evidence-lock",
                "default_agent_id": agent.id,
                "release_state": "released",
                "step_graph": { "steps": [{ "key": "s1" }] }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let snapshot = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    // Simulate concurrent evidence attachment at the exact same updated_at timestamp.
    let mut with_evidence = snapshot.clone();
    with_evidence.tool_call_ids.push(Uuid::new_v4());
    state.update_workflow_step_run(with_evidence).await.unwrap();

    let mut stale_patch = snapshot.clone();
    stale_patch.status = "failed".to_string();
    let conflict = state
        .patch_typed_workflow_step(&snapshot, stale_patch, None)
        .await
        .expect_err("snapshot lock must reject stale update when tool_call_ids changed");
    assert_eq!(conflict.status, StatusCode::CONFLICT);
}

#[tokio::test]
#[ignore]
async fn postgres_p1_1_p1_5_p2_4_session_loop_fencing_http_expiry_and_step_evidence_lock() {
    let _lock = env_lock().lock().expect("env lock");
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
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
    let app = build_router(state.clone());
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
            title: "pg p1-1 p1-5 fencing".to_string(),
            message: Some("pg test".to_string()),
        })
        .await
        .expect("session");

    // 1. Postgres PROBE_6A_EXPIRED_RENEW: expired 3/3 job cannot be renewed, completed, or failed.
    let job1 = state
        .enqueue_session_loop_job(session.id, None, "pg expired 3/3")
        .await
        .expect("enqueue job1");
    let _ = state
        .start_session_loop_job(job1.id, "pg-worker-a")
        .await
        .expect("start job1");
    let job2 = state
        .enqueue_session_loop_job(session.id, None, "pg queued sibling")
        .await
        .expect("enqueue job2");
    assert_ne!(job1.id, job2.id);
    sqlx::query(
        "UPDATE session_loop_jobs
         SET attempt_count = max_attempts, lease_expires_at = now() - interval '60 seconds'
         WHERE id = $1",
    )
    .bind(job1.id)
    .execute(&pool)
    .await
    .expect("expire job1");

    assert_eq!(
        state
            .renew_session_loop_job_lease(job1.id, "pg-worker-a", 3, 300)
            .await
            .expect_err("Postgres expired 3/3 lease must not renew")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .complete_session_loop_job(job1.id, "pg-worker-a", 3)
            .await
            .expect_err("Postgres expired lease must not complete")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .fail_session_loop_job(job1.id, "pg-worker-a", 3, "stale")
            .await
            .expect_err("Postgres expired lease must not fail")
            .status,
        StatusCode::NOT_FOUND
    );

    // 2. Postgres PROBE_2_HTTP_WORKER_DEADLOCK: GET /api/session-loop-jobs expires job1 and unblocks job2.
    let listed: Vec<SessionLoopJob> = request_json(
        app.clone(),
        Request::builder()
            .uri("/api/session-loop-jobs")
            .header("x-mdn-agents-roles", "worker")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let listed_job1 = listed.iter().find(|j| j.id == job1.id).expect("job1");
    assert_eq!(listed_job1.status, SessionLoopJobStatus::Failed);
    let claimed_job2 = state
        .start_session_loop_job(job2.id, "pg-worker-same")
        .await
        .expect("job2 must be claimable after exhausted job1 expires");
    assert_eq!(claimed_job2.attempt_count, 1);

    // 3. Postgres PROBE_6B_STALE_SAME_WORKER_COMPLETE: same worker_id stale attempt 1 fenced against attempt 2.
    sqlx::query(
        "UPDATE session_loop_jobs SET lease_expires_at = now() - interval '60 seconds' WHERE id = $1",
    )
    .bind(job2.id)
    .execute(&pool)
    .await
    .expect("expire job2 attempt 1");
    let attempt2 = state
        .start_session_loop_job(job2.id, "pg-worker-same")
        .await
        .expect("same worker reclaims attempt 2");
    assert_eq!(attempt2.attempt_count, 2);

    assert_eq!(
        state
            .renew_session_loop_job_lease(job2.id, "pg-worker-same", 1, 300)
            .await
            .expect_err("Postgres stale attempt 1 must not renew attempt 2")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .complete_session_loop_job(job2.id, "pg-worker-same", 1)
            .await
            .expect_err("Postgres stale attempt 1 must not complete attempt 2")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state
            .fail_session_loop_job(job2.id, "pg-worker-same", 1, "stale")
            .await
            .expect_err("Postgres stale attempt 1 must not fail attempt 2")
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        state.get_session_loop_job(job2.id).await.unwrap().status,
        SessionLoopJobStatus::Running
    );
    let completed = state
        .complete_session_loop_job(job2.id, "pg-worker-same", 2)
        .await
        .expect("Postgres live attempt 2 completes");
    assert_eq!(completed.status, SessionLoopJobStatus::Completed);

    // 4. Postgres P2-4: save_workflow_step_run optimistic lock detects changed evidence fields.
    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "PG P2-4 evidence lock",
                "entrypoint": "pg-p2-4-evidence-lock",
                "default_agent_id": agent.id,
                "release_state": "released",
                "step_graph": { "steps": [{ "key": "s1" }] }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let snapshot = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    let mut with_evidence = snapshot.clone();
    with_evidence.artifact_ids.push(Uuid::new_v4());
    state.update_workflow_step_run(with_evidence).await.unwrap();
    let mut stale_patch = snapshot.clone();
    stale_patch.status = "failed".to_string();
    let conflict = state
        .patch_typed_workflow_step(&snapshot, stale_patch, None)
        .await
        .expect_err("Postgres snapshot lock must reject stale update when artifact_ids changed");
    assert_eq!(conflict.status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn r2_token_only_daily_budget_rejects_exact_limit() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let agent = state.list_agents().await.unwrap().remove(0);
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "Daily token budget".into(),
            message: None,
        })
        .await
        .unwrap();
    let provider = state
        .create_provider(CreateProviderRecord {
            name: agent.provider,
            provider_type: "openai_compatible".into(),
            base_url: Some("http://example.invalid".into()),
            default_model: Some("standard".into()),
            config: json!({
                "budget": {"daily_cost_limit_cents": 1.0},
                "pricing": {
                    "per_1k_completion_tokens_cents": 2.0,
                    "models": {
                        "standard": {"per_1k_prompt_tokens_cents": 1.0},
                        "premium": {"per_1k_prompt_tokens_cents": 2.0}
                    }
                }
            }),
        })
        .await
        .unwrap();
    // Older events use the provider default. Later events retain their own model.
    for (model, prompt_tokens) in [(None, 500), (Some("premium"), 250)] {
        crate::session_loop_runtime::enforce_provider_budget(&state, &provider)
            .await
            .unwrap();
        state
            .append_event(
                "agent",
                None,
                session.id,
                "llm.response",
                json!({
                    "provider": provider.name, "model": model,
                    "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": 0}
                }),
            )
            .await
            .unwrap();
    }
    let used = crate::session_loop_runtime::provider_estimated_cost_cents_since(
        &state,
        &provider,
        session.created_at,
    )
    .await
    .unwrap();
    assert_eq!(used, 1.0);
    let error = crate::session_loop_runtime::enforce_provider_budget(&state, &provider)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::FORBIDDEN);
    assert!(error.message.contains("daily cost budget"));
}

#[tokio::test]
async fn r2_child_response_over_parent_budget_stops_before_plan_and_tools() {
    let _lock = env_lock().lock().unwrap();
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let primary = state.list_agents().await.unwrap().remove(0);
    state
        .create_provider(CreateProviderRecord {
            name: primary.provider,
            provider_type: "mock".into(),
            base_url: None,
            default_model: None,
            config: json!({"pricing": {"per_request_cents": 1.0}}),
        })
        .await
        .unwrap();
    let app = build_router(state.clone());
    let specialist: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Budget specialist", "kind": "specialist", "agent_role": "specialist",
                "provider": "openai-compatible", "model": "gpt-5.5-mini", "tools": ["file.read"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let version = state.get_agent_version(specialist.id, 1).await.unwrap();
    let definition: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Parent budget", "entrypoint": "parent-budget", "default_agent_id": primary.id,
                "step_graph": {"steps": [{
                    "key": "specialist", "type": "agent", "agent_id": specialist.id,
                    "agent_version_id": version.id, "start": true
                }]},
                "handoff_rules": {"root_task_grant": {"max_cost_usd_micros": 20_000}},
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    ).await;
    let run: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition.id}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let root = run.root_task_grant_id.unwrap();
    let step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    let child = step.task_grant_id.unwrap();
    let session = step.session_id.unwrap();
    assert_ne!(session, run.primary_session_id);
    state.add_task_grant_cost(root, 15_000).await.unwrap();
    let job = enqueue_session_loop(&state, session, None, "child turn")
        .await
        .unwrap();
    let error = run_session_loop(&state, &job).await.unwrap_err();
    assert_eq!(error.status, StatusCode::FORBIDDEN);
    assert_eq!(
        error.message,
        "task grant cost budget exceeded by provider response"
    );
    let leaf = state.get_task_grant(child).await.unwrap();
    assert_eq!(leaf.parent_grant_id, Some(root));
    assert_eq!(leaf.cost_usd_micros_used, 10_000);
    assert!(leaf.cost_usd_micros_used < leaf.max_cost_usd_micros.unwrap());
    assert_eq!(
        state
            .get_task_grant(root)
            .await
            .unwrap()
            .cost_usd_micros_used,
        25_000
    );
    let events = state.list_events(session).await.unwrap();
    assert!(events.iter().any(|e| {
        e.event_type == "llm.response"
            && e.payload["tool_calls"]
                .as_array()
                .is_some_and(|calls| !calls.is_empty())
    }));
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "task_grant.denied"
                && e.payload["task_grant_id"] == json!(root))
    );
    assert!(!events.iter().any(|e| e.event_type == "agent.plan"));
    assert!(
        state
            .list_tool_calls(Some(session))
            .await
            .unwrap()
            .is_empty()
    );
}

async fn assert_r3_per_request_pricing_case(
    pricing: Value,
    prompt_tokens: i64,
    completion_tokens: i64,
    cap_micros: i64,
    expected_micros: i64,
    explicit_allowed: bool,
) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _runtime_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_UNPRICED_OPENAI_KEY", "synthetic-key");
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let response_body = json!({
        "choices": [{
            "message": {
                "content": "r3 pricing turn",
                "tool_calls": []
            }
        }],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens
        }
    });
    let (addr, server) =
        spawn_mock_openai_server(captured.clone(), calls.clone(), response_body).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    state
        .create_provider(CreateProviderRecord {
            provider_type: "openai_compatible".to_string(),
            name: "openai-compatible".to_string(),
            base_url: Some(format!("http://{addr}")),
            default_model: Some("m".to_string()),
            config: json!({
                "api_key_env": "MDN_AGENTS_TEST_UNPRICED_OPENAI_KEY",
                "pricing": pricing
            }),
        })
        .await
        .expect("create stored provider");
    let mut policy = PolicyConfig::default();
    policy.defaults.max_cost_usd_micros = cap_micros;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
    let app = build_router(state.clone());
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "R3 Pricing Agent",
                "provider": "openai-compatible",
                "model": "m",
                "tools": ["file.read"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Standalone session
    let standalone = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r3 standalone".to_string(),
            message: Some("run standalone".to_string()),
        })
        .await
        .expect("standalone session");
    let job1 = enqueue_session_loop(&state, standalone.id, None, "standalone turn 1")
        .await
        .expect("job 1");
    let res1 = run_session_loop(&state, &job1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    if expected_micros > cap_micros {
        let err = res1.expect_err("standalone turn exceeding cap must fail");
        assert_eq!(err.status, StatusCode::FORBIDDEN);
        assert!(err.message.contains("session cost budget exceeded"));
        let job2 = enqueue_session_loop(&state, standalone.id, None, "standalone turn 2")
            .await
            .expect("job 2");
        let err2 = run_session_loop(&state, &job2)
            .await
            .expect_err("standalone turn 2 must fail closed pre-flight");
        assert_eq!(err2.status, StatusCode::FORBIDDEN);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    } else {
        res1.expect("standalone turn within cap must succeed");
    }

    // 2. Default-budget workflow
    let wf_default: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "R3 default workflow",
                "entrypoint": "r3-default-workflow",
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
            json!({"workflow_definition_id": wf_default["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let default_grant_id = run_default.root_task_grant_id.expect("default root grant");
    let wf_job1 = enqueue_session_loop(&state, run_default.primary_session_id, None, "wf turn 1")
        .await
        .expect("wf job 1");
    let wf_res1 = run_session_loop(&state, &wf_job1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        state
            .get_task_grant(default_grant_id)
            .await
            .unwrap()
            .cost_usd_micros_used,
        expected_micros
    );
    if expected_micros > cap_micros {
        let wf_err1 = wf_res1.expect_err("default workflow exceeding cap must fail");
        assert_eq!(wf_err1.status, StatusCode::FORBIDDEN);
        assert!(
            wf_err1
                .message
                .contains("task grant cost budget exceeded by provider response")
        );
        let wf_job2 =
            enqueue_session_loop(&state, run_default.primary_session_id, None, "wf turn 2")
                .await
                .expect("wf job 2");
        let wf_err2 = run_session_loop(&state, &wf_job2)
            .await
            .expect_err("default workflow turn 2 must fail closed pre-flight");
        assert_eq!(wf_err2.status, StatusCode::FORBIDDEN);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    } else {
        wf_res1.expect("default workflow within cap must succeed");
    }

    // 3. Explicit-budget workflow
    let wf_explicit: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "R3 explicit workflow",
                "entrypoint": "r3-explicit-workflow",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "max_cost_usd_micros": cap_micros
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run_explicit: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": wf_explicit["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let explicit_grant_id = run_explicit
        .root_task_grant_id
        .expect("explicit root grant");
    let exp_job = enqueue_session_loop(
        &state,
        run_explicit.primary_session_id,
        None,
        "explicit turn",
    )
    .await
    .expect("explicit job");
    let exp_res = run_session_loop(&state, &exp_job).await;
    if !explicit_allowed {
        let exp_err = exp_res.expect_err("incomplete token pricing must reject explicit preflight");
        assert_eq!(exp_err.status, StatusCode::FORBIDDEN);
        assert_eq!(
            exp_err.message,
            "task grant cost budget requires a stored provider with pricing"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "explicit preflight rejection must happen before dispatching upstream"
        );
        assert_eq!(
            state
                .get_task_grant(explicit_grant_id)
                .await
                .unwrap()
                .cost_usd_micros_used,
            0
        );
    } else {
        exp_res.expect("pure per-request pricing within cap must succeed on explicit workflow");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(
            state
                .get_task_grant(explicit_grant_id)
                .await
                .unwrap()
                .cost_usd_micros_used,
            expected_micros
        );
    }

    server.abort();
}

#[tokio::test]
async fn r3_p1_1_positive_per_request_does_not_mask_one_sided_token_pricing() {
    // 1. Positive per_request_cents + missing completion token rate (exact Round-3 repro):
    // 1000 prompt @ 0.125c/1k (1_250u) + 5000 completion @ fallback 0.3c/1k (15_000u)
    // + per_request 0.125c (1_250u) = 17_500u > 5_000u cap; explicit workflow rejects 403 preflight.
    assert_r3_per_request_pricing_case(
        json!({
            "per_request_cents": 0.125,
            "models": {
                "m": {"per_1k_prompt_tokens_cents": 0.125}
            }
        }),
        1_000,
        5_000,
        5_000,
        17_500,
        false,
    )
    .await;

    // 2. Positive per_request_cents + missing prompt token rate (symmetric case):
    // 5000 prompt @ fallback 0.1c/1k (5_000u) + 1000 completion @ 0.125c/1k (1_250u)
    // + per_request 0.125c (1_250u) = 7_500u > 5_000u cap; explicit workflow rejects 403 preflight.
    assert_r3_per_request_pricing_case(
        json!({
            "per_request_cents": 0.125,
            "models": {
                "m": {"per_1k_completion_tokens_cents": 0.125}
            }
        }),
        5_000,
        1_000,
        5_000,
        7_500,
        false,
    )
    .await;

    // 3. Control case: pure per-request pricing (no token rates configured) stays valid and succeeds.
    // per_request 0.25c = 2_500u <= 5_000u cap across standalone, default, and explicit workflows.
    assert_r3_per_request_pricing_case(
        json!({
            "per_request_cents": 0.25
        }),
        1_000,
        5_000,
        5_000,
        2_500,
        true,
    )
    .await;
}

#[tokio::test]
async fn r3_p2_1_daily_cost_budget_exact_decimal_limit_blocks_eleventh_call_without_float_drift() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let agent = state.list_agents().await.unwrap().remove(0);
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r3 daily decimal exact limit".into(),
            message: None,
        })
        .await
        .unwrap();
    let provider = state
        .create_provider(CreateProviderRecord {
            name: "decimal-exact-provider".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some("http://example.invalid".into()),
            default_model: Some("m".into()),
            config: json!({
                "budget": {"daily_cost_limit_cents": 1.0},
                "pricing": {
                    "models": {
                        "m": {
                            "per_1k_prompt_tokens_cents": 0.1,
                            "per_1k_completion_tokens_cents": 2.0
                        }
                    }
                }
            }),
        })
        .await
        .unwrap();

    // 10 calls of 1000 prompt tokens @ 0.1c/1k = 1.0c exact (10_000 micros).
    // IEEE 754 float sum 10 * 0.1 = 0.9999999999999999 would allow an 11th call; fixed-point micros must block it.
    for call_idx in 0..10 {
        crate::session_loop_runtime::enforce_provider_budget(&state, &provider)
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "call {} should fit within 1.0c limit: {err:?}",
                    call_idx + 1
                )
            });
        state
            .append_event(
                "agent",
                None,
                session.id,
                "llm.response",
                json!({
                    "provider": provider.name,
                    "model": "m",
                    "usage": {"prompt_tokens": 1_000, "completion_tokens": 0}
                }),
            )
            .await
            .unwrap();
    }

    let used_micros = crate::session_loop_runtime::provider_estimated_cost_usd_micros_since(
        &state,
        &provider,
        session.created_at,
    )
    .await
    .unwrap();
    assert_eq!(used_micros, 10_000);
    let used_cents = crate::session_loop_runtime::provider_estimated_cost_cents_since(
        &state,
        &provider,
        session.created_at,
    )
    .await
    .unwrap();
    assert_eq!(used_cents, 1.0);

    let err = crate::session_loop_runtime::enforce_provider_budget(&state, &provider)
        .await
        .expect_err("11th call at exact 1.0c daily limit must be blocked");
    assert_eq!(err.status, StatusCode::FORBIDDEN);
    assert!(err.message.contains("daily cost budget"));

    // Also verify env-fallback daily cost budget uses the same fixed-point micro-USD accumulation.
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _base_url = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_BASE_URL");
    let _req_limit = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_DAILY_REQUEST_LIMIT");
    let _cost_limit = EnvVarGuard::set("MDN_AGENTS_PROVIDER_DAILY_COST_LIMIT_CENTS", "1.0");
    let _req_price = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_PER_REQUEST_CENTS");
    let _prompt_price = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_1K_PROMPT_TOKENS_CENTS", "0.1");
    let _comp_price = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_1K_COMPLETION_TOKENS_CENTS", "2.0");
    let env_provider = "environment-fallback";
    for call_idx in 0..10 {
        crate::session_loop_runtime::enforce_env_fallback_provider_budget(&state, env_provider)
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "env fallback call {} should fit within 1.0c limit: {err:?}",
                    call_idx + 1
                )
            });
        state
            .append_event(
                "agent",
                None,
                session.id,
                "llm.response",
                json!({
                    "provider": env_provider,
                    "model": "m",
                    "usage": {"prompt_tokens": 1_000, "completion_tokens": 0}
                }),
            )
            .await
            .unwrap();
    }
    let env_err =
        crate::session_loop_runtime::enforce_env_fallback_provider_budget(&state, env_provider)
            .await
            .expect_err("11th env-fallback call at exact 1.0c daily limit must be blocked");
    assert_eq!(env_err.status, StatusCode::FORBIDDEN);
    assert!(env_err.message.contains("daily cost budget"));
}

#[tokio::test]
async fn r3_p2_2_usage_summary_matches_budget_enforcement_for_model_pricing() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let agent = state.list_agents().await.unwrap().remove(0);
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r3 usage summary model pricing parity".into(),
            message: None,
        })
        .await
        .unwrap();
    let provider = state
        .create_provider(CreateProviderRecord {
            name: "model-only-priced-provider".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some("http://example.invalid".into()),
            default_model: Some("m".into()),
            config: json!({
                "budget": {"daily_cost_limit_cents": 1.0},
                "pricing": {
                    "models": {
                        "m": {
                            "per_1k_prompt_tokens_cents": 0.1,
                            "per_1k_completion_tokens_cents": 2.0
                        }
                    }
                }
            }),
        })
        .await
        .unwrap();

    for _ in 0..10 {
        state
            .append_event(
                "agent",
                None,
                session.id,
                "llm.response",
                json!({
                    "provider": provider.name,
                    "model": "m",
                    "usage": {"prompt_tokens": 1_000, "completion_tokens": 0}
                }),
            )
            .await
            .unwrap();
    }

    let enforced_cents = crate::session_loop_runtime::provider_estimated_cost_cents_since(
        &state,
        &provider,
        session.created_at,
    )
    .await
    .unwrap();
    let summary = crate::usage_summary_runtime::build_usage_summary(&state)
        .await
        .unwrap();
    let provider_usage = &summary.by_provider[&provider.name];
    let budget_status = summary
        .provider_budgets
        .iter()
        .find(|b| b.provider_name == provider.name)
        .expect("provider budget status present");

    assert_eq!(enforced_cents, 1.0);
    assert_eq!(provider_usage.token_cost_cents, enforced_cents);
    assert_eq!(provider_usage.estimated_cost_cents, enforced_cents);
    assert_eq!(summary.estimated_provider_cost_cents, enforced_cents);
    assert_eq!(budget_status.estimated_cost_cents, enforced_cents);
    assert_eq!(budget_status.cost_budget_used_percent, Some(100.0));
    assert_eq!(budget_status.status, "critical");

    // Also verify partial pricing fallback parity (per_request + model prompt + conservative completion fallback).
    let partial_provider = state
        .create_provider(CreateProviderRecord {
            name: "partial-priced-provider".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some("http://example.invalid".into()),
            default_model: Some("m".into()),
            config: json!({
                "budget": {"daily_cost_limit_cents": 5.0},
                "pricing": {
                    "per_request_cents": 0.125,
                    "models": {
                        "m": {"per_1k_prompt_tokens_cents": 0.125}
                    }
                }
            }),
        })
        .await
        .unwrap();
    state
        .append_event(
            "agent",
            None,
            session.id,
            "llm.request",
            json!({
                "provider": partial_provider.name,
                "model": "m"
            }),
        )
        .await
        .unwrap();
    state
        .append_event(
            "agent",
            None,
            session.id,
            "llm.response",
            json!({
                "provider": partial_provider.name,
                "model": "m",
                "usage": {"prompt_tokens": 1_000, "completion_tokens": 5_000}
            }),
        )
        .await
        .unwrap();

    let partial_enforced = crate::session_loop_runtime::provider_estimated_cost_cents_since(
        &state,
        &partial_provider,
        session.created_at,
    )
    .await
    .unwrap();
    let summary_after = crate::usage_summary_runtime::build_usage_summary(&state)
        .await
        .unwrap();
    let partial_usage = &summary_after.by_provider[&partial_provider.name];
    assert_eq!(partial_enforced, 1.75);
    assert_eq!(partial_usage.token_cost_cents, 1.625);
    assert_eq!(partial_usage.estimated_cost_cents, partial_enforced);
    assert_eq!(summary_after.estimated_provider_cost_cents, 2.75);
}

#[tokio::test]
async fn r3_p1_1_pricing_rejects_partial_token_rates_and_env_zero_or_invalid_spoofing() {
    // 1. Stored provider with per_request_cents > 0 AND only one token rate is incomplete:
    // it must fail explicit cost grant authorization and fall back conservatively on completion tokens.
    let partial_pricing = json!({
        "per_request_cents": 0.01,
        "per_1k_prompt_tokens_cents": 0.5
    });
    // Expected cost for 1000 prompt + 5000 completion tokens (assert_stored_pricing uses 5000 completion tokens)
    // under default conservative fallback on the unpriced completion dimension:
    // per_request 0.01c (100u) + prompt 1k*0.5c (5_000u) + conservative completion 5k*0.3c (15_000u) = 20_100u.
    assert_stored_pricing(Some(partial_pricing), "gpt-5.5", 1_000, 20_100, false).await;

    // 2. Env fallback pricing: all-zero, partial token rate, and invalid/negative values must fail closed.
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _req_zero = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_REQUEST_CENTS", "0");
    let _prompt_unset = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_PER_1K_PROMPT_TOKENS_CENTS");
    let _comp_unset = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_PER_1K_COMPLETION_TOKENS_CENTS");
    assert!(
        crate::session_loop_runtime::env_fallback_explicit_pricing()
            .expect("zero env pricing parses cleanly")
            .is_none(),
        "zero env pricing must not authorize explicit budgets"
    );
    let eff_zero = crate::session_loop_runtime::env_fallback_effective_pricing()
        .expect("fallback effective pricing");
    assert_eq!(eff_zero.per_1k_prompt_tokens_cents, Some(0.1));
    assert_eq!(eff_zero.per_1k_completion_tokens_cents, Some(0.3));

    drop(_req_zero);
    let _req_pos = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_REQUEST_CENTS", "0.01");
    let _prompt_only = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_1K_PROMPT_TOKENS_CENTS", "0.5");
    assert!(
        crate::session_loop_runtime::env_fallback_explicit_pricing()
            .expect("partial env pricing parses cleanly")
            .is_none(),
        "partial env token pricing must not authorize explicit budgets even with per_request_cents > 0"
    );
    let eff_partial = crate::session_loop_runtime::env_fallback_effective_pricing()
        .expect("partial env fallback effective pricing");
    assert_eq!(eff_partial.per_request_cents, 0.01);
    assert_eq!(eff_partial.per_1k_prompt_tokens_cents, Some(0.5));
    assert_eq!(eff_partial.per_1k_completion_tokens_cents, Some(0.3));

    drop(_prompt_only);
    let _neg = EnvVarGuard::set("MDN_AGENTS_PROVIDER_PER_1K_PROMPT_TOKENS_CENTS", "-5");
    let err = crate::session_loop_runtime::env_fallback_explicit_pricing()
        .expect_err("negative env pricing must fail closed");
    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    drop(_neg);

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let _bad_req_limit = EnvVarGuard::set("MDN_AGENTS_PROVIDER_DAILY_REQUEST_LIMIT", "not-a-num");
    let req_err = crate::session_loop_runtime::enforce_env_fallback_provider_budget(
        &state,
        "environment-fallback",
    )
    .await
    .expect_err("malformed daily request limit must fail closed");
    assert_eq!(req_err.status, StatusCode::BAD_REQUEST);
    drop(_bad_req_limit);

    let _bad_cost_limit = EnvVarGuard::set("MDN_AGENTS_PROVIDER_DAILY_COST_LIMIT_CENTS", "-1");
    let cost_err = crate::session_loop_runtime::enforce_env_fallback_provider_budget(
        &state,
        "environment-fallback",
    )
    .await
    .expect_err("negative daily cost limit must fail closed");
    assert_eq!(cost_err.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn r3_p1_2_dynamic_wire_context_budget_preserves_user_message_and_validates_floor() {
    // 1. PolicyConfig::validate enforces floor >= 4096 so validated policies can carry contract + context.
    let mut bad_policy = PolicyConfig::default();
    bad_policy.defaults.max_context_bytes = 2048;
    assert!(
        bad_policy.validate().is_err(),
        "max_context_bytes < 4096 must be rejected by PolicyConfig::validate"
    );
    let mut min_policy = PolicyConfig::default();
    min_policy.defaults.max_context_bytes = 4096;
    assert!(
        min_policy.validate().is_ok(),
        "max_context_bytes == 4096 must be accepted"
    );

    // 2. Large system_prompt + short user message at max_context_bytes=4096 must dynamically shrink
    // system_prompt and preserve last_user_message + truncation_metadata instead of wiping them empty.
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Large Prompt Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "S".repeat(3200),
                "tools": ["file.read"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    state
        .activate_runtime_policy(Uuid::new_v4(), min_policy, 100)
        .await;
    let user_msg =
        "Preserve this exact operator instruction when system prompt shrinks.".to_string();
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "dynamic wire budget".into(),
            message: Some(user_msg.clone()),
        })
        .await
        .expect("create session");
    let bounded = build_harness_context(&state, session.id, None, None)
        .await
        .expect("dynamic wire budget must fit after shrinking system_prompt");
    let wire_bytes = serde_json::to_vec(&bounded).unwrap().len()
        + crate::provider::render_harness_system_prompt(&bounded.system_prompt).len();
    assert!(wire_bytes <= 4096, "wire_bytes {wire_bytes} > 4096");
    assert_eq!(
        bounded.last_user_message.as_deref(),
        Some(user_msg.as_str()),
        "last_user_message must not be wiped when shrinking system_prompt frees wire budget"
    );
    assert!(
        !bounded.system_prompt.is_empty() && bounded.system_prompt.len() < 3200,
        "system_prompt should be truncated non-emptily"
    );
    assert!(bounded.truncation_metadata.is_some());
}

#[tokio::test]
async fn r3_p1_3_bridge_auth_and_subgrant_enforce_ancestor_lineage_and_child_budget_validation() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state
        .list_agents()
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("agent");
    let def: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bridge Lineage Guard",
                "entrypoint": "bridge-lineage-guard",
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
                "step_graph": {"steps": [{"key": "s1", "type": "agent", "agent_id": agent.id, "start": true}]},
                "handoff_rules": {"root_task_grant": {"max_cost_usd_micros": 50_000, "max_turns": 10}},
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
            json!({"workflow_definition_id": def.id}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let root_id = run.root_task_grant_id.expect("root grant");
    let step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{}/claim", step.id),
            json!({
                "agent_id": agent.id,
                "worker_id": "test-worker",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let claimed_grant_id = Uuid::parse_str(
        claimed["task_grant"]["id"]
            .as_str()
            .expect("claimed grant id"),
    )
    .unwrap();
    assert_eq!(
        claimed_grant_id, root_id,
        "start step claim carries the root task grant"
    );
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id")).unwrap();
    let actual_owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("claimed owner")
        .to_string();
    let child_session_id = step.session_id.unwrap_or(run.primary_session_id);
    let root_grant = state.get_task_grant(root_id).await.unwrap();
    let attempt_id = Uuid::new_v4();
    state
        .update_workflow_step_delegation_state(
            step.id,
            &actual_owner,
            Some(attempt_id),
            None,
            None,
            None,
        )
        .await
        .expect("bind active_attempt_id");
    state
        .update_workflow_run_delegation_state(run.id, Some("running".to_string()), None, None)
        .await
        .expect("mark delegation running");

    // Mint a genuinely distinct child grant under root_id (lineage length 2: [child, root]).
    let mut child_grant_input = root_grant.clone();
    child_grant_input.id = Uuid::new_v4();
    child_grant_input.parent_grant_id = Some(root_id);
    child_grant_input.max_turns = Some(5);
    child_grant_input.max_cost_usd_micros = Some(20_000);
    child_grant_input.turns_used = 0;
    child_grant_input.tool_calls_used = 0;
    child_grant_input.cost_usd_micros_used = 0;
    let child_grant = state
        .create_subgrant_for_bridge(root_id, child_grant_input)
        .await
        .expect("mint distinct child grant under root");
    let child_id = child_grant.id;
    assert_ne!(
        child_id, root_id,
        "child grant must be distinct from root grant"
    );
    assert_eq!(child_grant.parent_grant_id, Some(root_id));
    let lineage = state.task_grant_lineage(child_id).await.unwrap();
    assert_eq!(lineage.len(), 2);
    assert_eq!(lineage[0].id, child_id);
    assert_eq!(lineage[1].id, root_id);

    // 1. Negative or zero child budgets on create_subgrant_for_bridge must fail with 400 Bad Request.
    for invalid_budget in [-1, 0] {
        let mut bad_subgrant = child_grant.clone();
        bad_subgrant.id = Uuid::new_v4();
        bad_subgrant.parent_grant_id = Some(child_id);
        bad_subgrant.max_cost_usd_micros = Some(invalid_budget);
        bad_subgrant.turns_used = 0;
        bad_subgrant.tool_calls_used = 0;
        bad_subgrant.cost_usd_micros_used = 0;
        let err = state
            .create_subgrant_for_bridge(child_id, bad_subgrant)
            .await
            .expect_err("non-positive child cost budget must fail validation");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }

    // 2. Mint a bridge token for the distinct child grant while root & child are active -> authenticates cleanly.
    let (_token_rec, raw_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run.id,
            workflow_step_run_id: step.id,
            session_id: child_session_id,
            task_grant_id: child_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: actual_owner.clone(),
            adapter_name: "claude_code".into(),
            allowed_surface: "mcp_bridge".into(),
            ttl_seconds: 300,
        })
        .await
        .expect("issue child bridge token");
    let authed = state
        .authenticate_runtime_bridge_token(&raw_token, false)
        .await
        .expect("distinct child bridge token must authenticate while root is active");
    assert_eq!(authed.task_grant.id, child_id);
    assert_ne!(authed.task_grant.id, root_id);

    // 3. Exhaust the ROOT grant's cost budget while distinct child_id still has full remaining budget (0 / 20_000):
    // bridge auth and grandchild minting must all fail 403.
    state
        .add_task_grant_cost(root_id, 50_000)
        .await
        .expect("exhaust root grant cost budget");
    assert_eq!(
        state
            .get_task_grant(child_id)
            .await
            .unwrap()
            .cost_usd_micros_used,
        0,
        "child grant itself still has unused cost budget"
    );
    let budget_auth_err = state
        .authenticate_runtime_bridge_token(&raw_token, false)
        .await
        .expect_err("child bridge token must be rejected when root ancestor budget is exhausted");
    assert_eq!(budget_auth_err.status, StatusCode::FORBIDDEN);
    assert!(budget_auth_err.message.contains("cost budget exhausted"));

    let mut grandchild_exhausted = child_grant.clone();
    grandchild_exhausted.id = Uuid::new_v4();
    grandchild_exhausted.parent_grant_id = Some(child_id);
    grandchild_exhausted.max_turns = Some(2);
    grandchild_exhausted.max_cost_usd_micros = Some(5_000);
    grandchild_exhausted.turns_used = 0;
    grandchild_exhausted.tool_calls_used = 0;
    grandchild_exhausted.cost_usd_micros_used = 0;
    assert_eq!(
        state
            .create_subgrant_for_bridge(child_id, grandchild_exhausted.clone())
            .await
            .expect_err("create_subgrant_for_bridge must reject under exhausted root ancestor")
            .status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        state
            .create_task_grant(grandchild_exhausted)
            .await
            .expect_err("create_task_grant must reject under exhausted root ancestor")
            .status,
        StatusCode::FORBIDDEN
    );

    // 4. On a second run with an active distinct (root_2, child_2) lineage, revoke ONLY root_2
    // (child_2 remains status="active"): bridge auth AND all 3 grandchild minting paths must fail 403.
    let run_2: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def.id}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let root_id_2 = run_2.root_task_grant_id.expect("root grant 2");
    let step_2 = state
        .list_workflow_step_runs(run_2.id)
        .await
        .unwrap()
        .remove(0);
    let claimed_2: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{}/claim", step_2.id),
            json!({
                "agent_id": agent.id,
                "worker_id": "test-worker-2",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let context_packet_id_2 = Uuid::parse_str(
        claimed_2["context_packet"]["id"]
            .as_str()
            .expect("packet 2"),
    )
    .unwrap();
    let owner_2 = claimed_2["step"]["claimed_by_worker"]
        .as_str()
        .expect("owner 2")
        .to_string();
    let child_session_id_2 = step_2.session_id.unwrap_or(run_2.primary_session_id);
    let attempt_id_2 = Uuid::new_v4();
    state
        .update_workflow_step_delegation_state(
            step_2.id,
            &owner_2,
            Some(attempt_id_2),
            None,
            None,
            None,
        )
        .await
        .expect("bind attempt 2");
    state
        .update_workflow_run_delegation_state(run_2.id, Some("running".to_string()), None, None)
        .await
        .expect("mark run 2 running");

    let root_grant_2 = state.get_task_grant(root_id_2).await.unwrap();
    let mut child_input_2 = root_grant_2.clone();
    child_input_2.id = Uuid::new_v4();
    child_input_2.parent_grant_id = Some(root_id_2);
    child_input_2.max_turns = Some(5);
    child_input_2.max_cost_usd_micros = Some(20_000);
    child_input_2.turns_used = 0;
    child_input_2.tool_calls_used = 0;
    child_input_2.cost_usd_micros_used = 0;
    let child_grant_2 = state
        .create_subgrant_for_bridge(root_id_2, child_input_2)
        .await
        .expect("mint distinct child grant 2");
    let child_id_2 = child_grant_2.id;
    assert_ne!(child_id_2, root_id_2);
    assert_eq!(state.task_grant_lineage(child_id_2).await.unwrap().len(), 2);

    let (_token_rec_2, raw_token_2) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_2.id,
            workflow_step_run_id: step_2.id,
            session_id: child_session_id_2,
            task_grant_id: child_id_2,
            context_packet_id: context_packet_id_2,
            parent_bridge_token_id: None,
            attempt_id: attempt_id_2,
            worker_id: owner_2,
            adapter_name: "claude_code".into(),
            allowed_surface: "mcp_bridge".into(),
            ttl_seconds: 300,
        })
        .await
        .expect("issue child bridge token 2");
    assert!(
        state
            .authenticate_runtime_bridge_token(&raw_token_2, false)
            .await
            .is_ok()
    );

    state
        .update_task_grant_status(root_id_2, "revoked")
        .await
        .expect("revoke root grant 2");
    assert_eq!(
        state.get_task_grant(child_id_2).await.unwrap().status,
        "active",
        "child grant remains active while root ancestor is revoked"
    );
    let auth_err = state
        .authenticate_runtime_bridge_token(&raw_token_2, false)
        .await
        .expect_err("child bridge token must be rejected when root ancestor grant is revoked");
    assert_eq!(auth_err.status, StatusCode::FORBIDDEN);
    assert!(auth_err.message.contains("task grant is not active"));

    let mut grandchild = child_grant_2.clone();
    grandchild.id = Uuid::new_v4();
    grandchild.parent_grant_id = Some(child_id_2);
    grandchild.max_turns = Some(2);
    grandchild.max_cost_usd_micros = Some(5_000);
    grandchild.turns_used = 0;
    grandchild.tool_calls_used = 0;
    grandchild.cost_usd_micros_used = 0;
    let sub_err = state
        .create_subgrant_for_bridge(child_id_2, grandchild.clone())
        .await
        .expect_err("create_subgrant_for_bridge must reject minting under a revoked root ancestor");
    assert_eq!(sub_err.status, StatusCode::FORBIDDEN);

    let grant_err = state
        .create_task_grant(grandchild.clone())
        .await
        .expect_err("create_task_grant must reject minting under a revoked root ancestor");
    assert_eq!(grant_err.status, StatusCode::FORBIDDEN);

    let mut grandchild_step = step_2.clone();
    grandchild_step.id = Uuid::new_v4();
    grandchild_step.step_key = "revoked-root-grandchild-step".into();
    grandchild_step.task_grant_id = None;
    grandchild_step.status = "queued".into();
    let mut grandchild_for_step = grandchild;
    grandchild_for_step.id = Uuid::new_v4();
    grandchild_for_step.workflow_step_run_id = Some(grandchild_step.id);
    let step_grant_err = state
        .create_workflow_step_run_with_task_grant(grandchild_step, grandchild_for_step)
        .await
        .expect_err(
            "create_workflow_step_run_with_task_grant must reject minting under a revoked root ancestor",
        );
    assert_eq!(step_grant_err.status, StatusCode::FORBIDDEN);
}

#[cfg(unix)]
struct OsEnvVarGuard {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

#[cfg(unix)]
impl OsEnvVarGuard {
    fn set_os(key: &'static str, value: &std::ffi::OsStr) -> Self {
        let previous = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, previous }
    }
}

#[cfg(unix)]
impl Drop for OsEnvVarGuard {
    fn drop(&mut self) {
        unsafe {
            match &self.previous {
                Some(prev) => std::env::set_var(self.key, prev),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

#[tokio::test]
async fn r4_p1_1_locked_ancestor_missing_policy_coverage_fails_closed_across_all_paths() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state.list_agents().await.unwrap().remove(0);

    // 50% rollout: active (buckets 50..99) has cap 200 micros; staged (buckets 0..49) has cap 5_000_000 micros.
    let mut active_policy = PolicyConfig::default();
    active_policy.defaults.max_cost_usd_micros = 200;
    let mut staged_policy = PolicyConfig::default();
    staged_policy.defaults.max_cost_usd_micros = 5_000_000;
    state
        .activate_runtime_policy(Uuid::new_v4(), active_policy.clone(), 100)
        .await;
    state
        .activate_runtime_policy(Uuid::new_v4(), staged_policy.clone(), 50)
        .await;

    let def: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "R4 P1-1 Fail-Closed Lineage",
                "entrypoint": "r4-p1-1-fail-closed-lineage",
                "default_agent_id": agent.id,
                "step_graph": {"steps": [{"key": "s1", "type": "agent", "agent_id": agent.id, "start": true}]},
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Pick a run whose primary session lands in the active cohort (bucket >= 50, cap=200).
    let mut active_cohort_run = None;
    for _ in 0..128 {
        let run: WorkflowRun = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-runs",
                json!({"workflow_definition_id": def.id}),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        if state
            .policy_for_session(run.primary_session_id)
            .await
            .unwrap()
            .defaults
            .max_cost_usd_micros
            == 200
        {
            active_cohort_run = Some(run);
            break;
        }
    }
    let run = active_cohort_run.expect("run in active cohort (cap=200)");
    let root_id = run.root_task_grant_id.expect("root grant");
    let base_step = state
        .list_workflow_step_runs(run.id)
        .await
        .unwrap()
        .remove(0);

    // Pick a child session in the staged cohort (bucket < 50, cap=5_000_000).
    let mut staged_session = None;
    for _ in 0..128 {
        let session = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "staged cohort child".into(),
                message: None,
            })
            .await
            .unwrap();
        if state
            .policy_for_session(session.id)
            .await
            .unwrap()
            .defaults
            .max_cost_usd_micros
            == 5_000_000
        {
            staged_session = Some(session);
            break;
        }
    }
    let child_session = staged_session.expect("child session in staged cohort (cap=5_000_000)");

    // Set root grant stored cap to 5_000_000 and spend to 200 (exhausted under active policy cap 200).
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let mut store = inner.write().await;
        let root_mut = store.task_grants.get_mut(&root_id).expect("root grant");
        root_mut.max_cost_usd_micros = Some(5_000_000);
        root_mut.cost_usd_micros_used = 200;
    }

    // 1. Direct locked-check unit test: empty lineage_defaults MUST fail closed (500), never fall back.
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let mut store = inner.write().await;
        let err = crate::store_workflows::ensure_memory_parent_lineage_allows_subgrant(
            &mut store,
            root_id,
            Utc::now(),
            &HashMap::new(),
        )
        .expect_err("missing locked ancestor policy coverage must fail closed");
        assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    // 2. All 3 grant creation paths reject under exhausted bucket>=50 parent and persist 0 grants / 0 steps.
    let root_grant = state.get_task_grant(root_id).await.unwrap();
    let make_child = |step_id: Option<Uuid>| {
        let mut child = root_grant.clone();
        child.id = Uuid::new_v4();
        child.parent_grant_id = Some(root_id);
        child.workflow_step_run_id = step_id;
        child.session_id = Some(child_session.id);
        child.grantee_session_id = Some(child_session.id);
        child.max_cost_usd_micros = Some(5_000);
        child.turns_used = 0;
        child.tool_calls_used = 0;
        child.cost_usd_micros_used = 0;
        child
    };

    let c1 = make_child(None);
    assert_eq!(
        state
            .create_task_grant(c1.clone())
            .await
            .expect_err("create_task_grant must reject exhausted parent")
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(state.get_task_grant(c1.id).await.is_err());

    let c2 = make_child(None);
    assert_eq!(
        state
            .create_subgrant_for_bridge(root_id, c2.clone())
            .await
            .expect_err("create_subgrant_for_bridge must reject exhausted parent")
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(state.get_task_grant(c2.id).await.is_err());

    let mut step_3 = base_step.clone();
    step_3.id = Uuid::new_v4();
    step_3.step_key = "r4-p1-1-exhausted-parent-step".into();
    step_3.session_id = Some(child_session.id);
    step_3.task_grant_id = None;
    step_3.status = "queued".into();
    let c3 = make_child(Some(step_3.id));
    assert_eq!(
        state
            .create_workflow_step_run_with_task_grant(step_3.clone(), c3.clone())
            .await
            .expect_err("create_workflow_step_run_with_task_grant must reject exhausted parent")
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(state.get_task_grant(c3.id).await.is_err());
    assert!(state.get_workflow_step_run(step_3.id).await.is_err());

    // 3. Nonexistent parent_grant_id propagates lineage lookup error (404) across all 3 paths without creating rows.
    let missing_parent_id = Uuid::new_v4();
    let mut missing_c1 = make_child(None);
    missing_c1.parent_grant_id = Some(missing_parent_id);
    assert_eq!(
        state
            .create_task_grant(missing_c1.clone())
            .await
            .expect_err("missing parent must fail closed on create_task_grant")
            .status,
        StatusCode::NOT_FOUND
    );
    assert!(state.get_task_grant(missing_c1.id).await.is_err());

    let mut missing_c2 = make_child(None);
    missing_c2.parent_grant_id = Some(missing_parent_id);
    assert_eq!(
        state
            .create_subgrant_for_bridge(missing_parent_id, missing_c2.clone())
            .await
            .expect_err("missing parent must fail closed on create_subgrant_for_bridge")
            .status,
        StatusCode::NOT_FOUND
    );
    assert!(state.get_task_grant(missing_c2.id).await.is_err());

    let mut missing_step = base_step.clone();
    missing_step.id = Uuid::new_v4();
    missing_step.step_key = "r4-p1-1-missing-parent-step".into();
    missing_step.session_id = Some(child_session.id);
    missing_step.task_grant_id = None;
    missing_step.status = "queued".into();
    let mut missing_c3 = make_child(Some(missing_step.id));
    missing_c3.parent_grant_id = Some(missing_parent_id);
    assert_eq!(
        state
            .create_workflow_step_run_with_task_grant(missing_step.clone(), missing_c3.clone())
            .await
            .expect_err(
                "missing parent must fail closed on create_workflow_step_run_with_task_grant"
            )
            .status,
        StatusCode::NOT_FOUND
    );
    assert!(state.get_task_grant(missing_c3.id).await.is_err());
    assert!(state.get_workflow_step_run(missing_step.id).await.is_err());

    // 4. Multi-level partial lineage_defaults (parent present, root missing) fails closed without mutating parent.
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let mut store = inner.write().await;
        // Temporarily lower root spend so we can insert an intermediate child grant, then re-exhaust root.
        store
            .task_grants
            .get_mut(&root_id)
            .expect("root")
            .cost_usd_micros_used = 50;
    }
    let mut mid_child = make_child(None);
    mid_child.max_cost_usd_micros = Some(100);
    let mid_child = state
        .create_task_grant(mid_child)
        .await
        .expect("healthy parent/child rollout creation succeeds");
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let mut store = inner.write().await;
        store
            .task_grants
            .get_mut(&root_id)
            .expect("root")
            .cost_usd_micros_used = 200;
        let mut partial_defaults = HashMap::new();
        partial_defaults.insert(mid_child.id, staged_policy.defaults.clone());
        let err = crate::store_workflows::ensure_memory_parent_lineage_allows_subgrant(
            &mut store,
            mid_child.id,
            Utc::now(),
            &partial_defaults,
        )
        .expect_err("partial lineage_defaults missing root ancestor must fail closed");
        assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
    }
}

#[tokio::test]
#[ignore]
async fn postgres_r4_p1_1_lock_timeout_and_missing_ancestor_policy_fail_closed_all_three_paths() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let admin_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect admin postgres");
    run_migrations(&admin_pool).await.expect("run migrations");

    // Caller pool enforces lock_timeout = 500ms on every connection (exact Round-4 repro).
    let caller_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '500ms'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await
        .expect("connect caller postgres");

    let mut admin_state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&admin_pool, admin_state.tenant_id)
        .await
        .expect("seed tenant");
    admin_state.store = StoreBackend::Postgres(admin_pool.clone());
    admin_state.execution_queue =
        ExecutionQueue::postgres(admin_pool.clone(), admin_state.tenant_id);
    admin_state
        .seed_demo_agent()
        .await
        .expect("seed demo agent");

    let mut caller_state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    caller_state.tenant_id = admin_state.tenant_id;
    caller_state.store = StoreBackend::Postgres(caller_pool.clone());
    caller_state.execution_queue =
        ExecutionQueue::postgres(caller_pool.clone(), caller_state.tenant_id);

    let tenant_id = admin_state.tenant_id;
    let agent = admin_state.list_agents().await.unwrap().remove(0);

    // Configure single tenant with 50% rollout in Postgres:
    // - active policy (buckets 50..99, including bucket 86): max_cost_usd_micros = 200
    // - staged policy (buckets 0..49, including bucket 0): max_cost_usd_micros = 5_000_000
    let mut active_policy = PolicyConfig::default();
    active_policy.defaults.max_cost_usd_micros = 200;
    let mut staged_policy = PolicyConfig::default();
    staged_policy.defaults.max_cost_usd_micros = 5_000_000;

    let active_rev = admin_state
        .create_policy_revision(
            CreatePolicyRevision {
                name: format!("r4-active-{}", Uuid::new_v4()),
                body: serde_json::to_value(&active_policy).unwrap(),
            },
            "r4-test".into(),
        )
        .await
        .expect("create active policy revision");
    let staged_rev = admin_state
        .create_policy_revision(
            CreatePolicyRevision {
                name: format!("r4-staged-{}", Uuid::new_v4()),
                body: serde_json::to_value(&staged_policy).unwrap(),
            },
            "r4-test".into(),
        )
        .await
        .expect("create staged policy revision");
    sqlx::query(
        "INSERT INTO tenant_policy_runtime_state
            (tenant_id, active_revision_id, staged_revision_id, staged_rollout_percent, updated_at)
         VALUES ($1, $2, $3, 50, now())
         ON CONFLICT (tenant_id) DO UPDATE
         SET active_revision_id = EXCLUDED.active_revision_id,
             staged_revision_id = EXCLUDED.staged_revision_id,
             staged_rollout_percent = EXCLUDED.staged_rollout_percent,
             updated_at = now()",
    )
    .bind(tenant_id)
    .bind(active_rev.id)
    .bind(staged_rev.id)
    .execute(&admin_pool)
    .await
    .expect("persist 50% rollout state");

    // Create deterministic bucket-86 parent session and bucket-0 child session.
    let base_u128 = Uuid::new_v4().as_u128();
    let aligned_base = base_u128 - (base_u128 % 100);
    let parent_session_id = Uuid::from_u128(aligned_base + 86);
    let child_session_id = Uuid::from_u128(aligned_base);
    assert_eq!(parent_session_id.as_u128() % 100, 86);
    assert_eq!(child_session_id.as_u128() % 100, 0);

    for (session_id, title) in [
        (parent_session_id, "r4 bucket-86 parent session"),
        (child_session_id, "r4 bucket-0 child session"),
    ] {
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
             VALUES ($1, $2, $3, $4, 'idle')",
        )
        .bind(session_id)
        .bind(tenant_id)
        .bind(agent.id)
        .bind(title)
        .execute(&admin_pool)
        .await
        .expect("insert session");
    }
    assert_eq!(
        caller_state
            .policy_for_session(parent_session_id)
            .await
            .unwrap()
            .defaults
            .max_cost_usd_micros,
        200
    );
    assert_eq!(
        caller_state
            .policy_for_session(child_session_id)
            .await
            .unwrap()
            .defaults
            .max_cost_usd_micros,
        5_000_000
    );

    // Create workflow definition + running workflow run + active exhausted bucket-86 parent grant.
    let now = Utc::now();
    let def = admin_state
        .create_workflow_definition(WorkflowDefinition {
            id: Uuid::new_v4(),
            pack_installation_id: None,
            pack_id: None,
            pack_version: None,
            name: "R4 PG17 Lock Timeout Fail-Closed".into(),
            entrypoint: format!("r4-pg17-{}", Uuid::new_v4()),
            trigger_type: "manual".into(),
            default_agent_id: agent.id,
            default_environment_id: None,
            input_schema_ref: None,
            output_schema_ref: None,
            execution_strategy: "managed_graph".into(),
            runtime_adapter: None,
            runtime_mode: None,
            runtime_capability_contract: json!({}),
            event_ingestion_policy: "strict".into(),
            approval_policy_ref: None,
            eval_gate_refs: Vec::new(),
            step_graph: json!({"steps": [{"key": "start", "type": "agent", "start": true}]}),
            handoff_rules: json!({}),
            release_state: "released".into(),
            created_at: now,
            updated_at: now,
            archived_at: None,
        })
        .await
        .expect("create workflow definition");
    let run = admin_state
        .create_workflow_run(WorkflowRun {
            started_by: None,
            id: Uuid::new_v4(),
            workflow_definition_id: def.id,
            pack_installation_id: None,
            source_event_id: None,
            source_work_item_id: None,
            source_schedule_id: None,
            status: "running".into(),
            primary_session_id: parent_session_id,
            root_task_grant_id: None,
            input_payload: json!({}),
            input_digest: format!("r4-pg17-{}", Uuid::new_v4()),
            execution_strategy: "managed_graph".into(),
            runtime_adapter: None,
            runtime_mode: None,
            delegation_status: None,
            external_run_ref: None,
            runtime_event_cursor: None,
            runtime_envelope: json!({}),
            started_at: Some(now),
            completed_at: None,
            audit_trace_id: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create workflow run");

    let parent_grant = admin_state
        .create_task_grant(TaskGrant {
            id: Uuid::new_v4(),
            workflow_run_id: run.id,
            workflow_step_run_id: None,
            session_id: Some(parent_session_id),
            parent_grant_id: None,
            source_event_id: None,
            source_handoff_id: None,
            issuer_subject: "system".into(),
            grantee_agent_id: Some(agent.id),
            grantee_session_id: Some(parent_session_id),
            agent_class: None,
            objective: "exhausted bucket-86 parent".into(),
            risk_level: "low".into(),
            status: "active".into(),
            expires_at: None,
            max_turns: Some(10),
            max_tool_calls: Some(10),
            max_runtime_seconds: Some(600),
            max_cost_usd_micros: Some(5_000_000),
            turns_used: 0,
            tool_calls_used: 0,
            cost_usd_micros_used: 0,
            semantic_scopes: json!({}),
            memory_scope: json!({}),
            tool_scope: json!({}),
            connector_scope: json!({}),
            approval_policy: json!({}),
            external_effects: json!({}),
            context_packet_id: None,
            policy_revision_id: None,
            immutable_args_hash: None,
            audit_trace_id: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create bucket-86 parent grant");
    admin_state
        .update_workflow_run_root_task_grant(run.id, parent_grant.id)
        .await
        .expect("bind root task grant");
    admin_state
        .add_task_grant_cost(parent_grant.id, 200)
        .await
        .expect("record 200 micros spend exhausting bucket-86 policy cap");

    let make_child_grant = |parent_id: Uuid, step_id: Option<Uuid>| TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: run.id,
        workflow_step_run_id: step_id,
        session_id: Some(child_session_id),
        parent_grant_id: Some(parent_id),
        source_event_id: None,
        source_handoff_id: None,
        issuer_subject: "system".into(),
        grantee_agent_id: Some(agent.id),
        grantee_session_id: Some(child_session_id),
        agent_class: None,
        objective: "bucket-0 child requesting 5000 micros".into(),
        risk_level: "low".into(),
        status: "active".into(),
        expires_at: None,
        max_turns: Some(2),
        max_tool_calls: Some(2),
        max_runtime_seconds: Some(300),
        max_cost_usd_micros: Some(5_000),
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: json!({}),
        memory_scope: json!({}),
        tool_scope: json!({}),
        connector_scope: json!({}),
        approval_policy: json!({}),
        external_effects: json!({}),
        context_packet_id: None,
        policy_revision_id: None,
        immutable_args_hash: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    };
    let make_child_step = |step_key: &str| WorkflowStepRun {
        id: Uuid::new_v4(),
        workflow_run_id: run.id,
        step_key: step_key.to_string(),
        step_type: "agent".into(),
        agent_id: Some(agent.id),
        agent_version_id: None,
        session_id: Some(child_session_id),
        thread_id: None,
        handoff_id: None,
        task_grant_id: None,
        environment_id: None,
        status: "queued".into(),
        input_payload: json!({}),
        output_payload: json!({}),
        artifact_ids: Vec::new(),
        approval_ids: Vec::new(),
        tool_call_ids: Vec::new(),
        claimed_by_worker: None,
        claim_owner_version: 0,
        lease_expires_at: None,
        context_packet_id: None,
        external_run_ref: None,
        runtime_event_cursor: None,
        resume_after_event_seq: None,
        active_attempt_id: None,
        started_at: None,
        completed_at: None,
        scheduled_at: None,
        created_at: now,
        updated_at: now,
    };

    // Helper: hold ACCESS EXCLUSIVE lock on task_grants for 750ms while caller runs with 500ms lock_timeout.
    let spawn_table_locker = |pool: sqlx::PgPool| {
        let (tx_locked, rx_locked) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let mut lock_tx = pool.begin().await.expect("begin lock tx");
            sqlx::query("LOCK TABLE task_grants IN ACCESS EXCLUSIVE MODE")
                .execute(&mut *lock_tx)
                .await
                .expect("acquire exclusive lock on task_grants");
            let _ = tx_locked.send(());
            tokio::time::sleep(std::time::Duration::from_millis(750)).await;
            lock_tx.commit().await.expect("release lock tx");
        });
        (rx_locked, handle)
    };

    // Path 1: create_task_grant under 500ms lock_timeout + 750ms exclusive lock -> MUST FAIL CLOSED, 0 rows persisted.
    let child_1 = make_child_grant(parent_grant.id, None);
    let (rx_locked, lock_handle) = spawn_table_locker(admin_pool.clone());
    rx_locked.await.expect("lock acquired");
    let err_1 = caller_state
        .create_task_grant(child_1.clone())
        .await
        .expect_err("create_task_grant must propagate lock timeout and fail closed");
    assert_eq!(err_1.status, StatusCode::INTERNAL_SERVER_ERROR);
    lock_handle.await.expect("locker completed");
    let persisted_1: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_grants WHERE tenant_id = $1 AND id = $2")
            .bind(tenant_id)
            .bind(child_1.id)
            .fetch_one(&admin_pool)
            .await
            .expect("readback child 1");
    assert_eq!(
        persisted_1, 0,
        "create_task_grant persisted zero child grants"
    );

    // Path 2: create_subgrant_for_bridge under 500ms lock_timeout + 750ms exclusive lock -> MUST FAIL CLOSED, 0 rows persisted.
    let child_2 = make_child_grant(parent_grant.id, None);
    let (rx_locked, lock_handle) = spawn_table_locker(admin_pool.clone());
    rx_locked.await.expect("lock acquired");
    let err_2 = caller_state
        .create_subgrant_for_bridge(parent_grant.id, child_2.clone())
        .await
        .expect_err("create_subgrant_for_bridge must propagate lock timeout and fail closed");
    assert_eq!(err_2.status, StatusCode::INTERNAL_SERVER_ERROR);
    lock_handle.await.expect("locker completed");
    let persisted_2: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_grants WHERE tenant_id = $1 AND id = $2")
            .bind(tenant_id)
            .bind(child_2.id)
            .fetch_one(&admin_pool)
            .await
            .expect("readback child 2");
    assert_eq!(
        persisted_2, 0,
        "create_subgrant_for_bridge persisted zero child grants"
    );

    // Path 3: create_workflow_step_run_with_task_grant under 500ms lock_timeout + 750ms exclusive lock -> MUST FAIL CLOSED, 0 rows persisted.
    let step_3 = make_child_step("r4-pg17-lock-timeout-step");
    let child_3 = make_child_grant(parent_grant.id, Some(step_3.id));
    let (rx_locked, lock_handle) = spawn_table_locker(admin_pool.clone());
    rx_locked.await.expect("lock acquired");
    let err_3 = caller_state
        .create_workflow_step_run_with_task_grant(step_3.clone(), child_3.clone())
        .await
        .expect_err(
            "create_workflow_step_run_with_task_grant must propagate lock timeout and fail closed",
        );
    assert_eq!(err_3.status, StatusCode::INTERNAL_SERVER_ERROR);
    lock_handle.await.expect("locker completed");
    let persisted_3_grants: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_grants WHERE tenant_id = $1 AND id = $2")
            .bind(tenant_id)
            .bind(child_3.id)
            .fetch_one(&admin_pool)
            .await
            .expect("readback child 3 grant");
    let persisted_3_steps: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow_step_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(step_3.id)
    .fetch_one(&admin_pool)
    .await
    .expect("readback child 3 step");
    assert_eq!(persisted_3_grants, 0, "zero child grants persisted");
    assert_eq!(persisted_3_steps, 0, "zero workflow steps persisted");

    // Direct locked PG helper check: missing ancestor in lineage_defaults fails closed (500).
    {
        let mut tx = admin_pool.begin().await.expect("begin direct check tx");
        let direct_err = crate::store_workflows::ensure_postgres_parent_lineage_allows_subgrant(
            &mut tx,
            tenant_id,
            parent_grant.id,
            Utc::now(),
            &HashMap::new(),
        )
        .await
        .expect_err("empty lineage_defaults must fail closed in Postgres locked check");
        assert_eq!(direct_err.status, StatusCode::INTERNAL_SERVER_ERROR);
        tx.rollback().await.expect("rollback direct check tx");
    }

    // Healthy reads (no lock): exhausted bucket-86 parent STILL rejects all 3 paths with 403 and 0 persisted rows.
    let healthy_deny_1 = make_child_grant(parent_grant.id, None);
    assert_eq!(
        caller_state
            .create_task_grant(healthy_deny_1.clone())
            .await
            .expect_err("exhausted parent rejected on healthy read")
            .status,
        StatusCode::FORBIDDEN
    );
    let healthy_deny_2 = make_child_grant(parent_grant.id, None);
    assert_eq!(
        caller_state
            .create_subgrant_for_bridge(parent_grant.id, healthy_deny_2.clone())
            .await
            .expect_err("exhausted parent rejected on healthy bridge read")
            .status,
        StatusCode::FORBIDDEN
    );
    let healthy_deny_step = make_child_step("r4-pg17-healthy-deny-step");
    let healthy_deny_3 = make_child_grant(parent_grant.id, Some(healthy_deny_step.id));
    assert_eq!(
        caller_state
            .create_workflow_step_run_with_task_grant(
                healthy_deny_step.clone(),
                healthy_deny_3.clone(),
            )
            .await
            .expect_err("exhausted parent rejected on healthy step+grant read")
            .status,
        StatusCode::FORBIDDEN
    );
    let total_child_grants_under_exhausted: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_grants WHERE tenant_id = $1 AND parent_grant_id = $2",
    )
    .bind(tenant_id)
    .bind(parent_grant.id)
    .fetch_one(&admin_pool)
    .await
    .expect("readback child count under exhausted parent");
    assert_eq!(total_child_grants_under_exhausted, 0);

    // Healthy parent in bucket 0 (cap = 5_000_000, spend = 200): all 3 creation paths succeed accurately!
    let run_ok = admin_state
        .create_workflow_run(WorkflowRun {
            started_by: None,
            id: Uuid::new_v4(),
            workflow_definition_id: def.id,
            pack_installation_id: None,
            source_event_id: None,
            source_work_item_id: None,
            source_schedule_id: None,
            status: "running".into(),
            primary_session_id: child_session_id,
            root_task_grant_id: None,
            input_payload: json!({}),
            input_digest: format!("r4-pg17-ok-{}", Uuid::new_v4()),
            execution_strategy: "managed_graph".into(),
            runtime_adapter: None,
            runtime_mode: None,
            delegation_status: None,
            external_run_ref: None,
            runtime_event_cursor: None,
            runtime_envelope: json!({}),
            started_at: Some(now),
            completed_at: None,
            audit_trace_id: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create healthy run");
    let mut healthy_parent = parent_grant.clone();
    healthy_parent.id = Uuid::new_v4();
    healthy_parent.workflow_run_id = run_ok.id;
    healthy_parent.session_id = Some(child_session_id);
    healthy_parent.grantee_session_id = Some(child_session_id);
    healthy_parent.cost_usd_micros_used = 0;
    let healthy_parent = admin_state
        .create_task_grant(healthy_parent)
        .await
        .expect("create healthy bucket-0 parent");
    admin_state
        .update_workflow_run_root_task_grant(run_ok.id, healthy_parent.id)
        .await
        .expect("bind healthy root grant");
    admin_state
        .add_task_grant_cost(healthy_parent.id, 200)
        .await
        .expect("record 200 micros spend within 5M bucket-0 cap");

    let mut ok_c1 = make_child_grant(healthy_parent.id, None);
    ok_c1.workflow_run_id = run_ok.id;
    let created_c1 = caller_state
        .create_task_grant(ok_c1)
        .await
        .expect("healthy create_task_grant succeeds");

    let mut ok_c2 = make_child_grant(healthy_parent.id, None);
    ok_c2.workflow_run_id = run_ok.id;
    let created_c2 = caller_state
        .create_subgrant_for_bridge(healthy_parent.id, ok_c2)
        .await
        .expect("healthy create_subgrant_for_bridge succeeds");

    let mut ok_step = make_child_step("r4-pg17-healthy-ok-step");
    ok_step.workflow_run_id = run_ok.id;
    let mut ok_c3 = make_child_grant(healthy_parent.id, Some(ok_step.id));
    ok_c3.workflow_run_id = run_ok.id;
    let (created_step, created_c3) = caller_state
        .create_workflow_step_run_with_task_grant(ok_step, ok_c3)
        .await
        .expect("healthy create_workflow_step_run_with_task_grant succeeds");

    let persisted_ok: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_grants WHERE tenant_id = $1 AND id IN ($2, $3, $4)",
    )
    .bind(tenant_id)
    .bind(created_c1.id)
    .bind(created_c2.id)
    .bind(created_c3.id)
    .fetch_one(&admin_pool)
    .await
    .expect("readback healthy child grants");
    let persisted_ok_step: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow_step_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(created_step.id)
    .fetch_one(&admin_pool)
    .await
    .expect("readback healthy step");
    assert_eq!(persisted_ok, 3);
    assert_eq!(persisted_ok_step, 1);
}

#[tokio::test]
async fn r4_p2_1_env_parsing_rejects_non_utf8_negative_zero_and_i64_max_boundary() {
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    const INT_VAR: &str = "MDN_AGENTS_PROVIDER_DAILY_REQUEST_LIMIT";
    const FLOAT_VAR: &str = "MDN_AGENTS_PROVIDER_DAILY_COST_LIMIT_CENTS";

    // Unset -> Ok(None)
    {
        let _int = EnvVarGuard::remove(INT_VAR);
        let _flt = EnvVarGuard::remove(FLOAT_VAR);
        assert_eq!(
            crate::session_loop_runtime::parse_env_non_negative_i64(INT_VAR).unwrap(),
            None
        );
        assert_eq!(
            crate::session_loop_runtime::parse_env_pricing_number(FLOAT_VAR).unwrap(),
            None
        );
    }

    // Empty and whitespace -> Ok(None)
    for blank in ["", "   ", "\t\n "] {
        let _int = EnvVarGuard::set(INT_VAR, blank);
        let _flt = EnvVarGuard::set(FLOAT_VAR, blank);
        assert_eq!(
            crate::session_loop_runtime::parse_env_non_negative_i64(INT_VAR).unwrap(),
            None
        );
        assert_eq!(
            crate::session_loop_runtime::parse_env_pricing_number(FLOAT_VAR).unwrap(),
            None
        );
    }

    // Valid values with surrounding whitespace -> Ok(Some(...))
    {
        let _int = EnvVarGuard::set(INT_VAR, " 42 ");
        let _flt = EnvVarGuard::set(FLOAT_VAR, " 0.00004 ");
        assert_eq!(
            crate::session_loop_runtime::parse_env_non_negative_i64(INT_VAR).unwrap(),
            Some(42)
        );
        assert_eq!(
            crate::session_loop_runtime::parse_env_pricing_number(FLOAT_VAR).unwrap(),
            Some(0.00004)
        );
    }

    // Non-UTF-8 byte 0xFF must fail closed (400), never silently drop a configured limit.
    #[cfg(unix)]
    {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let bad_utf8 = OsString::from_vec(vec![0xFF]);
        let _int = OsEnvVarGuard::set_os(INT_VAR, &bad_utf8);
        let int_err = crate::session_loop_runtime::parse_env_non_negative_i64(INT_VAR)
            .expect_err("non-UTF-8 integer env var must fail closed");
        assert_eq!(int_err.status, StatusCode::BAD_REQUEST);
        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        let budget_err = crate::session_loop_runtime::enforce_env_fallback_provider_budget(
            &state,
            "environment-fallback",
        )
        .await
        .expect_err("non-UTF-8 daily request limit must not be silently dropped");
        assert_eq!(budget_err.status, StatusCode::BAD_REQUEST);
        drop(_int);

        let _flt = OsEnvVarGuard::set_os(FLOAT_VAR, &bad_utf8);
        let flt_err = crate::session_loop_runtime::parse_env_pricing_number(FLOAT_VAR)
            .expect_err("non-UTF-8 pricing env var must fail closed");
        assert_eq!(flt_err.status, StatusCode::BAD_REQUEST);
        let cost_budget_err = crate::session_loop_runtime::enforce_env_fallback_provider_budget(
            &state,
            "environment-fallback",
        )
        .await
        .expect_err("non-UTF-8 daily cost limit must not be silently dropped");
        assert_eq!(cost_budget_err.status, StatusCode::BAD_REQUEST);
    }

    // Invalid pricing numbers: negative zero, underflowed negative zero, i64::MAX+1, non-finite, text.
    for bad_float in [
        "-0.0",
        "-0",
        "-1e-999",
        " -1e-999 ",
        "9223372036854775808",
        "922337203685477.5808",
        "abc",
        "-1",
        "NaN",
        "+Inf",
        "-Inf",
        "1e309",
    ] {
        let _flt = EnvVarGuard::set(FLOAT_VAR, bad_float);
        let err = crate::session_loop_runtime::parse_env_pricing_number(FLOAT_VAR)
            .expect_err(&format!("pricing env value {bad_float:?} must be rejected"));
        assert_eq!(
            err.status,
            StatusCode::BAD_REQUEST,
            "pricing env value {bad_float:?} should return 400"
        );
    }

    // Invalid integer limits: overflow, negative, negative zero, non-numeric, float strings.
    for bad_int in [
        "-0",
        "-1",
        "9223372036854775808",
        "abc",
        "NaN",
        "+Inf",
        "1e309",
        "-1e-999",
    ] {
        let _int = EnvVarGuard::set(INT_VAR, bad_int);
        let err = crate::session_loop_runtime::parse_env_non_negative_i64(INT_VAR)
            .expect_err(&format!("integer env value {bad_int:?} must be rejected"));
        assert_eq!(
            err.status,
            StatusCode::BAD_REQUEST,
            "integer env value {bad_int:?} should return 400"
        );
    }
}

#[tokio::test]
async fn r4_p2_3_rounding_boundary_parity_across_grant_daily_budget_and_usage_summary() {
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _api_key = EnvVarGuard::set("MDN_AGENTS_TEST_R4_P2_3_KEY", "test-key");

    // 1. Direct micro-USD parity check at 0.00004c/req + 0.00004c/1k prompt tokens (1k prompt tokens).
    let pricing = crate::session_loop_runtime::ProviderPricing {
        per_request_cents: 0.00004,
        per_1k_prompt_tokens_cents: Some(0.00004),
        per_1k_completion_tokens_cents: Some(0.0),
    };
    let usage = crate::provider::ProviderTokenUsage {
        prompt_tokens: 1_000,
        completion_tokens: 0,
        total_tokens: 1_000,
    };
    let req_micros = crate::session_loop_runtime::event_llm_request_cost_usd_micros(pricing)
        .expect("request micros");
    let tok_micros =
        crate::session_loop_runtime::event_llm_response_token_cost_usd_micros(pricing, 1_000, 0)
            .expect("token micros");
    let grant_cost_micros =
        crate::session_loop_runtime::provider_cost_usd_micros(pricing, Some(&usage))
            .expect("provider cost micros");
    assert_eq!(req_micros, 1);
    assert_eq!(tok_micros, 1);
    assert_eq!(grant_cost_micros as u128, req_micros + tok_micros);
    assert_eq!(grant_cost_micros, 2);

    // 2. Full runtime turn parity across TaskGrant debit, daily budget estimator, and UsageSummary.
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr, server) = spawn_mock_openai_server(
        captured,
        calls.clone(),
        json!({
            "choices": [{
                "message": {
                    "content": "rounding parity check",
                    "tool_calls": []
                }
            }],
            "usage": {
                "prompt_tokens": 1_000,
                "completion_tokens": 0,
                "total_tokens": 1_000
            }
        }),
    )
    .await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let provider = state
        .create_provider(CreateProviderRecord {
            provider_type: "openai_compatible".to_string(),
            name: "r4-rounding-parity-provider".to_string(),
            base_url: Some(format!("http://{addr}")),
            default_model: Some("gpt-5.5".to_string()),
            config: json!({
                "api_key_env": "MDN_AGENTS_TEST_R4_P2_3_KEY",
                "budget": {"daily_cost_limit_cents": 1.0},
                "pricing": {
                    "per_request_cents": 0.00004,
                    "per_1k_prompt_tokens_cents": 0.00004,
                    "per_1k_completion_tokens_cents": 0.0
                }
            }),
        })
        .await
        .expect("create provider");

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "R4 P2-3 parity agent",
                "provider": provider.name,
                "model": "gpt-5.5",
                "tools": ["file.read"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "R4 P2-3 rounding parity",
                "entrypoint": "r4-p2-3-rounding-parity",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let root_grant_id = run.root_task_grant_id.expect("root grant");
    let since = Utc::now() - chrono::Duration::minutes(5);
    let job = enqueue_session_loop(&state, run.primary_session_id, None, "parity turn")
        .await
        .expect("enqueue");
    run_session_loop(&state, &job)
        .await
        .expect("session loop succeeds");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let debited_grant_micros = state
        .get_task_grant(root_grant_id)
        .await
        .unwrap()
        .cost_usd_micros_used;
    let daily_budget_micros =
        crate::session_loop_runtime::provider_estimated_cost_usd_micros_since(
            &state, &provider, since,
        )
        .await
        .expect("daily budget estimate");
    let summary = crate::usage_summary_runtime::build_usage_summary(&state)
        .await
        .expect("usage summary");
    let provider_usage = &summary.by_provider[&provider.name];
    let budget_status = summary
        .provider_budgets
        .iter()
        .find(|b| b.provider_name == provider.name)
        .expect("provider budget status");

    assert_eq!(debited_grant_micros, 2);
    assert_eq!(daily_budget_micros, 2);
    assert_eq!(
        debited_grant_micros as u128, daily_budget_micros,
        "task grant debit must equal daily budget estimator in micro-USD"
    );
    let expected_cents = crate::session_loop_runtime::usd_micros_to_cents(daily_budget_micros);
    assert_eq!(provider_usage.estimated_cost_cents, expected_cents);
    assert_eq!(summary.estimated_provider_cost_cents, expected_cents);
    assert_eq!(budget_status.estimated_cost_cents, expected_cents);
    assert_eq!(
        crate::session_loop_runtime::cents_to_usd_micros(provider_usage.estimated_cost_cents)
            .unwrap(),
        debited_grant_micros
    );
    server.abort();
}

#[tokio::test]
async fn r4_p2_4_add_task_grant_cost_overflow_leaves_in_memory_lineage_unmodified() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let agent = state.list_agents().await.unwrap().remove(0);
    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "R4 P2-4 atomic cost overflow",
                "entrypoint": "r4-p2-4-atomic-cost-overflow",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: WorkflowRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": def["id"]}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let root_id = run.root_task_grant_id.expect("root grant");
    let root_grant = state.get_task_grant(root_id).await.unwrap();

    let mut child_input = root_grant.clone();
    child_input.id = Uuid::new_v4();
    child_input.parent_grant_id = Some(root_id);
    child_input.turns_used = 0;
    child_input.tool_calls_used = 0;
    child_input.cost_usd_micros_used = 0;
    let child = state
        .create_task_grant(child_input)
        .await
        .expect("create child grant");

    let mut grandchild_input = child.clone();
    grandchild_input.id = Uuid::new_v4();
    grandchild_input.parent_grant_id = Some(child.id);
    grandchild_input.turns_used = 0;
    grandchild_input.tool_calls_used = 0;
    grandchild_input.cost_usd_micros_used = 0;
    let grandchild = state
        .create_task_grant(grandchild_input)
        .await
        .expect("create grandchild grant");

    // Seed root at i64::MAX and both descendants at 200.
    let (root_ts, child_ts, grandchild_ts) = {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let mut store = inner.write().await;
        store
            .task_grants
            .get_mut(&root_id)
            .expect("root")
            .cost_usd_micros_used = i64::MAX;
        store
            .task_grants
            .get_mut(&child.id)
            .expect("child")
            .cost_usd_micros_used = 200;
        store
            .task_grants
            .get_mut(&grandchild.id)
            .expect("grandchild")
            .cost_usd_micros_used = 200;
        (
            store.task_grants[&root_id].updated_at,
            store.task_grants[&child.id].updated_at,
            store.task_grants[&grandchild.id].updated_at,
        )
    };

    let err = state
        .add_task_grant_cost(grandchild.id, 1)
        .await
        .expect_err("root i64::MAX + 1 must fail with overflow");
    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.contains("overflow"));

    // Verify atomic no-mutation: neither descendant was incremented from 200 to 201.
    let root_after = state.get_task_grant(root_id).await.unwrap();
    let child_after = state.get_task_grant(child.id).await.unwrap();
    let grandchild_after = state.get_task_grant(grandchild.id).await.unwrap();
    assert_eq!(root_after.cost_usd_micros_used, i64::MAX);
    assert_eq!(child_after.cost_usd_micros_used, 200);
    assert_eq!(grandchild_after.cost_usd_micros_used, 200);
    assert_eq!(root_after.updated_at, root_ts);
    assert_eq!(child_after.updated_at, child_ts);
    assert_eq!(grandchild_after.updated_at, grandchild_ts);
}

#[tokio::test]
async fn usage_summary_counts_all_session_events_while_scanning_only_llm_events() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.unwrap();
    let agent = state.list_agents().await.unwrap().remove(0);
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "usage-scan-session".into(),
            message: None,
        })
        .await
        .unwrap();
    let provider = state
        .create_provider(CreateProviderRecord {
            name: "usage-scan-provider".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some("http://example.invalid".into()),
            default_model: Some("m".into()),
            config: json!({}),
        })
        .await
        .unwrap();

    let baseline_events = state.count_events_for_existing_sessions().await.unwrap();

    for idx in 0..3 {
        state
            .append_event(
                "system",
                None,
                session.id,
                "thread.status_changed",
                json!({ "step": idx }),
            )
            .await
            .unwrap();
    }
    state
        .append_event(
            "agent",
            None,
            session.id,
            "llm.request",
            json!({ "provider": provider.name, "model": "m" }),
        )
        .await
        .unwrap();
    state
        .append_event(
            "agent",
            None,
            session.id,
            "llm.response",
            json!({
                "provider": provider.name,
                "model": "m",
                "usage": { "prompt_tokens": 120, "completion_tokens": 30 }
            }),
        )
        .await
        .unwrap();

    // Insert an orphan event directly into memory storage for a non-existent session to verify join parity.
    if let crate::store_backend::StoreBackend::Memory(inner) = &state.store {
        let orphan_session_id = Uuid::new_v4();
        inner
            .write()
            .await
            .events
            .entry(orphan_session_id)
            .or_default()
            .push(crate::SessionEvent {
                id: Uuid::new_v4(),
                session_id: orphan_session_id,
                seq: 1,
                parent_event_id: None,
                actor_type: "system".to_string(),
                actor_id: None,
                event_type: "thread.status_changed".to_string(),
                payload: json!({ "orphan": true }),
                created_at: chrono::Utc::now(),
            });
    }

    assert_eq!(
        state.count_events_for_existing_sessions().await.unwrap(),
        baseline_events + 5
    );
    assert_eq!(state.list_all_llm_events().await.unwrap().len(), 2);

    let summary = crate::usage_summary_runtime::build_usage_summary(&state)
        .await
        .unwrap();
    assert_eq!(summary.event_count, baseline_events + 5);
    assert_eq!(summary.provider_request_count, 1);
    assert_eq!(summary.provider_response_count, 1);
    assert_eq!(summary.prompt_tokens, 120);
    assert_eq!(summary.completion_tokens, 30);
    assert_eq!(summary.total_tokens, 150);
}
