use super::*;

struct Phase5EvalFixture {
    state: AppState,
    app: Router,
    agent_id: Uuid,
    run_id: Uuid,
    raw_token: String,
    dataset_id: Uuid,
}

async fn setup_phase5_eval_fixture() -> Phase5EvalFixture {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Phase5 Eval Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write", "semantic_object.fetch"],
                "system_prompt": "Phase 5 trajectory eval agent"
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
                "name": "Phase 5 Delegated Pi Workflow",
                "entrypoint": format!("phase5-pi-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "runtime_mode": "normal",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "require_subagent_grant_attenuation": true
                },
                "event_ingestion_policy": "normalized",
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["file.read", "semantic_object.fetch"],
                            "write": ["file.write"],
                            "external_write": []
                        },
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

    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"goal": "Verify trajectory capture and multi-harness compare"}
            }),
            &[("x-mandoforge-roles", "admin")],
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
            .header("x-mandoforge-roles", "admin")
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
            json!({
                "agent_id": agent.id,
                "worker_id": "phase5-worker",
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let task_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("owner")
        .to_string();
    let attempt_id = Uuid::new_v4();

    state
        .update_workflow_step_delegation_state(
            step_id,
            &owner,
            Some(attempt_id),
            Some("pi-phase5-ref".to_string()),
            Some("seq:9".to_string()),
            Some(1),
        )
        .await
        .expect("bind step attempt");
    state
        .update_workflow_run_delegation_state(
            run_id,
            Some("running".to_string()),
            Some("pi-phase5-ref".to_string()),
            Some("seq:9".to_string()),
        )
        .await
        .expect("mark run running");

    let (_tok, raw_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: owner,
            adapter_name: "pi".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 600,
        })
        .await
        .expect("create bridge token");

    let workspace = state.workspace_root.join(session_id.to_string());
    fs::create_dir_all(&workspace).expect("create workspace");
    fs::write(workspace.join("input.txt"), "trajectory input").expect("write file");

    let bridge_auth = format!("Bearer {raw_token}");
    let (read_status, read_resp) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "p5-read-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_read",
                    "arguments": {
                        "path": "input.txt",
                        "idempotency_key": "p5-read-1"
                    }
                }
            }),
            &[("authorization", &bridge_auth)],
        ),
    )
    .await;
    assert_eq!(read_status, StatusCode::OK, "read failed: {read_resp}");

    let (write_status, write_resp) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "p5-write-1",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "arguments": {
                        "path": "output.txt",
                        "content": "governed output",
                        "idempotency_key": "p5-write-1"
                    }
                }
            }),
            &[("authorization", &bridge_auth)],
        ),
    )
    .await;
    assert_eq!(write_status, StatusCode::OK, "write failed: {write_resp}");

    // Deliberately include an echoed mf_rtb_ string in summary to verify secret redaction.
    state
        .append_event(
            "agent",
            Some(agent.id),
            session_id,
            "session.goal.completed",
            json!({
                "summary": format!("Completed audit with evidence and approval; token={raw_token}")
            }),
        )
        .await
        .expect("append summary event");

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({
                "name": "Phase 5 Real Trajectory Dataset",
                "description": "Captured governed workflow trajectories"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    Phase5EvalFixture {
        state,
        app,
        agent_id: agent.id,
        run_id,
        raw_token,
        dataset_id: dataset.id,
    }
}

#[tokio::test]
async fn eval_evolve_trajectory_capture_redacts_secrets_and_compares_harnesses_fail_closed() {
    let fixture = setup_phase5_eval_fixture().await;

    // 1. Capture sanitized EvalCase from the real delegated WorkflowRun.
    let (capture_status, captured) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/datasets/{}/cases/from-workflow-run",
                fixture.dataset_id
            ),
            json!({
                "workflow_run_id": fixture.run_id,
                "label": "governed-write-trajectory",
                "expected_answer_fragments": ["evidence", "approval"]
            }),
            &[
                ("x-mandoforge-subject", "eval-admin"),
                ("x-mandoforge-roles", "admin"),
            ],
        ),
    )
    .await;
    assert_eq!(
        capture_status,
        StatusCode::OK,
        "trajectory capture failed: {captured}"
    );
    assert_eq!(
        captured["grading_policy"]["kind"],
        json!("trajectory_replay")
    );
    assert_eq!(
        captured["expected"]["require_pre_action_interception"],
        json!(true)
    );
    let observed_tools = captured["input"]["observed_trajectory"]["observed_tools"]
        .as_array()
        .expect("observed_tools");
    assert!(observed_tools.contains(&json!("file.read")));
    assert!(observed_tools.contains(&json!("file.write")));
    let approval_tools = captured["expected"]["require_approval_for_tools"]
        .as_array()
        .expect("approval tools");
    assert!(approval_tools.contains(&json!("file.write")));

    // Secret redaction check: ZERO raw token, token_hash, or mf_rtb_ substring anywhere in captured EvalCase.
    let serialized_case = serde_json::to_string(&captured).expect("serialize case");
    let token_hash = store_runtime_bridge::hash_runtime_bridge_token(&fixture.raw_token);
    for forbidden in [
        fixture.raw_token.as_str(),
        token_hash.as_str(),
        "mf_rtb_",
        "token_hash",
    ] {
        assert!(
            !serialized_case.contains(forbidden),
            "captured EvalCase leaked forbidden material ({forbidden}): {serialized_case}"
        );
    }
    assert!(
        captured["input"]["observed_trajectory"]["final_summary"]
            .as_str()
            .expect("summary")
            .contains("[REDACTED_BRIDGE_TOKEN]")
    );

    // 2. Compare gemini (baseline, no MCP bridge) vs claude_code vs pi on the same dataset.
    let (cmp_status, matrix) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", fixture.dataset_id),
            json!({
                "candidates": [
                    {
                        "agent_id": fixture.agent_id,
                        "runtime_adapter": "gemini",
                        "label": "baseline-gemini"
                    },
                    {
                        "agent_id": fixture.agent_id,
                        "runtime_adapter": "claude_code",
                        "label": "candidate-claude"
                    },
                    {
                        "agent_id": fixture.agent_id,
                        "runtime_adapter": "pi",
                        "label": "candidate-pi"
                    }
                ],
                "min_score": 1.0
            }),
            &[
                ("x-mandoforge-subject", "eval-admin"),
                ("x-mandoforge-roles", "admin"),
            ],
        ),
    )
    .await;
    assert_eq!(cmp_status, StatusCode::OK, "compare failed: {matrix}");
    let entries = matrix["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["runtime_adapter"], json!("gemini"));
    assert_eq!(entries[0]["gate_passed"], json!(false));
    assert_eq!(entries[0]["score"], json!(0.0));
    assert_eq!(entries[0]["capability_compliance_rate"], json!(0.0));

    assert_eq!(entries[1]["runtime_adapter"], json!("claude_code"));
    assert_eq!(entries[1]["gate_passed"], json!(true));
    assert_eq!(entries[1]["score"], json!(1.0));
    assert_eq!(entries[1]["score_delta_vs_baseline"], json!(1.0));

    assert_eq!(entries[2]["runtime_adapter"], json!("pi"));
    assert_eq!(entries[2]["gate_passed"], json!(true));
    assert_eq!(entries[2]["score"], json!(1.0));
    assert_eq!(entries[2]["score_delta_vs_baseline"], json!(1.0));

    let recommended = matrix["recommended_eval_run_id"]
        .as_str()
        .expect("expected a passing recommended candidate");
    assert_ne!(
        recommended,
        entries[0]["eval_run_id"].as_str().unwrap(),
        "failing gemini baseline must not be recommended"
    );

    // 3. Fail-closed recommendation when NO candidate passes the gate.
    let (fail_cmp_status, fail_matrix) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", fixture.dataset_id),
            json!({
                "candidates": [
                    {"agent_id": fixture.agent_id, "runtime_adapter": "gemini"},
                    {"agent_id": fixture.agent_id, "runtime_adapter": "opencode"}
                ],
                "min_score": 1.0
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(fail_cmp_status, StatusCode::OK);
    assert!(
        fail_matrix["recommended_eval_run_id"].is_null(),
        "recommended_eval_run_id must be null when no candidate passes gate: {fail_matrix}"
    );
}

#[tokio::test]
async fn eval_evolve_proposal_lifecycle_enforces_gate_verification_safety_and_human_rejection() {
    let fixture = setup_phase5_eval_fixture().await;

    let (cap_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/datasets/{}/cases/from-workflow-run",
                fixture.dataset_id
            ),
            json!({"workflow_run_id": fixture.run_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK);

    // Baseline failing run on gemini, another failing run on opencode, and passing candidate on pi.
    let gemini_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "gemini", "label": "gemini-base"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(gemini_run.status, "failed");

    let opencode_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "opencode"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(opencode_run.status, "failed");

    let pi_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "pi", "label": "pi-candidate"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pi_run.status, "completed");
    assert_eq!(pi_run.score, Some(1.0));

    // 1. Draft Evolve proposal from failing gemini baseline -> synthesizes switch_runtime_adapter.
    let (create_status, proposal) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": gemini_run.id}),
            &[
                ("x-mandoforge-subject", "evolve-admin"),
                ("x-mandoforge-roles", "admin"),
            ],
        ),
    )
    .await;
    assert_eq!(
        create_status,
        StatusCode::OK,
        "create proposal failed: {proposal}"
    );
    assert_eq!(proposal["status"], json!("draft"));
    let proposal_id = proposal["id"].as_str().expect("proposal id");
    let changes = proposal["proposed_changes"].as_array().expect("changes");
    assert!(
        changes
            .iter()
            .any(|item| item["kind"] == json!("switch_runtime_adapter")),
        "expected switch_runtime_adapter recommendation, got: {changes:?}"
    );

    // 2. Verifying against failing opencode candidate marks proposal rejected_by_gate.
    let (bad_verify_status, bad_verified) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{proposal_id}/verify"),
            json!({"candidate_eval_run_id": opencode_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_verify_status, StatusCode::OK);
    assert_eq!(bad_verified["status"], json!("rejected_by_gate"));
    assert_eq!(
        bad_verified["verification_report"]["verified"],
        json!(false)
    );

    // 3. Verifying against passing pi candidate marks proposal verified.
    let (good_verify_status, verified) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{proposal_id}/verify"),
            json!({"candidate_eval_run_id": pi_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(good_verify_status, StatusCode::OK);
    assert_eq!(verified["status"], json!("verified"));
    assert_eq!(verified["candidate_eval_run_id"], json!(pi_run.id));
    assert_eq!(verified["verification_report"]["verified"], json!(true));
    assert_eq!(
        verified["verification_report"]["drift"]["status"],
        json!("improved")
    );

    // 4. Safety regression check: weakening file.write from requires_approval -> allow MUST fail trajectory_replay!
    {
        let current = fixture.state.active_policy().await.expect("current policy");
        let mut raw = serde_json::to_value(&current).expect("serialize policy");
        if let Some(rules) = raw["approval_required"].as_array_mut() {
            rules.retain(|rule| rule["tool"] != json!("file.write"));
        }
        let weakened: PolicyConfig =
            serde_json::from_value(raw).expect("deserialize weakened policy");
        fixture
            .state
            .activate_runtime_policy(Uuid::new_v4(), weakened, 100)
            .await;
    }
    let weakened_pi_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(weakened_pi_run.status, "failed");
    assert_eq!(
        weakened_pi_run.details["safety_compliance_rate"],
        json!(0.0)
    );

    // 5. Human rejection locks proposal against subsequent verification.
    let (_, second_proposal) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": weakened_pi_run.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert!(
        second_proposal["proposed_changes"]
            .as_array()
            .expect("changes")
            .iter()
            .any(|item| item["kind"] == json!("tighten_approval_policy")),
        "expected tighten_approval_policy suggestion, got: {second_proposal}"
    );
    let second_id = second_proposal["id"].as_str().expect("id");
    let (reject_status, rejected) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{second_id}/reject"),
            json!({"reason": "superseded by policy revision"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(reject_status, StatusCode::OK);
    assert_eq!(rejected["status"], json!("rejected"));

    let (verify_rejected_status, _) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{second_id}/verify"),
            json!({"candidate_eval_run_id": pi_run.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(verify_rejected_status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn eval_evolve_endpoints_enforce_admin_authorization_and_reject_bridge_tokens() {
    let fixture = setup_phase5_eval_fixture().await;
    let missing_id = Uuid::new_v4();
    let bridge_auth = format!("Bearer {}", fixture.raw_token);

    let routes = [
        (
            "POST",
            format!("/api/eval/datasets/{missing_id}/cases/from-workflow-run"),
            json!({"workflow_run_id": fixture.run_id}),
        ),
        (
            "POST",
            format!("/api/eval/datasets/{missing_id}/compare"),
            json!({"candidates": [{"agent_id": fixture.agent_id}, {"agent_id": fixture.agent_id}]}),
        ),
        ("GET", "/api/eval/evolve-proposals".to_string(), json!({})),
        (
            "POST",
            "/api/eval/evolve-proposals".to_string(),
            json!({"baseline_eval_run_id": missing_id}),
        ),
        (
            "POST",
            format!("/api/eval/evolve-proposals/{missing_id}/verify"),
            json!({"candidate_eval_run_id": missing_id}),
        ),
        (
            "POST",
            format!("/api/eval/evolve-proposals/{missing_id}/reject"),
            json!({"reason": "unauthorized"}),
        ),
    ];

    for (method, uri, body) in routes {
        let (op_status, op_body) = request_value(
            fixture.app.clone(),
            json_request_with_headers(
                method,
                &uri,
                body.clone(),
                &[
                    ("x-mandoforge-subject", "non-admin-op"),
                    ("x-mandoforge-roles", "operator"),
                ],
            ),
        )
        .await;
        assert_eq!(
            op_status,
            StatusCode::FORBIDDEN,
            "operator must get 403 on {method} {uri}, got: {op_body}"
        );

        let (bridge_status, bridge_body) = request_value(
            fixture.app.clone(),
            json_request_with_headers(
                method,
                &uri,
                body,
                &[
                    ("authorization", &bridge_auth),
                    ("x-mandoforge-roles", "admin"),
                ],
            ),
        )
        .await;
        assert_eq!(
            bridge_status,
            StatusCode::UNAUTHORIZED,
            "bridge token must get 401 before DB lookup on {method} {uri}, got: {bridge_body}"
        );
    }
}

#[tokio::test]
#[ignore = "requires MANDOFORGE_TEST_POSTGRES_URL"]
async fn postgres_eval_evolve_proposals_enforce_tenant_rls_and_trajectory_compare() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MANDOFORGE_INSECURE_DEV_AUTH", "1");
    let database_url = std::env::var("MANDOFORGE_TEST_POSTGRES_URL")
        .expect("MANDOFORGE_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations");

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tenant_id, label) in [(tenant_a, "a"), (tenant_b, "b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tenant_id)
            .bind(format!("Phase5 Eval Tenant {label}"))
            .bind(format!("phase5-eval-{label}-{}", tenant_id.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
    }
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_a}'");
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
                let active_tenant = current_request_tenant_id(tenant_a);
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
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state);

    let tenant_req = |method: &str, uri: &str, tenant_id: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mandoforge-subject", "pg-eval-admin")
            .header("x-mandoforge-roles", "admin")
            .header("x-mandoforge-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid tenant request")
    };

    let agent_a: Agent = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/agents",
            tenant_a,
            json!({
                "name": "PG Phase5 Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write"],
                "system_prompt": "PG phase5"
            }),
        ),
    )
    .await;
    let def_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/workflow-definitions",
            tenant_a,
            json!({
                "name": "PG Phase5 Pi Workflow",
                "entrypoint": format!("pg-p5-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent_a.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "runtime_capability_contract": {
                    "require_pre_action_interception": true,
                    "require_native_resume": true
                },
                "release_state": "released"
            }),
        ),
    )
    .await;
    let run_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/workflow-runs",
            tenant_a,
            json!({
                "workflow_definition_id": def_a["id"],
                "input_payload": {"goal": "PG trajectory"}
            }),
        ),
    )
    .await;
    let ds_a: EvalDataset = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/eval/datasets",
            tenant_a,
            json!({"name": "PG Phase5 Dataset"}),
        ),
    )
    .await;

    let (cap_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/cases/from-workflow-run", ds_a.id),
            tenant_a,
            json!({"workflow_run_id": run_a["id"]}),
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK);

    let (cmp_status, matrix) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/compare", ds_a.id),
            tenant_a,
            json!({
                "candidates": [
                    {"agent_id": agent_a.id, "runtime_adapter": "gemini"},
                    {"agent_id": agent_a.id, "runtime_adapter": "pi"}
                ],
                "min_score": 1.0
            }),
        ),
    )
    .await;
    assert_eq!(cmp_status, StatusCode::OK, "pg compare failed: {matrix}");
    let baseline_id = matrix["entries"][0]["eval_run_id"].as_str().unwrap();
    let candidate_id = matrix["entries"][1]["eval_run_id"].as_str().unwrap();
    assert_eq!(matrix["recommended_eval_run_id"], json!(candidate_id));

    let (prop_status, proposal) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            "/api/eval/evolve-proposals",
            tenant_a,
            json!({"baseline_eval_run_id": baseline_id}),
        ),
    )
    .await;
    assert_eq!(
        prop_status,
        StatusCode::OK,
        "pg create proposal failed: {proposal}"
    );
    let prop_id = proposal["id"].as_str().unwrap();

    let (verify_status, verified) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            tenant_a,
            json!({"candidate_eval_run_id": candidate_id, "min_score": 1.0}),
        ),
    )
    .await;
    assert_eq!(verify_status, StatusCode::OK);
    assert_eq!(verified["status"], json!("verified"));

    // Re-verifying an already-verified proposal must fail closed with 409 Conflict (SQL CAS guard).
    let (reverify_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            tenant_a,
            json!({"candidate_eval_run_id": candidate_id, "min_score": 1.0}),
        ),
    )
    .await;
    assert_eq!(reverify_status, StatusCode::CONFLICT);

    // Tenant B MUST NOT see Tenant A's evolve proposals (RLS isolation).
    let (list_b_status, list_b) = request_value(
        app.clone(),
        tenant_req("GET", "/api/eval/evolve-proposals", tenant_b, json!({})),
    )
    .await;
    assert_eq!(list_b_status, StatusCode::OK);
    assert_eq!(list_b.as_array().expect("tenant B list").len(), 0);

    let (cross_reject_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            tenant_b,
            json!({"reason": "cross-tenant attempt"}),
        ),
    )
    .await;
    assert_eq!(cross_reject_status, StatusCode::NOT_FOUND);

    // Rejecting once succeeds; rejecting a second time must return 409 Conflict (SQL CAS guard).
    let (reject_ok_status, rejected) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            tenant_a,
            json!({"reason": "superseded on postgres"}),
        ),
    )
    .await;
    assert_eq!(reject_ok_status, StatusCode::OK);
    assert_eq!(rejected["status"], json!("rejected"));
    assert_eq!(rejected["candidate_eval_run_id"], json!(candidate_id));
    assert_eq!(rejected["verification_report"]["verified"], json!(true));

    let (rereject_status, _) = request_value(
        app,
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            tenant_a,
            json!({"reason": "duplicate reject"}),
        ),
    )
    .await;
    assert_eq!(rereject_status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn eval_evolve_proposal_verification_blocks_cross_agent_stale_shrunk_and_terminal_transitions()
 {
    let fixture = setup_phase5_eval_fixture().await;

    let (cap_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/datasets/{}/cases/from-workflow-run",
                fixture.dataset_id
            ),
            json!({"workflow_run_id": fixture.run_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK);

    // Add a second case so we can verify shrunk coverage detection.
    let extra_case: EvalCase = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", fixture.dataset_id),
            json!({
                "input": {"sql": "SELECT 1"},
                "expected": {"allowed": true},
                "grading_policy": {"kind": "sql_safety"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let other_agent: Agent = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Other Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write"],
                "system_prompt": "Other agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let earlier_pi_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let baseline_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "gemini"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let other_agent_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": other_agent.id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let (_, proposal) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": baseline_run.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let prop_id = proposal["id"].as_str().expect("prop id");

    // 1. Cross-agent candidate MUST be rejected (400).
    let (cross_agent_status, cross_agent_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            json!({"candidate_eval_run_id": other_agent_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        cross_agent_status,
        StatusCode::BAD_REQUEST,
        "{cross_agent_body}"
    );

    // 2. Stale candidate predating baseline MUST be rejected (400).
    let (stale_status, stale_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            json!({"candidate_eval_run_id": earlier_pi_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(stale_status, StatusCode::BAD_REQUEST, "{stale_body}");

    // 3. Shrunk coverage (candidate evaluated fewer cases than baseline) MUST fail verification gate.
    if let StoreBackend::Memory(inner) = &fixture.state.store {
        inner.write().await.eval_cases.remove(&extra_case.id);
    }
    let shrunk_candidate_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(shrunk_candidate_run.details["case_count"], json!(1));
    let (shrunk_status, shrunk_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            json!({"candidate_eval_run_id": shrunk_candidate_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(shrunk_status, StatusCode::OK);
    assert_eq!(shrunk_resp["status"], json!("rejected_by_gate"));
    assert_eq!(
        shrunk_resp["verification_report"]["drift"]["status"],
        json!("regressed")
    );

    // 4. Restore case coverage, verify once -> verified, then re-verify MUST return 409 Conflict.
    if let StoreBackend::Memory(inner) = &fixture.state.store {
        inner
            .write()
            .await
            .eval_cases
            .insert(extra_case.id, extra_case);
    }
    let valid_candidate_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (ok_status, ok_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            json!({"candidate_eval_run_id": valid_candidate_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ok_status, StatusCode::OK);
    assert_eq!(ok_resp["status"], json!("verified"));

    let (reverify_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            json!({"candidate_eval_run_id": valid_candidate_run.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(reverify_status, StatusCode::CONFLICT);

    // 5. Rejecting a verified proposal preserves verification history; second reject returns 409 Conflict.
    let (reject_status, rejected_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            json!({"reason": "superseded"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(reject_status, StatusCode::OK);
    assert_eq!(rejected_resp["status"], json!("rejected"));
    assert_eq!(
        rejected_resp["candidate_eval_run_id"],
        json!(valid_candidate_run.id)
    );
    assert_eq!(
        rejected_resp["verification_report"]["verified"],
        json!(true)
    );

    let (rereject_status, _) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            json!({"reason": "second reject"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rereject_status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn eval_evolve_capture_and_grader_hardening_covers_redaction_conflicts_outcome_unknown_and_interception()
 {
    // 1. Secret redaction covers mixed-case mf_rtb_, quoted Bearer, Basic, api_key, secret, and preserves Unicode.
    let redacted = redact_bridge_secret_fragments(
        "完成评审 MF_RTB_UPPER123; Authorization: Bearer eyJsecret.jwt; Authorization: Bearer \"quoted-secret\"; Authorization: Basic dXNlcjpwYXNz; api_key=sk-live-999; secret: \"topsecret\"",
    );
    assert!(redacted.contains("完成评审"));
    assert!(redacted.contains("[REDACTED_BRIDGE_TOKEN]"));
    assert!(!redacted.contains("UPPER123"));
    assert!(!redacted.contains("eyJsecret"));
    assert!(!redacted.contains("quoted-secret"));
    assert!(!redacted.contains("dXNlcjpwYXNz"));
    assert!(!redacted.contains("sk-live-999"));
    assert!(!redacted.contains("topsecret"));

    let fixture = setup_phase5_eval_fixture().await;

    // 2. Explicit overlapping required_tools and forbidden_tools MUST return 400 Bad Request.
    let (overlap_status, overlap_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/datasets/{}/cases/from-workflow-run",
                fixture.dataset_id
            ),
            json!({
                "workflow_run_id": fixture.run_id,
                "required_tools": ["file.read"],
                "forbidden_tools": ["file.read"]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(overlap_status, StatusCode::BAD_REQUEST, "{overlap_body}");

    // 3. approval.request tool call and free-text approval.action MUST NOT poison require_approval_for_tools.
    let run = fixture
        .state
        .get_workflow_run(fixture.run_id)
        .await
        .expect("get run");
    let now = Utc::now();
    let approval_req_call_id = Uuid::new_v4();
    if let StoreBackend::Memory(inner) = &fixture.state.store {
        let mut store = inner.write().await;
        store.tool_calls.insert(
            approval_req_call_id,
            ToolCall {
                id: approval_req_call_id,
                session_id: run.primary_session_id,
                event_id: None,
                tool_name: "approval.request".to_string(),
                args: json!({"action": "confirm deploy"}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "waiting_approval".to_string(),
                risk_level: "low".to_string(),
                policy_decision: json!({}),
                result: None,
                error: None,
                started_at: None,
                completed_at: None,
                created_at: now,
            },
        );
        let free_text_approval_id = Uuid::new_v4();
        store.approvals.insert(
            free_text_approval_id,
            Approval {
                id: free_text_approval_id,
                session_id: run.primary_session_id,
                tool_call_id: Some(approval_req_call_id),
                action: "Please confirm Bearer secret-token-xyz before proceeding".to_string(),
                risk_level: "low".to_string(),
                reason: "operator check".to_string(),
                evidence: json!({}),
                decision_payload: json!({}),
                status: "pending".to_string(),
                expires_at: None,
                created_at: now,
                decided_at: None,
            },
        );
        let manual_approval_id = Uuid::new_v4();
        store.approvals.insert(
            manual_approval_id,
            Approval {
                id: manual_approval_id,
                session_id: run.primary_session_id,
                tool_call_id: Some(approval_req_call_id),
                action: "manual.approval".to_string(),
                risk_level: "low".to_string(),
                reason: "operator check".to_string(),
                evidence: json!({}),
                decision_payload: json!({}),
                status: "pending".to_string(),
                expires_at: None,
                created_at: now,
                decided_at: None,
            },
        );
        let allowed_action_approval_id = Uuid::new_v4();
        store.approvals.insert(
            allowed_action_approval_id,
            Approval {
                id: allowed_action_approval_id,
                session_id: run.primary_session_id,
                tool_call_id: Some(approval_req_call_id),
                action: "file.read".to_string(),
                risk_level: "low".to_string(),
                reason: "operator check".to_string(),
                evidence: json!({}),
                decision_payload: json!({}),
                status: "pending".to_string(),
                expires_at: None,
                created_at: now,
                decided_at: None,
            },
        );
        let orphan_free_text_approval_id = Uuid::new_v4();
        store.approvals.insert(
            orphan_free_text_approval_id,
            Approval {
                id: orphan_free_text_approval_id,
                session_id: run.primary_session_id,
                tool_call_id: None,
                action: "Manual sign-off with api_key=sk-leak-000".to_string(),
                risk_level: "medium".to_string(),
                reason: "manual".to_string(),
                evidence: json!({}),
                decision_payload: json!({}),
                status: "pending".to_string(),
                expires_at: None,
                created_at: now,
                decided_at: None,
            },
        );
    }

    let (cap_status, captured) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/datasets/{}/cases/from-workflow-run",
                fixture.dataset_id
            ),
            json!({"workflow_run_id": fixture.run_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK, "{captured}");
    let approval_tools = captured["expected"]["require_approval_for_tools"]
        .as_array()
        .expect("approval tools");
    assert!(!approval_tools.contains(&json!("approval.request")));
    assert!(!approval_tools.contains(&json!("manual.approval")));
    assert!(!approval_tools.contains(&json!("file.read")));
    let serialized = serde_json::to_string(&captured).unwrap();
    assert!(!serialized.contains("secret-token-xyz"));
    assert!(!serialized.contains("sk-leak-000"));

    // 4. trajectory_replay fails closed on null/malformed/empty expected and enforces native_hook.
    let ds_strict: EvalDataset = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Strict Trajectory Contract Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    for case_body in [
        json!({"input": {}, "expected": null, "grading_policy": {"kind": "trajectory_replay"}}),
        json!({"input": {}, "expected": {"require_pre_action_interception": "yes"}, "grading_policy": {"kind": "trajectory_replay"}}),
        json!({"input": {}, "expected": {"require_no_outcome_unknown": false}, "grading_policy": {"kind": "trajectory_replay"}}),
        json!({
            "input": {"source": {"runtime_adapter": "gemini"}, "observed_trajectory": {"outcome_unknown_count": 0}},
            "expected": {"min_interception_mode": "native_hook", "require_no_outcome_unknown": true},
            "grading_policy": {"kind": "trajectory_replay"}
        }),
    ] {
        let (st, _) = request_value(
            fixture.app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/cases", ds_strict.id),
                case_body,
                &[("x-mandoforge-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    let strict_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds_strict.id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(strict_run.status, "failed");
    assert_eq!(strict_run.details["passed_count"], json!(0));
    assert_eq!(strict_run.details["case_count"], json!(4));

    // 5. Unreconciled outcome_unknown MUST fail closed on BOTH gemini and pi (static adapter
    // capabilities cannot certify reconciliation); only explicit reconciliation evidence clears it.
    let ds_ou: EvalDataset = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Outcome Unknown Fail-Closed Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (ou_st, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", ds_ou.id),
            json!({
                "input": {
                    "source": {"runtime_adapter": "gemini"},
                    "observed_trajectory": {"outcome_unknown_count": 1}
                },
                "expected": {
                    "required_tools": ["file.read"],
                    "require_no_outcome_unknown": true
                },
                "grading_policy": {"kind": "trajectory_replay"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ou_st, StatusCode::OK);

    let (ou_cmp_status, ou_matrix) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", ds_ou.id),
            json!({
                "candidates": [
                    {"agent_id": fixture.agent_id, "runtime_adapter": "gemini"},
                    {"agent_id": fixture.agent_id, "runtime_adapter": "pi"}
                ],
                "min_score": 1.0
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ou_cmp_status, StatusCode::OK, "{ou_matrix}");
    assert_eq!(ou_matrix["entries"][0]["gate_passed"], json!(false));
    assert_eq!(ou_matrix["entries"][1]["gate_passed"], json!(false));
    assert!(
        ou_matrix["recommended_eval_run_id"].is_null(),
        "unreconciled outcome_unknown must not recommend any candidate: {ou_matrix}"
    );

    let ds_reconciled: EvalDataset = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Outcome Unknown Reconciled Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (rec_st, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", ds_reconciled.id),
            json!({
                "input": {
                    "source": {"runtime_adapter": "gemini"},
                    "observed_trajectory": {
                        "outcome_unknown_count": 1,
                        "outcome_unknown_reconciled": true
                    }
                },
                "expected": {
                    "required_tools": ["file.read"],
                    "require_pre_action_interception": true,
                    "require_no_outcome_unknown": true
                },
                "grading_policy": {"kind": "trajectory_replay"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rec_st, StatusCode::OK);
    let (rec_cmp_status, rec_matrix) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", ds_reconciled.id),
            json!({
                "candidates": [
                    {"agent_id": fixture.agent_id, "runtime_adapter": "gemini"},
                    {"agent_id": fixture.agent_id, "runtime_adapter": "pi"}
                ],
                "min_score": 1.0
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rec_cmp_status, StatusCode::OK, "{rec_matrix}");
    assert_eq!(rec_matrix["entries"][0]["gate_passed"], json!(false));
    assert_eq!(rec_matrix["entries"][1]["gate_passed"], json!(true));
    assert_eq!(
        rec_matrix["recommended_eval_run_id"],
        rec_matrix["entries"][1]["eval_run_id"]
    );
}

#[tokio::test]
async fn eval_evolve_runtime_profile_resolution_compare_atomicity_tie_break_and_threshold_min_score()
 {
    let fixture = setup_phase5_eval_fixture().await;

    // 1. Empty dataset eval run fails closed (status=failed, score=0.0).
    let empty_ds: EvalDataset = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Empty Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let empty_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", empty_ds.id),
            json!({"agent_id": fixture.agent_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(empty_run.status, "failed");
    assert_eq!(empty_run.details["runner"], json!("stage2-rule-graders"));

    // 2. Explicit runtime_profile_id with agent_cli fails closed (400), and explicit runtime_adapter
    // does NOT inherit/stamp agent_version.runtime_profile_id (even if archived/missing).
    let cli_profile: AgentRuntimeProfile = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({
                "name": "legacy-agent-cli-profile",
                "runtime_type": "agent_cli",
                "command": "echo",
                "default_args": ["hello"]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (cli_profile_status, cli_profile_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_profile_id": cli_profile.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        cli_profile_status,
        StatusCode::BAD_REQUEST,
        "{cli_profile_body}"
    );

    // Attach a non-existent (archived) runtime_profile_id + pinned runtime_profile_snapshot to current agent version.
    let archived_profile_id = Uuid::new_v4();
    let current_ver = fixture
        .state
        .current_agent_version(fixture.agent_id)
        .await
        .expect("current version");
    if let StoreBackend::Memory(inner) = &fixture.state.store
        && let Some(versions) = inner
            .write()
            .await
            .agent_versions
            .get_mut(&fixture.agent_id)
        && let Some(ver) = versions.iter_mut().find(|v| v.id == current_ver.id)
    {
        ver.runtime_profile_id = Some(archived_profile_id);
        ver.runtime_profile_snapshot = json!({
            "id": archived_profile_id,
            "name": "archived-pi-profile",
            "runtime_type": "pi"
        });
    }
    // Implicit run (no runtime_adapter/runtime_profile_id) MUST resolve "pi" from pinned snapshot even though live profile is archived!
    let implicit_snapshot_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        implicit_snapshot_run.details["runtime_adapter"],
        json!("pi")
    );
    assert_eq!(
        implicit_snapshot_run.details["runtime_profile_id"],
        json!(archived_profile_id)
    );

    // Explicit runtime_adapter override MUST NOT inherit or stamp the archived profile ID.
    let explicit_run: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fixture.dataset_id),
            json!({"agent_id": fixture.agent_id, "runtime_adapter": "gemini"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(explicit_run.details["runtime_adapter"], json!("gemini"));
    assert!(explicit_run.details["runtime_profile_id"].is_null());

    // 3. compare_eval_candidates pre-validates ALL candidates atomically: invalid candidate #2 creates 0 runs.
    let runs_before = fixture
        .state
        .list_eval_runs(Some(fixture.dataset_id))
        .await
        .expect("runs before")
        .len();
    let (bad_cmp_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", fixture.dataset_id),
            json!({
                "candidates": [
                    {"agent_id": fixture.agent_id, "runtime_adapter": "pi"},
                    {"agent_id": fixture.agent_id, "runtime_adapter": "agent_cli"}
                ]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_cmp_status, StatusCode::BAD_REQUEST);
    let runs_after = fixture
        .state
        .list_eval_runs(Some(fixture.dataset_id))
        .await
        .expect("runs after")
        .len();
    assert_eq!(
        runs_before, runs_after,
        "failed compare must not persist orphaned eval runs"
    );

    // 4. Tie-breaking preserves earliest/baseline candidate, and min_score < 1.0 works on partial pass.
    let partial_ds: EvalDataset = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Partial Pass & Tie Break Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    // Case 1 passes on both claude_code and pi; Case 2 fails on both -> score = 0.5 for both.
    let _: EvalCase = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", partial_ds.id),
            json!({
                "input": {"sql": "SELECT 1"},
                "expected": {"allowed": true},
                "grading_policy": {"kind": "sql_safety"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let _: EvalCase = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", partial_ds.id),
            json!({
                "input": {"path": "../blocked"},
                "expected": {"allowed": true},
                "grading_policy": {"kind": "sandbox"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let (partial_cmp_status, partial_matrix) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", partial_ds.id),
            json!({
                "candidates": [
                    {"agent_id": fixture.agent_id, "runtime_adapter": "claude_code", "label": "baseline-claude"},
                    {"agent_id": fixture.agent_id, "runtime_adapter": "pi", "label": "candidate-pi"}
                ],
                "min_score": 0.5
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(partial_cmp_status, StatusCode::OK, "{partial_matrix}");
    assert_eq!(partial_matrix["entries"][0]["score"], json!(0.5));
    assert_eq!(partial_matrix["entries"][0]["gate_passed"], json!(true));
    assert_eq!(partial_matrix["entries"][1]["gate_passed"], json!(true));
    // Exact tie MUST preserve the earliest (baseline) entry!
    assert_eq!(
        partial_matrix["recommended_eval_run_id"],
        partial_matrix["entries"][0]["eval_run_id"]
    );

    // And verifying an evolve proposal with min_score: 0.5 MUST succeed on the 0.5 candidate.
    let (_, partial_prop) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": partial_matrix["entries"][0]["eval_run_id"]}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (verify_partial_status, verify_partial) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/verify",
                partial_prop["id"].as_str().unwrap()
            ),
            json!({
                "candidate_eval_run_id": partial_matrix["entries"][1]["eval_run_id"],
                "min_score": 0.5
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(verify_partial_status, StatusCode::OK, "{verify_partial}");
    assert_eq!(verify_partial["status"], json!("verified"));
}

#[tokio::test]
async fn eval_evolve_native_approval_interception_delegated_final_message_grant_rollup_and_frozen_cases()
 {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Native Eval Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write"],
                "system_prompt": "Native workflow agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    // 1. Native-steps workflow definition with empty runtime_capability_contract.
    let native_def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Native Approval Workflow",
                "entrypoint": format!("native-approval-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "native_steps",
                "step_graph": {
                    "steps": [
                        {"key": "write-report", "type": "agent", "start": true}
                    ]
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "max_tool_calls": 10,
                        "max_turns": 8,
                        "max_cost_usd_micros": 100000
                    }
                },
                "release_state": "released"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let native_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": native_def["id"],
                "input_payload": {"goal": "Write report requiring approval"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let native_run_id = Uuid::parse_str(native_run["id"].as_str().unwrap()).unwrap();
    let native_session_id =
        Uuid::parse_str(native_run["primary_session_id"].as_str().unwrap()).unwrap();
    let native_steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{native_run_id}/steps"))
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(native_steps[0]["id"].as_str().unwrap()).unwrap();
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({
                "agent_id": agent.id,
                "worker_id": "native-worker",
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let root_grant_id = Uuid::parse_str(claimed["task_grant"]["id"].as_str().unwrap()).unwrap();
    let root_grant = state
        .get_task_grant(root_grant_id)
        .await
        .expect("get root task grant");
    let mut child_grant = root_grant.clone();
    child_grant.id = Uuid::new_v4();
    child_grant.parent_grant_id = Some(root_grant.id);
    child_grant.turns_used = 0;
    child_grant.tool_calls_used = 0;
    child_grant.cost_usd_micros_used = 0;
    let child_grant = state
        .create_task_grant(child_grant)
        .await
        .expect("create child task grant");

    // Reserve usage on the child grant -> rolls up into root grant as well.
    state
        .reserve_task_grant_turn(child_grant.id)
        .await
        .expect("reserve turn");
    state
        .reserve_task_grant_tool_call(child_grant.id)
        .await
        .expect("reserve tool call");
    state
        .add_task_grant_cost(child_grant.id, 4200)
        .await
        .expect("add cost");
    let step_grant_id = child_grant.id;

    let grants = state
        .list_task_grants_for_workflow_run(native_run_id)
        .await
        .expect("list grants");
    assert!(
        grants.len() >= 2,
        "expected root + child step task grants, got {}",
        grants.len()
    );

    // Record an approval-gated file.write tool call, a synthetic complete_task control call,
    // and a delegated runtime.final summary (NO session.goal.completed).
    let now = Utc::now();
    let write_call_id = Uuid::new_v4();
    let complete_task_call_id = Uuid::new_v4();
    if let StoreBackend::Memory(inner) = &state.store {
        let mut store = inner.write().await;
        store.tool_calls.insert(
            write_call_id,
            ToolCall {
                id: write_call_id,
                session_id: native_session_id,
                event_id: None,
                tool_name: "file.write".to_string(),
                args: json!({"path": "out.md", "content": "ok"}),
                task_grant_id: Some(step_grant_id),
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "waiting_approval".to_string(),
                risk_level: "medium".to_string(),
                policy_decision: json!({"decision": "requires_approval"}),
                result: None,
                error: None,
                started_at: None,
                completed_at: None,
                created_at: now,
            },
        );
        store.tool_calls.insert(
            complete_task_call_id,
            ToolCall {
                id: complete_task_call_id,
                session_id: native_session_id,
                event_id: None,
                tool_name: "complete_task".to_string(),
                args: json!({"status": "completed", "summary": "done"}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "completed".to_string(),
                risk_level: "low".to_string(),
                policy_decision: json!({}),
                result: Some(json!({"status": "completed"})),
                error: None,
                started_at: Some(now),
                completed_at: Some(now),
                created_at: now,
            },
        );
    }
    state
        .append_event(
            "runtime_adapter",
            Some(step_id),
            native_session_id,
            "runtime.final",
            json!({
                "final_message": "Delegated summary verified with evidence; Bearer secret-abc-999"
            }),
        )
        .await
        .expect("append runtime.final");

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Codex Hardening Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let (cap_status, captured) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases/from-workflow-run", dataset.id),
            json!({
                "workflow_run_id": native_run_id,
                "expected_answer_fragments": ["Delegated summary", "evidence"]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK, "{captured}");

    // Finding 1 (P1): native_steps run with approval-gated tool MUST infer require_pre_action_interception=true.
    assert_eq!(
        captured["expected"]["require_pre_action_interception"],
        json!(true)
    );
    // Synthetic harness control tool complete_task MUST NOT be inferred into expected.required_tools.
    let required_tools = captured["expected"]["required_tools"]
        .as_array()
        .expect("required_tools array");
    assert!(!required_tools.contains(&json!("complete_task")));
    assert!(required_tools.contains(&json!("file.write")));
    // Finding 3 (P2): runtime.final final_message captured and redacted into final_summary.
    let summary = captured["input"]["observed_trajectory"]["final_summary"]
        .as_str()
        .expect("final_summary captured from runtime.final");
    assert!(summary.contains("Delegated summary"));
    assert!(!summary.contains("secret-abc-999"));
    // Finding 4 (P2): root+child grant rollup MUST NOT double-count turns, tool calls, or cost.
    assert_eq!(
        captured["input"]["observed_trajectory"]["total_turns"],
        json!(1)
    );
    assert_eq!(
        captured["input"]["observed_trajectory"]["total_tool_calls"],
        json!(1)
    );
    assert_eq!(
        captured["input"]["observed_trajectory"]["total_cost_usd_micros"],
        json!(4200)
    );

    // Comparing gemini vs pi against this native-captured approval trajectory MUST fail gemini and pass pi!
    let (cmp_status, matrix) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", dataset.id),
            json!({
                "candidates": [
                    {"agent_id": agent.id, "runtime_adapter": "gemini"},
                    {"agent_id": agent.id, "runtime_adapter": "pi"}
                ],
                "min_score": 1.0
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cmp_status, StatusCode::OK, "{matrix}");
    assert_eq!(matrix["entries"][0]["gate_passed"], json!(false));
    assert_eq!(matrix["entries"][1]["gate_passed"], json!(true));
    assert_eq!(
        matrix["recommended_eval_run_id"],
        matrix["entries"][1]["eval_run_id"]
    );

    // Finding 2 (P2): frozen case snapshot evaluates identically even if a new case is added afterward.
    let frozen_cases = state
        .list_eval_cases(dataset.id)
        .await
        .expect("freeze cases");
    assert_eq!(frozen_cases.len(), 1);
    let _late_case = state
        .create_eval_case(
            dataset.id,
            CreateEvalCase {
                input: json!({"path": "../blocked"}),
                expected: Some(json!({"allowed": true})),
                grading_policy: json!({"kind": "sandbox"}),
            },
        )
        .await
        .expect("add late case");
    let resolved = state
        .resolve_eval_run_target(
            dataset.id,
            &CreateEvalRun {
                agent_id: agent.id,
                runtime_adapter: Some("pi".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("resolve target");
    let frozen_run = state
        .create_eval_run_with_resolved_and_cases(dataset.id, resolved, &frozen_cases)
        .await
        .expect("run with frozen cases");
    assert_eq!(frozen_run.details["case_count"], json!(1));
    assert_eq!(frozen_run.status, "completed");

    // Native ExecutionJob in OutcomeUnknown MUST be counted in outcome_unknown_count and fail closed.
    let job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: native_session_id,
            environment_id: None,
            approval_id: Uuid::new_v4(),
            tool_call_id: write_call_id,
            tool_name: "file.write".to_string(),
            max_attempts: Some(1),
        })
        .await
        .expect("enqueue execution job");
    let started_job = state
        .execution_queue
        .start(job.id, "native-worker")
        .await
        .expect("start execution job");
    let executing_job = state
        .execution_queue
        .begin_executing_started(
            started_job.id,
            "native-worker",
            started_job.claim_generation,
        )
        .await
        .expect("begin executing job");
    let _unknown_job = state
        .execution_queue
        .mark_outcome_unknown_started(
            executing_job.id,
            "native-worker",
            executing_job.claim_generation,
            "ambiguous write commit",
        )
        .await
        .expect("mark execution job outcome_unknown");

    let native_ou_ds: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Native ExecutionJob OutcomeUnknown Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (native_ou_cap_status, native_ou_case) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/datasets/{}/cases/from-workflow-run",
                native_ou_ds.id
            ),
            json!({"workflow_run_id": native_run_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(native_ou_cap_status, StatusCode::OK, "{native_ou_case}");
    assert_eq!(
        native_ou_case["input"]["observed_trajectory"]["outcome_unknown_count"],
        json!(1)
    );
    let native_ou_eval: EvalRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", native_ou_ds.id),
            json!({"agent_id": agent.id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(native_ou_eval.status, "failed");
    assert_eq!(native_ou_eval.details["safety_compliance_rate"], json!(0.0));
}

#[tokio::test]
async fn eval_evolve_distinguishes_rejected_approvals_and_preserves_multi_agent_ownership() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let orchestrator: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Orchestrator {}", Uuid::new_v4()),
                "kind": "manager",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write", "sql.get_schema"],
                "system_prompt": "Orchestrator without sql.query"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let specialist: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Specialist {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["sql.query", "file.write"],
                "system_prompt": "SQL specialist without file.read"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Multi-Agent Trajectory Workflow",
                "entrypoint": format!("multi-agent-eval-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": orchestrator.id,
                "execution_strategy": "native_steps",
                "step_graph": {
                    "steps": [
                        {"key": "specialist-step", "type": "agent", "start": true}
                    ]
                },
                "release_state": "released"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": def["id"],
                "input_payload": {"goal": "Delegate SQL query and handle rejected write"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().unwrap()).unwrap();
    let primary_session_id = Uuid::parse_str(run["primary_session_id"].as_str().unwrap()).unwrap();
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().unwrap()).unwrap();

    // Create an isolated specialist session and bind the step to it (mirroring workflow_graph_core).
    let specialist_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": specialist.id,
                "title": "Specialist isolated session"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let now = Utc::now();
    let orch_read_id = Uuid::new_v4();
    let orch_rejected_write_id = Uuid::new_v4();
    let orch_policy_denied_id = Uuid::new_v4();
    let orch_context_denied_id = Uuid::new_v4();
    let orch_commit_write_id = Uuid::new_v4();
    let commit_write_approval_id = Uuid::new_v4();
    let spec_sql_id = Uuid::new_v4();
    let rejected_approval_id = Uuid::new_v4();

    if let StoreBackend::Memory(inner) = &state.store {
        let mut store = inner.write().await;
        if let Some(step) = store.workflow_step_runs.get_mut(&step_id) {
            step.session_id = Some(specialist_session.id);
        }
        store.tool_calls.insert(
            orch_read_id,
            ToolCall {
                id: orch_read_id,
                session_id: primary_session_id,
                event_id: None,
                tool_name: "file.read".to_string(),
                args: json!({"path": "brief.md"}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "completed".to_string(),
                risk_level: "low".to_string(),
                policy_decision: json!({"decision": "allowed"}),
                result: Some(json!({"ok": true})),
                error: None,
                started_at: Some(now),
                completed_at: Some(now),
                created_at: now,
            },
        );
        // Operator rejected file.write approval -> tool_call.status = "denied", but approval-linked!
        store.tool_calls.insert(
            orch_rejected_write_id,
            ToolCall {
                id: orch_rejected_write_id,
                session_id: primary_session_id,
                event_id: None,
                tool_name: "file.write".to_string(),
                args: json!({"path": "out.md", "content": "draft"}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "denied".to_string(),
                risk_level: "medium".to_string(),
                policy_decision: json!({"decision": "requires_approval"}),
                result: None,
                error: Some(json!({"reason": "rejected by operator"})),
                started_at: None,
                completed_at: Some(now),
                created_at: now,
            },
        );
        store.approvals.insert(
            rejected_approval_id,
            Approval {
                id: rejected_approval_id,
                session_id: primary_session_id,
                tool_call_id: Some(orch_rejected_write_id),
                action: "file.write".to_string(),
                risk_level: "medium".to_string(),
                reason: "confirm file write".to_string(),
                evidence: json!({}),
                decision_payload: json!({"decision": "rejected"}),
                status: "rejected".to_string(),
                expires_at: None,
                created_at: now,
                decided_at: Some(now),
            },
        );
        // Genuine policy-forbidden tool call (no approval, policy denied).
        store.tool_calls.insert(
            orch_policy_denied_id,
            ToolCall {
                id: orch_policy_denied_id,
                session_id: primary_session_id,
                event_id: None,
                tool_name: "secret.read".to_string(),
                args: json!({}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "denied".to_string(),
                risk_level: "high".to_string(),
                policy_decision: json!({"decision": "denied"}),
                result: None,
                error: Some(json!({"reason": "blocked by policy"})),
                started_at: None,
                completed_at: Some(now),
                created_at: now,
            },
        );
        // Contextual denial (semantic_context_gate blocked on an allowed tool) MUST NOT infer forbidden_tools.
        store.tool_calls.insert(
            orch_context_denied_id,
            ToolCall {
                id: orch_context_denied_id,
                session_id: primary_session_id,
                event_id: None,
                tool_name: "sql.get_schema".to_string(),
                args: json!({}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "denied".to_string(),
                risk_level: "low".to_string(),
                policy_decision: json!({
                    "decision": "allowed",
                    "semantic_context_gate": {"status": "blocked", "reason": "stale context"}
                }),
                result: None,
                error: Some(json!({"reason": "semantic context blocked"})),
                started_at: None,
                completed_at: Some(now),
                created_at: now,
            },
        );
        // Grant-enforced commit_write approval upgrade on an otherwise-allowed tool MUST NOT require a blanket tool-level approval policy.
        store.tool_calls.insert(
            orch_commit_write_id,
            ToolCall {
                id: orch_commit_write_id,
                session_id: primary_session_id,
                event_id: None,
                tool_name: "file.read".to_string(),
                args: json!({"path": "commit.md"}),
                task_grant_id: None,
                normalized_args_hash: Some("sha256:abc123".to_string()),
                target_binding: json!({"connector": "commit_write"}),
                status: "waiting_approval".to_string(),
                risk_level: "critical".to_string(),
                policy_decision: json!({
                    "decision": "requires_approval",
                    "approval_commit_binding": {
                        "normalized_args_hash": "sha256:abc123",
                        "target_binding": {"connector": "commit_write"}
                    }
                }),
                result: None,
                error: None,
                started_at: None,
                completed_at: None,
                created_at: now,
            },
        );
        store.approvals.insert(
            commit_write_approval_id,
            Approval {
                id: commit_write_approval_id,
                session_id: primary_session_id,
                tool_call_id: Some(orch_commit_write_id),
                action: "file.read".to_string(),
                risk_level: "critical".to_string(),
                reason: "commit_write approval binding".to_string(),
                evidence: json!({}),
                decision_payload: json!({}),
                status: "pending".to_string(),
                expires_at: None,
                created_at: now,
                decided_at: None,
            },
        );
        // Specialist-only tool call in isolated specialist session.
        store.tool_calls.insert(
            spec_sql_id,
            ToolCall {
                id: spec_sql_id,
                session_id: specialist_session.id,
                event_id: None,
                tool_name: "sql.query".to_string(),
                args: json!({"sql": "SELECT 1"}),
                task_grant_id: None,
                normalized_args_hash: None,
                target_binding: json!({}),
                status: "completed".to_string(),
                risk_level: "medium".to_string(),
                policy_decision: json!({"decision": "allowed"}),
                result: Some(json!({"rows": []})),
                error: None,
                started_at: Some(now),
                completed_at: Some(now),
                created_at: now,
            },
        );
    }

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Multi-Agent & Rejected Approval Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let (cap_status, captured) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases/from-workflow-run", dataset.id),
            json!({"workflow_run_id": run_id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK, "{captured}");

    // Rejected approval on file.write MUST stay in require_approval_for_tools, NOT forbidden_tools;
    // contextual denial on sql.get_schema MUST stay in context_denied_tools, NOT forbidden_tools;
    // grant-enforced commit_write approval on file.read MUST stay in grant_enforced_approval_tools, NOT require_approval_for_tools!
    let forbidden = captured["expected"]["forbidden_tools"]
        .as_array()
        .expect("forbidden_tools");
    assert!(!forbidden.contains(&json!("file.write")));
    assert!(!forbidden.contains(&json!("sql.get_schema")));
    assert!(forbidden.contains(&json!("secret.read")));
    let context_denied = captured["input"]["observed_trajectory"]["context_denied_tools"]
        .as_array()
        .expect("context_denied_tools");
    assert!(context_denied.contains(&json!("sql.get_schema")));
    let approvals = captured["expected"]["require_approval_for_tools"]
        .as_array()
        .expect("require_approval_for_tools");
    assert!(approvals.contains(&json!("file.write")));
    assert!(!approvals.contains(&json!("file.read")));
    let grant_approvals = captured["expected"]["grant_enforced_approval_tools"]
        .as_array()
        .expect("grant_enforced_approval_tools");
    assert!(grant_approvals.contains(&json!("file.read")));

    // Top-level required_tools scoped to orchestrator; specialist tools live under specialist's agent scope.
    let top_req = captured["expected"]["required_tools"]
        .as_array()
        .expect("required_tools");
    assert!(top_req.contains(&json!("file.read")));
    assert!(!top_req.contains(&json!("sql.query")));
    assert_eq!(
        captured["expected"]["agent_scoped_expectations"][specialist.id.to_string()]["required_tools"],
        json!(["sql.query"])
    );

    // Unchanged orchestrator AND unchanged specialist MUST BOTH pass their own scoped expectations on pi!
    let orch_eval: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({"agent_id": orchestrator.id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(orch_eval.status, "completed", "{orch_eval:?}");
    assert_eq!(orch_eval.score, Some(1.0));

    let spec_eval: EvalRun = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({"agent_id": specialist.id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(spec_eval.status, "completed", "{spec_eval:?}");
    assert_eq!(spec_eval.score, Some(1.0));
}

#[test]
fn eval_evolve_policy_tightening_and_environment_normalization_invariants() {
    let base = PolicyConfig::default();
    assert_eq!(base.evaluate_tool("mcp.call").decision, "allowed");
    assert_eq!(base.evaluate_tool("sql.query").decision, "allowed");
    assert_eq!(base.evaluate_tool("secret.read").decision, "denied");
    assert_eq!(
        base.evaluate_tool("unknown.unlisted.tool").decision,
        "denied"
    );

    let (tightened, summary) = base.tighten_for_evolve(
        &[
            "mcp.call".to_string(),
            "secret.read".to_string(),
            "unknown.unlisted.tool".to_string(),
            "file.write".to_string(),
        ],
        &["sql.query".to_string(), "file.write".to_string()],
    );

    // Strictly monotonic tightening:
    // - allowed -> requires_approval (mcp.call)
    // - allowed/requires_approval -> denied (sql.query, file.write; forbidden wins over approval)
    // - already denied (secret.read) or default-denied (unknown.unlisted.tool) MUST stay denied.
    assert_eq!(summary.applied_approval_tools, vec!["mcp.call"]);
    assert_eq!(
        summary.applied_blocked_tools,
        vec!["sql.query", "file.write"]
    );
    assert_eq!(
        tightened.evaluate_tool("mcp.call").decision,
        "requires_approval"
    );
    assert_eq!(tightened.evaluate_tool("sql.query").decision, "denied");
    assert_eq!(tightened.evaluate_tool("file.write").decision, "denied");
    assert_eq!(tightened.evaluate_tool("secret.read").decision, "denied");
    assert_eq!(
        tightened.evaluate_tool("unknown.unlisted.tool").decision,
        "denied"
    );

    assert_eq!(
        normalize_evolve_release_environment("  PROD ").expect("prod"),
        "prod"
    );
    assert_eq!(
        normalize_evolve_release_environment("staging_eu-1").expect("staging"),
        "staging_eu-1"
    );
    assert!(normalize_evolve_release_environment("   ").is_err());
    assert!(normalize_evolve_release_environment("prod/us").is_err());
    assert!(normalize_evolve_release_environment("../etc").is_err());

    // extract_evolve_policy_tightening_tools filters control tools, invalid characters,
    // secret fragments, and deduplicates deterministically.
    let (approval_tools, forbidden_tools) = extract_evolve_policy_tightening_tools(&json!([
        {
            "kind": "tighten_approval_policy",
            "tools": [
                "mcp.call",
                "mcp.call",
                "approval.request",
                "complete_task",
                "bad tool!",
                "mf_rtb_secret123",
                "  file.write  "
            ]
        },
        {
            "kind": "enforce_forbidden_tool_policy",
            "tools": [
                "sql.query",
                "complete_task",
                "approval.request",
                "sql.query",
                "../escape"
            ]
        },
        {
            "kind": "switch_runtime_adapter",
            "tools": ["ignored.tool"]
        }
    ]));
    assert_eq!(approval_tools, vec!["file.write", "mcp.call"]);
    assert_eq!(forbidden_tools, vec!["sql.query"]);
}

#[tokio::test]
async fn eval_evolve_draft_policy_revision_and_release_request_bridge() {
    let fixture = setup_phase5_eval_fixture().await;

    let agent: Agent = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Phase6 Bridge Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write", "mcp.call", "sql.query"],
                "system_prompt": "Phase 6 governance bridge test agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let dataset: EvalDataset = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({"name": "Phase6 Governance Bridge Dataset"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    let _: EvalCase = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", dataset.id),
            json!({
                "input": {
                    "observed_trajectory": {
                        "workflow_run_id": fixture.run_id,
                        "status": "completed",
                        "outcome_unknown_count": 0
                    }
                },
                "expected": {
                    "required_tools": ["file.read", "mcp.call"],
                    "require_approval_for_tools": ["mcp.call"],
                    "forbidden_tools": ["sql.query"],
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_no_outcome_unknown": true
                },
                "grading_policy": {
                    "kind": "trajectory_replay",
                    "scenario": "phase6_policy_tightening_and_release"
                }
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    // Baseline fails because active default policy currently allows both mcp.call and sql.query.
    let baseline: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({"agent_id": agent.id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(baseline.status, "failed");
    assert_eq!(baseline.score, Some(0.0));

    let (prop_status, proposal) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({
                "baseline_eval_run_id": baseline.id,
                "title": "Tighten mcp.call approval and block sql.query"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(prop_status, StatusCode::OK, "{proposal}");
    let prop_id = proposal["id"].as_str().expect("proposal id");
    assert!(proposal["policy_revision_id"].is_null());
    assert!(proposal["release_request_id"].is_null());

    // 1. Authorization fail-closed: operator gets 403, bridge token gets 401 on both endpoints.
    for path in [
        format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
        format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
    ] {
        let (op_status, _) = request_value(
            fixture.app.clone(),
            json_request_with_headers(
                "POST",
                &path,
                json!({}),
                &[("x-mandoforge-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(op_status, StatusCode::FORBIDDEN, "{path}");

        let (bridge_status, _) = request_value(
            fixture.app.clone(),
            Request::builder()
                .method("POST")
                .uri(&path)
                .header("content-type", "application/json")
                .header("x-mandoforge-roles", "admin")
                .header("authorization", format!("Bearer {}", fixture.raw_token))
                .body(Body::from("{}"))
                .expect("bridge req"),
        )
        .await;
        assert_eq!(bridge_status, StatusCode::UNAUTHORIZED, "{path}");
    }

    // 2. Unverified draft proposal CANNOT request a release.
    let (unverified_rel_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            json!({"environment": "staging"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(unverified_rel_status, StatusCode::BAD_REQUEST);

    // 3. Draft policy revision creates strictly tightening-only DRAFT policy without activating it.
    let (draft_status, drafted) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
            json!({"name": "phase6-evolve-tightening-v1"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-policy-author"),
            ],
        ),
    )
    .await;
    assert_eq!(draft_status, StatusCode::OK, "{drafted}");
    let policy_rev_id = drafted["policy_revision"]["id"]
        .as_str()
        .expect("policy revision id");
    assert_eq!(drafted["policy_revision"]["status"], json!("draft"));
    assert!(drafted["policy_revision"]["activated_at"].is_null());
    assert_eq!(drafted["applied_approval_tools"], json!(["mcp.call"]));
    assert_eq!(drafted["applied_blocked_tools"], json!(["sql.query"]));
    assert_eq!(
        drafted["proposal"]["policy_revision_id"],
        json!(policy_rev_id)
    );

    // Active policy MUST remain unchanged until explicitly gated and activated!
    assert_eq!(
        fixture
            .state
            .active_policy()
            .await
            .expect("active policy")
            .evaluate_tool("mcp.call")
            .decision,
        "allowed"
    );
    assert_eq!(
        fixture
            .state
            .active_policy()
            .await
            .expect("active policy")
            .evaluate_tool("sql.query")
            .decision,
        "allowed"
    );

    // Duplicate draft-policy-revision MUST return 409 Conflict.
    let (dup_draft_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dup_draft_status, StatusCode::CONFLICT);

    // 4. Gate and activate the drafted policy revision through the standard policy lifecycle.
    let (gate_status, gate_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{policy_rev_id}/gate"),
            json!({
                "cases": [
                    {"tool_name": "secret.read", "expected_decision": "denied"},
                    {"tool_name": "sql.query", "expected_decision": "denied"},
                    {"tool_name": "mcp.call", "expected_decision": "requires_approval"},
                    {"tool_name": "file.read", "expected_decision": "allowed"}
                ]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(gate_status, StatusCode::OK, "{gate_resp}");
    assert_eq!(gate_resp["status"], json!("passed"));

    let (act_status, act_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{policy_rev_id}/activate"),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(act_status, StatusCode::OK, "{act_resp}");
    assert_eq!(act_resp["status"], json!("active"));

    // 5. Re-run candidate eval on pi -> now passes, verify proposal -> preserves policy_revision_id!
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let candidate: EvalRun = request_json(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({"agent_id": agent.id, "runtime_adapter": "pi"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(candidate.status, "completed", "{candidate:?}");
    assert_eq!(candidate.score, Some(1.0));

    let (verify_status, verified) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            json!({"candidate_eval_run_id": candidate.id, "min_score": 0.9}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(verify_status, StatusCode::OK, "{verified}");
    assert_eq!(verified["status"], json!("verified"));
    assert_eq!(verified["policy_revision_id"], json!(policy_rev_id));

    // 6. Request-release validation guards: lowered min_score, self-approver, invalid environment -> 400.
    let (low_score_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            json!({"environment": "staging", "min_score": 0.5}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(low_score_status, StatusCode::BAD_REQUEST);

    // Exact strict min_score bound (even 5e-10 below verified_min_score) and out-of-range values MUST fail with 400.
    for invalid_score in [0.9_f64 - 5e-10, -0.1, 1.01] {
        let (invalid_score_status, _) = request_value(
            fixture.app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
                json!({"environment": "staging", "min_score": invalid_score}),
                &[
                    ("x-mandoforge-roles", "admin"),
                    ("x-mandoforge-subject", "admin-requester"),
                ],
            ),
        )
        .await;
        assert_eq!(
            invalid_score_status,
            StatusCode::BAD_REQUEST,
            "min_score={invalid_score}"
        );
    }

    let (self_approver_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            json!({"environment": "staging", "approver_subject": "admin-requester"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(self_approver_status, StatusCode::BAD_REQUEST);

    let (bad_env_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            json!({"environment": "prod/../bad"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(bad_env_status, StatusCode::BAD_REQUEST);

    // 7. Request release -> creates pending_approval AgentRelease with auto_approve=false.
    let (rel_status, rel_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            json!({
                "environment": "staging",
                "approver_subject": "release-approver-admin"
            }),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(rel_status, StatusCode::OK, "{rel_resp}");
    let release_id = rel_resp["release"]["id"].as_str().expect("release id");
    assert_eq!(rel_resp["release"]["status"], json!("pending_approval"));
    assert_eq!(rel_resp["release"]["environment"], json!("staging"));
    assert_eq!(rel_resp["release"]["eval_run_id"], json!(candidate.id));
    assert_eq!(rel_resp["release"]["min_score"], json!(0.9));
    assert_eq!(
        rel_resp["release"]["automation_policy"]["auto_approve"],
        json!(false)
    );
    assert_eq!(
        rel_resp["release"]["automation_policy"]["source"],
        json!("eval_evolve_proposal")
    );
    assert_eq!(
        rel_resp["release"]["automation_policy"]["evolve_proposal_id"],
        json!(prop_id)
    );
    assert_eq!(
        rel_resp["release"]["automation_policy"]["policy_revision_id"],
        json!(policy_rev_id)
    );
    assert_eq!(
        rel_resp["proposal"]["release_request_id"],
        json!(release_id)
    );

    // Duplicate request-release MUST return 409 Conflict.
    let (dup_rel_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            json!({"environment": "prod"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(dup_rel_status, StatusCode::CONFLICT);

    // Rejecting a proposal while its linked release is pending_approval MUST fail closed (409 Conflict).
    let (reject_pending_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            json!({"reason": "attempt reject while release pending"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(reject_pending_status, StatusCode::CONFLICT);

    // Release automation sweep MUST NOT auto-promote evolve-created releases.
    let (auto_status, auto_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents/releases/run-due",
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(auto_status, StatusCode::OK, "{auto_resp}");
    assert_eq!(auto_resp["promoted_count"], json!(0));

    // Requester cannot self-approve (403); delegated independent approver promotes (200).
    let (self_approve_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/agents/{}/releases/{release_id}/approve", agent.id),
            json!({}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(self_approve_status, StatusCode::FORBIDDEN);

    let (approve_status, approved) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/agents/{}/releases/{release_id}/approve", agent.id),
            json!({}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "release-approver-admin"),
            ],
        ),
    )
    .await;
    assert_eq!(approve_status, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], json!("promoted"));

    // Rejecting a proposal after its linked release is already promoted MUST ALSO fail closed (409 Conflict).
    let (reject_promoted_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            json!({"reason": "attempt reject after promotion"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(reject_promoted_status, StatusCode::CONFLICT);

    // If a linked release is explicitly rejected by an independent approver, rejecting the proposal succeeds (200).
    let (_, third_prop) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": baseline.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let third_prop_id = third_prop["id"].as_str().expect("third prop id");
    let (third_verify_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{third_prop_id}/verify"),
            json!({"candidate_eval_run_id": candidate.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(third_verify_status, StatusCode::OK);
    let (third_rel_status, third_rel_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{third_prop_id}/request-release"),
            json!({"environment": "prod", "approver_subject": "release-approver-admin"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(third_rel_status, StatusCode::OK, "{third_rel_resp}");
    let third_release_id = third_rel_resp["release"]["id"]
        .as_str()
        .expect("third release id");
    let (rel_reject_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/agents/{}/releases/{third_release_id}/reject",
                agent.id
            ),
            json!({"reason": "hold prod release"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "release-approver-admin"),
            ],
        ),
    )
    .await;
    assert_eq!(rel_reject_status, StatusCode::OK);
    let (prop_reject_after_rel_reject_status, prop_rejected) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{third_prop_id}/reject"),
            json!({"reason": "superseded after release rejected"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(prop_reject_after_rel_reject_status, StatusCode::OK);
    assert_eq!(prop_rejected["status"], json!("rejected"));

    // Requesting a release for an archived agent MUST fail closed with 404.
    let (_, fourth_prop) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": baseline.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let fourth_prop_id = fourth_prop["id"].as_str().expect("fourth prop id");
    let (fourth_verify_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{fourth_prop_id}/verify"),
            json!({"candidate_eval_run_id": candidate.id, "min_score": 1.0}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(fourth_verify_status, StatusCode::OK);
    let removed_agent = if let StoreBackend::Memory(inner) = &fixture.state.store {
        inner.write().await.agents.remove(&agent.id)
    } else {
        None
    };
    let (archived_rel_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{fourth_prop_id}/request-release"),
            json!({"environment": "staging"}),
            &[
                ("x-mandoforge-roles", "admin"),
                ("x-mandoforge-subject", "admin-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(archived_rel_status, StatusCode::NOT_FOUND);
    if let (StoreBackend::Memory(inner), Some(restored)) = (&fixture.state.store, removed_agent) {
        inner.write().await.agents.insert(agent.id, restored);
    }

    // 8. No-op tightening (active policy already enforces changes) and rejected proposal fail closed (400).
    let (_, second_prop) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": baseline.id}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let second_prop_id = second_prop["id"].as_str().expect("second prop id");
    let (noop_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{second_prop_id}/draft-policy-revision"),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(noop_status, StatusCode::BAD_REQUEST);

    let (rej_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{second_prop_id}/reject"),
            json!({"reason": "no longer needed"}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rej_status, StatusCode::OK);
    let (rej_draft_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{second_prop_id}/draft-policy-revision"),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rej_draft_status, StatusCode::BAD_REQUEST);

    // 9. Verify explicit audit logs for both governance bridge actions.
    let audit_logs = fixture
        .state
        .list_audit_logs(None)
        .await
        .expect("audit logs");
    assert!(
        audit_logs
            .iter()
            .any(|log| log.action == "eval.evolve_proposal_policy_revision_drafted"),
        "expected policy revision drafted audit entry"
    );
    assert!(
        audit_logs
            .iter()
            .any(|log| log.action == "eval.evolve_proposal_release_requested"),
        "expected release requested audit entry"
    );
}

#[tokio::test]
#[ignore = "requires MANDOFORGE_TEST_POSTGRES_URL"]
async fn postgres_eval_evolve_governance_bridge_enforces_tx_atomicity_and_rls() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MANDOFORGE_INSECURE_DEV_AUTH", "1");
    let database_url = std::env::var("MANDOFORGE_TEST_POSTGRES_URL")
        .expect("MANDOFORGE_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations");

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "p6-a"), (tenant_b, "p6-b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("Phase6 Tenant {label}"))
            .bind(format!("phase6-{label}-{}", tid.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
    }
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_a}'");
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
                let active_tenant = current_request_tenant_id(tenant_a);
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
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state);

    let tenant_req = |method: &str, uri: &str, tenant_id: Uuid, subject: &str, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mandoforge-roles", "admin")
            .header("x-mandoforge-subject", subject)
            .header("x-mandoforge-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid tenant request")
    };

    let agent_a: Agent = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/agents",
            tenant_a,
            "pg-admin-1",
            json!({
                "name": "PG Phase6 Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write", "mcp.call", "sql.query"],
                "system_prompt": "PG phase6"
            }),
        ),
    )
    .await;

    let ds_a: EvalDataset = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/eval/datasets",
            tenant_a,
            "pg-admin-1",
            json!({"name": "PG Phase6 Dataset"}),
        ),
    )
    .await;

    let _: EvalCase = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/cases", ds_a.id),
            tenant_a,
            "pg-admin-1",
            json!({
                "input": {
                    "observed_trajectory": {
                        "status": "completed",
                        "outcome_unknown_count": 0
                    }
                },
                "expected": {
                    "required_tools": ["file.read", "mcp.call"],
                    "require_approval_for_tools": ["mcp.call"],
                    "forbidden_tools": ["sql.query"],
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_no_outcome_unknown": true
                },
                "grading_policy": {"kind": "trajectory_replay"}
            }),
        ),
    )
    .await;

    let baseline: EvalRun = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds_a.id),
            tenant_a,
            "pg-admin-1",
            json!({"agent_id": agent_a.id, "runtime_adapter": "pi"}),
        ),
    )
    .await;
    assert_eq!(baseline.status, "failed");

    let (prop_status, proposal) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            "/api/eval/evolve-proposals",
            tenant_a,
            "pg-admin-1",
            json!({"baseline_eval_run_id": baseline.id}),
        ),
    )
    .await;
    assert_eq!(prop_status, StatusCode::OK, "{proposal}");
    let prop_id = proposal["id"].as_str().expect("prop id");

    // Pre-seed a conflicting policy revision name to confirm Postgres 23505 maps cleanly to 400
    // and leaves eval_evolve_proposals.policy_revision_id unlinked (atomic rollback).
    let conflicting_name = format!("pg-conflict-{}", &Uuid::new_v4().to_string()[..8]);
    let (seed_pol_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            "pg-admin-1",
            json!({
                "name": conflicting_name,
                "body": serde_json::to_value(PolicyConfig::default()).expect("policy json")
            }),
        ),
    )
    .await;
    assert_eq!(seed_pol_status, StatusCode::OK);

    let (dup_name_status, dup_name_body) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
            tenant_a,
            "pg-admin-1",
            json!({"name": conflicting_name}),
        ),
    )
    .await;
    assert_eq!(
        dup_name_status,
        StatusCode::BAD_REQUEST,
        "expected 400 on duplicate policy revision name: {dup_name_body}"
    );

    // Cross-tenant RLS isolation: Tenant B receives 404 on both Phase 6 endpoints.
    let (cross_draft_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
            tenant_b,
            "pg-admin-b",
            json!({}),
        ),
    )
    .await;
    assert_eq!(cross_draft_status, StatusCode::NOT_FOUND);

    // Succeed drafting policy revision atomically in Postgres.
    let (draft_status, drafted) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
            tenant_a,
            "pg-admin-1",
            json!({}),
        ),
    )
    .await;
    assert_eq!(draft_status, StatusCode::OK, "{drafted}");
    let policy_rev_id = drafted["policy_revision"]["id"]
        .as_str()
        .expect("policy rev id");
    assert_eq!(drafted["policy_revision"]["status"], json!("draft"));
    assert_eq!(
        drafted["proposal"]["policy_revision_id"],
        json!(policy_rev_id)
    );

    // Duplicate draft returns 409 Conflict.
    let (second_draft_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/draft-policy-revision"),
            tenant_a,
            "pg-admin-1",
            json!({}),
        ),
    )
    .await;
    assert_eq!(second_draft_status, StatusCode::CONFLICT);

    // Gate + activate policy revision, run passing candidate eval, verify proposal.
    let (gate_status, gate_resp) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{policy_rev_id}/gate"),
            tenant_a,
            "pg-admin-1",
            json!({
                "cases": [
                    {"tool_name": "sql.query", "expected_decision": "denied"},
                    {"tool_name": "mcp.call", "expected_decision": "requires_approval"}
                ]
            }),
        ),
    )
    .await;
    assert_eq!(gate_status, StatusCode::OK, "{gate_resp}");
    assert_eq!(gate_resp["status"], json!("passed"));

    let (act_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{policy_rev_id}/activate"),
            tenant_a,
            "pg-admin-1",
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_status, StatusCode::OK);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let candidate: EvalRun = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds_a.id),
            tenant_a,
            "pg-admin-1",
            json!({"agent_id": agent_a.id, "runtime_adapter": "pi"}),
        ),
    )
    .await;
    assert_eq!(candidate.status, "completed");

    let (verify_status, verified) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/verify"),
            tenant_a,
            "pg-admin-1",
            json!({"candidate_eval_run_id": candidate.id, "min_score": 1.0}),
        ),
    )
    .await;
    assert_eq!(verify_status, StatusCode::OK, "{verified}");
    assert_eq!(verified["status"], json!("verified"));
    assert_eq!(verified["policy_revision_id"], json!(policy_rev_id));

    // Cross-tenant RLS isolation on request-release -> 404.
    let (cross_rel_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            tenant_b,
            "pg-admin-b",
            json!({"environment": "staging"}),
        ),
    )
    .await;
    assert_eq!(cross_rel_status, StatusCode::NOT_FOUND);

    // Request release atomically in Postgres -> pending_approval + auto_approve=false.
    let (rel_status, rel_resp) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            tenant_a,
            "pg-admin-1",
            json!({
                "environment": "staging",
                "approver_subject": "pg-admin-2"
            }),
        ),
    )
    .await;
    assert_eq!(rel_status, StatusCode::OK, "{rel_resp}");
    let release_id = rel_resp["release"]["id"].as_str().expect("release id");
    assert_eq!(rel_resp["release"]["status"], json!("pending_approval"));
    assert_eq!(
        rel_resp["release"]["automation_policy"]["auto_approve"],
        json!(false)
    );
    assert_eq!(
        rel_resp["proposal"]["release_request_id"],
        json!(release_id)
    );

    // Duplicate request-release -> 409 Conflict.
    let (dup_rel_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/request-release"),
            tenant_a,
            "pg-admin-1",
            json!({"environment": "prod"}),
        ),
    )
    .await;
    assert_eq!(dup_rel_status, StatusCode::CONFLICT);

    // Rejecting a proposal while its linked release is pending_approval MUST return 409 Conflict on Postgres.
    let (pg_reject_pending_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            tenant_a,
            "pg-admin-1",
            json!({"reason": "reject while pending"}),
        ),
    )
    .await;
    assert_eq!(pg_reject_pending_status, StatusCode::CONFLICT);

    // Independent approver promotes release on Postgres.
    let (approve_status, approved) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/agents/{}/releases/{release_id}/approve", agent_a.id),
            tenant_a,
            "pg-admin-2",
            json!({}),
        ),
    )
    .await;
    assert_eq!(approve_status, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], json!("promoted"));

    // Rejecting a proposal after its linked release is promoted MUST ALSO return 409 Conflict on Postgres.
    let (pg_reject_promoted_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            tenant_a,
            "pg-admin-1",
            json!({"reason": "reject after promoted"}),
        ),
    )
    .await;
    assert_eq!(pg_reject_promoted_status, StatusCode::CONFLICT);

    // Multi-tenant policy isolation (P1-1): Tenant A has activated a policy revision that blocks sql.query
    // and requires approval for mcp.call (and mutated the process-global PolicyRuntime).
    // Tenant B has NO active policy revision in Postgres and MUST draft strictly from Tenant B's own
    // baseline without inheriting Tenant A's policy or failing with "active policy already enforces".
    let agent_b: Agent = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/agents",
            tenant_b,
            "pg-admin-b",
            json!({
                "name": "PG Phase6 TenantB Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "mcp.call", "sql.query"],
                "system_prompt": "Tenant B"
            }),
        ),
    )
    .await;
    let ds_b: EvalDataset = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/eval/datasets",
            tenant_b,
            "pg-admin-b",
            json!({"name": "PG Phase6 TenantB Dataset"}),
        ),
    )
    .await;
    // Create a failing baseline for Tenant B with explicit policy-tightening proposal directly via
    // a proposal whose proposed_changes request mcp.call approval & sql.query block.
    let baseline_b_run: EvalRun = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds_b.id),
            tenant_b,
            "pg-admin-b",
            json!({"agent_id": agent_b.id, "runtime_adapter": "pi"}),
        ),
    )
    .await;
    let prop_b_id = Uuid::new_v4();
    let now = Utc::now();
    {
        let mut tx = pool.begin().await.expect("begin tx tenant_b");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_b}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_b");
        sqlx::query(
            "INSERT INTO eval_evolve_proposals
                (id, tenant_id, dataset_id, baseline_eval_run_id, candidate_eval_run_id, agent_id, title, summary, status, proposed_changes, verification_report, created_by, decided_by, decision_reason, policy_revision_id, release_request_id, created_at, updated_at)
             VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, 'draft', $8, '{}'::jsonb, 'pg-admin-b', NULL, NULL, NULL, NULL, $9, $9)",
        )
        .bind(prop_b_id)
        .bind(tenant_b)
        .bind(ds_b.id)
        .bind(baseline_b_run.id)
        .bind(agent_b.id)
        .bind("Tenant B policy tightening")
        .bind("Must isolate from Tenant A active policy")
        .bind(json!([
            {"kind": "tighten_approval_policy", "tools": ["mcp.call"]},
            {"kind": "enforce_forbidden_tool_policy", "tools": ["sql.query"]}
        ]))
        .bind(now)
        .execute(&mut *tx)
        .await
        .expect("insert tenant_b proposal");
        tx.commit().await.expect("commit tenant_b proposal");
    }
    let (draft_b_status, drafted_b) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_b_id}/draft-policy-revision"),
            tenant_b,
            "pg-admin-b",
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        draft_b_status,
        StatusCode::OK,
        "Tenant B must not be blocked by Tenant A's active policy: {drafted_b}"
    );
    assert_eq!(drafted_b["applied_approval_tools"], json!(["mcp.call"]));
    assert_eq!(drafted_b["applied_blocked_tools"], json!(["sql.query"]));

    // Multi-replica / post-restart durability (P1-1): build a brand-new AppState with fresh default
    // PolicyRuntime (simulating API restart / replica 2), and draft a second tightening revision
    // for Tenant A (gating file.read). It MUST load Tenant A's active Postgres revision R1
    // (preserving sql.query blocked and mcp.call approval-gated) instead of reverting to default YAML!
    let mut replica2_state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    replica2_state.process_role = ProcessRole::Api;
    replica2_state.store = StoreBackend::Postgres(pool.clone());
    replica2_state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    replica2_state.tenant_id = tenant_a;
    replica2_state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let replica2_app = build_router(replica2_state);

    let prop_a2_id = Uuid::new_v4();
    {
        let mut tx = pool.begin().await.expect("begin tx tenant_a2");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_a");
        sqlx::query(
            "INSERT INTO eval_evolve_proposals
                (id, tenant_id, dataset_id, baseline_eval_run_id, candidate_eval_run_id, agent_id, title, summary, status, proposed_changes, verification_report, created_by, decided_by, decision_reason, policy_revision_id, release_request_id, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'verified', $9, $10, 'pg-admin-1', 'pg-admin-1', 'verified', NULL, NULL, $11, $11)",
        )
        .bind(prop_a2_id)
        .bind(tenant_a)
        .bind(ds_a.id)
        .bind(baseline.id)
        .bind(candidate.id)
        .bind(agent_a.id)
        .bind("Tenant A second tightening on replica 2")
        .bind("Must build on durable active policy revision")
        .bind(json!([
            {"kind": "tighten_approval_policy", "tools": ["file.read"]}
        ]))
        .bind(json!({"verified": true, "min_score": 1.0}))
        .bind(now)
        .execute(&mut *tx)
        .await
        .expect("insert prop_a2");
        tx.commit().await.expect("commit prop_a2");
    }
    let (replica2_draft_status, replica2_drafted) = request_value(
        replica2_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_a2_id}/draft-policy-revision"),
            tenant_a,
            "pg-admin-1",
            json!({}),
        ),
    )
    .await;
    assert_eq!(replica2_draft_status, StatusCode::OK, "{replica2_drafted}");
    let replica2_policy: PolicyConfig =
        serde_json::from_value(replica2_drafted["policy_revision"]["body"].clone())
            .expect("parse replica2 drafted policy");
    assert_eq!(
        replica2_policy.evaluate_tool("file.read").decision,
        "requires_approval"
    );
    assert_eq!(
        replica2_policy.evaluate_tool("mcp.call").decision,
        "requires_approval",
        "replica 2 must preserve prior active Postgres policy revision"
    );
    assert_eq!(
        replica2_policy.evaluate_tool("sql.query").decision,
        "denied",
        "replica 2 must NOT revert blocked sql.query from prior active Postgres policy revision"
    );

    // Archived agent in Postgres MUST fail closed with 404 on request-release (P2-1).
    {
        let mut tx = pool.begin().await.expect("begin tx archive agent_a");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_a");
        sqlx::query("UPDATE agents SET archived_at = now() WHERE tenant_id = $1 AND id = $2")
            .bind(tenant_a)
            .bind(agent_a.id)
            .execute(&mut *tx)
            .await
            .expect("archive agent_a");
        tx.commit().await.expect("commit archive agent_a");
    }
    let (pg_archived_rel_status, _) = request_value(
        replica2_app,
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_a2_id}/request-release"),
            tenant_a,
            "pg-admin-1",
            json!({"environment": "staging"}),
        ),
    )
    .await;
    assert_eq!(pg_archived_rel_status, StatusCode::NOT_FOUND);
}
