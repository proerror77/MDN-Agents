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
        let mut policy = fixture.state.policy.write().await;
        let mut raw = serde_json::to_value(&policy.active).expect("serialize policy");
        if let Some(rules) = raw["approval_required"].as_array_mut() {
            rules.retain(|rule| rule["tool"] != json!("file.write"));
        }
        policy.active = serde_json::from_value(raw).expect("deserialize weakened policy");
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
    state.execution_queue = ExecutionQueue::postgres(pool, tenant_a);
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

    // Tenant B MUST NOT see Tenant A's evolve proposals (RLS isolation).
    let (list_b_status, list_b) = request_value(
        app.clone(),
        tenant_req("GET", "/api/eval/evolve-proposals", tenant_b, json!({})),
    )
    .await;
    assert_eq!(list_b_status, StatusCode::OK);
    assert_eq!(list_b.as_array().expect("tenant B list").len(), 0);

    let (cross_reject_status, _) = request_value(
        app,
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_id}/reject"),
            tenant_b,
            json!({"reason": "cross-tenant attempt"}),
        ),
    )
    .await;
    assert_eq!(cross_reject_status, StatusCode::NOT_FOUND);
}
