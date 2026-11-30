use super::*;

#[tokio::test]
async fn tenant_policy_runtime_isolates_tenants_and_prevents_cancelled_canary_rollback() {
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let tenant_a = state.tenant_id;
    let tenant_b = Uuid::new_v4();
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state.clone());

    let tenant_req = |method: &str, uri: &str, tenant_id: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mandoforge-roles", "admin")
            .header("x-mandoforge-subject", "mem-policy-admin")
            .header("x-mandoforge-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid tenant request")
    };

    let (r1_policy, _) = PolicyConfig::default()
        .tighten_for_evolve(&["mcp.call".to_string()], &["sql.query".to_string()]);
    let r1: PolicyRevision = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "p7-shared-name",
                "body": serde_json::to_value(&r1_policy).expect("r1 json")
            }),
        ),
    )
    .await;
    let (gate_r1_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r1.id),
            tenant_a,
            json!({
                "rollout_percent": 100,
                "cases": [
                    {"tool_name": "mcp.call", "expected_decision": "requires_approval"},
                    {"tool_name": "sql.query", "expected_decision": "denied"}
                ]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r1_status, StatusCode::OK);
    let (act_r1_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r1.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r1_status, StatusCode::OK);

    // Memory-mode multi-tenant isolation (P1-2):
    // - Tenant B can reuse the same revision name without colliding with Tenant A.
    // - Tenant B cannot list, diff, gate, or activate Tenant A's revision.
    // - Activating Tenant B's revision does NOT archive Tenant A's active revision or contaminate Tenant A's rollback.
    let (list_b_status, list_b) = request_value(
        app.clone(),
        tenant_req("GET", "/api/policy/revisions", tenant_b, json!({})),
    )
    .await;
    assert_eq!(list_b_status, StatusCode::OK);
    assert_eq!(list_b.as_array().expect("tenant B list").len(), 0);

    let (cross_gate_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r1.id),
            tenant_b,
            json!({}),
        ),
    )
    .await;
    assert_eq!(cross_gate_status, StatusCode::NOT_FOUND);

    let (rb1_policy, _) =
        PolicyConfig::default().tighten_for_evolve(&[], &["file.read".to_string()]);
    let rb1: PolicyRevision = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_b,
            json!({
                "name": "p7-shared-name",
                "body": serde_json::to_value(&rb1_policy).expect("rb1 json")
            }),
        ),
    )
    .await;
    let (gate_rb1_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", rb1.id),
            tenant_b,
            json!({
                "rollout_percent": 100,
                "cases": [{"tool_name": "file.read", "expected_decision": "denied"}]
            }),
        ),
    )
    .await;
    assert_eq!(gate_rb1_status, StatusCode::OK);
    let (act_rb1_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", rb1.id),
            tenant_b,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_rb1_status, StatusCode::OK);

    // Tenant A still enforces R1 (sql.query denied, file.read allowed) and R1 is STILL active;
    // Tenant B enforces RB1 (file.read denied, sql.query allowed).
    let policy_a = scope_request_tenant_id(tenant_a, state.active_policy())
        .await
        .expect("tenant A policy");
    assert_eq!(
        policy_a.evaluate_tool("mcp.call").decision,
        "requires_approval"
    );
    assert_eq!(policy_a.evaluate_tool("sql.query").decision, "denied");
    assert_eq!(policy_a.evaluate_tool("file.read").decision, "allowed");

    let policy_b = scope_request_tenant_id(tenant_b, state.active_policy())
        .await
        .expect("tenant B policy");
    assert_eq!(policy_b.evaluate_tool("file.read").decision, "denied");
    assert_eq!(policy_b.evaluate_tool("sql.query").decision, "allowed");
    assert_eq!(policy_b.evaluate_tool("mcp.call").decision, "allowed");

    // Stage R2 at 0% (boundary: bucket 0 stays on active R1) then replace directly with R2b at 99%
    // (boundary: bucket 98 gets R2b, bucket 99 stays on R1) without cancelling first.
    let (r2_policy, _) = r1_policy.tighten_for_evolve(&[], &["file.read".to_string()]);
    let r2: PolicyRevision = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "p7-mem-r2-canary-0",
                "body": serde_json::to_value(&r2_policy).expect("r2 json")
            }),
        ),
    )
    .await;
    let (gate_r2_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r2.id),
            tenant_a,
            json!({
                "rollout_percent": 0,
                "cases": [{"tool_name": "file.read", "expected_decision": "denied"}]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r2_status, StatusCode::OK);
    let (act_r2_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r2.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r2_status, StatusCode::OK);
    assert_eq!(
        scope_request_tenant_id(tenant_a, state.policy_for_session(Uuid::from_u128(0)))
            .await
            .expect("bucket 0 at 0%")
            .evaluate_tool("file.read")
            .decision,
        "allowed"
    );

    // Replace R2 directly with R2b at 99% without cancelling R2 first.
    let r2b: PolicyRevision = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "p7-mem-r2b-canary-99",
                "body": serde_json::to_value(&r2_policy).expect("r2b json")
            }),
        ),
    )
    .await;
    let (gate_r2b_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r2b.id),
            tenant_a,
            json!({
                "rollout_percent": 99,
                "cases": [{"tool_name": "file.read", "expected_decision": "denied"}]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r2b_status, StatusCode::OK);
    let (act_r2b_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r2b.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r2b_status, StatusCode::OK);
    assert_eq!(
        scope_request_tenant_id(tenant_a, state.policy_for_session(Uuid::from_u128(98)))
            .await
            .expect("bucket 98 at 99%")
            .evaluate_tool("file.read")
            .decision,
        "denied"
    );
    assert_eq!(
        scope_request_tenant_id(tenant_a, state.policy_for_session(Uuid::from_u128(99)))
            .await
            .expect("bucket 99 at 99%")
            .evaluate_tool("file.read")
            .decision,
        "allowed"
    );
    // Tenant B cannot cancel Tenant A's staged rollout.
    let (cancel_b_status, _) = request_value(
        app.clone(),
        tenant_req("POST", "/api/policy/rollout/cancel", tenant_b, json!({})),
    )
    .await;
    assert_eq!(cancel_b_status, StatusCode::BAD_REQUEST);

    // Cancel R2b canary on Tenant A, then promote R3 (100%, blocking file.write).
    let (cancel_status, cancelled) = request_value(
        app.clone(),
        tenant_req("POST", "/api/policy/rollout/cancel", tenant_a, json!({})),
    )
    .await;
    assert_eq!(cancel_status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["rollout_active"], json!(false));
    assert_eq!(cancelled["active_revision_id"], json!(r1.id));

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (r3_policy, _) = r1_policy.tighten_for_evolve(&[], &["file.write".to_string()]);
    let r3: PolicyRevision = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "p7-mem-r3",
                "body": serde_json::to_value(&r3_policy).expect("r3 json")
            }),
        ),
    )
    .await;
    let (gate_r3_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r3.id),
            tenant_a,
            json!({
                "rollout_percent": 100,
                "cases": [{"tool_name": "file.write", "expected_decision": "denied"}]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r3_status, StatusCode::OK);
    let (act_r3_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r3.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r3_status, StatusCode::OK);

    // P1-4 check: Re-stage previously 100%-promoted (now archived) R1 at 25% canary, then cancel it.
    // R1's historical activated_at MUST be preserved so rollback from R3 still restores R1 (skipping R2/R2b and Tenant B's RB1!).
    let (regate_r1_status, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r1.id),
            tenant_a,
            json!({
                "rollout_percent": 25,
                "cases": [{"tool_name": "sql.query", "expected_decision": "denied"}]
            }),
        ),
    )
    .await;
    assert_eq!(regate_r1_status, StatusCode::OK);
    let (stage_r1_status, staged_r1) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r1.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(stage_r1_status, StatusCode::OK, "{staged_r1}");
    assert!(
        staged_r1["activated_at"].is_string(),
        "re-staging a previously promoted revision must preserve its activated_at: {staged_r1}"
    );
    let (cancel_r1_canary_status, _) = request_value(
        app.clone(),
        tenant_req("POST", "/api/policy/rollout/cancel", tenant_a, json!({})),
    )
    .await;
    assert_eq!(cancel_r1_canary_status, StatusCode::OK);

    // Rollback from R3 MUST skip never-promoted canaries (R2, R2b) AND Tenant B's RB1, and restore Tenant A's R1!
    let (rb_status, rb) = request_value(
        app,
        tenant_req("POST", "/api/policy/rollout/rollback", tenant_a, json!({})),
    )
    .await;
    assert_eq!(rb_status, StatusCode::OK, "{rb}");
    assert_eq!(rb["rolled_back_from_revision_id"], json!(r3.id));
    assert_eq!(rb["active_revision_id"], json!(r1.id));
    let restored = scope_request_tenant_id(tenant_a, state.active_policy())
        .await
        .expect("restored policy");
    assert_eq!(restored.evaluate_tool("file.read").decision, "allowed");
    assert_eq!(
        restored.evaluate_tool("file.write").decision,
        "requires_approval"
    );
    assert_eq!(restored.evaluate_tool("sql.query").decision, "denied");
}

#[tokio::test]
#[ignore = "requires MANDOFORGE_TEST_POSTGRES_URL"]
async fn postgres_tenant_policy_runtime_enforces_isolation_restart_worker_canary_and_rollback() {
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
    let tenant_c = Uuid::new_v4();
    let tenant_d = Uuid::new_v4();
    for (tid, label) in [
        (tenant_a, "p7-a"),
        (tenant_b, "p7-b"),
        (tenant_c, "p7-c"),
        (tenant_d, "p7-d"),
    ] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("Phase7 Tenant {label}"))
            .bind(format!("phase7-{label}-{}", tid.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
    }
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_a}'");
    let pool = PgPoolOptions::new()
        .max_connections(12)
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

    let build_pg_state = |role: ProcessRole| {
        let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        state.process_role = role;
        state.store = StoreBackend::Postgres(pool.clone());
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
        state.tenant_id = tenant_a;
        state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
        state
    };

    let replica1_state = build_pg_state(ProcessRole::Api);
    let replica1_app = build_router(replica1_state);
    let replica2_state = build_pg_state(ProcessRole::Api);
    let replica2_app = build_router(replica2_state.clone());
    let worker_state = build_pg_state(ProcessRole::Worker);

    let tenant_req = |method: &str, uri: &str, tenant_id: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mandoforge-roles", "admin")
            .header("x-mandoforge-subject", "pg-policy-admin")
            .header("x-mandoforge-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid tenant request")
    };

    // 1. Tenant A creates, gates (100%), and activates R1 (mcp.call requires_approval, sql.query denied) on Replica 1.
    let (r1_policy, _) = PolicyConfig::default()
        .tighten_for_evolve(&["mcp.call".to_string()], &["sql.query".to_string()]);
    let r1: PolicyRevision = request_json(
        replica1_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "pg-p7-r1",
                "body": serde_json::to_value(&r1_policy).expect("r1 json")
            }),
        ),
    )
    .await;
    let (gate_r1_status, _) = request_value(
        replica1_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r1.id),
            tenant_a,
            json!({
                "rollout_percent": 100,
                "cases": [
                    {"tool_name": "mcp.call", "expected_decision": "requires_approval"},
                    {"tool_name": "sql.query", "expected_decision": "denied"}
                ]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r1_status, StatusCode::OK);
    let (act_r1_status, _) = request_value(
        replica1_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r1.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r1_status, StatusCode::OK);

    // 2. Fresh Replica 2 & Worker immediately enforce R1 for Tenant A, while Tenant B remains completely isolated on baseline!
    let (sim_a_status, sim_a) = request_value(
        replica2_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/simulate",
            tenant_a,
            json!({"tool_name": "sql.query"}),
        ),
    )
    .await;
    assert_eq!(sim_a_status, StatusCode::OK);
    assert_eq!(sim_a["decision"], json!("denied"));

    let (sim_b_status, sim_b) = request_value(
        replica2_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/simulate",
            tenant_b,
            json!({"tool_name": "sql.query"}),
        ),
    )
    .await;
    assert_eq!(sim_b_status, StatusCode::OK);
    assert_eq!(sim_b["decision"], json!("allowed"));

    // Real MCP governance bridge (scoped_bridge_tools_for_session_grant) & Eval policy grader on Replica 2
    // enforce Tenant A's durable Postgres R1 while keeping Tenant B on baseline!
    let setup_bridge_and_eval = |tenant_id: Uuid, label: &'static str| {
        let app = replica2_app.clone();
        let state = replica2_state.clone();
        async move {
            let agent: Agent = request_json(
                app.clone(),
                tenant_req(
                    "POST",
                    "/api/agents",
                    tenant_id,
                    json!({
                        "name": format!("PG P7 BridgeEval Agent {label}"),
                        "kind": "worker",
                        "provider": "mock",
                        "model": "mock-1",
                        "tools": ["file.read", "file.write", "sql.query", "mcp.call"],
                        "system_prompt": "PG P7"
                    }),
                ),
            )
            .await;
            let def: Value = request_json(
                app.clone(),
                tenant_req(
                    "POST",
                    "/api/workflow-definitions",
                    tenant_id,
                    json!({
                        "name": format!("PG P7 Bridge WF {label}"),
                        "entrypoint": format!("pg-p7-wf-{label}-{}", Uuid::new_v4()),
                        "trigger_type": "manual",
                        "default_agent_id": agent.id,
                        "execution_strategy": "delegated_runtime",
                        "runtime_adapter": "pi",
                        "runtime_capability_contract": {
                            "require_pre_action_interception": true,
                            "require_native_resume": true
                        },
                        "handoff_rules": {
                            "root_task_grant": {
                                "tool_scope": {
                                    "read": ["file.read", "sql.query"],
                                    "write": ["file.write"],
                                    "external_write": []
                                },
                                "max_tool_calls": 10,
                                "max_turns": 8
                            }
                        },
                        "release_state": "released"
                    }),
                ),
            )
            .await;
            let run: Value = request_json(
                app.clone(),
                tenant_req(
                    "POST",
                    "/api/workflow-runs",
                    tenant_id,
                    json!({
                        "workflow_definition_id": def["id"],
                        "input_payload": {"goal": "bridge policy check"}
                    }),
                ),
            )
            .await;
            let run_id = Uuid::parse_str(run["id"].as_str().unwrap()).unwrap();
            let session_id = Uuid::parse_str(run["primary_session_id"].as_str().unwrap()).unwrap();
            let steps: Vec<Value> = request_json(
                app.clone(),
                tenant_req(
                    "GET",
                    &format!("/api/workflow-runs/{run_id}/steps"),
                    tenant_id,
                    json!({}),
                ),
            )
            .await;
            let step_id = Uuid::parse_str(steps[0]["id"].as_str().unwrap()).unwrap();
            let claimed: Value = request_json(
                app.clone(),
                tenant_req(
                    "POST",
                    &format!("/api/workflow-step-runs/{step_id}/claim"),
                    tenant_id,
                    json!({
                        "agent_id": agent.id,
                        "worker_id": format!("pg-p7-worker-{label}"),
                        "lease_seconds": 300
                    }),
                ),
            )
            .await;
            let grant_id = Uuid::parse_str(claimed["task_grant"]["id"].as_str().unwrap()).unwrap();
            let grant = scope_request_tenant_id(tenant_id, state.get_task_grant(grant_id))
                .await
                .expect("task grant");
            let bridge_tools = scope_request_tenant_id(
                tenant_id,
                crate::handlers::runtime_bridge::scoped_bridge_tools_for_session_grant(
                    &state, session_id, &grant,
                ),
            )
            .await
            .expect("scoped bridge tools");
            let ds: EvalDataset = request_json(
                app.clone(),
                tenant_req(
                    "POST",
                    "/api/eval/datasets",
                    tenant_id,
                    json!({"name": format!("PG P7 Eval {label}")}),
                ),
            )
            .await;
            let _: EvalCase = request_json(
                app.clone(),
                tenant_req(
                    "POST",
                    &format!("/api/eval/datasets/{}/cases", ds.id),
                    tenant_id,
                    json!({
                        "input": {"tool": "sql.query"},
                        "expected": {"decision": "denied"},
                        "grading_policy": {"kind": "policy"}
                    }),
                ),
            )
            .await;
            let eval_run: EvalRun = request_json(
                app,
                tenant_req(
                    "POST",
                    &format!("/api/eval/datasets/{}/runs", ds.id),
                    tenant_id,
                    json!({"agent_id": agent.id}),
                ),
            )
            .await;
            (agent, ds, eval_run, bridge_tools)
        }
    };
    let (agent_a, ds_a, eval_a, bridge_tools_a) = setup_bridge_and_eval(tenant_a, "a").await;
    let (_agent_b, _ds_b, eval_b, bridge_tools_b) = setup_bridge_and_eval(tenant_b, "b").await;

    // Tenant A: sql.query is denied by durable R1 -> excluded from MCP bridge tools AND passes policy eval expecting denied!
    assert!(
        !bridge_tools_a
            .iter()
            .any(|tool| tool["name"] == json!("forge_tool_sql_query")),
        "Tenant A MCP bridge must exclude sql.query denied by R1: {bridge_tools_a:?}"
    );
    assert_eq!(eval_a.status, "completed");

    // Tenant B: sql.query is allowed by baseline -> included in MCP bridge tools AND fails policy eval expecting denied!
    assert!(
        bridge_tools_b
            .iter()
            .any(|tool| tool["name"] == json!("forge_tool_sql_query")),
        "Tenant B MCP bridge must include sql.query allowed by baseline: {bridge_tools_b:?}"
    );
    assert_eq!(eval_b.status, "failed");

    let (rt_b_status, rt_b) = request_value(
        replica2_app.clone(),
        tenant_req("GET", "/api/policy/runtime", tenant_b, json!({})),
    )
    .await;
    assert_eq!(rt_b_status, StatusCode::OK);
    assert!(rt_b["active_revision_id"].is_null());
    assert_eq!(rt_b["rollout_active"], json!(false));

    // Direct Postgres RLS check under a NOBYPASSRLS role (superuser bypasses FORCE RLS):
    // Tenant B sees 0 rows, Tenant A sees 1 row, and cross-tenant INSERT is rejected by WITH CHECK.
    {
        let rls_role = format!("mf_p7_rls_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let mut tx = pool.begin().await.expect("rls tx");
        sqlx::raw_sql(&format!(
            "CREATE ROLE {rls_role} NOLOGIN NOBYPASSRLS;
             GRANT USAGE ON SCHEMA public TO {rls_role};
             GRANT SELECT, INSERT, UPDATE ON tenant_policy_runtime_state TO {rls_role};"
        ))
        .execute(&mut *tx)
        .await
        .expect("create nobypassrls role");
        sqlx::query(&format!("SET LOCAL ROLE {rls_role}"))
            .execute(&mut *tx)
            .await
            .expect("set local role");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_b}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_b");
        let visible_b: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tenant_policy_runtime_state")
            .fetch_one(&mut *tx)
            .await
            .expect("count rls rows for tenant_b");
        assert_eq!(visible_b, 0);
        let cross_insert = sqlx::query(
            "INSERT INTO tenant_policy_runtime_state (tenant_id, updated_at) VALUES ($1, now())",
        )
        .bind(tenant_a)
        .execute(&mut *tx)
        .await;
        assert!(
            cross_insert.is_err(),
            "cross-tenant INSERT must be rejected by RLS WITH CHECK"
        );
        tx.rollback().await.expect("rollback rls write tx");

        let mut tx_a = pool.begin().await.expect("rls tx a");
        sqlx::raw_sql(&format!(
            "CREATE ROLE {rls_role} NOLOGIN NOBYPASSRLS;
             GRANT USAGE ON SCHEMA public TO {rls_role};
             GRANT SELECT ON tenant_policy_runtime_state TO {rls_role};"
        ))
        .execute(&mut *tx_a)
        .await
        .expect("create nobypassrls role a");
        sqlx::query(&format!("SET LOCAL ROLE {rls_role}"))
            .execute(&mut *tx_a)
            .await
            .expect("set local role a");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx_a)
            .await
            .expect("set tenant_a");
        let visible_a: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tenant_policy_runtime_state")
            .fetch_one(&mut *tx_a)
            .await
            .expect("count rls rows for tenant_a");
        assert_eq!(visible_a, 1);
        tx_a.rollback().await.expect("rollback rls read tx");
    }

    // 3. Tenant A stages R2 canary at 25% (blocking file.read) on Replica 1.
    let (r2_policy, _) = r1_policy.tighten_for_evolve(&[], &["file.read".to_string()]);
    let r2: PolicyRevision = request_json(
        replica1_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "pg-p7-r2-canary",
                "body": serde_json::to_value(&r2_policy).expect("r2 json")
            }),
        ),
    )
    .await;
    let (gate_r2_status, _) = request_value(
        replica1_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r2.id),
            tenant_a,
            json!({
                "rollout_percent": 25,
                "cases": [
                    {"tool_name": "file.read", "expected_decision": "denied"}
                ]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r2_status, StatusCode::OK);
    let (act_r2_status, _) = request_value(
        replica1_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r2.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r2_status, StatusCode::OK);

    // Replica 2 and standalone Worker BOTH see R1 active + R2 25% staged canary from Postgres!
    let (rt_a2_status, rt_a2) = request_value(
        replica2_app.clone(),
        tenant_req("GET", "/api/policy/runtime", tenant_a, json!({})),
    )
    .await;
    assert_eq!(rt_a2_status, StatusCode::OK);
    assert_eq!(rt_a2["active_revision_id"], json!(r1.id));
    assert_eq!(rt_a2["staged_revision_id"], json!(r2.id));
    assert_eq!(rt_a2["staged_rollout_percent"], json!(25));
    assert_eq!(rt_a2["rollout_active"], json!(true));

    // Evolve draft-policy-revision during 25% canary R2 MUST tighten active R1 (where file.read is allowed),
    // NOT unpromoted canary R2 (where file.read is already denied)!
    let prop_canary_id = Uuid::new_v4();
    {
        let mut tx = pool.begin().await.expect("canary evolve tx");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_a");
        sqlx::query(
            "INSERT INTO eval_evolve_proposals
                (id, tenant_id, dataset_id, baseline_eval_run_id, candidate_eval_run_id, agent_id, title, summary, status, proposed_changes, verification_report, created_by, decided_by, decision_reason, policy_revision_id, release_request_id, created_at, updated_at)
             VALUES ($1, $2, $3, $4, NULL, $5, 'Canary base check', 'Must tighten R1 not staged R2', 'draft', $6, '{}'::jsonb, 'pg-policy-admin', NULL, NULL, NULL, NULL, now(), now())",
        )
        .bind(prop_canary_id)
        .bind(tenant_a)
        .bind(ds_a.id)
        .bind(eval_a.id)
        .bind(agent_a.id)
        .bind(json!([{"kind": "tighten_approval_policy", "tools": ["file.read"]}]))
        .execute(&mut *tx)
        .await
        .expect("insert canary proposal");
        tx.commit().await.expect("commit canary proposal");
    }
    let (evolve_draft_status, evolve_drafted) = request_value(
        replica2_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/evolve-proposals/{prop_canary_id}/draft-policy-revision"),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        evolve_draft_status,
        StatusCode::OK,
        "Evolve draft must tighten active R1 rather than unpromoted staged canary R2: {evolve_drafted}"
    );
    assert_eq!(
        evolve_drafted["applied_approval_tools"],
        json!(["file.read"])
    );

    // Bucket 5 (< 25) gets canary R2; bucket 50 (>= 25) gets active R1 on BOTH Replica 2 and Worker.
    for state_under_test in [&replica2_state, &worker_state] {
        assert_eq!(
            scope_request_tenant_id(
                tenant_a,
                state_under_test.policy_for_session(Uuid::from_u128(5))
            )
            .await
            .expect("tenant A bucket 5")
            .evaluate_tool("file.read")
            .decision,
            "denied"
        );
        assert_eq!(
            scope_request_tenant_id(
                tenant_a,
                state_under_test.policy_for_session(Uuid::from_u128(50))
            )
            .await
            .expect("tenant A bucket 50")
            .evaluate_tool("file.read")
            .decision,
            "allowed"
        );
        assert_eq!(
            scope_request_tenant_id(
                tenant_b,
                state_under_test.policy_for_session(Uuid::from_u128(5))
            )
            .await
            .expect("tenant B bucket 5")
            .evaluate_tool("file.read")
            .decision,
            "allowed"
        );
    }

    // Corrupt persisted staged canary body -> policy_for_session / runtime read MUST fail closed (500),
    // while POST /api/policy/rollout/cancel STILL recovers cleanly!
    {
        let mut tx = pool.begin().await.expect("corrupt staged tx");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_a");
        sqlx::query(
            "UPDATE policy_revisions SET body = '{\"approval_required\": \"not-an-array\"}'::jsonb WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_a)
        .bind(r2.id)
        .execute(&mut *tx)
        .await
        .expect("corrupt staged body");
        tx.commit().await.expect("commit corrupt staged");
    }
    let (corrupt_rt_status, _) = request_value(
        replica2_app.clone(),
        tenant_req("GET", "/api/policy/runtime", tenant_a, json!({})),
    )
    .await;
    assert_eq!(corrupt_rt_status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        scope_request_tenant_id(
            tenant_a,
            worker_state.policy_for_session(Uuid::from_u128(5))
        )
        .await
        .is_err()
    );

    // Tenant B cannot cancel Tenant A's canary; Tenant A cannot rollback while canary is active.
    let (cancel_b_status, _) = request_value(
        replica2_app.clone(),
        tenant_req("POST", "/api/policy/rollout/cancel", tenant_b, json!({})),
    )
    .await;
    assert_eq!(cancel_b_status, StatusCode::BAD_REQUEST);

    let (rb_blocked_status, _) = request_value(
        replica2_app.clone(),
        tenant_req("POST", "/api/policy/rollout/rollback", tenant_a, json!({})),
    )
    .await;
    assert_eq!(rb_blocked_status, StatusCode::BAD_REQUEST);

    // 4. Cancel corrupt canary R2 on Replica 2 -> succeeds and Worker immediately recovers on R1!
    let (cancel_a_status, cancel_a) = request_value(
        replica2_app.clone(),
        tenant_req("POST", "/api/policy/rollout/cancel", tenant_a, json!({})),
    )
    .await;
    assert_eq!(cancel_a_status, StatusCode::OK, "{cancel_a}");
    assert_eq!(cancel_a["rollout_active"], json!(false));
    assert_eq!(cancel_a["active_revision_id"], json!(r1.id));
    assert_eq!(
        scope_request_tenant_id(
            tenant_a,
            worker_state.policy_for_session(Uuid::from_u128(5))
        )
        .await
        .expect("worker after cancel")
        .evaluate_tool("file.read")
        .decision,
        "allowed"
    );

    // 5. Promote R3 (100%, blocking file.write), corrupt R3's body to prove active corruption fails closed
    // while post-restart Replica 3 rollback STILL recovers cleanly from R3 -> R1 (skipping cancelled R2)!
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (r3_policy, _) = r1_policy.tighten_for_evolve(&[], &["file.write".to_string()]);
    let r3: PolicyRevision = request_json(
        replica2_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_a,
            json!({
                "name": "pg-p7-r3",
                "body": serde_json::to_value(&r3_policy).expect("r3 json")
            }),
        ),
    )
    .await;
    let (gate_r3_status, _) = request_value(
        replica2_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r3.id),
            tenant_a,
            json!({
                "rollout_percent": 100,
                "cases": [
                    {"tool_name": "file.write", "expected_decision": "denied"}
                ]
            }),
        ),
    )
    .await;
    assert_eq!(gate_r3_status, StatusCode::OK);
    let (act_r3_status, _) = request_value(
        replica2_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r3.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r3_status, StatusCode::OK);

    // Corrupt active R3 body -> GET /api/policy fails closed (500), yet Replica 3 rollback still restores R1!
    {
        let mut tx = pool.begin().await.expect("corrupt active tx");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_a");
        sqlx::query(
            "UPDATE policy_revisions SET body = '{\"blocked_tools\": 123}'::jsonb WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_a)
        .bind(r3.id)
        .execute(&mut *tx)
        .await
        .expect("corrupt active body");
        tx.commit().await.expect("commit corrupt active");
    }
    let replica3_app = build_router(build_pg_state(ProcessRole::Api));
    let (corrupt_active_status, _) = request_value(
        replica3_app.clone(),
        tenant_req("GET", "/api/policy", tenant_a, json!({})),
    )
    .await;
    assert_eq!(corrupt_active_status, StatusCode::INTERNAL_SERVER_ERROR);

    let (rb_status, rb) = request_value(
        replica3_app.clone(),
        tenant_req("POST", "/api/policy/rollout/rollback", tenant_a, json!({})),
    )
    .await;
    assert_eq!(rb_status, StatusCode::OK, "{rb}");
    assert_eq!(rb["rolled_back_from_revision_id"], json!(r3.id));
    assert_eq!(rb["active_revision_id"], json!(r1.id));

    let worker_policy_after_rb = scope_request_tenant_id(tenant_a, worker_state.active_policy())
        .await
        .expect("worker policy after rollback");
    assert_eq!(
        worker_policy_after_rb.evaluate_tool("file.write").decision,
        "requires_approval"
    );
    assert_eq!(
        worker_policy_after_rb.evaluate_tool("file.read").decision,
        "allowed"
    );
    assert_eq!(
        worker_policy_after_rb.evaluate_tool("sql.query").decision,
        "denied"
    );

    // 6. P0-1 regression: Concurrent first-time activation on fresh tenant_c (no prior state row)
    // racing activate(rc1, 100%) and activate(rc2, 25%) MUST serialize cleanly without downgrading
    // active_revision_id to NULL or corrupting revision status.
    let rc1: PolicyRevision = request_json(
        replica3_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_c,
            json!({
                "name": "pg-p7-rc1",
                "body": serde_json::to_value(&r1_policy).expect("rc1 json")
            }),
        ),
    )
    .await;
    let rc2: PolicyRevision = request_json(
        replica3_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_c,
            json!({
                "name": "pg-p7-rc2",
                "body": serde_json::to_value(&r2_policy).expect("rc2 json")
            }),
        ),
    )
    .await;
    let (g1, _) = request_value(
        replica3_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", rc1.id),
            tenant_c,
            json!({"rollout_percent": 100, "cases": [{"tool_name": "sql.query", "expected_decision": "denied"}]}),
        ),
    )
    .await;
    assert_eq!(g1, StatusCode::OK);
    let (g2, _) = request_value(
        replica3_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", rc2.id),
            tenant_c,
            json!({"rollout_percent": 25, "cases": [{"tool_name": "file.read", "expected_decision": "denied"}]}),
        ),
    )
    .await;
    assert_eq!(g2, StatusCode::OK);

    let ((s_c1, _), (s_c2, _)) = tokio::join!(
        request_value(
            replica3_app.clone(),
            tenant_req(
                "POST",
                &format!("/api/policy/revisions/{}/activate", rc1.id),
                tenant_c,
                json!({})
            )
        ),
        request_value(
            replica3_app.clone(),
            tenant_req(
                "POST",
                &format!("/api/policy/revisions/{}/activate", rc2.id),
                tenant_c,
                json!({})
            )
        )
    );
    assert_eq!(s_c1, StatusCode::OK);
    assert_eq!(s_c2, StatusCode::OK);
    let (rt_c_status, rt_c) = request_value(
        replica3_app.clone(),
        tenant_req("GET", "/api/policy/runtime", tenant_c, json!({})),
    )
    .await;
    assert_eq!(rt_c_status, StatusCode::OK);
    assert_eq!(
        rt_c["active_revision_id"],
        json!(rc1.id),
        "concurrent first-time 100% + 25% activations must NEVER lose active_revision_id: {rt_c}"
    );

    // 7. P1-1 regression: Legacy active revision rd1 with NO tenant_policy_runtime_state row
    // re-staged at 25% MUST preserve active_revision_id = rd1 (never downgrade to NULL).
    let rd1: PolicyRevision = request_json(
        replica3_app.clone(),
        tenant_req(
            "POST",
            "/api/policy/revisions",
            tenant_d,
            json!({
                "name": "pg-p7-rd1",
                "body": serde_json::to_value(&r1_policy).expect("rd1 json")
            }),
        ),
    )
    .await;
    let (gd1, _) = request_value(
        replica3_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", rd1.id),
            tenant_d,
            json!({"rollout_percent": 100, "cases": [{"tool_name": "sql.query", "expected_decision": "denied"}]}),
        ),
    )
    .await;
    assert_eq!(gd1, StatusCode::OK);
    let (ad1, _) = request_value(
        replica3_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", rd1.id),
            tenant_d,
            json!({}),
        ),
    )
    .await;
    assert_eq!(ad1, StatusCode::OK);
    // Delete state row to simulate a pre-0088 legacy tenant with an active policy_revisions row.
    {
        let mut tx = pool.begin().await.expect("legacy delete tx");
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_d}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_d");
        sqlx::query("DELETE FROM tenant_policy_runtime_state WHERE tenant_id = $1")
            .bind(tenant_d)
            .execute(&mut *tx)
            .await
            .expect("delete state row");
        tx.commit().await.expect("commit delete state row");
    }
    let (gd1_25, _) = request_value(
        replica3_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/gate", rd1.id),
            tenant_d,
            json!({"rollout_percent": 25, "cases": [{"tool_name": "sql.query", "expected_decision": "denied"}]}),
        ),
    )
    .await;
    assert_eq!(gd1_25, StatusCode::OK);
    let (ad1_25, _) = request_value(
        replica3_app.clone(),
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", rd1.id),
            tenant_d,
            json!({}),
        ),
    )
    .await;
    assert_eq!(ad1_25, StatusCode::OK);
    let (rt_d_status, rt_d) = request_value(
        replica3_app,
        tenant_req("GET", "/api/policy/runtime", tenant_d, json!({})),
    )
    .await;
    assert_eq!(rt_d_status, StatusCode::OK);
    assert_eq!(rt_d["active_revision_id"], json!(rd1.id));
    assert_eq!(rt_d["staged_revision_id"], json!(rd1.id));
    assert_eq!(rt_d["staged_rollout_percent"], json!(25));
}
