use super::*;

#[tokio::test]
async fn tenant_policy_runtime_isolates_tenants_and_prevents_cancelled_canary_rollback() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let tenant_a = state.tenant_id;
    let tenant_b = Uuid::new_v4();

    let (r1_policy, _) = PolicyConfig::default()
        .tighten_for_evolve(&["mcp.call".to_string()], &["sql.query".to_string()]);
    let r1: PolicyRevision = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/revisions",
            json!({
                "name": "p7-mem-r1",
                "body": serde_json::to_value(&r1_policy).expect("r1 json")
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (gate_r1_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r1.id),
            json!({
                "rollout_percent": 100,
                "cases": [
                    {"tool_name": "mcp.call", "expected_decision": "requires_approval"},
                    {"tool_name": "sql.query", "expected_decision": "denied"}
                ]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(gate_r1_status, StatusCode::OK);
    let (act_r1_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r1.id),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(act_r1_status, StatusCode::OK);

    // Tenant A enforces R1; Tenant B stays isolated on immutable startup baseline.
    let policy_a = scope_request_tenant_id(tenant_a, state.active_policy())
        .await
        .expect("tenant A policy");
    assert_eq!(
        policy_a.evaluate_tool("mcp.call").decision,
        "requires_approval"
    );
    assert_eq!(policy_a.evaluate_tool("sql.query").decision, "denied");

    let policy_b = scope_request_tenant_id(tenant_b, state.active_policy())
        .await
        .expect("tenant B policy");
    assert_eq!(policy_b.evaluate_tool("mcp.call").decision, "allowed");
    assert_eq!(policy_b.evaluate_tool("sql.query").decision, "allowed");
    let status_b = scope_request_tenant_id(tenant_b, state.policy_runtime_status())
        .await
        .expect("tenant B status");
    assert_eq!(status_b.active_revision_id, None);
    assert!(!status_b.rollout_active);

    // Stage R2 (25% canary blocking file.read) on Tenant A.
    let (r2_policy, _) = r1_policy.tighten_for_evolve(&[], &["file.read".to_string()]);
    let r2: PolicyRevision = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/revisions",
            json!({
                "name": "p7-mem-r2-canary",
                "body": serde_json::to_value(&r2_policy).expect("r2 json")
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (gate_r2_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r2.id),
            json!({
                "rollout_percent": 25,
                "cases": [
                    {"tool_name": "file.read", "expected_decision": "denied"}
                ]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(gate_r2_status, StatusCode::OK);
    let (act_r2_status, act_r2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r2.id),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(act_r2_status, StatusCode::OK, "{act_r2}");
    assert_eq!(act_r2["status"], json!("active"));

    // Tenant A session bucket 5 (< 25) gets canary R2; bucket 50 (>= 25) stays on R1.
    assert_eq!(
        scope_request_tenant_id(tenant_a, state.policy_for_session(Uuid::from_u128(5)))
            .await
            .expect("tenant A bucket 5")
            .evaluate_tool("file.read")
            .decision,
        "denied"
    );
    assert_eq!(
        scope_request_tenant_id(tenant_a, state.policy_for_session(Uuid::from_u128(50)))
            .await
            .expect("tenant A bucket 50")
            .evaluate_tool("file.read")
            .decision,
        "allowed"
    );
    // Tenant B is unaffected even on bucket 5, and cannot cancel Tenant A's staged rollout.
    assert_eq!(
        scope_request_tenant_id(tenant_b, state.policy_for_session(Uuid::from_u128(5)))
            .await
            .expect("tenant B bucket 5")
            .evaluate_tool("file.read")
            .decision,
        "allowed"
    );
    assert!(
        scope_request_tenant_id(tenant_b, state.cancel_staged_policy_rollout_for_tenant())
            .await
            .is_err()
    );

    // Cancel R2 canary on Tenant A, then promote R3 (100%, blocking file.write), then rollback.
    let (cancel_status, cancelled) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/rollout/cancel",
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cancel_status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["rollout_active"], json!(false));
    assert_eq!(cancelled["active_revision_id"], json!(r1.id));

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (r3_policy, _) = r1_policy.tighten_for_evolve(&[], &["file.write".to_string()]);
    let r3: PolicyRevision = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/revisions",
            json!({
                "name": "p7-mem-r3",
                "body": serde_json::to_value(&r3_policy).expect("r3 json")
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let (gate_r3_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/gate", r3.id),
            json!({
                "rollout_percent": 100,
                "cases": [
                    {"tool_name": "file.write", "expected_decision": "denied"}
                ]
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(gate_r3_status, StatusCode::OK);
    let (act_r3_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r3.id),
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(act_r3_status, StatusCode::OK);

    // Rollback MUST skip cancelled canary R2 and restore R1!
    let (rb_status, rb) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/policy/rollout/rollback",
            json!({}),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rb_status, StatusCode::OK, "{rb}");
    assert_eq!(rb["rolled_back_from_revision_id"], json!(r3.id));
    assert_eq!(rb["active_revision_id"], json!(r1.id));
    let restored = state.active_policy().await.expect("restored policy");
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
    for (tid, label) in [(tenant_a, "p7-a"), (tenant_b, "p7-b")] {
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

    let (rt_b_status, rt_b) = request_value(
        replica2_app.clone(),
        tenant_req("GET", "/api/policy/runtime", tenant_b, json!({})),
    )
    .await;
    assert_eq!(rt_b_status, StatusCode::OK);
    assert!(rt_b["active_revision_id"].is_null());
    assert_eq!(rt_b["rollout_active"], json!(false));

    // Direct Postgres RLS check under a NOBYPASSRLS role (superuser bypasses FORCE RLS):
    // Tenant B sees 0 rows and Tenant A sees exactly 1 row without any WHERE clause.
    {
        let rls_role = format!("mf_p7_rls_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let mut tx = pool.begin().await.expect("rls tx");
        sqlx::raw_sql(&format!(
            "CREATE ROLE {rls_role} NOLOGIN NOBYPASSRLS;
             GRANT USAGE ON SCHEMA public TO {rls_role};
             GRANT SELECT ON tenant_policy_runtime_state TO {rls_role};"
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
        sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant_a}'"))
            .execute(&mut *tx)
            .await
            .expect("set tenant_a");
        let visible_a: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tenant_policy_runtime_state")
            .fetch_one(&mut *tx)
            .await
            .expect("count rls rows for tenant_a");
        assert_eq!(visible_a, 1);
        tx.rollback().await.expect("rollback rls test tx");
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

    // 4. Cancel canary R2 on Replica 2 -> Worker immediately stops serving canary R2!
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

    // 5. Promote R3 (100%, blocking file.write), then simulate full pod restart (Replica 3) and rollback!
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
        replica2_app,
        tenant_req(
            "POST",
            &format!("/api/policy/revisions/{}/activate", r3.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(act_r3_status, StatusCode::OK);

    // Brand-new restarted API instance (Replica 3) rolls back cleanly from R3 -> R1 (skipping cancelled canary R2!).
    let replica3_app = build_router(build_pg_state(ProcessRole::Api));
    let (rb_status, rb) = request_value(
        replica3_app.clone(),
        tenant_req("POST", "/api/policy/rollout/rollback", tenant_a, json!({})),
    )
    .await;
    assert_eq!(rb_status, StatusCode::OK, "{rb}");
    assert_eq!(rb["rolled_back_from_revision_id"], json!(r3.id));
    assert_eq!(rb["active_revision_id"], json!(r1.id));

    // Worker immediately observes rolled-back R1 (file.write requires_approval, file.read allowed, sql.query denied).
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
}
