use super::super::*;
use crate::types::session::SessionOriginKind;

const ADMIN_HEADERS: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "session-origin-test"),
    ("x-mdn-agents-roles", "admin"),
];

fn request(method: &str, path: &str, body: Value) -> Request<Body> {
    json_request_with_headers(method, path, body, ADMIN_HEADERS)
}

async fn create_agent(app: &Router) -> Agent {
    request_json(
        app.clone(),
        request(
            "POST",
            "/api/agents",
            json!({"name": "Session origin agent", "provider": "mock"}),
        ),
    )
    .await
}

async fn create_api_session(app: &Router, agent_id: Uuid) -> Value {
    request_json(
        app.clone(),
        request(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent_id,
                "mode": "ontology_assistant",
                "origin": "workflow",
                "origin_ref": Uuid::new_v4(),
            }),
        ),
    )
    .await
}

async fn list(app: &Router, query: &str) -> Vec<Session> {
    request_json(
        app.clone(),
        request("GET", &format!("/api/sessions{query}"), Value::Null),
    )
    .await
}

#[tokio::test]
async fn session_origin_is_server_assigned_and_independent_of_mode() {
    let app = test_app().await;
    let agent = create_agent(&app).await;
    let mut body = create_api_session(&app, agent.id).await;
    assert_eq!(body["origin"], "api");
    assert_eq!(body["mode"], "ontology_assistant");
    assert!(body.get("origin_ref").is_none());

    let session: Session = request_json(
        app.clone(),
        request(
            "GET",
            &format!("/api/sessions/{}", body["id"].as_str().unwrap()),
            Value::Null,
        ),
    )
    .await;
    assert_eq!(session.origin, SessionOriginKind::Api);

    body.as_object_mut().unwrap().remove("origin");
    let legacy: Session = serde_json::from_value(body).unwrap();
    assert_eq!(legacy.origin, SessionOriginKind::Unknown);
    assert_eq!(legacy.origin_ref, None);
}

#[tokio::test]
async fn session_origin_filters_intersect_and_limit_follows_stable_order() {
    let state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    let app = build_router(state.clone());
    let agent = create_agent(&app).await;
    let create = || create_api_session(&app, agent.id);
    let workflow: Session = serde_json::from_value(create().await).unwrap();
    let handoff: Session = serde_json::from_value(create().await).unwrap();
    let v1_api: Session = serde_json::from_value(create().await).unwrap();
    let version = state.agent_version_for_session(v1_api.id).await.unwrap();
    let v2 = state
        .create_agent_version(
            agent.id,
            serde_json::from_value(serde_json::to_value(version).unwrap()).unwrap(),
        )
        .await
        .unwrap();
    let v2_api: Session = serde_json::from_value(create().await).unwrap();
    assert_eq!(v2_api.agent_version_id, Some(v2.id));
    let reference = Uuid::new_v4().to_string();
    let StoreBackend::Memory(inner) = &state.store else {
        panic!("expected memory store")
    };
    {
        let mut db = inner.write().await;
        for (id, origin) in [
            (workflow.id, SessionOriginKind::Workflow),
            (handoff.id, SessionOriginKind::Handoff),
        ] {
            let session = db.sessions.get_mut(&id).unwrap();
            session.origin = origin;
            session.origin_ref = Some(reference.clone());
        }
        db.sessions.get_mut(&v2_api.id).unwrap().status = SessionStatus::Running;
        for session in db.sessions.values_mut() {
            session.created_at = v1_api.created_at;
        }
    }

    let ids = |sessions: Vec<Session>| sessions.into_iter().map(|s| s.id).collect::<Vec<_>>();
    let v1 = v1_api.agent_version_id.unwrap();
    assert_eq!(
        ids(list(
            &app,
            &format!("?agent_version_id={v1}&origin=workflow&origin_ref={reference}")
        )
        .await),
        [workflow.id]
    );
    assert_eq!(
        ids(list(&app, &format!("?origin=handoff&origin_ref={reference}")).await),
        [handoff.id]
    );
    assert!(
        list(&app, &format!("?agent_version_id={}&origin=handoff", v2.id))
            .await
            .is_empty()
    );
    assert!(list(&app, "?origin=api&origin_ref=spoof").await.is_empty());
    assert_eq!(
        ids(list(
            &app,
            &format!(
                "?agent_id={}&origin=api&mode=ontology_assistant&status=idle",
                agent.id
            )
        )
        .await),
        [v1_api.id]
    );
    let mut newest = [workflow.id, handoff.id, v1_api.id, v2_api.id];
    newest.sort_by_key(|id| std::cmp::Reverse(*id));
    assert_eq!(ids(list(&app, "").await), newest);
    assert_eq!(ids(list(&app, "?limit=2").await), newest[..2]);

    for (query, error) in [
        (
            "origin=bogus",
            "origin must be one of: api, workflow, handoff, unknown",
        ),
        ("limit=-1", "limit must be between 1 and 500"),
        ("limit=0", "limit must be between 1 and 500"),
        ("limit=501", "limit must be between 1 and 500"),
    ] {
        let (status, body) = request_value(
            app.clone(),
            request("GET", &format!("/api/sessions?{query}"), Value::Null),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], error);
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_origin_backfills_legacy_rows_and_preserves_tenant_visibility() {
    let url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").expect("Postgres test database");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    run_migrations(&pool).await.unwrap();
    let mut state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    state.store = StoreBackend::Postgres(pool.clone());
    state.tenant_id = Uuid::new_v4();
    let tenant = state.tenant_id;
    let mut other = state.clone();
    other.tenant_id = Uuid::new_v4();
    for tenant_id in [tenant, other.tenant_id] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, 'Origin test', $2)")
            .bind(tenant_id)
            .bind(tenant_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
    }
    let app = build_router(state.clone());
    let other_app = build_router(other.clone());
    let agent = create_agent(&app).await;
    let other_agent = create_agent(&other_app).await;
    let api: Session = serde_json::from_value(create_api_session(&app, agent.id).await).unwrap();
    let other_api: Session =
        serde_json::from_value(create_api_session(&other_app, other_agent.id).await).unwrap();
    assert_eq!(
        state.get_session(api.id).await.unwrap().origin,
        SessionOriginKind::Api
    );
    assert_eq!(
        state
            .update_session_mode(api.id, "ontology_assistant")
            .await
            .unwrap()
            .origin,
        SessionOriginKind::Api
    );
    assert_eq!(
        list(&app, "?origin=api&limit=1")
            .await
            .iter()
            .map(|s| s.id)
            .collect::<Vec<_>>(),
        [api.id]
    );
    assert!(
        list(
            &app,
            &format!(
                "?origin=api&agent_version_id={}",
                other_api.agent_version_id.unwrap()
            )
        )
        .await
        .is_empty()
    );
    let (status, _) = request_value(
        app,
        request(
            "GET",
            &format!("/api/sessions/{}", other_api.id),
            Value::Null,
        ),
    )
    .await;
    assert!(matches!(
        status,
        StatusCode::NOT_FOUND | StatusCode::FORBIDDEN
    ));

    // Roll the schema back only inside this transaction, then create genuine pre-origin rows.
    // The schema and migration ledger used by the rest of the suite remain intact.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("ALTER TABLE sessions DROP COLUMN origin, DROP COLUMN origin_ref")
        .execute(&mut *tx)
        .await
        .unwrap();
    let [
        primary,
        step,
        source,
        specialist,
        reused,
        ambiguous,
        unrelated,
        foreign_link,
        wf_handoff_new,
        wf_handoff_reused,
        multi_handoff,
        fde_handoff,
    ] = std::array::from_fn(|_| Uuid::new_v4());
    for id in [
        primary,
        step,
        source,
        specialist,
        reused,
        ambiguous,
        unrelated,
        foreign_link,
        wf_handoff_new,
        wf_handoff_reused,
        multi_handoff,
        fde_handoff,
    ] {
        sqlx::query("INSERT INTO sessions (id, tenant_id, agent_id, title, status, fde_mode, created_at)
                     VALUES ($1, $2, $3, 'Legacy', 'idle', CASE WHEN $1 = $8 THEN 'ontology_assistant' ELSE NULL END,
                         now() + CASE WHEN $1 IN ($4, $5, $6, $7, $8) THEN interval '1 minute' ELSE interval '-1 minute' END)")
            .bind(id)
            .bind(tenant)
            .bind(agent.id)
            .bind(specialist)
            .bind(ambiguous)
            .bind(wf_handoff_new)
            .bind(multi_handoff)
            .bind(fde_handoff)
            .execute(&mut *tx)
            .await
            .unwrap();
    }

    let mut definition = Uuid::nil();
    let mut run_id = Uuid::nil();
    for (t, agent_id, session_id) in [
        (tenant, agent.id, primary),
        (other.tenant_id, other_agent.id, foreign_link),
    ] {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO workflow_definitions (id, tenant_id, name, entrypoint, default_agent_id)
                     VALUES ($1, $2, 'Legacy workflow', $3, $4)",
        )
        .bind(id)
        .bind(t)
        .bind(id.to_string())
        .bind(agent_id)
        .execute(&mut *tx)
        .await
        .unwrap();
        let run = Uuid::new_v4();
        sqlx::query("INSERT INTO workflow_runs (id, tenant_id, workflow_definition_id, primary_session_id, input_digest)
                     VALUES ($1, $2, $3, $4, 'legacy')")
            .bind(run).bind(t).bind(id).bind(session_id).execute(&mut *tx).await.unwrap();
        if t == tenant {
            definition = id;
            run_id = run;
        }
    }
    for id in [primary, step, ambiguous] {
        sqlx::query("INSERT INTO workflow_step_runs (id, tenant_id, workflow_run_id, step_key, step_type, session_id)
                     VALUES ($1, $2, $3, $4, 'agent', $1)")
            .bind(id).bind(tenant).bind(run_id).bind(id.to_string()).execute(&mut *tx).await.unwrap();
    }

    let plan = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO manager_agent_plans
                     (id, tenant_id, session_id, manager_agent_id, risk_classification, status)
                 VALUES ($1, $2, $3, $4, 'low', 'ready')",
    )
    .bind(plan)
    .bind(tenant)
    .bind(source)
    .bind(agent.id)
    .execute(&mut *tx)
    .await
    .unwrap();
    for id in [
        specialist,
        reused,
        ambiguous,
        wf_handoff_new,
        wf_handoff_reused,
        fde_handoff,
    ] {
        let event = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO agent_handoff_events
                         (id, tenant_id, source_session_id, source_agent_id, target_agent_id,
                          intent, schema_version, risk_level, status)
                     VALUES ($1, $2, $3, $4, $4, 'legacy', '1', 'low', 'accepted')",
        )
        .bind(event)
        .bind(tenant)
        .bind(source)
        .bind(agent.id)
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("INSERT INTO agent_handoff_assignments
                         (id, tenant_id, agent_handoff_event_id, manager_plan_id,
                          source_session_id, specialist_session_id, source_agent_id, target_agent_id, status)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $7, 'assigned')")
            .bind(Uuid::new_v4()).bind(tenant).bind(event).bind(plan).bind(source).bind(id).bind(agent.id)
            .execute(&mut *tx).await.unwrap();
        if id == wf_handoff_new || id == wf_handoff_reused {
            sqlx::query(
                "INSERT INTO workflow_step_runs
                             (id, tenant_id, workflow_run_id, step_key, step_type, session_id, handoff_id)
                         VALUES ($1, $2, $3, $4, 'handoff', $5, $6)",
            )
            .bind(Uuid::new_v4())
            .bind(tenant)
            .bind(run_id)
            .bind(format!("handoff-step-{id}"))
            .bind(id)
            .bind(event)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
    }
    for _ in 0..2 {
        let event = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO agent_handoff_events
                         (id, tenant_id, source_session_id, source_agent_id, target_agent_id,
                          intent, schema_version, risk_level, status)
                     VALUES ($1, $2, $3, $4, $4, 'legacy-multi', '1', 'low', 'accepted')",
        )
        .bind(event)
        .bind(tenant)
        .bind(source)
        .bind(agent.id)
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("INSERT INTO agent_handoff_assignments
                         (id, tenant_id, agent_handoff_event_id, manager_plan_id,
                          source_session_id, specialist_session_id, source_agent_id, target_agent_id, status)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $7, 'assigned')")
            .bind(Uuid::new_v4()).bind(tenant).bind(event).bind(plan).bind(source).bind(multi_handoff).bind(agent.id)
            .execute(&mut *tx).await.unwrap();
    }

    let migration = include_str!("../../../../db/migrations/0102_session_origin.sql");
    sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
    let reused_origin: String = sqlx::query_scalar("SELECT origin FROM sessions WHERE id = $1")
        .bind(reused)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(reused_origin, "unknown");
    sqlx::query("UPDATE sessions SET origin = 'api' WHERE id = $1")
        .bind(reused)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
    for (id, kind, reference) in [
        (primary, "workflow", Some(definition)),
        (step, "workflow", Some(definition)),
        (specialist, "handoff", Some(source)),
        (wf_handoff_new, "handoff", Some(source)),
        (wf_handoff_reused, "unknown", None),
        (multi_handoff, "unknown", None),
        (fde_handoff, "unknown", None),
        (reused, "api", None),
        (ambiguous, "unknown", None),
        (unrelated, "unknown", None),
        (foreign_link, "unknown", None),
    ] {
        let actual = sqlx::query_as::<_, (String, Option<String>)>(
            "SELECT origin, origin_ref FROM sessions WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(
            actual,
            (kind.to_string(), reference.map(|id| id.to_string())),
            "{id}"
        );
    }
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_origin_upgrade_preserves_applied_migration_history() -> anyhow::Result<()>
{
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::str::FromStr;

    let url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin = PgPoolOptions::new().connect(&url).await?;
    let database = format!("mdn_origin_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE {database}"))
        .execute(&admin)
        .await?;
    let options = PgConnectOptions::from_str(&url)?.database(&database);
    let result = assert_session_origin_upgrade(options).await;
    sqlx::query(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .execute(&admin)
        .await?;
    result
}

async fn assert_session_origin_upgrade(
    options: sqlx::postgres::PgConnectOptions,
) -> anyhow::Result<()> {
    use sqlx::postgres::PgPoolOptions;

    let pool = PgPoolOptions::new().connect_with(options.clone()).await?;
    let paths = migration_paths().await?;
    let (baseline, tail): (Vec<_>, Vec<_>) = paths
        .into_iter()
        .partition(|path| path.file_name().unwrap().to_str().unwrap() < "0099");
    let expected = [
        "0099_execution_jobs_retry_backoff.sql",
        "0100_unified_budget_ledger.sql",
        "0101_agent_handoff_completion_and_assignment_digest.sql",
        "0102_session_origin.sql",
    ];
    let integration_tail = expected.map(|name| {
        tail.iter()
            .find(|path| path.ends_with(name))
            .unwrap()
            .clone()
    });

    run_migrations_from_paths(&pool, baseline).await?;
    let [tenant, agent, legacy, unlinked, definition] = std::array::from_fn(|_| Uuid::new_v4());
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, 'Synthetic origin upgrade')")
        .bind(tenant)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt)
         VALUES ($1, $2, 'Legacy', 'assistant', 'mock', 'mock', '')",
    )
    .bind(agent)
    .bind(tenant)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO sessions (id, tenant_id, agent_id, title, status, fde_mode)
         VALUES ($1, $3, $4, 'Legacy workflow', 'idle', 'ontology_assistant'),
                ($2, $3, $4, 'Unlinked legacy', 'idle', NULL)",
    )
    .bind(legacy)
    .bind(unlinked)
    .bind(tenant)
    .bind(agent)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO workflow_definitions (id, tenant_id, name, entrypoint, default_agent_id)
         VALUES ($1, $2, 'Legacy', 'origin-upgrade', $3)",
    )
    .bind(definition)
    .bind(tenant)
    .bind(agent)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO workflow_runs (id, tenant_id, workflow_definition_id, primary_session_id, input_digest)
         VALUES (uuid_generate_v4(), $1, $2, $3, 'origin-upgrade')",
    )
    .bind(tenant)
    .bind(definition)
    .bind(legacy)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    run_migrations_from_paths(&pool, integration_tail[..3].to_vec()).await?;
    let error = verify_migrations_applied(&pool, TenantRuntimeMode::SingleRuntimeTenant)
        .await
        .expect_err("worker startup must require 0102");
    assert!(error.to_string().contains(expected[3]));
    run_migrations_from_paths(&pool, integration_tail[3..].to_vec()).await?;
    run_migrations(&pool).await?;
    let ledger = |pool: sqlx::PgPool| async move {
        sqlx::query_as::<_, (String, String, String)>(
            "SELECT filename, checksum, xmin::text FROM schema_migrations ORDER BY filename",
        )
        .fetch_all(&pool)
        .await
    };
    let applied = ledger(pool.clone()).await?;
    pool.close().await;

    let restarted = PgPoolOptions::new().connect_with(options).await?;
    verify_migrations_applied(&restarted, TenantRuntimeMode::SingleRuntimeTenant).await?;
    run_migrations(&restarted).await?;
    assert_eq!(ledger(restarted.clone()).await?, applied);
    let unkeyed: bool = sqlx::query_scalar(
        "SELECT idempotency_key IS NULL AND idempotency_subject IS NULL AND idempotency_digest IS NULL
         FROM workflow_runs WHERE tenant_id = $1 AND primary_session_id = $2",
    )
    .bind(tenant)
    .bind(legacy)
    .fetch_one(&restarted)
    .await?;
    assert!(
        unkeyed,
        "upgrading must leave existing workflow runs unkeyed"
    );
    let no_person: bool = sqlx::query_scalar(
        "SELECT s.acts_for IS NULL AND s.acts_for_session_id IS NULL
         FROM sessions s JOIN workflow_runs w ON w.tenant_id = s.tenant_id AND w.primary_session_id = s.id
         WHERE s.tenant_id = $1 AND s.id = $2",
    )
    .bind(tenant)
    .bind(legacy)
    .fetch_one(&restarted)
    .await?;
    assert!(
        no_person,
        "upgrading cannot infer a person from an existing session or run"
    );
    for (id, kind, reference, mode) in [
        (
            legacy,
            "workflow",
            Some(definition.to_string()),
            Some("ontology_assistant".to_string()),
        ),
        (unlinked, "unknown", None, None),
    ] {
        let actual = sqlx::query_as::<_, (String, Option<String>, Option<String>)>(
            "SELECT origin, origin_ref, fde_mode FROM sessions WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant)
        .bind(id)
        .fetch_one(&restarted)
        .await?;
        assert_eq!(actual, (kind.to_string(), reference, mode));
    }

    restarted.close().await;
    Ok(())
}

#[tokio::test]
async fn session_origin_filters_respect_non_admin_team_scope() {
    let state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    let app = build_router(state.clone());
    let org: Value = request_json(
        app.clone(),
        request(
            "POST",
            "/api/organizations",
            json!({"name": "Origin Scope Org", "slug": "origin-scope-org"}),
        ),
    )
    .await;
    let org_id = org["id"].as_str().unwrap();
    let team_a: Value = request_json(
        app.clone(),
        request(
            "POST",
            &format!("/api/organizations/{org_id}/teams"),
            json!({"name": "Origin Team A", "slug": "origin-team-a"}),
        ),
    )
    .await;
    let team_b: Value = request_json(
        app.clone(),
        request(
            "POST",
            &format!("/api/organizations/{org_id}/teams"),
            json!({"name": "Origin Team B", "slug": "origin-team-b"}),
        ),
    )
    .await;
    let team_a_id = Uuid::parse_str(team_a["id"].as_str().unwrap()).unwrap();
    let team_b_id = Uuid::parse_str(team_b["id"].as_str().unwrap()).unwrap();
    for team_id in [team_a_id, team_b_id] {
        let _: ProviderAccess = request_json(
            app.clone(),
            request(
                "POST",
                &format!("/api/teams/{team_id}/provider-access"),
                json!({"provider_name": "mock", "model_allowlist": ["mock"]}),
            ),
        )
        .await;
    }
    let agent_a: Agent = request_json(
        app.clone(),
        request(
            "POST",
            "/api/agents",
            json!({
                "name": "Team A Agent",
                "provider": "mock",
                "model": "mock",
                "team_id": team_a_id
            }),
        ),
    )
    .await;
    let agent_b: Agent = request_json(
        app.clone(),
        request(
            "POST",
            "/api/agents",
            json!({
                "name": "Team B Agent",
                "provider": "mock",
                "model": "mock",
                "team_id": team_b_id
            }),
        ),
    )
    .await;
    let session_a = create_api_session(&app, agent_a.id).await;
    let session_b = create_api_session(&app, agent_b.id).await;
    let version_a = session_a["agent_version_id"].as_str().unwrap();
    let version_b = session_b["agent_version_id"].as_str().unwrap();

    let _: Value = request_json(
        app.clone(),
        request(
            "POST",
            &format!("/api/organizations/{org_id}/memberships"),
            json!({
                "user_id": "team-a-viewer",
                "role": "viewer",
                "team_id": team_a_id
            }),
        ),
    )
    .await;
    let viewer_headers = &[
        ("x-mdn-agents-subject", "team-a-viewer"),
        ("x-mdn-agents-roles", "viewer"),
    ];
    let visible: Vec<Session> = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/sessions?origin=api&agent_version_id={version_a}&limit=10"),
            Value::Null,
            viewer_headers,
        ),
    )
    .await;
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].id.to_string(), session_a["id"].as_str().unwrap());

    let unscoped_visible: Vec<Session> = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            "/api/sessions?origin=api&limit=10",
            Value::Null,
            viewer_headers,
        ),
    )
    .await;
    assert_eq!(unscoped_visible.len(), 1);
    assert_eq!(
        unscoped_visible[0].id.to_string(),
        session_a["id"].as_str().unwrap()
    );

    let cross_team_version: Vec<Session> = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/sessions?origin=api&agent_version_id={version_b}&limit=10"),
            Value::Null,
            viewer_headers,
        ),
    )
    .await;
    assert!(
        cross_team_version.is_empty(),
        "team-a viewer must not read team-b sessions via agent_version_id filter"
    );

    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/sessions?origin=api&agent_id={}&limit=10", agent_b.id),
            Value::Null,
            viewer_headers,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "team-a viewer must be forbidden from querying team-b agent_id directly"
    );
}
