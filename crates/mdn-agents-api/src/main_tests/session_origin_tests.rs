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
    ] {
        sqlx::query("INSERT INTO sessions (id, tenant_id, agent_id, title, status, created_at)
                     VALUES ($1, $2, $3, 'Legacy', 'idle',
                         now() + CASE WHEN $1 IN ($4, $5) THEN interval '1 minute' ELSE interval '-1 minute' END)")
            .bind(id).bind(tenant).bind(agent.id).bind(specialist).bind(ambiguous)
            .execute(&mut *tx).await.unwrap();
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
    for id in [specialist, reused, ambiguous] {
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
    }

    let migration = include_str!("../../../../db/migrations/0100_session_origin.sql");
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
