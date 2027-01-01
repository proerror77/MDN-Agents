use super::*;

pub(super) async fn postgres_workflow_store_state() -> AppState {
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
    state.store = StoreBackend::Postgres(pool);
    state
}

pub(super) fn postgres_workflow_run(
    workflow_definition_id: Uuid,
    primary_session_id: Uuid,
    status: &str,
    now: DateTime<Utc>,
) -> WorkflowRun {
    WorkflowRun {
        id: Uuid::new_v4(),
        workflow_definition_id: Some(workflow_definition_id),
        pack_installation_id: None,
        source_event_id: None,
        source_work_item_id: None,
        source_schedule_id: None,
        status: status.to_string(),
        primary_session_id,
        root_task_grant_id: None,
        input_payload: json!({}),
        input_digest: format!("postgres-workflow-store-{}", Uuid::new_v4()),
        execution_strategy: "managed_graph".to_string(),
        runtime_adapter: None,
        runtime_mode: None,
        delegation_status: None,
        external_run_ref: None,
        runtime_event_cursor: None,
        runtime_envelope: json!({}),
        started_at: None,
        completed_at: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    }
}

pub(super) fn postgres_workflow_step(
    workflow_run_id: Uuid,
    step_key: &str,
    now: DateTime<Utc>,
) -> WorkflowStepRun {
    WorkflowStepRun {
        id: Uuid::new_v4(),
        workflow_run_id,
        step_key: step_key.to_string(),
        step_type: "agent".to_string(),
        agent_id: None,
        agent_version_id: None,
        session_id: None,
        thread_id: None,
        handoff_id: None,
        task_grant_id: None,
        environment_id: None,
        status: "queued".to_string(),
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
    }
}

async fn queued_workflow_store_run(state: &AppState) -> WorkflowRun {
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("list postgres agents")
        .into_iter()
        .next()
        .expect("seeded postgres agent");
    let now = Utc::now();
    let definition = state
        .create_workflow_definition(WorkflowDefinition {
            id: Uuid::new_v4(),
            pack_installation_id: None,
            pack_id: None,
            pack_version: None,
            name: "Postgres terminal step guard".to_string(),
            entrypoint: format!("postgres-terminal-step-{}", Uuid::new_v4()),
            trigger_type: "manual".to_string(),
            default_agent_id: agent.id,
            default_environment_id: None,
            input_schema_ref: None,
            output_schema_ref: None,
            step_graph: json!({}),
            handoff_rules: json!({}),
            execution_strategy: "managed_graph".to_string(),
            runtime_adapter: None,
            runtime_mode: None,
            runtime_capability_contract: json!({}),
            event_ingestion_policy: default_event_ingestion_policy(),
            approval_policy_ref: None,
            eval_gate_refs: Vec::new(),
            release_state: "released".to_string(),
            created_at: now,
            updated_at: now,
            archived_at: None,
        })
        .await
        .expect("create postgres workflow definition");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "Postgres terminal step guard".to_string(),
            message: None,
        })
        .await
        .expect("create postgres workflow session");
    state
        .create_workflow_run(postgres_workflow_run(
            definition.id,
            session.id,
            "queued",
            now,
        ))
        .await
        .expect("create postgres workflow run")
}

async fn assert_typed_step_patch_rejects_stale_snapshot(state: &AppState) {
    let run = queued_workflow_store_run(state).await;
    let mut step = postgres_workflow_step(run.id, "decision", Utc::now());
    step.input_payload = json!({"graph_step":{"output_schema":{"type":"boolean"}}});
    let original = state.create_workflow_step_run(step).await.unwrap();
    let snapshot = state.get_workflow_step_run(original.id).await.unwrap();
    let mut first = snapshot.clone();
    first.status = "completed".into();
    first.output_payload = json!({"result": true});
    let mut stale = first.clone();
    stale.output_payload = json!({"result": false});
    let stored = state
        .patch_typed_workflow_step(&snapshot, first, None)
        .await
        .unwrap();
    let rejected = state
        .patch_typed_workflow_step(&snapshot, stale, None)
        .await
        .unwrap_err();
    assert_eq!(rejected.status, StatusCode::CONFLICT);
    assert_eq!(
        state
            .get_workflow_step_run(stored.id)
            .await
            .unwrap()
            .output_payload,
        json!({"result":true})
    );

    let mut claimed = postgres_workflow_step(run.id, "owned", Utc::now());
    claimed.input_payload = snapshot.input_payload.clone();
    claimed.status = "running".into();
    claimed.claimed_by_worker = Some("worker-1".into());
    claimed.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    let owned = state.create_workflow_step_run(claimed).await.unwrap();
    let owned = state.get_workflow_step_run(owned.id).await.unwrap();
    let denied = state
        .patch_typed_workflow_step(&owned, owned.clone(), Some("worker-2"))
        .await
        .unwrap_err();
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    let mut renewed = owned.clone();
    renewed.lease_expires_at = Some(Utc::now() + chrono::Duration::minutes(5));
    state
        .update_claimed_workflow_step_run(renewed, "worker-1")
        .await
        .unwrap();
    let changed = state
        .patch_typed_workflow_step(&owned, owned.clone(), Some("worker-1"))
        .await
        .unwrap_err();
    assert_eq!(changed.status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn memory_typed_step_patch_rejects_stale_snapshot() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    assert_typed_step_patch_rejects_stale_snapshot(&state).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_typed_step_patch_rejects_stale_snapshot() {
    let state = postgres_workflow_store_state().await;
    assert_typed_step_patch_rejects_stale_snapshot(&state).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_terminal_workflow_run_rejects_new_step_reservations() {
    let state = postgres_workflow_store_state().await;
    let run = queued_workflow_store_run(&state).await;
    let now = Utc::now();
    state
        .create_workflow_step_run_if_key_absent(postgres_workflow_step(run.id, "initial-step", now))
        .await
        .expect("reserve initial postgres step")
        .expect("initial postgres step is created");
    state
        .update_workflow_run_status(run.id, "completed".to_string(), Some(now), Some(Utc::now()))
        .await
        .expect("complete postgres workflow run");

    let error = state
        .create_workflow_step_run_if_key_absent(postgres_workflow_step(
            run.id,
            "late-step",
            Utc::now(),
        ))
        .await
        .expect_err("terminal postgres workflow run must reject new steps");
    assert_eq!(error.status, StatusCode::FORBIDDEN);
    assert_eq!(error.message, "workflow run is not executable");
    let error = state
        .create_workflow_step_run(postgres_workflow_step(
            run.id,
            "late-internal-step",
            Utc::now(),
        ))
        .await
        .expect_err("terminal postgres workflow run must reject internal steps");
    assert_eq!(error.status, StatusCode::FORBIDDEN);
    assert_eq!(error.message, "workflow run is not executable");
    assert_eq!(
        state
            .list_workflow_step_runs(run.id)
            .await
            .expect("list postgres workflow steps")
            .len(),
        1
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_claim_owner_migration_blocks_legacy_claim_replay() {
    let state = postgres_workflow_store_state().await;
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("list postgres agents")
        .into_iter()
        .next()
        .expect("seeded postgres agent");
    let now = Utc::now();
    let definition = state
        .create_workflow_definition(WorkflowDefinition {
            id: Uuid::new_v4(),
            pack_installation_id: None,
            pack_id: None,
            pack_version: None,
            name: "Postgres legacy claim migration".to_string(),
            entrypoint: format!("postgres-legacy-claim-{}", Uuid::new_v4()),
            trigger_type: "manual".to_string(),
            default_agent_id: agent.id,
            default_environment_id: None,
            input_schema_ref: None,
            output_schema_ref: None,
            step_graph: json!({}),
            handoff_rules: json!({}),
            execution_strategy: "managed_graph".to_string(),
            runtime_adapter: None,
            runtime_mode: None,
            runtime_capability_contract: json!({}),
            event_ingestion_policy: default_event_ingestion_policy(),
            approval_policy_ref: None,
            eval_gate_refs: Vec::new(),
            release_state: "released".to_string(),
            created_at: now,
            updated_at: now,
            archived_at: None,
        })
        .await
        .expect("create postgres workflow definition");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "Postgres legacy claim migration".to_string(),
            message: None,
        })
        .await
        .expect("create postgres workflow session");
    let run = state
        .create_workflow_run(postgres_workflow_run(
            definition.id,
            session.id,
            "running",
            now,
        ))
        .await
        .expect("create postgres workflow run");
    let root_grant = issue_root_task_grant_for_workflow_run(&state, &run, &definition, &session)
        .await
        .expect("create postgres root task grant");
    let run = state
        .update_workflow_run_root_task_grant(run.id, root_grant.id)
        .await
        .expect("bind postgres root task grant");
    let mut step_input = postgres_workflow_step(run.id, "legacy-running-step", now);
    step_input.agent_id = Some(agent.id);
    step_input.session_id = Some(session.id);
    step_input.task_grant_id = Some(root_grant.id);
    let step = state
        .create_workflow_step_run_if_key_absent(step_input)
        .await
        .expect("create postgres workflow step")
        .expect("postgres workflow step created");
    let mut child_grant = root_grant.clone();
    child_grant.id = Uuid::new_v4();
    child_grant.parent_grant_id = Some(root_grant.id);
    let child_grant = state
        .create_task_grant(child_grant)
        .await
        .expect("create postgres child task grant");
    let StoreBackend::Postgres(pool) = &state.store else {
        panic!("test state must use postgres store");
    };
    let mut transaction = pool
        .begin()
        .await
        .expect("begin migration test transaction");
    sqlx::query(
        "ALTER TABLE workflow_step_runs DROP CONSTRAINT workflow_step_runs_claim_owner_version_check",
    )
    .execute(&mut *transaction)
    .await
    .expect("simulate pre-migration claim schema");
    sqlx::query(
        "UPDATE workflow_step_runs
         SET status = 'running', claimed_by_worker = 'subject:alice', claim_owner_version = 0,
             lease_expires_at = now() + interval '5 minutes'
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(state.current_tenant_id())
    .bind(step.id)
    .execute(&mut *transaction)
    .await
    .expect("insert legacy active claim");
    sqlx::raw_sql(include_str!(
        "../../../../db/migrations/0079_workflow_step_claim_owner_version.sql"
    ))
    .execute(&mut *transaction)
    .await
    .expect("apply claim owner migration");

    let migrated = sqlx::query_as::<_, (String, Option<String>, i16, Value)>(
        "SELECT status, claimed_by_worker, claim_owner_version, output_payload
         FROM workflow_step_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(state.current_tenant_id())
    .bind(step.id)
    .fetch_one(&mut *transaction)
    .await
    .expect("read migrated claim");
    assert_eq!(migrated.0, "failed");
    assert_eq!(migrated.1, None);
    assert_eq!(migrated.2, 0);
    assert_eq!(migrated.3["claim_migration"]["status"], "outcome_unknown");

    let replayed = sqlx::query_scalar::<_, Uuid>(
        "UPDATE workflow_step_runs
         SET status = 'running', claimed_by_worker = 'subject:alice', claim_owner_version = 1
         WHERE tenant_id = $1 AND id = $2
           AND ((status = 'queued' AND claimed_by_worker IS NULL AND claim_owner_version = 0)
             OR (status = 'running' AND claim_owner_version = 1 AND lease_expires_at <= now()))
         RETURNING id",
    )
    .bind(state.current_tenant_id())
    .bind(step.id)
    .fetch_optional(&mut *transaction)
    .await
    .expect("attempt replay claim");
    assert_eq!(replayed, None);

    let run_status = sqlx::query_scalar::<_, String>(
        "SELECT status FROM workflow_runs WHERE tenant_id = $1 AND id = $2",
    )
    .bind(state.current_tenant_id())
    .bind(run.id)
    .fetch_one(&mut *transaction)
    .await
    .expect("read migrated workflow run");
    assert_eq!(run_status, "requires_action");

    for grant_id in [root_grant.id, child_grant.id] {
        let grant_status = sqlx::query_scalar::<_, String>(
            "SELECT status FROM task_grants WHERE tenant_id = $1 AND id = $2",
        )
        .bind(state.current_tenant_id())
        .bind(grant_id)
        .fetch_one(&mut *transaction)
        .await
        .expect("read migrated task grant");
        assert_eq!(grant_status, "cancelled");
    }
    transaction
        .commit()
        .await
        .expect("commit migration test transaction");

    let error = enforce_task_grant_for_tool_invocation(
        &state,
        "file.write",
        &ExecuteTool {
            session_id: session.id,
            task_grant_id: Some(root_grant.id),
            args: json!({"path": "should-not-run"}),
        },
    )
    .await
    .expect_err("migrated root task grant must not authorize tool execution");
    assert_eq!(error.status, StatusCode::FORBIDDEN);
    assert_eq!(error.message, "task grant is not active");
}

#[tokio::test]
async fn running_due_steps_only_activates_sessions_the_caller_can_run() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let run = queued_workflow_store_run(&state).await;
    let primary = state.get_session(run.primary_session_id).await.unwrap();
    let direct = state
        .create_session_with_scope(
            CreateSession {
                agent_id: primary.agent_id,
                environment_id: None,
                title: "Alice's review".to_string(),
                message: None,
            },
            None,
            None,
            None,
            crate::types::session::SessionOrigin::direct(Some("alice".to_string())),
        )
        .await
        .unwrap();
    let due = Utc::now() - chrono::Duration::minutes(1);
    let mut shared = postgres_workflow_step(run.id, "shared", due);
    shared.status = "scheduled".to_string();
    shared.scheduled_at = Some(due);
    let mut private = postgres_workflow_step(run.id, "private", due);
    private.status = "scheduled".to_string();
    private.scheduled_at = Some(due);
    private.session_id = Some(direct.id);
    let shared = state.create_workflow_step_run(shared).await.unwrap();
    let private = state.create_workflow_step_run(private).await.unwrap();
    let app = build_router(state.clone());
    let path = format!("/api/workflow-runs/{}/scheduled-steps/run-due", run.id);
    for (subject, roles, expected) in [
        ("bob", "operator,viewer", shared.id),
        ("alice", "operator", private.id),
    ] {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &path,
                json!({}),
                &[
                    ("x-mdn-agents-subject", subject),
                    ("x-mdn-agents-roles", roles),
                ],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["activated_step_ids"],
            json!([expected]),
            "{subject}: {body}"
        );
    }

    let private_run = state
        .create_workflow_run(postgres_workflow_run(
            run.workflow_definition_id.unwrap(),
            direct.id,
            "queued",
            due,
        ))
        .await
        .unwrap();
    let (status, body) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!(
                "/api/workflow-runs/{}/scheduled-steps/run-due",
                private_run.id
            ),
            json!({}),
            &[
                ("x-mdn-agents-subject", "bob"),
                ("x-mdn-agents-roles", "operator,viewer"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_run_lookup_is_bounded_and_prefers_the_primary_session() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let mut state = postgres_workflow_store_state().await;
    let primary = queued_workflow_store_run(&state).await;
    let other = queued_workflow_store_run(&state).await;
    let mut step = postgres_workflow_step(other.id, "reuse", Utc::now());
    step.session_id = Some(primary.primary_session_id);
    state.create_workflow_step_run(step).await.unwrap();

    // Each statement in the lookup goes through the pool. Count checkouts on
    // a single warm connection so concurrent tests cannot affect the count.
    let queries = Arc::new(AtomicUsize::new(0));
    let observed = queries.clone();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .before_acquire(move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        })
        .connect(&std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap())
        .await
        .unwrap();
    drop(pool.acquire().await.unwrap());
    state.store = StoreBackend::Postgres(pool);
    queries.store(0, Ordering::SeqCst);
    assert!(
        workflow_run_for_session(&state, Uuid::new_v4())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        queries.swap(0, Ordering::SeqCst),
        3,
        "a miss checks primary, step and handoff origin without enumerating runs"
    );
    let owner = workflow_run_for_session(&state, primary.primary_session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.id, primary.id);
    assert_eq!(queries.load(Ordering::SeqCst), 1);
}
