use super::*;

#[test]
fn in_memory_store_requires_explicit_local_opt_in() {
    assert!(!allow_in_memory_store_from_lookup(|_| None));
    assert!(allow_in_memory_store_from_lookup(|key| {
        (key == "MDN_AGENTS_ALLOW_IN_MEMORY_STORE").then(|| "true".to_string())
    }));
    assert!(!allow_in_memory_store_from_lookup(|_| Some(
        "false".to_string()
    )));
}

#[test]
fn selects_execution_queue_backend_fail_closed() {
    assert_eq!(
        select_execution_queue_backend(None, false).expect("auto memory"),
        ExecutionQueueBackendSelection::Memory
    );
    assert_eq!(
        select_execution_queue_backend(Some("auto"), true).expect("auto postgres"),
        ExecutionQueueBackendSelection::Postgres
    );
    assert!(
        select_execution_queue_backend(Some("memory"), true).is_err(),
        "Postgres store with a memory queue would split claim fencing across sources of truth"
    );
    assert_eq!(
        select_execution_queue_backend(Some("memory"), false).expect("local memory"),
        ExecutionQueueBackendSelection::Memory
    );
    assert!(
        select_execution_queue_backend(Some("postgres"), false).is_err(),
        "forced postgres queue should require DATABASE_URL"
    );
    assert!(
        select_execution_queue_backend(Some("broker"), true).is_err(),
        "generic broker queue should remain reserved"
    );
}

#[test]
fn rejects_process_local_broker_queue_backends() {
    for requested in ["redis", "nats", "nats_jetstream", "jetstream"] {
        let error = select_execution_queue_backend(Some(requested), true)
            .expect_err("process-local broker queue should be rejected");
        let message = error.to_string();
        assert!(
            message.contains("process-local"),
            "error should explain the process-local risk: {message}"
        );
        assert!(
            message.contains("postgres") && message.contains("auto"),
            "error should name the safe replacement: {message}"
        );
    }
}

#[tokio::test]
async fn api_process_rejects_worker_execution_entrypoints() {
    let _env_guard = env_lock().lock().expect("env lock");
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    let mut headers = HeaderMap::new();
    headers.insert("x-mdn-agents-subject", "worker-1".parse().unwrap());
    headers.insert("x-mdn-agents-roles", "worker".parse().unwrap());
    headers.insert("x-mdn-agents-worker-id", "worker-1".parse().unwrap());

    let session_error =
        handlers::execution_jobs::worker_run_session_loop_job(&state, Uuid::new_v4(), &headers)
            .await
            .expect_err("API process must reject session-loop execution");
    assert_eq!(session_error.status, StatusCode::FORBIDDEN);

    let execution_error =
        handlers::execution_jobs::worker_run_execution_job(&state, Uuid::new_v4(), &headers)
            .await
            .expect_err("API process must reject execution-job execution");
    assert_eq!(execution_error.status, StatusCode::FORBIDDEN);

    let task_board_error = handlers::workflows::worker_get_task_board(&state, &headers)
        .await
        .expect_err("API process must reject daemon task-board polling");
    assert_eq!(task_board_error.status, StatusCode::FORBIDDEN);

    let workflow_error = handlers::workflows::worker_run_workflow_step_run(
        &state,
        Uuid::new_v4(),
        &headers,
        RunWorkflowStepRun {
            agent_id: None,
            worker_id: None,
            lease_seconds: None,
        },
    )
    .await
    .expect_err("API process must reject daemon workflow execution");
    assert_eq!(workflow_error.status, StatusCode::FORBIDDEN);

    state.process_role = ProcessRole::Worker;
    handlers::workflows::worker_get_task_board(&state, &headers)
        .await
        .expect("worker process may poll the task board");
}

#[tokio::test]
async fn api_process_http_run_routes_require_insecure_dev_auth() {
    let _env_guard = env_lock().lock().expect("env lock");
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _worker_token = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "worker-token");
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    let app = build_router(state);

    for (uri, json_body) in [
        (format!("/api/execution-jobs/{}/run", Uuid::new_v4()), false),
        (
            format!("/api/session-loop-jobs/{}/run", Uuid::new_v4()),
            false,
        ),
        (
            format!("/api/workflow-step-runs/{}/run", Uuid::new_v4()),
            true,
        ),
    ] {
        let mut request = Request::builder()
            .method("POST")
            .uri(uri)
            .header("authorization", "Bearer worker-token")
            .header("x-mdn-agents-worker-id", "worker-a");
        if json_body {
            request = request.header("content-type", "application/json");
        }
        let response = app
            .clone()
            .oneshot(
                request
                    .body(if json_body {
                        Body::from("{}")
                    } else {
                        Body::empty()
                    })
                    .expect("valid request"),
            )
            .await
            .expect("run route response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    drop(_insecure_auth);
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    let app = build_router(state);
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/execution-jobs/{}/run", Uuid::new_v4()))
                .body(Body::empty())
                .expect("valid request"),
        )
        .await
        .expect("local compatibility response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cancellation_acknowledgement_requires_a_pending_request() {
    let queue = ExecutionQueue::default();
    let job = queue
        .enqueue(ExecutionJobRequest {
            session_id: Uuid::new_v4(),
            environment_id: None,
            approval_id: Uuid::new_v4(),
            tool_call_id: Uuid::new_v4(),
            tool_name: "shell.exec".to_string(),
            max_attempts: None,
        })
        .await
        .expect("queue job");

    let running = queue.start(job.id, "worker-a").await.expect("start job");
    queue
        .acknowledge_canceled(job.id, "worker-a", running.claim_generation)
        .await
        .expect_err("running job is not ready for cancellation acknowledgement");
    queue.cancel(job.id).await.expect("request cancellation");

    let cleanup = queue
        .begin_cancellation_cleanup(job.id, "worker-a", running.claim_generation)
        .await
        .expect("begin cancellation cleanup");
    let fresh = queue
        .get(job.id)
        .await
        .expect("read cancellation cleanup claim");
    queue
        .begin_cancellation_cleanup(job.id, "worker-a", fresh.claim_generation)
        .await
        .expect_err("fresh generation cannot claim cleanup twice");
    let recovered = queue
        .acknowledge_canceled(job.id, "worker-a", cleanup.claim_generation)
        .await
        .expect("cleanup owner acknowledges the pending cancellation");
    assert_eq!(recovered.status, ExecutionJobStatus::Canceled);
    assert!(recovered.completed_at.is_some());
}

#[tokio::test]
async fn managed_worker_and_indexed_loop_discovery_wake_under_150ms_and_skip_historical_rows() {
    use crate::worker_scheduler::WorkerBackend;

    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app_for_setup = build_router(state.clone());
    let created_agent: Agent = request_json(
        app_for_setup,
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "PG Notify Perf Agent",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Verify PgListener wakeup"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let agents = [created_agent];

    // Seed 5 completed/failed historical session_loop_jobs + 2 queued jobs
    for i in 0..5 {
        let hist_session = state
            .create_session(CreateSession {
                agent_id: agents[0].id,
                environment_id: None,
                title: format!("Historical Session {i}"),
                message: None,
            })
            .await
            .expect("create hist session");
        let job = state
            .enqueue_session_loop_job(hist_session.id, None, "historical")
            .await
            .expect("enqueue hist job");
        let running = state
            .start_session_loop_job(job.id, "worker-hist")
            .await
            .expect("start hist job");
        if i % 2 == 0 {
            state
                .complete_session_loop_job(running.id, "worker-hist", running.attempt_count)
                .await
                .expect("complete hist job");
        } else {
            state
                .fail_session_loop_job(
                    running.id,
                    "worker-hist",
                    running.attempt_count,
                    "simulated terminal error",
                )
                .await
                .expect("fail hist job");
        }
    }

    let mut active_ids = Vec::new();
    for i in 0..2 {
        let active_session = state
            .create_session(CreateSession {
                agent_id: agents[0].id,
                environment_id: None,
                title: format!("Active Session {i}"),
                message: None,
            })
            .await
            .expect("create active session");
        let job = state
            .enqueue_session_loop_job(active_session.id, None, "active")
            .await
            .expect("enqueue active job");
        active_ids.push(job.id);
    }

    let active_only = state
        .list_active_session_loop_jobs(1)
        .await
        .expect("list_active_session_loop_jobs(1)");
    assert_eq!(
        active_only.len(),
        1,
        "LIMIT 1 on active session_loop_jobs must return at most 1 queued row and zero completed/failed rows"
    );
    assert!(active_only.iter().all(|j| matches!(
        j.status,
        SessionLoopJobStatus::Queued | SessionLoopJobStatus::Running
    )));

    let all_active = state
        .list_active_session_loop_jobs(10)
        .await
        .expect("list_active_session_loop_jobs(10)");
    assert_eq!(all_active.len(), 2);

    // Verify list_active_session_loop_jobs_scoped applies environment filter BEFORE LIMIT (zero pool starvation)
    let env_b_rec: Environment = request_json(
        build_router(state.clone()),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({
                "name": "pool-b-env",
                "kind": "local",
                "config": {}
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let env_b = env_b_rec.id;
    let scoped_session_b = state
        .create_session(CreateSession {
            agent_id: agents[0].id,
            environment_id: Some(env_b),
            title: "Pool B Session".to_string(),
            message: None,
        })
        .await
        .expect("create pool B session");
    let job_b = state
        .enqueue_session_loop_job(scoped_session_b.id, None, "pool-b")
        .await
        .expect("enqueue pool B job");
    let mut visible_all = HashSet::new();
    for s in state.list_sessions().await.expect("list sessions") {
        visible_all.insert(s.id);
    }
    let pool_b_jobs = state
        .list_active_session_loop_jobs_scoped(
            &crate::store_session_loop_jobs::WorkerSessionLoopJobScope {
                visible_session_ids: visible_all,
                environment_filter: crate::store_session_loop_jobs::WorkerEnvironmentFilter::Pool(
                    vec![env_b],
                ),
            },
            1,
        )
        .await
        .expect("scoped pool B query");
    assert_eq!(pool_b_jobs.len(), 1);
    assert_eq!(pool_b_jobs[0].id, job_b.id);

    // Verify ManagedWorker::wait_for_work wakes in <150ms without sleeping full 2,000ms interval!
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "x-mdn-agents-roles",
        axum::http::HeaderValue::from_static("worker"),
    );
    headers.insert(
        "x-mdn-agents-worker-id",
        axum::http::HeaderValue::from_static("fast-wake-worker"),
    );
    let worker = crate::worker_daemon::ManagedWorker::new(
        state.clone(),
        headers,
        "fast-wake-worker".to_string(),
        30,
        false,
    );
    let wake_session = state
        .create_session(CreateSession {
            agent_id: agents[0].id,
            environment_id: None,
            title: "Wake Target".to_string(),
            message: None,
        })
        .await
        .expect("create wake session");

    // Prime subscription via discover(), then enqueue after 20ms while wait_for_work(2000ms) is parked
    let _ = worker.discover().await;
    let notifier_state = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let _ = notifier_state
            .enqueue_session_loop_job(wake_session.id, None, "instant-wakeup")
            .await;
    });

    let wait_started = tokio::time::Instant::now();
    worker
        .wait_for_work(std::time::Duration::from_millis(2_000))
        .await;
    let wait_elapsed = wait_started.elapsed();
    assert!(
        wait_elapsed < std::time::Duration::from_millis(150),
        "ManagedWorker::wait_for_work must wake in <150ms (actual: {wait_elapsed:?})"
    );
}

// Seed explicitly bound work on migrated tables. The step is otherwise claimable,
// including a real grant, and both loops are below their attempt limits.
async fn enqueue_bound_discovery_fixture(
    state: &AppState,
    pool: &PgPool,
    agent_id: Uuid,
) -> (Uuid, Uuid) {
    let tenant = state.current_tenant_id();
    let environment = Uuid::new_v4();
    sqlx::query(
        r#"INSERT INTO environments (id, tenant_id, name, worker_queue_binding)
           VALUES ($1, $2, 'probe environment', '{"pool":"probe-pool"}')"#,
    )
    .bind(environment)
    .bind(tenant)
    .execute(pool)
    .await
    .unwrap();
    let mut sessions = Vec::new();
    for index in 0..2 {
        let session = state
            .create_session(CreateSession {
                agent_id,
                environment_id: Some(environment),
                title: format!("bound queue {index}"),
                message: None,
            })
            .await
            .unwrap();
        let job = state
            .enqueue_session_loop_job(session.id, None, "bound")
            .await
            .unwrap();
        assert_eq!(job.environment_id, Some(environment));
        sessions.push(session.id);
    }
    let step = Uuid::new_v4();
    sqlx::query(
        "WITH definition AS (
           INSERT INTO workflow_definitions (id, tenant_id, name, entrypoint, default_agent_id)
           VALUES (gen_random_uuid(), $1, 'probe', 'probe', $2) RETURNING id
         ), run AS (
           INSERT INTO workflow_runs (id, tenant_id, workflow_definition_id, primary_session_id, input_digest)
           SELECT gen_random_uuid(), $1, id, $3, 'probe' FROM definition RETURNING id
         ), issued AS (
           INSERT INTO task_grants (id, tenant_id, workflow_run_id, issuer_subject, objective, grantee_agent_id)
           SELECT gen_random_uuid(), $1, id, 'probe', 'probe', $2 FROM run RETURNING id, workflow_run_id
         )
         INSERT INTO workflow_step_runs
            (id, tenant_id, workflow_run_id, step_key, step_type, agent_id, session_id, task_grant_id, environment_id)
         SELECT $4, $1, workflow_run_id, 'probe', 'agent', $2, $3, id, $5 FROM issued",
    )
    .bind(tenant)
    .bind(agent_id)
    .bind(sessions[0])
    .bind(step)
    .bind(environment)
    .execute(pool)
    .await
    .unwrap();
    (environment, step)
}

#[tokio::test]
#[ignore = "requires live postgres MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_work_notify_hub_wakes_worker_and_notify_wait_under_150ms_with_indexed_discovery()
{
    use crate::worker_scheduler::WorkerBackend;
    use sqlx::Executor;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _worker_token = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "pg-notify-worker-token");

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
        .bind("PgNotify Perf Tenant")
        .bind(format!("pgnotify-perf-{}", tenant_id.simple()))
        .execute(&bootstrap_pool)
        .await
        .expect("insert tenant");
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_id}'");
    let checkouts = Arc::new(AtomicUsize::new(0));
    let connected = checkouts.clone();
    let reused = checkouts.clone();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .after_connect(move |connection, _| {
            connected.fetch_add(1, Ordering::Relaxed);
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .before_acquire(move |connection, _| {
            reused.fetch_add(1, Ordering::Relaxed);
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
        .expect("connect tenant pool");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;
    state.tenant_runtime_mode = TenantRuntimeMode::SingleRuntimeTenant;

    let app_for_setup = build_router(state.clone());
    let created_agent: Agent = request_json(
        app_for_setup,
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "PG Notify Perf Agent",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Verify PgListener wakeup"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let agents = [created_agent];

    // 1. Verify indexed list_active_session_loop_jobs skips completed/failed rows and honors LIMIT in Postgres
    for i in 0..4 {
        let s = state
            .create_session(CreateSession {
                agent_id: agents[0].id,
                environment_id: None,
                title: format!("PG Hist {i}"),
                message: None,
            })
            .await
            .expect("create pg hist session");
        let j = state
            .enqueue_session_loop_job(s.id, None, "pg-hist")
            .await
            .expect("enqueue pg hist");
        let r = state
            .start_session_loop_job(j.id, "pg-w")
            .await
            .expect("start pg hist");
        state
            .complete_session_loop_job(r.id, "pg-w", r.attempt_count)
            .await
            .expect("complete pg hist");
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        "Bearer pg-notify-worker-token".parse().unwrap(),
    );
    headers.insert("x-mdn-agents-worker-id", "pg-fast-worker".parse().unwrap());
    headers.insert(
        "x-mdn-agents-tenant-id",
        tenant_id.to_string().parse().unwrap(),
    );
    let make_worker = |state, headers, run_once| {
        crate::worker_daemon::ManagedWorker::new(
            state,
            headers,
            "pg-fast-worker".to_string(),
            30,
            run_once,
        )
    };
    let worker = make_worker(state.clone(), headers.clone(), false);
    // Empty polls use exactly one checkout of the tenant pool. The separate
    // LISTEN connection subscribes before the first empty result is returned.
    for _ in 0..3 {
        checkouts.store(0, Ordering::Relaxed);
        assert!(worker.discover().await.unwrap().is_empty());
        assert_eq!(checkouts.load(Ordering::Relaxed), 1);
    }
    for (name, value) in [
        ("authorization", "Bearer invalid"),
        ("x-mdn-agents-tenant-id", "invalid"),
        ("x-mdn-agents-environment-id", "invalid"),
    ] {
        let mut invalid = headers.clone();
        invalid.insert(name, value.parse().unwrap());
        assert!(
            make_worker(state.clone(), invalid, false)
                .discover()
                .await
                .is_err()
        );
    }
    let mut mixed = state.clone();
    mixed.execution_queue = ExecutionQueue::default();
    for original in [
        make_worker(state.clone(), headers.clone(), true),
        make_worker(mixed, headers.clone(), false),
    ] {
        checkouts.store(0, Ordering::Relaxed);
        assert!(original.discover().await.unwrap().is_empty());
        assert!(checkouts.load(Ordering::Relaxed) > 1);
    }

    let (environment, step) = enqueue_bound_discovery_fixture(&state, &pool, agents[0].id).await;
    let _scope = EnvVarGuard::set("MDN_AGENTS_REQUIRE_WORKER_ENVIRONMENT_SCOPE", "1");
    for _ in 0..3 {
        checkouts.store(0, Ordering::Relaxed);
        assert!(worker.discover().await.unwrap().is_empty());
        assert_eq!(
            checkouts.load(Ordering::Relaxed),
            1,
            "bound queues are idle for this worker"
        );
    }
    {
        let _optional = EnvVarGuard::set("MDN_AGENTS_REQUIRE_WORKER_ENVIRONMENT_SCOPE", "0");
        assert_eq!(worker.discover().await.unwrap().len(), 3);
    }
    for (name, value) in [
        ("x-mdn-agents-environment-id", environment.to_string()),
        ("x-mdn-agents-worker-pool", "probe-pool".to_string()),
    ] {
        let mut scoped = headers.clone();
        scoped.insert(name, value.parse().unwrap());
        assert_eq!(
            make_worker(state.clone(), scoped, false)
                .discover()
                .await
                .unwrap()
                .len(),
            3
        );
    }
    // 2. Verify ManagedWorker::wait_for_work wakes via PgListener ('mf_work_available') in <150ms!
    let notify_session = state
        .create_session(CreateSession {
            agent_id: agents[0].id,
            environment_id: None,
            title: "PG Live Wakeup".to_string(),
            message: None,
        })
        .await
        .expect("create notify session");
    assert!(
        worker
            .discover()
            .await
            .expect("idle before enqueue")
            .is_empty()
    );
    let enqueue_state = state.clone();
    let queued = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        enqueue_state
            .enqueue_session_loop_job(notify_session.id, None, "pg-live-wakeup")
            .await
            .expect("enqueue notified loop")
    });

    let t0 = tokio::time::Instant::now();
    worker
        .wait_for_work(std::time::Duration::from_millis(2_000))
        .await;
    let worker_wake_elapsed = t0.elapsed();
    assert!(
        worker_wake_elapsed < std::time::Duration::from_millis(150),
        "PostgresWorkNotifyHub must wake ManagedWorker in <150ms (actual: {worker_wake_elapsed:?})"
    );
    let notified_id = queued.await.unwrap().id.to_string();
    assert!(
        worker
            .discover()
            .await
            .unwrap()
            .iter()
            .any(|job| job.id == notified_id)
    );

    sqlx::query("UPDATE workflow_step_runs SET status='completed' WHERE tenant_id=$1 AND id=$2")
        .bind(tenant_id)
        .bind(step)
        .execute(&pool)
        .await
        .unwrap();

    for i in 0..3 {
        let s = state
            .create_session(CreateSession {
                agent_id: agents[0].id,
                environment_id: None,
                title: format!("PG Queued {i}"),
                message: None,
            })
            .await
            .expect("create pg queued session");
        state
            .enqueue_session_loop_job(s.id, None, "pg-queued")
            .await
            .expect("enqueue pg queued");
    }

    let limited_active = state
        .list_active_session_loop_jobs(2)
        .await
        .expect("pg list_active_session_loop_jobs(2)");
    assert_eq!(
        limited_active.len(),
        2,
        "Postgres list_active_session_loop_jobs(2) must return 2 queued rows and skip all 4 completed rows"
    );
    assert!(
        limited_active
            .iter()
            .all(|j| j.status == SessionLoopJobStatus::Queued)
    );

    assert_eq!(worker.discover().await.expect("queued discovery").len(), 4);
    let mut other_environment = headers.clone();
    other_environment.insert(
        "x-mdn-agents-environment-id",
        Uuid::new_v4().to_string().parse().unwrap(),
    );
    assert!(
        make_worker(state.clone(), other_environment, false)
            .discover()
            .await
            .unwrap()
            .is_empty(),
        "a positive probe must still apply the worker's environment binding"
    );

    // 3. Verify HTTP GET /api/queue/notify-wait wakes via singleton PostgresWorkNotifyHub in <150ms!
    let app = build_router(state.clone());
    // Warm the tenant channel registration once so measurement reflects steady-state shared PgListener wakeup
    let _ = crate::store_session_loop_jobs::postgres_work_notify_hub(&pool)
        .await
        .expect("hub")
        .ensure_channel(&format!("mf_queue_{}", tenant_id.simple()))
        .await;

    let notify_session_2 = state
        .create_session(CreateSession {
            agent_id: agents[0].id,
            environment_id: None,
            title: "HTTP Notify-Wait Wakeup".to_string(),
            message: None,
        })
        .await
        .expect("create notify session 2");
    let enqueue_state_2 = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        let _ = enqueue_state_2
            .enqueue_session_loop_job(notify_session_2.id, None, "http-notify-wait")
            .await;
    });

    let t1 = tokio::time::Instant::now();
    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/queue/notify-wait?timeout_ms=2000")
                .header("authorization", "Bearer pg-notify-worker-token")
                .header("x-mdn-agents-tenant-id", tenant_id.to_string())
                .body(Body::empty())
                .expect("notify-wait req"),
        )
        .await
        .expect("notify-wait resp");
    let http_wake_elapsed = t1.elapsed();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        http_wake_elapsed < std::time::Duration::from_millis(150),
        "/api/queue/notify-wait must wake in <150ms via PostgresWorkNotifyHub (actual: {http_wake_elapsed:?})"
    );
}
